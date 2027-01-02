use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::io::SeekFrom;
use std::path::{Path, PathBuf};
use std::time::Duration;

use tokio::fs::{self, File, OpenOptions};
use tokio::io::{AsyncSeekExt, AsyncWriteExt, BufWriter};
use tracing::{debug, warn};

use crate::auth::{refresh_and_persist, AuthClient, AuthTokens};
use crate::error::NebulaError;
use crate::library::{
    installer_version_key, LibraryClient, ProductInstaller, ProductInstallerFile,
};

use super::extract::extract_mojosetup_archive_async;
use super::{verify_file_md5_async, MojoSetupExtractResult};
use crate::downloader::fs_safety::check_available_space;
use crate::downloader::game_files::FileChange;
use crate::downloader::{until_cancelled, DownloadPhase, ProgressReporter};

fn sanitize_part_id(raw: &str) -> String {
    let cleaned: String = raw
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    if cleaned.is_empty() {
        "installer".to_string()
    } else {
        cleaned
    }
}

/// How often in a row an attempt may be repeated that added nothing to the file.
pub(in crate::downloader) const MAX_INSTALLER_TRANSIENT_RETRIES: usize = 3;
const INSTALLER_WRITE_BUF_BYTES: usize = 1024 * 1024;

/// File name of the resumable partial download for one installer file of one version.
pub(in crate::downloader) fn installer_part_name(file_id: &str, version: &str) -> String {
    format!(
        ".installer-{}.v{}.sh.part",
        sanitize_part_id(file_id),
        sanitize_part_id(version)
    )
}

/// How much of a game's installers is already downloaded, also of an older version:
/// that is deleted before the new one is loaded.
pub(in crate::downloader) fn downloaded_size(install_dir: &Path) -> u64 {
    let is_part = |entry: &std::fs::DirEntry| {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        name.starts_with(".installer-") && name.ends_with(".sh.part")
    };
    let entries = std::fs::read_dir(install_dir).into_iter().flatten();
    let parts = entries.flatten().filter(is_part);
    parts
        .flat_map(|part| part.metadata())
        .map(|m| m.len())
        .sum()
}

/// Remove leftover partial downloads of the same installer file from other versions (or from
/// the older, version-less naming scheme) so they are never resumed or left behind.
async fn remove_stale_installer_parts(install_dir: &Path, file_tag: &str, keep_name: &str) {
    let legacy = format!(".installer-{file_tag}.sh.part");
    let versioned_prefix = format!(".installer-{file_tag}.v");
    let Ok(mut entries) = fs::read_dir(install_dir).await else {
        return;
    };
    loop {
        match entries.next_entry().await {
            Ok(Some(entry)) => {
                let name = entry.file_name();
                let Some(name) = name.to_str() else { continue };
                let is_same_file = name == legacy
                    || (name.starts_with(&versioned_prefix) && name.ends_with(".sh.part"));
                if is_same_file && name != keep_name {
                    debug!(
                        stale = name,
                        "removing partial installer download of another version"
                    );
                    let _ = fs::remove_file(entry.path()).await;
                }
            }
            Ok(None) => break,
            Err(_) => continue,
        }
    }
}

async fn installer_retry_backoff<F: Future<Output = ()> + Unpin>(
    retry: usize,
    cancel: &mut F,
) -> Result<(), NebulaError> {
    tokio::select! {
        biased;
        _ = &mut *cancel => Err(NebulaError::Cancelled),
        _ = tokio::time::sleep(Duration::from_millis(250 * retry as u64)) => Ok(()),
    }
}

struct ResolvedInstallerFile {
    downlink: String,
    expected_size: u64,
    expected_md5: Option<String>,
}

async fn resolve_installer_file(
    library_client: &LibraryClient,
    file_item: &ProductInstallerFile,
    tokens: &mut AuthTokens,
    auth_refresher: Option<(&AuthClient, Option<&Path>)>,
) -> Result<ResolvedInstallerFile, NebulaError> {
    let resolved = match library_client
        .resolve_downlink(&file_item.downlink, &tokens.access_token)
        .await
    {
        Ok(r) => r,
        Err(NebulaError::AuthHttp { status: 401, .. }) => {
            if let Some((auth_client, auth_path)) = auth_refresher {
                *tokens = refresh_and_persist(auth_client, tokens, auth_path).await?;
                library_client
                    .resolve_downlink(&file_item.downlink, &tokens.access_token)
                    .await?
            } else {
                return Err(NebulaError::AuthHttp {
                    status: 401,
                    message: "Unauthorized".into(),
                });
            }
        }
        Err(e) => return Err(e),
    };

    let checksum_info = match resolved.checksum.as_deref() {
        Some(url) if !url.is_empty() => library_client.fetch_checksum_xml(url).await.ok().flatten(),
        _ => None,
    };
    let expected_size = checksum_info
        .as_ref()
        .and_then(|c| c.total_size)
        .unwrap_or(file_item.size);
    let expected_md5 = checksum_info.map(|c| c.md5);

    Ok(ResolvedInstallerFile {
        downlink: resolved.downlink,
        expected_size,
        expected_md5,
    })
}

/// Computes the free-space headroom required before downloading a MojoSetup `.part` file.
/// Because all `.part` files are retained until `extract_mojosetup_parts` runs, we reserve:
/// - the remaining bytes needed to finish downloading this `.part` file,
/// - ~1x this `.part`'s size for its extracted payload, plus
/// - `prior_extract_headroom` for earlier `.part` files already downloaded and awaiting extraction.
fn required_part_space_bytes(
    expected_size: u64,
    existing_len: u64,
    prior_extract_headroom: u64,
) -> u64 {
    let remaining_installer = expected_size.saturating_sub(existing_len);
    remaining_installer
        .saturating_add(expected_size)
        .saturating_add(prior_extract_headroom)
}

async fn prepare_part_file(
    install_dir: &Path,
    installer: &ProductInstaller,
    file_id: &str,
    expected_size: u64,
    prior_extract_headroom: u64,
) -> Result<PathBuf, NebulaError> {
    // Key the partial download on installer file id *and* version: GOG reuses file ids
    // (e.g. `en3installer0`) across versions, so a leftover from an older version must
    // never be resumed with the new version's bytes.
    let file_tag = sanitize_part_id(file_id);
    let part_name = installer_part_name(file_id, &installer_version_key(installer).0);
    let part_path = install_dir.join(&part_name);
    remove_stale_installer_parts(install_dir, &file_tag, &part_name).await;

    let mut existing_len = fs::metadata(&part_path).await.map(|m| m.len()).unwrap_or(0);
    if expected_size > 0 && existing_len > expected_size {
        warn!(
            existing_len,
            expected_size, "partial installer download is larger than the installer; discarding it"
        );
        let _ = fs::remove_file(&part_path).await;
        existing_len = 0;
    }
    check_available_space(
        install_dir,
        required_part_space_bytes(expected_size, existing_len, prior_extract_headroom),
    )?;
    fs::create_dir_all(install_dir).await?;
    Ok(part_path)
}

struct FileDownload {
    bytes_downloaded: u64,
    bytes_reused: u64,
}

struct DownloadTarget<'a> {
    part_path: &'a Path,
    file: &'a ResolvedInstallerFile,
    total_reused_before: u64,
    total_files: usize,
}

struct ResumeState {
    transient_retries: usize,
    clean_restart_used: bool,
    file_reused: u64,
    bytes_downloaded: u64,
}

enum TransientRetryKind {
    RequestFailed(reqwest::Error),
    HttpStatus(u16),
    StreamInterrupted(reqwest::Error),
}

enum AttemptOutcome {
    Complete,
    RetryTransient(TransientRetryKind),
    RestartClean,
}

async fn stream_response_to_part<F: Future<Output = ()> + Unpin>(
    resp: &mut reqwest::Response,
    target: &DownloadTarget<'_>,
    current_len: u64,
    state: &mut ResumeState,
    progress: &ProgressReporter,
    cancel: &mut F,
) -> Result<(bool, Option<reqwest::Error>), NebulaError> {
    let status = resp.status();
    let (resumed, file, mut offset) = if status.as_u16() == 206 && current_len > 0 {
        // Once something was downloaded, not all of the file is from an earlier try.
        if state.bytes_downloaded == 0 {
            state.file_reused = current_len;
        }
        let mut f = OpenOptions::new()
            .write(true)
            .open(target.part_path)
            .await?;
        f.seek(SeekFrom::End(0)).await?;
        (true, f, current_len)
    } else {
        state.file_reused = 0;
        let f = File::create(target.part_path).await?;
        (false, f, 0u64)
    };
    let mut out = BufWriter::with_capacity(INSTALLER_WRITE_BUF_BYTES, file);

    let total_expected = resp
        .content_length()
        .map(|cl| offset.saturating_add(cl))
        .unwrap_or(target.file.expected_size);
    let file_progress = progress.with_totals(
        total_expected,
        target.total_reused_before.saturating_add(state.file_reused),
        1,
        target.total_files,
    );

    let mut stream_err = None;
    loop {
        let next_chunk = tokio::select! {
            biased;
            _ = &mut *cancel => {
                let _ = out.flush().await;
                return Err(NebulaError::Cancelled);
            }
            c = resp.chunk() => c,
        };
        let bytes = match next_chunk {
            Ok(Some(bytes)) => bytes,
            Ok(None) => break,
            Err(e) => {
                stream_err = Some(e);
                break;
            }
        };
        out.write_all(&bytes).await?;
        let len = bytes.len() as u64;
        offset = offset.saturating_add(len);
        state.bytes_downloaded = state.bytes_downloaded.saturating_add(len);

        file_progress.downloading(offset, 0, 1);
    }
    out.flush().await?;
    drop(out);
    Ok((resumed, stream_err))
}

async fn part_len(part_path: &Path) -> u64 {
    fs::metadata(part_path).await.map_or(0, |m| m.len())
}

async fn run_download_attempt<F: Future<Output = ()> + Unpin>(
    http: &reqwest::Client,
    target: &DownloadTarget<'_>,
    state: &mut ResumeState,
    progress: &ProgressReporter,
    cancel: &mut F,
) -> Result<AttemptOutcome, NebulaError> {
    let expected_size = target.file.expected_size;
    let current_len = part_len(target.part_path).await;
    let resumed = if expected_size == 0 || current_len < expected_size {
        let mut req = http.get(&target.file.downlink);
        if current_len > 0 {
            req = req.header("Range", format!("bytes={current_len}-"));
        }
        let send_res = tokio::select! {
            biased;
            _ = &mut *cancel => return Err(NebulaError::Cancelled),
            r = req.send() => r,
        };
        let mut resp = match send_res {
            Ok(r) => r,
            Err(e) => {
                return Ok(AttemptOutcome::RetryTransient(
                    TransientRetryKind::RequestFailed(e),
                ));
            }
        };
        let status = resp.status();

        if status.as_u16() == 416 && expected_size > 0 && current_len == expected_size {
            state.file_reused = current_len;
            true
        } else if status.as_u16() == 416 && current_len > 0 && !state.clean_restart_used {
            // Leftover cannot be resumed (e.g. installer size unknown): start over
            warn!(
                current_len,
                "installer Range request not satisfiable; restarting download"
            );
            let _ = fs::remove_file(target.part_path).await;
            return Ok(AttemptOutcome::RestartClean);
        } else if status.is_server_error() || status.as_u16() == 429 {
            return Ok(AttemptOutcome::RetryTransient(
                TransientRetryKind::HttpStatus(status.as_u16()),
            ));
        } else if status.is_success() {
            let (was_resumed, stream_err) =
                stream_response_to_part(&mut resp, target, current_len, state, progress, cancel)
                    .await?;
            if let Some(e) = stream_err {
                // Keep what we have on disk and resume it with a Range request
                return Ok(AttemptOutcome::RetryTransient(
                    TransientRetryKind::StreamInterrupted(e),
                ));
            }
            was_resumed
        } else {
            return Err(NebulaError::Download(format!(
                "MojoSetup installer download returned HTTP {}",
                status.as_u16()
            )));
        }
    } else {
        state.file_reused = current_len;
        true
    };

    if let Some(exp_md5) = target.file.expected_md5.as_deref() {
        let actual_md5 = verify_file_md5_async(target.part_path, cancel).await?;
        if !actual_md5.eq_ignore_ascii_case(exp_md5) {
            let _ = fs::remove_file(target.part_path).await;
            if resumed && !state.clean_restart_used {
                warn!("resumed MojoSetup installer MD5 mismatch; retrying clean download");
                return Ok(AttemptOutcome::RestartClean);
            }
            return Err(NebulaError::ChecksumMismatch {
                path: target.part_path.to_path_buf(),
                expected: exp_md5.to_string(),
                actual: actual_md5,
            });
        }
    }

    Ok(AttemptOutcome::Complete)
}

/// Goes on after broken connections, until several in a row add nothing to the file.
async fn download_with_resume<F: Future<Output = ()> + Unpin>(
    http: &reqwest::Client,
    target: &DownloadTarget<'_>,
    progress: &ProgressReporter,
    cancel: &mut F,
) -> Result<FileDownload, NebulaError> {
    let mut state = ResumeState {
        transient_retries: 0,
        // One restart from scratch is allowed when a resumed file turns out to be unusable
        clean_restart_used: false,
        // Bytes of this file that were already on disk; counted only once the file is accepted
        file_reused: 0,
        bytes_downloaded: 0,
    };

    let mut longest = part_len(target.part_path).await;
    loop {
        match run_download_attempt(http, target, &mut state, progress, cancel).await? {
            AttemptOutcome::Complete => break,
            AttemptOutcome::RestartClean => {
                state.clean_restart_used = true;
                longest = 0;
                state.file_reused = 0;
            }
            AttemptOutcome::RetryTransient(kind) => {
                // A server without Range support begins again each time. Only what is
                // longer than ever before is progress, or this could go on for ever.
                let len = part_len(target.part_path).await;
                if len > longest {
                    longest = len;
                    state.transient_retries = 0;
                }
                if state.transient_retries < MAX_INSTALLER_TRANSIENT_RETRIES {
                    state.transient_retries += 1;
                    match kind {
                        TransientRetryKind::RequestFailed(e) => warn!(
                            transient_retries = state.transient_retries,
                            "MojoSetup installer request failed; retrying: {}",
                            e.without_url()
                        ),
                        TransientRetryKind::HttpStatus(status) => warn!(
                            transient_retries = state.transient_retries,
                            status,
                            "MojoSetup installer download got a transient HTTP status; retrying"
                        ),
                        TransientRetryKind::StreamInterrupted(e) => warn!(
                            transient_retries = state.transient_retries,
                            "MojoSetup installer stream interrupted; resuming: {}",
                            e.without_url()
                        ),
                    }
                    installer_retry_backoff(state.transient_retries, cancel).await?;
                } else {
                    return Err(match kind {
                        TransientRetryKind::RequestFailed(e)
                        | TransientRetryKind::StreamInterrupted(e) => {
                            NebulaError::Http(e.without_url())
                        }
                        TransientRetryKind::HttpStatus(status) => NebulaError::Download(format!(
                            "MojoSetup installer download returned HTTP {status}"
                        )),
                    });
                }
            }
        }
    }

    Ok(FileDownload {
        bytes_downloaded: state.bytes_downloaded,
        bytes_reused: state.file_reused,
    })
}

/// Returns the retained on-disk size of a completed `.part` file for subsequent
/// multi-part / DLC extraction headroom checks. Uses `expected_size` when known;
/// otherwise reads the actual `.part` length on disk so clean restarts (`RestartClean`)
/// don't over-count cumulative downloaded bytes.
async fn retained_part_size_bytes(expected_size: u64, part_path: &Path, dl: &FileDownload) -> u64 {
    if expected_size > 0 {
        expected_size
    } else {
        fs::metadata(part_path)
            .await
            .map(|m| m.len())
            .unwrap_or_else(|_| dl.bytes_downloaded.saturating_add(dl.bytes_reused))
    }
}

/// Downloads and MD5-verifies all `.part` files for `installer` while honoring `cancel`.
/// Does not overwrite any game files in `install_dir`.
#[allow(clippy::too_many_arguments)]
pub(super) async fn download_mojosetup_parts<F: Future<Output = ()> + Unpin>(
    library_client: &LibraryClient,
    installer: &ProductInstaller,
    part_prefix: Option<&str>,
    install_dir: &Path,
    tokens: &mut AuthTokens,
    auth_refresher: Option<(&AuthClient, Option<&Path>)>,
    progress: &ProgressReporter,
    total_reused_before: u64,
    retained_extract_headroom: &mut u64,
    cancel: &mut F,
) -> Result<(u64, u64, Vec<PathBuf>), NebulaError> {
    let mut total_downloaded = 0u64;
    let mut total_reused = 0u64;
    let mut part_paths = Vec::with_capacity(installer.files.len());

    for file_item in &installer.files {
        let resolved = until_cancelled(
            cancel,
            resolve_installer_file(library_client, file_item, tokens, auth_refresher),
        )
        .await?;
        let part_id = match part_prefix {
            Some(prefix) => format!("{prefix}-{}", file_item.id),
            None => file_item.id.clone(),
        };
        let part_path = prepare_part_file(
            install_dir,
            installer,
            &part_id,
            resolved.expected_size,
            *retained_extract_headroom,
        )
        .await?;
        let target = DownloadTarget {
            part_path: &part_path,
            file: &resolved,
            total_reused_before: total_reused_before.saturating_add(total_reused),
            total_files: installer.files.len(),
        };
        let dl =
            download_with_resume(library_client.http_client(), &target, progress, cancel).await?;
        let retained_size = retained_part_size_bytes(resolved.expected_size, &part_path, &dl).await;
        *retained_extract_headroom = retained_extract_headroom.saturating_add(retained_size);
        total_downloaded = total_downloaded.saturating_add(dl.bytes_downloaded);
        total_reused = total_reused.saturating_add(dl.bytes_reused);
        part_paths.push(part_path);
    }

    Ok((total_downloaded, total_reused, part_paths))
}

/// Extracts all completely downloaded `.part` installer files and removes each once
/// it is extracted. This is a critical phase: it does not honor cancellation, so that
/// files are never left half-overwritten.
pub(super) async fn extract_mojosetup_parts(
    part_paths: &[PathBuf],
    change: &FileChange,
    progress: &ProgressReporter,
) -> Result<MojoSetupExtractResult, NebulaError> {
    progress.enter_critical_phase(DownloadPhase::ExtractingSmallFiles);
    let mut merged_files = Vec::new();
    let mut merged_md5s = BTreeMap::new();

    for part_path in part_paths {
        let extracted = extract_mojosetup_archive_async(part_path, change).await?;
        let _ = fs::remove_file(part_path).await;
        merged_files.extend(extracted.tracked_files);
        merged_md5s.extend(extracted.file_md5s);
    }

    let unique_files: Vec<String> = merged_files
        .into_iter()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();

    Ok(MojoSetupExtractResult {
        tracked_files: unique_files,
        file_md5s: merged_md5s,
    })
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(in crate::downloader) async fn download_and_extract_mojosetup_installer<
    F: Future<Output = ()> + Unpin,
>(
    library_client: &LibraryClient,
    installer: &ProductInstaller,
    install_dir: &Path,
    tokens: &mut AuthTokens,
    auth_refresher: Option<(&AuthClient, Option<&Path>)>,
    progress: &ProgressReporter,
    cancel: &mut F,
) -> Result<(u64, u64, MojoSetupExtractResult), NebulaError> {
    let mut retained_extract_headroom = 0u64;
    let (total_downloaded, total_reused, part_paths) = download_mojosetup_parts(
        library_client,
        installer,
        None,
        install_dir,
        tokens,
        auth_refresher,
        progress,
        0,
        &mut retained_extract_headroom,
        cancel,
    )
    .await?;
    let change = FileChange::of_test_dir(install_dir).await;
    let extracted = extract_mojosetup_parts(&part_paths, &change, progress).await?;
    Ok((total_downloaded, total_reused, extracted))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::downloader::test_support::{mock_tokens, unique_test_dir, write_http};
    use tokio::io::AsyncReadExt;
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn test_mojosetup_insufficient_space_does_not_create_empty_install_dir() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        let base_clone = base_url.clone();
        tokio::spawn(async move {
            if let Ok((mut stream, _)) = listener.accept().await {
                let mut buf = vec![0u8; 2048];
                let _ = stream.read(&mut buf).await;
                let body = format!(r#"{{"downlink":"{base_clone}/cdn/huge.sh"}}"#);
                write_http(&mut stream, "200 OK", body.as_bytes()).await;
            }
        });

        let root = unique_test_dir("mojo_nospace");
        let install_dir = root.join("never_created");
        let lib_client =
            LibraryClient::with_base_urls(base_url.clone(), base_url.clone(), base_url.clone())
                .unwrap()
                .with_api_base_url(base_url.clone());
        let installer = ProductInstaller {
            id: "inst_huge".into(),
            name: "Huge".into(),
            os: "linux".into(),
            language: "en".into(),
            version: Some("1.0.0".into()),
            total_size: u64::MAX / 2,
            files: vec![crate::library::ProductInstallerFile {
                id: "en3installer0".into(),
                size: u64::MAX / 2,
                downlink: format!("{base_url}/downlink/huge"),
            }],
        };

        let mut tokens = mock_tokens();
        let mut cancel = Box::pin(std::future::pending::<()>());
        let err = download_and_extract_mojosetup_installer(
            &lib_client,
            &installer,
            &install_dir,
            &mut tokens,
            None,
            &ProgressReporter::default(),
            &mut cancel,
        )
        .await
        .err()
        .expect("expected InsufficientSpace error");
        assert!(
            matches!(err, NebulaError::InsufficientSpace { .. }),
            "expected InsufficientSpace, got {err:?}"
        );
        assert!(
            !install_dir.exists(),
            "install_dir must not be created when preflight space check fails"
        );
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn test_mojosetup_cancel_mid_stream_flushes_buffered_bytes() {
        let first_chunk = vec![b'A'; 4096];
        let total_size = first_chunk.len() * 2;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        let base_clone = base_url.clone();
        let chunk_for_server = first_chunk.clone();
        let (hold_tx, hold_rx) = tokio::sync::oneshot::channel::<()>();
        tokio::spawn(async move {
            let mut hold_rx = Some(hold_rx);
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let mut buf = vec![0u8; 2048];
                let n = stream.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]);
                let line = req.lines().next().unwrap_or("");
                if line.contains("/downlink/stall") {
                    let body = format!(r#"{{"downlink":"{base_clone}/cdn/stall.sh"}}"#);
                    write_http(&mut stream, "200 OK", body.as_bytes()).await;
                } else if line.contains("/cdn/stall.sh") {
                    let hdr = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {total_size}\r\nConnection: close\r\n\r\n"
                    );
                    let _ = stream.write_all(hdr.as_bytes()).await;
                    let _ = stream.write_all(&chunk_for_server).await;
                    let _ = stream.flush().await;
                    // Stall the rest of the body until the test finishes
                    if let Some(rx) = hold_rx.take() {
                        let _ = rx.await;
                    }
                    break;
                }
            }
        });

        let root = unique_test_dir("mojo_cancel_flush");
        let install_dir = root.join("game");
        let lib_client =
            LibraryClient::with_base_urls(base_url.clone(), base_url.clone(), base_url.clone())
                .unwrap()
                .with_api_base_url(base_url.clone());
        let installer = ProductInstaller {
            id: "inst_stall".into(),
            name: "Stall".into(),
            os: "linux".into(),
            language: "en".into(),
            version: Some("1.0.0".into()),
            total_size: total_size as u64,
            files: vec![crate::library::ProductInstallerFile {
                id: "en3installer0".into(),
                size: total_size as u64,
                downlink: format!("{base_url}/downlink/stall"),
            }],
        };

        let (progress_tx, mut progress_rx) =
            tokio::sync::watch::channel(crate::downloader::DownloadProgress::default());
        let (cancel_tx, cancel_rx) = tokio::sync::oneshot::channel::<()>();
        tokio::spawn(async move {
            loop {
                if progress_rx.borrow().bytes_downloaded >= first_chunk.len() as u64 {
                    let _ = cancel_tx.send(());
                    break;
                }
                if progress_rx.changed().await.is_err() {
                    break;
                }
            }
        });

        let mut tokens = mock_tokens();
        let mut cancel = Box::pin(async move {
            let _ = cancel_rx.await;
        });
        let err = download_and_extract_mojosetup_installer(
            &lib_client,
            &installer,
            &install_dir,
            &mut tokens,
            None,
            &ProgressReporter::new(Some(progress_tx)),
            &mut cancel,
        )
        .await
        .err()
        .expect("expected Cancelled error");
        assert!(matches!(err, NebulaError::Cancelled), "got {err:?}");

        let part_path = install_dir.join(installer_part_name("en3installer0", "1.0.0"));
        let on_disk = std::fs::read(&part_path).unwrap();
        assert_eq!(
            on_disk.len(),
            total_size / 2,
            "buffered bytes must be flushed to .part before returning Cancelled"
        );

        let _ = hold_tx.send(());
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn test_mojosetup_ignores_cancel_after_part_download_completes() {
        use crate::downloader::test_support::build_fake_mojosetup_sh;

        // Build a valid MojoSetup archive with many entries so extraction spans
        // multiple iterations and would observe a cancel if extraction were cancellable.
        let payload = vec![b'X'; 1024 * 1024];
        let mut entries: Vec<(String, Vec<u8>, u32)> = (0..16)
            .map(|i| {
                (
                    format!("data/noarch/file_{i:02}.bin"),
                    payload.clone(),
                    0o644,
                )
            })
            .collect();
        entries.push((
            "data/noarch/start.sh".into(),
            b"#!/bin/sh\necho ok\n".to_vec(),
            0o755,
        ));
        let entry_refs: Vec<(&str, &[u8], u32)> = entries
            .iter()
            .map(|(k, v, m)| (k.as_str(), v.as_slice(), *m))
            .collect();
        let archive_bytes = build_fake_mojosetup_sh(&entry_refs);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        let base_clone = base_url.clone();
        tokio::spawn(async move {
            if let Ok((mut stream, _)) = listener.accept().await {
                let mut buf = vec![0u8; 2048];
                let _ = stream.read(&mut buf).await;
                let body = format!(r#"{{"downlink":"{base_clone}/cdn/game.sh"}}"#);
                write_http(&mut stream, "200 OK", body.as_bytes()).await;
            }
        });

        let root = unique_test_dir("mojo_cancel_after_part");
        let install_dir = root.join("game");
        std::fs::create_dir_all(&install_dir).unwrap();
        // Pre-populate the complete .part file so download_with_resume finishes immediately.
        let part_path = install_dir.join(installer_part_name("en3installer0", "1.0.0"));
        std::fs::write(&part_path, &archive_bytes).unwrap();

        let lib_client =
            LibraryClient::with_base_urls(base_url.clone(), base_url.clone(), base_url.clone())
                .unwrap()
                .with_api_base_url(base_url.clone());
        let installer = ProductInstaller {
            id: "inst_complete".into(),
            name: "Complete".into(),
            os: "linux".into(),
            language: "en".into(),
            version: Some("1.0.0".into()),
            total_size: archive_bytes.len() as u64,
            files: vec![crate::library::ProductInstallerFile {
                id: "en3installer0".into(),
                size: archive_bytes.len() as u64,
                downlink: format!("{base_url}/downlink/complete"),
            }],
        };

        let (progress_tx, mut progress_rx) =
            tokio::sync::watch::channel(crate::downloader::DownloadProgress::default());
        let (cancel_tx, cancel_rx) = tokio::sync::oneshot::channel::<()>();
        let saw_critical = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let saw_critical_clone = saw_critical.clone();
        tokio::spawn(async move {
            loop {
                let p = progress_rx.borrow().clone();
                if p.phase == DownloadPhase::ExtractingSmallFiles {
                    if p.in_critical_phase {
                        saw_critical_clone.store(true, std::sync::atomic::Ordering::Relaxed);
                    }
                    let _ = cancel_tx.send(());
                    break;
                }
                if progress_rx.changed().await.is_err() {
                    break;
                }
            }
        });

        let mut tokens = mock_tokens();
        let mut cancel = Box::pin(async move {
            let _ = cancel_rx.await;
        });
        let res = download_and_extract_mojosetup_installer(
            &lib_client,
            &installer,
            &install_dir,
            &mut tokens,
            None,
            &ProgressReporter::new(Some(progress_tx)),
            &mut cancel,
        )
        .await;
        assert!(
            res.is_ok(),
            "cancel after .part download completed must be ignored during extraction, got: {:?}",
            res.err()
        );
        assert!(
            saw_critical.load(std::sync::atomic::Ordering::Relaxed),
            "MojoSetup extraction must enter critical phase"
        );
        assert!(
            install_dir.join("start.sh").is_file(),
            "extraction must finish completely"
        );
        assert!(
            !part_path.exists(),
            ".part file must be removed once extraction completes"
        );

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn test_required_part_space_bytes_includes_prior_retained_parts() {
        // Single-part download from scratch: 2x expected_size.
        assert_eq!(required_part_space_bytes(1000, 0, 0), 2000);
        // Resuming a 400-byte partial file: 600 remaining + 1000 extract headroom.
        assert_eq!(required_part_space_bytes(1000, 400, 0), 1600);
        // Second part / DLC after a 10_000-byte base `.part` is already retained on disk:
        // must reserve remaining bytes + this part's extract headroom + base extract headroom.
        assert_eq!(required_part_space_bytes(2000, 0, 10_000), 14_000);
        assert_eq!(required_part_space_bytes(2000, 500, 10_000), 13_500);
    }

    #[tokio::test]
    async fn test_retained_part_size_bytes_uses_actual_file_len_when_expected_size_unknown() {
        let dir = crate::test_support::unique_test_dir("mojo_retained_size");
        let part_path = dir.join("installer.part");
        std::fs::write(&part_path, vec![0u8; 1234]).unwrap();

        // Simulate `RestartClean` where cumulative downloaded bytes exceeded the final file size.
        let dl = FileDownload {
            bytes_downloaded: 3000,
            bytes_reused: 500,
        };
        assert_eq!(
            retained_part_size_bytes(0, &part_path, &dl).await,
            1234,
            "unknown expected_size must use actual on-disk .part size rather than cumulative bytes"
        );
        // Known expected_size is returned directly without relying on cumulative counters.
        assert_eq!(retained_part_size_bytes(4096, &part_path, &dl).await, 4096);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
