mod download;
mod extract;

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fs;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};

use crate::auth::{refresh_and_persist, AuthClient, AuthTokens};
use crate::config::GameOs;
use crate::error::NebulaError;
use crate::library::{
    installer_matches_local, installer_version_key, select_linux_installer, LibraryClient,
    ProductInstaller,
};
use crate::manifest::{
    detect_primary_executable_for_os, load_install_record, sanitize_depot_path, InstallRecord,
    InstallSource, LocalBuildInfo,
};

pub(super) use download::downloaded_size;
use download::{download_mojosetup_parts, extract_mojosetup_parts};
#[cfg(test)]
pub(super) use download::{installer_part_name, MAX_INSTALLER_TRANSIENT_RETRIES};
use extract::check_mojosetup_parts_async;

use super::blocking::run_blocking_cancellable;
use super::fs_safety::hash_file_md5;
use super::game_files::{record_of_product, FileChange, GameFiles};
use super::{
    ensure_product_owned, product_ids_for_local, until_cancelled, DownloadOptions, DownloadPhase,
    InstallOutcome, ProgressReporter, UpdateOutcome, VerifyOutcome,
};

pub(super) struct MojoSetupExtractResult {
    pub(super) tracked_files: Vec<String>,
    pub(super) file_md5s: BTreeMap<String, String>,
}

async fn verify_file_md5_async<F: Future<Output = ()> + Unpin>(
    path: &Path,
    cancel: &mut F,
) -> Result<String, NebulaError> {
    let path_owned = path.to_path_buf();
    run_blocking_cancellable(cancel, "MD5 verification", move |flag| {
        hash_file_md5(&path_owned, Some(flag))
    })
    .await
}

async fn fetch_product_downloads_with_refresh(
    library_client: &LibraryClient,
    product_id: &str,
    tokens: &mut AuthTokens,
    auth_refresher: Option<(&AuthClient, Option<&Path>)>,
) -> Result<crate::library::ProductDownloads, NebulaError> {
    match library_client
        .fetch_product_downloads(product_id, &tokens.access_token)
        .await
    {
        Ok(dl) => Ok(dl),
        Err(NebulaError::AuthHttp { status: 401, .. }) => {
            let Some((auth_client, auth_path)) = auth_refresher else {
                return Err(NebulaError::AuthHttp {
                    status: 401,
                    message: "Unauthorized".into(),
                });
            };
            *tokens = refresh_and_persist(auth_client, tokens, auth_path).await?;
            library_client
                .fetch_product_downloads(product_id, &tokens.access_token)
                .await
        }
        Err(e) => Err(e),
    }
}

async fn collect_mojosetup_installers(
    library_client: &LibraryClient,
    product_id: &str,
    owned_ids: &HashSet<u64>,
    lang: &str,
    include_dlcs: bool,
    tokens: &mut AuthTokens,
    auth_refresher: Option<(&AuthClient, Option<&Path>)>,
) -> Result<
    (
        ProductInstaller,
        Vec<(String, ProductInstaller)>,
        Vec<String>,
    ),
    NebulaError,
> {
    let base_dl =
        fetch_product_downloads_with_refresh(library_client, product_id, tokens, auth_refresher)
            .await?;
    let base_installer = select_linux_installer(&base_dl.installers, lang)
        .cloned()
        .ok_or_else(|| NebulaError::BuildNotFound("no Linux installer found".into()))?;

    let mut dlc_installers = Vec::new();
    let mut installed_dlcs = Vec::new();
    if include_dlcs {
        for dlc_id in &base_dl.dlc_ids {
            if !owned_ids.contains(dlc_id) {
                continue;
            }
            let dlc_str = dlc_id.to_string();
            let dlc_dl = match fetch_product_downloads_with_refresh(
                library_client,
                &dlc_str,
                tokens,
                auth_refresher,
            )
            .await
            {
                Ok(dl) => dl,
                // GOG still lists some DLCs that it does not offer any more.
                Err(NebulaError::AuthHttp { status: 404, .. }) => continue,
                // Going on without the DLC would make an update remove its files.
                Err(e) => return Err(e),
            };
            if let Some(inst) = select_linux_installer(&dlc_dl.installers, lang) {
                dlc_installers.push((dlc_str.clone(), inst.clone()));
                installed_dlcs.push(dlc_str);
            }
        }
    }

    // Stable order regardless of how the API lists DLCs
    installed_dlcs.sort();
    Ok((base_installer, dlc_installers, installed_dlcs))
}

/// How much an update downloads: all installers, whole. `None` if GOG gives no size.
pub(super) async fn download_size(
    library_client: &LibraryClient,
    gog_id: &str,
    owned_ids: &HashSet<u64>,
    lang: &str,
    include_dlcs: bool,
    tokens: &AuthTokens,
    auth_refresher: Option<(&AuthClient, Option<&Path>)>,
) -> Result<Option<u64>, NebulaError> {
    let (game, dlcs, _) = collect_mojosetup_installers(
        library_client,
        gog_id,
        owned_ids,
        lang,
        include_dlcs,
        &mut tokens.clone(),
        auth_refresher,
    )
    .await?;
    let mut sizes = std::iter::once(&game)
        .chain(dlcs.iter().map(|(_, dlc)| dlc))
        .map(|installer| installer.total_size);
    Ok(sizes.try_fold(0u64, |sum, size| {
        (size > 0).then(|| sum.saturating_add(size))
    }))
}

fn verify_mojosetup_files_cancellable(
    install_dir: &Path,
    record: &InstallRecord,
    cancel_flag: &AtomicBool,
) -> Result<(bool, u64), NebulaError> {
    if record.file_md5s.is_empty() {
        return Ok((false, 0));
    }
    let mut verified_bytes = 0u64;
    for rel in &record.files {
        if cancel_flag.load(Ordering::Relaxed) {
            return Err(NebulaError::Cancelled);
        }
        let clean = sanitize_depot_path(rel)?;
        let abs = install_dir.join(clean);
        if fs::symlink_metadata(&abs).is_err() {
            return Ok((false, verified_bytes));
        }
    }
    for (rel, expected_md5) in &record.file_md5s {
        if cancel_flag.load(Ordering::Relaxed) {
            return Err(NebulaError::Cancelled);
        }
        let clean = sanitize_depot_path(rel)?;
        let abs = install_dir.join(clean);
        let Ok(meta) = fs::metadata(&abs) else {
            return Ok((false, verified_bytes));
        };
        if !meta.is_file() {
            return Ok((false, verified_bytes));
        }
        let actual = hash_file_md5(&abs, Some(cancel_flag))?;
        if !actual.eq_ignore_ascii_case(expected_md5) {
            return Ok((false, verified_bytes));
        }
        verified_bytes = verified_bytes.saturating_add(meta.len());
    }
    Ok((true, verified_bytes))
}

async fn verify_mojosetup_files_async<F: Future<Output = ()> + Unpin>(
    install_dir: &Path,
    record: &InstallRecord,
    cancel: &mut F,
) -> Result<(bool, u64), NebulaError> {
    let dir = install_dir.to_path_buf();
    let rec = record.clone();
    run_blocking_cancellable(cancel, "MojoSetup verify", move |flag| {
        verify_mojosetup_files_cancellable(&dir, &rec, flag)
    })
    .await
}

/// Whether a prior install record already matches the requested language/DLC selection.
fn same_install_prefs(
    prior: &InstallRecord,
    lang: &str,
    include_dlcs: bool,
    installed_dlcs: &[String],
) -> bool {
    prior.language.eq_ignore_ascii_case(lang)
        && prior.include_dlcs == include_dlcs
        && prior.installed_dlcs.iter().collect::<BTreeSet<_>>()
            == installed_dlcs.iter().collect::<BTreeSet<_>>()
}

/// Downloads and checks all installer parts. The game itself stays as it is, so
/// this can be cancelled.
#[allow(clippy::too_many_arguments)]
async fn download_mojosetup_set<F: Future<Output = ()> + Unpin>(
    library_client: &LibraryClient,
    base_installer: &ProductInstaller,
    dlc_installers: &[(String, ProductInstaller)],
    install_dir: &Path,
    tokens: &mut AuthTokens,
    auth_refresher: Option<(&AuthClient, Option<&Path>)>,
    progress: &ProgressReporter,
    cancel: &mut F,
) -> Result<(u64, u64, Vec<PathBuf>), NebulaError> {
    let mut retained_extract_headroom = 0u64;
    let (mut bytes_downloaded, mut bytes_reused, mut part_paths) = download_mojosetup_parts(
        library_client,
        base_installer,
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

    for (dlc_id, dlc) in dlc_installers {
        let (dl, reused, dlc_parts) = download_mojosetup_parts(
            library_client,
            dlc,
            Some(dlc_id.as_str()),
            install_dir,
            tokens,
            auth_refresher,
            progress,
            bytes_reused,
            &mut retained_extract_headroom,
            cancel,
        )
        .await?;
        bytes_downloaded = bytes_downloaded.saturating_add(dl);
        bytes_reused = bytes_reused.saturating_add(reused);
        part_paths.extend(dlc_parts);
    }

    Ok((bytes_downloaded, bytes_reused, part_paths))
}

/// Unpacking rewrites every file, also the intact ones. So the game counts as
/// unfinished until the caller has recorded the version.
async fn unpack_installers<F: Future<Output = ()> + Unpin>(
    part_paths: &[PathBuf],
    files: &GameFiles,
    progress: &ProgressReporter,
    cancel: &mut F,
) -> Result<(MojoSetupExtractResult, FileChange), NebulaError> {
    check_mojosetup_parts_async(part_paths, files.dir(), cancel).await?;
    let change = files.begin_change_async().await?;
    let extracted = extract_mojosetup_parts(part_paths, &change, progress).await?;
    Ok((extracted, change))
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn install<F: Future<Output = ()> + Unpin>(
    library_client: &LibraryClient,
    product_id: &str,
    title: &str,
    install_dir: PathBuf,
    owned_ids: &HashSet<u64>,
    tokens: &AuthTokens,
    auth_refresher: Option<(&AuthClient, Option<&Path>)>,
    options: &DownloadOptions,
    progress: &ProgressReporter,
    cancel: &mut F,
) -> Result<InstallOutcome, NebulaError> {
    let mut live_tokens = tokens.clone();
    let (base_installer, dlc_installers, installed_dlcs) = until_cancelled(
        cancel,
        collect_mojosetup_installers(
            library_client,
            product_id,
            owned_ids,
            &options.lang,
            options.include_dlcs,
            &mut live_tokens,
            auth_refresher,
        ),
    )
    .await?;

    tokio::fs::create_dir_all(&install_dir).await?;
    let files = GameFiles::lock(install_dir.clone(), title).await?;
    let (bytes_downloaded, bytes_reused, part_paths) = download_mojosetup_set(
        library_client,
        &base_installer,
        &dlc_installers,
        &install_dir,
        &mut live_tokens,
        auth_refresher,
        progress,
        cancel,
    )
    .await?;

    let before = record_of_product(load_install_record(&install_dir), product_id);
    let (extracted, change) = unpack_installers(&part_paths, &files, progress, cancel).await?;
    progress.enter_critical_phase(DownloadPhase::Finalizing);
    let files_removed = change
        .remove_obsolete(before, &extracted.tracked_files)
        .await?;

    let rel_paths: Vec<PathBuf> = extracted.tracked_files.iter().map(PathBuf::from).collect();
    let empty_flags: Vec<String> = Vec::new();
    let file_refs: Vec<(&PathBuf, &[String])> = rel_paths
        .iter()
        .map(|p| (p, empty_flags.as_slice()))
        .collect();
    let (exe, working_dir) =
        detect_primary_executable_for_os(&install_dir, product_id, GameOs::Linux, &file_refs)
            .or_else(|| {
                rel_paths
                    .first()
                    .map(|p| (install_dir.join(p), Some(install_dir.clone())))
            })
            .ok_or_else(|| {
                NebulaError::Download(format!(
                    "MojoSetup installer for {title} contained no extractable files"
                ))
            })?;

    let (build_key, version_name) = installer_version_key(&base_installer);
    let record = InstallRecord {
        product_id: product_id.to_string(),
        build_id: build_key,
        version_name,
        os: GameOs::Linux,
        language: options.lang.clone(),
        source: InstallSource::MojoSetup,
        installer_id: Some(base_installer.id),
        include_dlcs: options.include_dlcs,
        installed_dlcs,
        files: extracted.tracked_files,
        file_md5s: extracted.file_md5s,
    };

    Ok(InstallOutcome {
        change,
        record,
        exe,
        working_dir,
        bytes_downloaded,
        bytes_reused,
        files_removed,
    })
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn update<F: Future<Output = ()> + Unpin>(
    library_client: &LibraryClient,
    gog_id: &str,
    files: &GameFiles,
    prior_record: Option<InstallRecord>,
    local_info: Option<&LocalBuildInfo>,
    owned_ids: &HashSet<u64>,
    effective_lang: String,
    effective_include_dlcs: bool,
    tokens: &AuthTokens,
    auth_refresher: Option<(&AuthClient, Option<&Path>)>,
    progress: &ProgressReporter,
    cancel: &mut F,
) -> Result<UpdateOutcome, NebulaError> {
    let install_dir = files.dir();
    let mut live_tokens = tokens.clone();
    let (base_installer, dlc_installers, installed_dlcs) = until_cancelled(
        cancel,
        collect_mojosetup_installers(
            library_client,
            gog_id,
            owned_ids,
            &effective_lang,
            effective_include_dlcs,
            &mut live_tokens,
            auth_refresher,
        ),
    )
    .await?;
    let (build_key, version_name) = installer_version_key(&base_installer);

    let same_version = local_info.is_some_and(|l| installer_matches_local(l, &build_key));
    let same_prefs = prior_record.as_ref().is_some_and(|p| {
        same_install_prefs(p, &effective_lang, effective_include_dlcs, &installed_dlcs)
    });
    if same_version && same_prefs && !files.is_unfinished() {
        return Ok(UpdateOutcome::UpToDate {
            change: files.begin_unmarked_change(),
            build_id: build_key,
            version_name,
        });
    }

    let (bytes_downloaded, bytes_reused, part_paths) = download_mojosetup_set(
        library_client,
        &base_installer,
        &dlc_installers,
        install_dir,
        &mut live_tokens,
        auth_refresher,
        progress,
        cancel,
    )
    .await?;

    let (extracted, change) = unpack_installers(&part_paths, files, progress, cancel).await?;

    progress.enter_critical_phase(DownloadPhase::Finalizing);
    let files_removed = change
        .remove_obsolete(prior_record, &extracted.tracked_files)
        .await?;

    let record = InstallRecord {
        product_id: gog_id.to_string(),
        build_id: build_key,
        version_name,
        os: GameOs::Linux,
        language: effective_lang,
        source: InstallSource::MojoSetup,
        installer_id: Some(base_installer.id),
        include_dlcs: effective_include_dlcs,
        installed_dlcs,
        files: extracted.tracked_files,
        file_md5s: extracted.file_md5s,
    };

    Ok(UpdateOutcome::Updated {
        change,
        record,
        bytes_downloaded,
        bytes_reused,
        files_removed,
    })
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn verify<F: Future<Output = ()> + Unpin>(
    library_client: &LibraryClient,
    slug: &str,
    gog_id: &str,
    files: &GameFiles,
    prior_record: Option<&InstallRecord>,
    local: LocalBuildInfo,
    owned_ids: &HashSet<u64>,
    tokens: &AuthTokens,
    auth_refresher: Option<(&AuthClient, Option<&Path>)>,
    progress: &ProgressReporter,
    cancel: &mut F,
) -> Result<VerifyOutcome, NebulaError> {
    let install_dir = files.dir();
    progress.phase(DownloadPhase::PlanningDelta);
    let mut hashes_checked = false;
    if let Some(rec) = prior_record {
        hashes_checked = !rec.file_md5s.is_empty();
        let (intact, verified_bytes) =
            verify_mojosetup_files_async(install_dir, rec, cancel).await?;
        if intact {
            return Ok(VerifyOutcome {
                change: files.begin_unmarked_change(),
                build_id: rec.build_id.clone(),
                version_name: rec.version_name.clone(),
                record: None,
                bytes_downloaded: 0,
                bytes_reused: verified_bytes,
            });
        }
    }

    // Corruption/missing file detected (or no stored file_md5s): re-download & re-extract installer to repair
    let context = if hashes_checked {
        "local verification found missing/corrupt files that cannot be repaired without ownership"
    } else {
        "no Nebula install record with file hashes exists, so verifying requires re-downloading the installer"
    };
    ensure_product_owned(slug, gog_id, owned_ids, context)?;
    progress.phase(DownloadPhase::FetchingManifest);
    let mut live_tokens = tokens.clone();
    let lang = local
        .language
        .clone()
        .unwrap_or_else(|| "en-US".to_string());
    let include_dlcs = local.include_dlcs.unwrap_or(true);
    let verify_ids = product_ids_for_local(gog_id, &local, owned_ids);

    let (base_installer, dlc_installers, installed_dlcs) = until_cancelled(
        cancel,
        collect_mojosetup_installers(
            library_client,
            gog_id,
            &verify_ids,
            &lang,
            include_dlcs,
            &mut live_tokens,
            auth_refresher,
        ),
    )
    .await?;

    // Repair only from the installer of the version that is actually installed: GOG serves
    // just the latest Gen 1 installer, and extracting it here would silently upgrade the
    // game without update's obsolete-file cleanup.
    let (build_key, version_name) = installer_version_key(&base_installer);
    if !installer_matches_local(&local, &build_key) {
        let installed = local.version_name.as_deref().unwrap_or(&local.build_id);
        return Err(NebulaError::BuildNotFound(format!(
            "installed version {installed} of {slug} is no longer offered by GOG (latest installer: {version_name}) — update the game to upgrade and repair"
        )));
    }

    let (bytes_downloaded, bytes_reused, part_paths) = download_mojosetup_set(
        library_client,
        &base_installer,
        &dlc_installers,
        install_dir,
        &mut live_tokens,
        auth_refresher,
        progress,
        cancel,
    )
    .await?;
    let (extracted, change) = unpack_installers(&part_paths, files, progress, cancel).await?;

    let record = InstallRecord {
        product_id: gog_id.to_string(),
        build_id: build_key.clone(),
        version_name: version_name.clone(),
        os: GameOs::Linux,
        language: lang,
        source: InstallSource::MojoSetup,
        installer_id: Some(base_installer.id),
        include_dlcs,
        installed_dlcs,
        files: extracted.tracked_files,
        file_md5s: extracted.file_md5s,
    };

    Ok(VerifyOutcome {
        change,
        build_id: build_key,
        version_name,
        record: Some(record),
        bytes_downloaded,
        bytes_reused,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_same_install_prefs_ignores_dlc_order() {
        let prior = InstallRecord {
            product_id: "1".into(),
            build_id: "1.0".into(),
            version_name: "1.0".into(),
            os: GameOs::Linux,
            language: "en-US".into(),
            source: InstallSource::MojoSetup,
            installer_id: None,
            include_dlcs: true,
            installed_dlcs: vec!["20".into(), "10".into()],
            files: vec![],
            file_md5s: BTreeMap::new(),
        };
        assert!(same_install_prefs(
            &prior,
            "en-US",
            true,
            &["10".into(), "20".into()]
        ));
        assert!(!same_install_prefs(&prior, "en-US", true, &["10".into()]));
        assert!(!same_install_prefs(
            &prior,
            "fr-FR",
            true,
            &["10".into(), "20".into()]
        ));
    }
}
