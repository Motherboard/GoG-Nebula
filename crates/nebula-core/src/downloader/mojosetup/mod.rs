mod download;
mod extract;

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fs::{self, File};
use std::future::Future;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use md5::{Digest, Md5};
use tokio::sync::watch;

use crate::auth::{save_tokens_atomic, AuthClient, AuthTokens};
use crate::config::GameOs;
use crate::error::NebulaError;
use crate::library::{
    installer_matches_local, installer_version_key, select_linux_installer, LibraryClient,
    ProductInstaller,
};
use crate::manifest::{
    detect_primary_executable_for_os, hex_encode, sanitize_depot_path, InstallRecord,
    InstallSource, LocalBuildInfo,
};

use download::download_and_extract_mojosetup_installer;
#[cfg(test)]
pub(super) use download::installer_part_name;

use super::{
    emit_phase, ensure_product_owned, DownloadOptions, DownloadPhase, DownloadProgress,
    InstallOutcome, UpdateOutcome, VerifyOutcome,
};

pub(super) struct MojoSetupExtractResult {
    pub(super) tracked_files: Vec<String>,
    pub(super) file_md5s: BTreeMap<String, String>,
}

fn hash_file_md5_cancellable(path: &Path, cancel_flag: &AtomicBool) -> Result<String, NebulaError> {
    let mut f = File::open(path)?;
    let mut hasher = Md5::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        if cancel_flag.load(Ordering::Relaxed) {
            return Err(NebulaError::Cancelled);
        }
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hex_encode(&hasher.finalize()))
}

async fn verify_file_md5_async<F: Future<Output = ()> + Unpin>(
    path: &Path,
    cancel: &mut F,
) -> Result<String, NebulaError> {
    let cancel_flag = Arc::new(AtomicBool::new(false));
    let flag_clone = cancel_flag.clone();
    let path_owned = path.to_path_buf();
    let mut handle =
        tokio::task::spawn_blocking(move || hash_file_md5_cancellable(&path_owned, &flag_clone));
    tokio::select! {
        biased;
        _ = cancel => {
            cancel_flag.store(true, Ordering::Relaxed);
            let _ = handle.await;
            Err(NebulaError::Cancelled)
        }
        res = &mut handle => {
            res.map_err(|e| NebulaError::Download(format!("MD5 verification task failed: {e}")))?
        }
    }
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
            let refreshed = auth_client.refresh_galaxy_token(tokens).await?;
            if let Some(path) = auth_path {
                let _ = save_tokens_atomic(path, &refreshed);
            }
            *tokens = refreshed;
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
) -> Result<(ProductInstaller, Vec<ProductInstaller>, Vec<String>), NebulaError> {
    let base_dl =
        fetch_product_downloads_with_refresh(library_client, product_id, tokens, auth_refresher)
            .await?;
    let base_installer = select_linux_installer(&base_dl.installers, lang)
        .cloned()
        .ok_or_else(|| {
            NebulaError::BuildNotFound(format!("no Linux installer found for product {product_id}"))
        })?;

    let mut dlc_installers = Vec::new();
    let mut installed_dlcs = Vec::new();
    if include_dlcs {
        for dlc_id in &base_dl.dlc_ids {
            if !owned_ids.contains(dlc_id) {
                continue;
            }
            let dlc_str = dlc_id.to_string();
            if let Ok(dlc_dl) = fetch_product_downloads_with_refresh(
                library_client,
                &dlc_str,
                tokens,
                auth_refresher,
            )
            .await
            {
                if let Some(inst) = select_linux_installer(&dlc_dl.installers, lang) {
                    dlc_installers.push(inst.clone());
                    installed_dlcs.push(dlc_str);
                }
            }
        }
    }

    // Stable order regardless of how the API lists DLCs
    installed_dlcs.sort();
    Ok((base_installer, dlc_installers, installed_dlcs))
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
        let actual = hash_file_md5_cancellable(&abs, cancel_flag)?;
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
    let cancel_flag = Arc::new(AtomicBool::new(false));
    let flag_clone = cancel_flag.clone();
    let dir = install_dir.to_path_buf();
    let rec = record.clone();
    let mut handle = tokio::task::spawn_blocking(move || {
        verify_mojosetup_files_cancellable(&dir, &rec, &flag_clone)
    });
    tokio::select! {
        biased;
        _ = cancel => {
            cancel_flag.store(true, Ordering::Relaxed);
            let _ = handle.await;
            Err(NebulaError::Cancelled)
        }
        res = &mut handle => {
            res.map_err(|e| NebulaError::Download(format!("MojoSetup verify task failed: {e}")))?
        }
    }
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
    progress_tx: &Option<watch::Sender<DownloadProgress>>,
    cancel: &mut F,
) -> Result<InstallOutcome, NebulaError> {
    let mut live_tokens = tokens.clone();
    let (base_installer, dlc_installers, installed_dlcs) = collect_mojosetup_installers(
        library_client,
        product_id,
        owned_ids,
        &options.lang,
        options.include_dlcs,
        &mut live_tokens,
        auth_refresher,
    )
    .await?;

    let (mut bytes_downloaded, mut bytes_reused, mut extracted) =
        download_and_extract_mojosetup_installer(
            library_client,
            &base_installer,
            &install_dir,
            &mut live_tokens,
            auth_refresher,
            progress_tx,
            cancel,
        )
        .await?;

    for dlc in &dlc_installers {
        let (dl, reused, dlc_ext) = download_and_extract_mojosetup_installer(
            library_client,
            dlc,
            &install_dir,
            &mut live_tokens,
            auth_refresher,
            progress_tx,
            cancel,
        )
        .await?;
        bytes_downloaded = bytes_downloaded.saturating_add(dl);
        bytes_reused = bytes_reused.saturating_add(reused);
        extracted.tracked_files.extend(dlc_ext.tracked_files);
        extracted.file_md5s.extend(dlc_ext.file_md5s);
    }
    extracted.tracked_files = extracted
        .tracked_files
        .into_iter()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();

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
                    "MojoSetup installer for `{title}` contained no extractable files"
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
        record,
        install_dir,
        exe,
        working_dir,
        bytes_downloaded,
        bytes_reused,
    })
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn update<F: Future<Output = ()> + Unpin>(
    library_client: &LibraryClient,
    gog_id: &str,
    install_dir: &Path,
    prior_record: Option<InstallRecord>,
    local_info: Option<&LocalBuildInfo>,
    owned_ids: &HashSet<u64>,
    effective_lang: String,
    effective_include_dlcs: bool,
    tokens: &AuthTokens,
    auth_refresher: Option<(&AuthClient, Option<&Path>)>,
    progress_tx: &Option<watch::Sender<DownloadProgress>>,
    cancel: &mut F,
) -> Result<UpdateOutcome, NebulaError> {
    let mut live_tokens = tokens.clone();
    let (base_installer, dlc_installers, installed_dlcs) = collect_mojosetup_installers(
        library_client,
        gog_id,
        owned_ids,
        &effective_lang,
        effective_include_dlcs,
        &mut live_tokens,
        auth_refresher,
    )
    .await?;
    let (build_key, version_name) = installer_version_key(&base_installer);

    let same_version = local_info.is_some_and(|l| installer_matches_local(l, &build_key));
    let same_prefs = prior_record.as_ref().is_some_and(|p| {
        same_install_prefs(p, &effective_lang, effective_include_dlcs, &installed_dlcs)
    });
    if same_version && same_prefs {
        return Ok(UpdateOutcome::UpToDate {
            build_id: build_key,
            version_name,
        });
    }

    let (mut bytes_downloaded, mut bytes_reused, mut extracted) =
        download_and_extract_mojosetup_installer(
            library_client,
            &base_installer,
            install_dir,
            &mut live_tokens,
            auth_refresher,
            progress_tx,
            cancel,
        )
        .await?;

    for dlc in &dlc_installers {
        let (dl, reused, dlc_ext) = download_and_extract_mojosetup_installer(
            library_client,
            dlc,
            install_dir,
            &mut live_tokens,
            auth_refresher,
            progress_tx,
            cancel,
        )
        .await?;
        bytes_downloaded = bytes_downloaded.saturating_add(dl);
        bytes_reused = bytes_reused.saturating_add(reused);
        extracted.tracked_files.extend(dlc_ext.tracked_files);
        extracted.file_md5s.extend(dlc_ext.file_md5s);
    }
    extracted.tracked_files = extracted
        .tracked_files
        .into_iter()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();

    emit_phase(progress_tx, DownloadPhase::Finalizing);
    let mut files_removed = 0usize;
    if let Some(prev) = prior_record {
        let new_set: HashSet<&str> = extracted.tracked_files.iter().map(String::as_str).collect();
        for old_rel in prev.files {
            if !new_set.contains(old_rel.as_str()) {
                if let Ok(clean) = sanitize_depot_path(&old_rel) {
                    let abs = install_dir.join(clean);
                    if fs::symlink_metadata(&abs)
                        .map(|m| m.is_file() || m.file_type().is_symlink())
                        .unwrap_or(false)
                        && fs::remove_file(&abs).is_ok()
                    {
                        files_removed += 1;
                    }
                }
            }
        }
    }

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
    install_dir: &Path,
    prior_record: Option<&InstallRecord>,
    local: LocalBuildInfo,
    owned_ids: &HashSet<u64>,
    tokens: &AuthTokens,
    auth_refresher: Option<(&AuthClient, Option<&Path>)>,
    progress_tx: &Option<watch::Sender<DownloadProgress>>,
    cancel: &mut F,
) -> Result<VerifyOutcome, NebulaError> {
    emit_phase(progress_tx, DownloadPhase::PlanningDelta);
    let mut hashes_checked = false;
    if let Some(rec) = prior_record {
        hashes_checked = !rec.file_md5s.is_empty();
        let (intact, verified_bytes) =
            verify_mojosetup_files_async(install_dir, rec, cancel).await?;
        if intact {
            return Ok(VerifyOutcome {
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
    emit_phase(progress_tx, DownloadPhase::FetchingManifest);
    let mut live_tokens = tokens.clone();
    let lang = local
        .language
        .clone()
        .unwrap_or_else(|| "en-US".to_string());
    let include_dlcs = local.include_dlcs.unwrap_or(true);
    let verify_ids = match (include_dlcs, local.installed_dlcs.clone()) {
        (false, _) => {
            let mut set = HashSet::new();
            if let Ok(base_id) = gog_id.parse::<u64>() {
                set.insert(base_id);
            }
            set
        }
        (true, Some(dlcs)) => {
            let mut set = HashSet::new();
            if let Ok(base_id) = gog_id.parse::<u64>() {
                set.insert(base_id);
            }
            for dlc in &dlcs {
                if let Ok(id) = dlc.parse::<u64>() {
                    set.insert(id);
                }
            }
            set
        }
        (true, None) => owned_ids.clone(),
    };

    let (base_installer, dlc_installers, installed_dlcs) = collect_mojosetup_installers(
        library_client,
        gog_id,
        &verify_ids,
        &lang,
        include_dlcs,
        &mut live_tokens,
        auth_refresher,
    )
    .await?;

    // Repair only from the installer of the version that is actually installed: GOG serves
    // just the latest Gen 1 installer, and extracting it here would silently upgrade the
    // game without update's obsolete-file cleanup.
    let (build_key, version_name) = installer_version_key(&base_installer);
    if !installer_matches_local(&local, &build_key) {
        let installed = local.version_name.as_deref().unwrap_or(&local.build_id);
        return Err(NebulaError::BuildNotFound(format!(
            "installed version {installed} of `{slug}` is no longer offered by GOG (latest installer: {version_name}) — run `gog-nebula update {slug}` to upgrade and repair"
        )));
    }

    let (mut bytes_downloaded, mut bytes_reused, mut extracted) =
        download_and_extract_mojosetup_installer(
            library_client,
            &base_installer,
            install_dir,
            &mut live_tokens,
            auth_refresher,
            progress_tx,
            cancel,
        )
        .await?;

    for dlc in &dlc_installers {
        let (dl, reused, dlc_ext) = download_and_extract_mojosetup_installer(
            library_client,
            dlc,
            install_dir,
            &mut live_tokens,
            auth_refresher,
            progress_tx,
            cancel,
        )
        .await?;
        bytes_downloaded = bytes_downloaded.saturating_add(dl);
        bytes_reused = bytes_reused.saturating_add(reused);
        extracted.tracked_files.extend(dlc_ext.tracked_files);
        extracted.file_md5s.extend(dlc_ext.file_md5s);
    }
    extracted.tracked_files = extracted
        .tracked_files
        .into_iter()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();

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
