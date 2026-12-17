mod download;
mod extract;

use std::collections::{BTreeMap, HashSet};
use std::fs::{self, File};
use std::future::Future;
use std::io::Read;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use md5::{Digest, Md5};

use crate::auth::{save_tokens_atomic, AuthClient, AuthTokens};
use crate::error::NebulaError;
use crate::library::{select_linux_installer, LibraryClient, ProductInstaller};
use crate::manifest::{hex_encode, sanitize_depot_path, InstallRecord};

pub(super) use download::download_and_extract_mojosetup_installer;
#[cfg(test)]
pub(super) use download::installer_part_name;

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

pub(super) async fn collect_mojosetup_installers(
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

pub(super) async fn verify_mojosetup_files_async<F: Future<Output = ()> + Unpin>(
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
