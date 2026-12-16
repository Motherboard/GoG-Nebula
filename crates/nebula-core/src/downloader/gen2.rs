use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fs;
use std::future::Future;
use std::path::{Path, PathBuf};

use tokio::sync::watch;

use crate::auth::{AuthClient, AuthTokens};
use crate::config::GameOs;
use crate::error::NebulaError;
use crate::library::LibraryClient;
use crate::manifest::{
    detect_primary_executable_for_os, sanitize_depot_path, select_depots, BuildItem,
    DepotManifestEnvelope, InstallRecord, InstallSource, LocalBuildInfo,
};

use super::delta::{execute_delta_plan, plan_delta_async, DeltaPlan};
use super::fs_safety::check_available_space;
use super::secure_link::make_secure_link_cache;
use super::{
    emit_phase, ensure_product_owned, ConcurrencyMode, DownloadOptions, DownloadPhase,
    DownloadProgress, InstallOutcome, UpdateOutcome, VerifyOutcome,
};

async fn fetch_selected_depots(
    library_client: &LibraryClient,
    build_manifest: &crate::manifest::BuildManifest,
    owned_ids: &HashSet<u64>,
    language: &str,
    include_dlcs: bool,
) -> Result<(Vec<(String, DepotManifestEnvelope)>, Vec<String>), NebulaError> {
    let selected = select_depots(build_manifest, owned_ids, language, include_dlcs);
    let mut depots = Vec::with_capacity(selected.len() + 1);
    let mut installed_dlcs = BTreeSet::new();

    for dref in selected {
        if dref.product_id != build_manifest.base_product_id {
            installed_dlcs.insert(dref.product_id.clone());
        }
        let env = library_client.fetch_depot_manifest(&dref.manifest).await?;
        depots.push((dref.product_id.clone(), env));
    }

    if let Some(ref offline) = build_manifest.offline_depot {
        let pid = offline
            .product_id
            .clone()
            .unwrap_or_else(|| build_manifest.base_product_id.clone());
        if let Ok(env) = library_client.fetch_depot_manifest(&offline.manifest).await {
            depots.push((pid, env));
        }
    }

    Ok((depots, installed_dlcs.into_iter().collect()))
}

/// Prevent `offlineDepot` from overwriting an existing customized `goggame-<id>.info`
/// (e.g., custom `playTasks` launching `bin/bg3_dx11.exe` directly) during update/verify,
/// while keeping it in `tracked_relative_paths` so obsolete-file cleanup never removes it.
fn preserve_existing_goggame_info(install_dir: &Path, gog_id: &str, plan: &mut DeltaPlan) {
    let info_rel = PathBuf::from(format!("goggame-{gog_id}.info"));
    if !install_dir.join(&info_rel).is_file() {
        return;
    }
    let mut skipped_comp_bytes = 0u64;
    plan.chunks_to_download.retain(|c| {
        if c.rel_path == info_rel {
            skipped_comp_bytes = skipped_comp_bytes.saturating_add(c.chunk.compressed_size);
            false
        } else {
            true
        }
    });
    plan.bytes_to_download = plan.bytes_to_download.saturating_sub(skipped_comp_bytes);
    plan.sfc_files_needed.retain(|sf| sf.rel_path != info_rel);
    plan.files.retain(|f| f.rel_path != info_rel);
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn install<F: Future<Output = ()> + Unpin>(
    library_client: &LibraryClient,
    product_id: &str,
    slug: &str,
    latest: &BuildItem,
    owned_ids: &HashSet<u64>,
    tokens: &AuthTokens,
    auth_refresher: Option<(&AuthClient, Option<&Path>)>,
    container: &Path,
    options: &DownloadOptions,
    progress_tx: &Option<watch::Sender<DownloadProgress>>,
    cancel: &mut F,
) -> Result<InstallOutcome, NebulaError> {
    let build_manifest = library_client.fetch_build_manifest(&latest.link).await?;
    let (depots, installed_dlcs) = fetch_selected_depots(
        library_client,
        &build_manifest,
        owned_ids,
        &options.lang,
        options.include_dlcs,
    )
    .await?;

    let install_dir = match options.os {
        GameOs::Windows => {
            let folder_name = sanitize_depot_path(&build_manifest.install_directory)
                .unwrap_or_else(|_| PathBuf::from(slug));
            container.join("drive_c").join("Games").join(folder_name)
        }
        GameOs::Linux => container.to_path_buf(),
    };

    emit_phase(progress_tx, DownloadPhase::PlanningDelta);
    let plan = plan_delta_async(&install_dir, depots, cancel).await?;
    let space_needed = plan.total_installed_bytes.saturating_sub(plan.bytes_reused);
    check_available_space(&install_dir, space_needed)?;

    if options.os == GameOs::Windows {
        fs::create_dir_all(container)?;
    }

    let secure_links = make_secure_link_cache(library_client, tokens, auth_refresher);
    let sfc_arg = build_manifest
        .small_files_container
        .as_ref()
        .map(|s| (build_manifest.base_product_id.as_str(), s));

    let final_prog = execute_delta_plan(
        &install_dir,
        &plan,
        sfc_arg,
        &secure_links,
        library_client.http_client(),
        options.concurrency,
        progress_tx.clone(),
        &mut *cancel,
    )
    .await?;

    let depot_file_refs: Vec<(&PathBuf, &[String])> = plan
        .files
        .iter()
        .map(|f| (&f.rel_path, f.flags.as_slice()))
        .collect();
    let (exe, working_dir) =
        detect_primary_executable_for_os(&install_dir, product_id, options.os, &depot_file_refs)
            .or_else(|| {
                plan.files
                    .first()
                    .map(|f| (install_dir.join(&f.rel_path), None))
            })
            .ok_or_else(|| {
                NebulaError::Download(format!(
                    "installed build {} contained no files",
                    latest.build_id
                ))
            })?;

    let record = InstallRecord {
        product_id: product_id.to_string(),
        build_id: latest.build_id.clone(),
        version_name: latest.version_name.clone(),
        os: options.os,
        language: options.lang.clone(),
        source: InstallSource::Gen2,
        installer_id: None,
        include_dlcs: options.include_dlcs,
        installed_dlcs,
        files: plan.tracked_relative_paths,
        file_md5s: BTreeMap::new(),
    };

    Ok(InstallOutcome {
        record,
        install_dir,
        exe,
        working_dir,
        bytes_downloaded: final_prog.bytes_downloaded,
        bytes_reused: final_prog.bytes_reused,
    })
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn update<F: Future<Output = ()> + Unpin>(
    library_client: &LibraryClient,
    gog_id: &str,
    os: GameOs,
    install_dir: &Path,
    latest: &BuildItem,
    prior_record: Option<InstallRecord>,
    owned_ids: &HashSet<u64>,
    effective_lang: String,
    effective_include_dlcs: bool,
    concurrency: ConcurrencyMode,
    tokens: &AuthTokens,
    auth_refresher: Option<(&AuthClient, Option<&Path>)>,
    progress_tx: &Option<watch::Sender<DownloadProgress>>,
    cancel: &mut F,
) -> Result<UpdateOutcome, NebulaError> {
    let build_manifest = library_client.fetch_build_manifest(&latest.link).await?;
    let (depots, installed_dlcs) = fetch_selected_depots(
        library_client,
        &build_manifest,
        owned_ids,
        &effective_lang,
        effective_include_dlcs,
    )
    .await?;

    emit_phase(progress_tx, DownloadPhase::PlanningDelta);
    let mut plan = plan_delta_async(install_dir, depots, cancel).await?;
    preserve_existing_goggame_info(install_dir, gog_id, &mut plan);
    let space_needed = plan.total_installed_bytes.saturating_sub(plan.bytes_reused);
    check_available_space(install_dir, space_needed)?;

    let secure_links = make_secure_link_cache(library_client, tokens, auth_refresher);
    let sfc_arg = build_manifest
        .small_files_container
        .as_ref()
        .map(|s| (build_manifest.base_product_id.as_str(), s));

    let final_prog = execute_delta_plan(
        install_dir,
        &plan,
        sfc_arg,
        &secure_links,
        library_client.http_client(),
        concurrency,
        progress_tx.clone(),
        &mut *cancel,
    )
    .await?;

    emit_phase(progress_tx, DownloadPhase::Finalizing);
    let mut files_removed = 0usize;
    if let Some(prev) = prior_record {
        let new_set: HashSet<&str> = plan
            .tracked_relative_paths
            .iter()
            .map(String::as_str)
            .collect();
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
        build_id: latest.build_id.clone(),
        version_name: latest.version_name.clone(),
        os,
        language: effective_lang,
        source: InstallSource::Gen2,
        installer_id: None,
        include_dlcs: effective_include_dlcs,
        installed_dlcs,
        files: plan.tracked_relative_paths,
        file_md5s: BTreeMap::new(),
    };

    Ok(UpdateOutcome::Updated {
        record,
        bytes_downloaded: final_prog.bytes_downloaded,
        bytes_reused: final_prog.bytes_reused,
        files_removed,
    })
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn verify<F: Future<Output = ()> + Unpin>(
    library_client: &LibraryClient,
    slug: &str,
    gog_id: &str,
    os: GameOs,
    install_dir: &Path,
    local: LocalBuildInfo,
    owned_ids: &HashSet<u64>,
    tokens: &AuthTokens,
    auth_refresher: Option<(&AuthClient, Option<&Path>)>,
    concurrency: ConcurrencyMode,
    progress_tx: &Option<watch::Sender<DownloadProgress>>,
    cancel: &mut F,
) -> Result<VerifyOutcome, NebulaError> {
    emit_phase(progress_tx, DownloadPhase::FetchingManifest);
    let builds = library_client.fetch_builds(gog_id, os).await?;
    let target_build = builds
        .iter()
        .find(|b| b.build_id == local.build_id && b.generation == 2)
        .ok_or_else(|| {
            NebulaError::BuildNotFound(format!(
                "installed build {} for `{slug}` is no longer available on GOG — run `gog-nebula update {slug}` to upgrade",
                local.build_id
            ))
        })?;

    let build_manifest = library_client
        .fetch_build_manifest(&target_build.link)
        .await?;
    let lang = local.language.unwrap_or_else(|| "en-US".to_string());
    let include_dlcs = local.include_dlcs.unwrap_or(true);
    let verify_ids = match (include_dlcs, local.installed_dlcs) {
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

    let (depots, _) = fetch_selected_depots(
        library_client,
        &build_manifest,
        &verify_ids,
        &lang,
        include_dlcs,
    )
    .await?;

    emit_phase(progress_tx, DownloadPhase::PlanningDelta);
    let mut plan = plan_delta_async(install_dir, depots, cancel).await?;
    preserve_existing_goggame_info(install_dir, gog_id, &mut plan);
    if !plan.chunks_to_download.is_empty() || !plan.sfc_files_needed.is_empty() {
        ensure_product_owned(
            slug,
            gog_id,
            owned_ids,
            "local verification found missing/corrupt files that cannot be repaired without ownership",
        )?;
    }
    let space_needed = plan.total_installed_bytes.saturating_sub(plan.bytes_reused);
    check_available_space(install_dir, space_needed)?;

    let secure_links = make_secure_link_cache(library_client, tokens, auth_refresher);
    let sfc_arg = build_manifest
        .small_files_container
        .as_ref()
        .map(|s| (build_manifest.base_product_id.as_str(), s));

    let final_prog = execute_delta_plan(
        install_dir,
        &plan,
        sfc_arg,
        &secure_links,
        library_client.http_client(),
        concurrency,
        progress_tx.clone(),
        &mut *cancel,
    )
    .await?;

    Ok(VerifyOutcome {
        build_id: target_build.build_id.clone(),
        version_name: target_build.version_name.clone(),
        record: None,
        bytes_downloaded: final_prog.bytes_downloaded,
        bytes_reused: final_prog.bytes_reused,
    })
}
