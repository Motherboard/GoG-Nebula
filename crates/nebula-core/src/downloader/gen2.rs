use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::future::Future;
use std::path::{Path, PathBuf};

use tokio::fs;

use futures_util::future::try_join_all;

use crate::auth::{AuthClient, AuthTokens};
use crate::config::GameOs;
use crate::error::NebulaError;
use crate::game_lock::GameLock;
use crate::library::LibraryClient;
use crate::manifest::{
    detect_primary_executable_for_os, kept_info_file, read_local_build_info, sanitize_depot_path,
    select_depots, BuildItem, BuildManifest, DepotManifestEnvelope, InstallRecord, InstallSource,
    LocalBuildInfo, SmallFilesContainer,
};
use crate::update_marker::{mark_update_unfinished_async, update_is_unfinished};

use super::delta::{
    execute_delta_plan_with_mode, execute_staged_update, plan_delta_async, prepare_staged_update,
    DeltaExecutionMode, DeltaPlan,
};
use super::fs_safety::{check_available_space, remove_obsolete_files};
use super::secure_link::make_secure_link_cache;
use super::size::{room_for_update, update_size, Room, UpdateSize};
use super::staging::Staging;
use super::{
    ensure_product_owned, product_ids_for_local, until_cancelled, ConcurrencyMode, DownloadOptions,
    DownloadPhase, DownloadProgress, InstallOutcome, ProgressReporter, UpdateOutcome,
    VerifyOutcome,
};

const DEPOT_LISTS_AT_A_TIME: usize = 8;

pub(super) async fn fetch_build_and_depots(
    library_client: &LibraryClient,
    build_link: &str,
    owned_ids: &HashSet<u64>,
    language: &str,
    include_dlcs: bool,
) -> Result<
    (
        BuildManifest,
        Vec<(String, DepotManifestEnvelope)>,
        Vec<String>,
    ),
    NebulaError,
> {
    let build_manifest = library_client.fetch_build_manifest(build_link).await?;
    let (depots, installed_dlcs) = fetch_selected_depots(
        library_client,
        &build_manifest,
        owned_ids,
        language,
        include_dlcs,
    )
    .await?;
    Ok((build_manifest, depots, installed_dlcs))
}

async fn fetch_selected_depots(
    library_client: &LibraryClient,
    build_manifest: &BuildManifest,
    owned_ids: &HashSet<u64>,
    language: &str,
    include_dlcs: bool,
) -> Result<(Vec<(String, DepotManifestEnvelope)>, Vec<String>), NebulaError> {
    let selected = select_depots(build_manifest, owned_ids, language, include_dlcs);
    let mut depots = Vec::with_capacity(selected.len() + 1);
    let mut installed_dlcs = BTreeSet::new();

    for some in selected.chunks(DEPOT_LISTS_AT_A_TIME) {
        let lists = some
            .iter()
            .map(|dref| library_client.fetch_depot_manifest(&dref.manifest));
        for (dref, env) in some.iter().zip(try_join_all(lists).await?) {
            if dref.product_id != build_manifest.base_product_id {
                installed_dlcs.insert(dref.product_id.clone());
            }
            depots.push((dref.product_id.clone(), env));
        }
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

/// What the installed build consists of. `None` if GOG no longer lists it.
pub(super) async fn installed_depots(
    library_client: &LibraryClient,
    gog_id: &str,
    builds: &[BuildItem],
    local: &LocalBuildInfo,
    owned_ids: &HashSet<u64>,
) -> Result<Option<Vec<(String, DepotManifestEnvelope)>>, NebulaError> {
    let Some(build) = builds
        .iter()
        .find(|b| b.build_id == local.build_id && b.generation == 2)
    else {
        return Ok(None);
    };
    let (_, depots, _) = fetch_build_and_depots(
        library_client,
        &build.link,
        &product_ids_for_local(gog_id, local, owned_ids),
        local.language.as_deref().unwrap_or("en-US"),
        local.include_dlcs.unwrap_or(true),
    )
    .await?;
    Ok(Some(depots))
}

/// Prevent `offlineDepot` from overwriting an existing customized `goggame-<id>.info`
/// (e.g., custom `playTasks` launching `bin/bg3_dx11.exe` directly) during update/verify,
/// while keeping it in `tracked_relative_paths` so obsolete-file cleanup never removes it.
fn preserve_existing_goggame_info(install_dir: &Path, gog_id: &str, plan: &mut DeltaPlan) {
    let Some(info_rel) = kept_info_file(install_dir, gog_id) else {
        return;
    };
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

/// The build's small files, and the product they are downloaded from.
fn small_files(build: &BuildManifest) -> Option<(&str, &SmallFilesContainer)> {
    let container = build.small_files_container.as_ref()?;
    Some((build.base_product_id.as_str(), container))
}

fn check_room_for(install_dir: &Path, plan: &DeltaPlan) -> Result<(), NebulaError> {
    let needed = plan.total_installed_bytes.saturating_sub(plan.bytes_reused);
    check_available_space(install_dir, needed)
}

#[allow(clippy::too_many_arguments)]
async fn run_delta_plan<F: Future<Output = ()> + Unpin>(
    install_dir: &Path,
    plan: &DeltaPlan,
    build_manifest: &BuildManifest,
    library_client: &LibraryClient,
    tokens: &AuthTokens,
    auth_refresher: Option<(&AuthClient, Option<&Path>)>,
    concurrency: ConcurrencyMode,
    progress: &ProgressReporter,
    mode: DeltaExecutionMode,
    cancel: &mut F,
) -> Result<DownloadProgress, NebulaError> {
    let secure_links = make_secure_link_cache(library_client, tokens, auth_refresher);
    execute_delta_plan_with_mode(
        install_dir,
        plan,
        small_files(build_manifest),
        &secure_links,
        library_client.http_client(),
        concurrency,
        progress.sender(),
        mode,
        &mut *cancel,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn install<F: Future<Output = ()> + Unpin>(
    library_client: &LibraryClient,
    product_id: &str,
    slug: &str,
    title: &str,
    latest: &BuildItem,
    owned_ids: &HashSet<u64>,
    tokens: &AuthTokens,
    auth_refresher: Option<(&AuthClient, Option<&Path>)>,
    container: &Path,
    options: &DownloadOptions,
    progress: &ProgressReporter,
    cancel: &mut F,
) -> Result<InstallOutcome, NebulaError> {
    let (build_manifest, depots, installed_dlcs) = until_cancelled(
        cancel,
        fetch_build_and_depots(
            library_client,
            &latest.link,
            owned_ids,
            &options.lang,
            options.include_dlcs,
        ),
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

    // Before the installed files are read, as that can take minutes.
    let acquire = || GameLock::acquire_async(install_dir.clone(), title.to_string());
    let held = match install_dir.is_dir() {
        true => Some(acquire().await?),
        false => None,
    };
    let plan = plan_delta_async(&install_dir, depots, progress, cancel).await?;
    // Before the folders, so that a refused installation leaves none behind.
    check_room_for(&install_dir, &plan)?;
    fs::create_dir_all(container).await?;
    fs::create_dir_all(&install_dir).await?;
    let lock = match held {
        Some(lock) => lock,
        None => acquire().await?,
    };
    // From here on the folder can hold files of two versions.
    let installed = read_local_build_info(&install_dir, product_id);
    if matches!(installed, Ok(Some(local)) if local.build_id != latest.build_id) {
        mark_update_unfinished_async(&install_dir).await?;
    }
    let final_prog = run_delta_plan(
        &install_dir,
        &plan,
        &build_manifest,
        library_client,
        tokens,
        auth_refresher,
        options.concurrency,
        progress,
        DeltaExecutionMode::Install,
        cancel,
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
        _lock: lock,
    })
}

/// Whether an update can only be made by changing the game's files directly. That
/// is an error unless the user agreed to it, and also if even that has no room.
fn must_update_in_place(
    room: Room,
    size: &UpdateSize,
    slug: &str,
    agreed: bool,
) -> Result<bool, NebulaError> {
    match room {
        Room::Enough => Ok(false),
        Room::OnlyInPlace { .. } if agreed => Ok(true),
        Room::OnlyInPlace { available } => Err(NebulaError::NoRoomToDownloadFirst {
            slug: slug.to_string(),
            download: size.download,
            available,
        }),
        Room::TooLittle {
            required,
            available,
        } => Err(NebulaError::InsufficientSpace {
            required,
            available,
        }),
    }
}

/// From here on the update cannot be cancelled, and the game cannot be played until
/// it is finished.
async fn begin_update_in_place(
    install_dir: &Path,
    progress: &ProgressReporter,
) -> Result<(), NebulaError> {
    progress.enter_critical_phase(DownloadPhase::Downloading);
    let staging = Staging::new(install_dir);
    let cleared = tokio::task::spawn_blocking(move || staging.clear()).await;
    cleared.map_err(|e| NebulaError::Download(format!("update cleanup task failed: {e}")))??;
    mark_update_unfinished_async(install_dir).await
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn update<F: Future<Output = ()> + Unpin>(
    library_client: &LibraryClient,
    slug: &str,
    gog_id: &str,
    os: GameOs,
    install_dir: &Path,
    builds: &[BuildItem],
    latest: &BuildItem,
    local: Option<&LocalBuildInfo>,
    prior_record: Option<InstallRecord>,
    owned_ids: &HashSet<u64>,
    effective_lang: String,
    effective_include_dlcs: bool,
    concurrency: ConcurrencyMode,
    may_update_in_place: bool,
    tokens: &AuthTokens,
    auth_refresher: Option<(&AuthClient, Option<&Path>)>,
    progress: &ProgressReporter,
    cancel: &mut F,
) -> Result<UpdateOutcome, NebulaError> {
    // After an interrupted update the files are not as the list of that build says.
    let local = local.filter(|_| !update_is_unfinished(install_dir));
    let ((build_manifest, depots, installed_dlcs), installed) = until_cancelled(cancel, async {
        let new = fetch_build_and_depots(
            library_client,
            &latest.link,
            owned_ids,
            &effective_lang,
            effective_include_dlcs,
        );
        let installed = async {
            let depots = installed_depots(library_client, gog_id, builds, local?, owned_ids);
            depots.await.ok().flatten()
        };
        let (new, installed) = tokio::join!(new, installed);
        Ok((new?, installed))
    })
    .await?;

    // Ask now if possible, as reading the installed files can take minutes.
    let (dir, id) = (install_dir.to_path_buf(), gog_id.to_string());
    let container = build_manifest.small_files_container.clone();
    let (depots, estimate) = tokio::task::spawn_blocking(move || {
        let size = installed
            .and_then(|old| update_size(&dir, &id, &old, &depots, container.as_ref()).ok());
        let estimate = size
            .map(|size| room_for_update(&dir, &size, true).map(|room| (size, room)))
            .transpose();
        (depots, estimate)
    })
    .await
    .map_err(|e| NebulaError::Download(format!("update size task failed: {e}")))?;
    if let Some((size, room)) = estimate? {
        must_update_in_place(room, &size, slug, may_update_in_place)?;
    }

    let mut plan = plan_delta_async(install_dir, depots, progress, cancel).await?;
    preserve_existing_goggame_info(install_dir, gog_id, &mut plan);
    let small_files = small_files(&build_manifest);
    let staged = prepare_staged_update(install_dir, &plan, small_files, cancel).await?;
    let in_place = must_update_in_place(staged.room, &staged.size, slug, may_update_in_place)?;

    let secure_links = make_secure_link_cache(library_client, tokens, auth_refresher);
    let http = library_client.http_client();
    let sender = progress.sender();
    let final_prog = if in_place {
        until_cancelled(cancel, std::future::ready(Ok(()))).await?;
        begin_update_in_place(install_dir, progress).await?;
        execute_delta_plan_with_mode(
            install_dir,
            &plan,
            small_files,
            &secure_links,
            http,
            concurrency,
            sender,
            DeltaExecutionMode::Install,
            std::future::pending(),
        )
        .await?
    } else {
        execute_staged_update(
            install_dir,
            &plan,
            staged,
            &secure_links,
            http,
            concurrency,
            sender,
            cancel,
        )
        .await?
    };

    progress.enter_critical_phase(DownloadPhase::Finalizing);
    let files_removed = match prior_record {
        Some(prev) => {
            let dir_owned = install_dir.to_path_buf();
            let tracked = plan.tracked_relative_paths.clone();
            tokio::task::spawn_blocking(move || {
                remove_obsolete_files(&dir_owned, &prev.files, &tracked)
            })
            .await
            .map_err(|e| NebulaError::Download(format!("obsolete cleanup task failed: {e}")))?
        }
        None => 0,
    };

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
    progress: &ProgressReporter,
    cancel: &mut F,
) -> Result<VerifyOutcome, NebulaError> {
    progress.phase(DownloadPhase::FetchingManifest);
    let builds = until_cancelled(cancel, library_client.fetch_builds(gog_id, os)).await?;
    let target_build = builds
        .iter()
        .find(|b| b.build_id == local.build_id && b.generation == 2)
        .ok_or_else(|| {
            NebulaError::BuildNotFound(format!(
                "installed build {} for {slug} is no longer available on GOG — update the game to upgrade",
                local.build_id
            ))
        })?;

    let lang = local
        .language
        .clone()
        .unwrap_or_else(|| "en-US".to_string());
    let include_dlcs = local.include_dlcs.unwrap_or(true);
    let verify_ids = product_ids_for_local(gog_id, &local, owned_ids);

    let (build_manifest, depots, _) = until_cancelled(
        cancel,
        fetch_build_and_depots(
            library_client,
            &target_build.link,
            &verify_ids,
            &lang,
            include_dlcs,
        ),
    )
    .await?;

    let mut plan = plan_delta_async(install_dir, depots, progress, cancel).await?;
    preserve_existing_goggame_info(install_dir, gog_id, &mut plan);
    if !plan.chunks_to_download.is_empty() || !plan.sfc_files_needed.is_empty() {
        ensure_product_owned(
            slug,
            gog_id,
            owned_ids,
            "local verification found missing/corrupt files that cannot be repaired without ownership",
        )?;
    }
    check_room_for(install_dir, &plan)?;
    let final_prog = run_delta_plan(
        install_dir,
        &plan,
        &build_manifest,
        library_client,
        tokens,
        auth_refresher,
        concurrency,
        progress,
        DeltaExecutionMode::Verify,
        cancel,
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
