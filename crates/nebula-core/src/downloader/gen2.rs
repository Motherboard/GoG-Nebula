use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::future::Future;
use std::path::{Path, PathBuf};

use tokio::fs;
use tracing::warn;

use futures_util::future::try_join_all;

use crate::auth::{AuthClient, AuthTokens};
use crate::config::GameOs;
use crate::error::NebulaError;
use crate::library::LibraryClient;
use crate::manifest::{
    detect_primary_executable_for_os, ensure_language_offered, full_language_code, kept_info_file,
    load_install_record, read_local_build_info, sanitize_depot_path, select_depots, BuildItem,
    BuildManifest, DepotManifestEnvelope, InstallRecord, InstallSource, LocalBuildInfo,
};

use super::delta::{
    execute_delta_plan_with_finishing, execute_staged_update, plan_delta_async,
    prepare_staged_update, DeltaPlan, Finishing,
};
use super::fs_safety::check_available_space;
use super::game_files::{record_of_product, FileChange, GameFiles};
use super::patch::{fetch_patches, Patches};
use super::secure_link::{make_secure_link_cache, SecureLinkCache};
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
    ensure_language_offered(build_manifest, language)?;
    let selected = select_depots(
        &build_manifest.depots,
        &build_manifest.base_product_id,
        owned_ids,
        language,
        include_dlcs,
    );
    let mut depots = Vec::with_capacity(selected.len());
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

/// Keep an existing customized `goggame-<id>.info`
/// (e.g., custom `playTasks` launching `bin/bg3_dx11.exe` directly) during update/verify,
/// while keeping it in `tracked_relative_paths` so obsolete-file cleanup never removes it.
fn preserve_existing_goggame_info(install_dir: &Path, gog_id: &str, plan: &mut DeltaPlan) {
    let Some(info_rel) = kept_info_file(install_dir, gog_id) else {
        return;
    };
    plan.chunks_to_download.retain(|c| c.rel_path != info_rel);
    for group in &mut plan.small_files {
        group.files.retain(|sf| sf.rel_path != info_rel);
    }
    plan.small_files.retain(|group| !group.files.is_empty());
    plan.patches.retain(|patch| patch.rel_path != info_rel);
    plan.files.retain(|f| f.rel_path != info_rel);
}

fn check_room_for(install_dir: &Path, plan: &DeltaPlan) -> Result<(), NebulaError> {
    let needed = plan.total_installed_bytes.saturating_sub(plan.bytes_reused);
    check_available_space(install_dir, needed)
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
    let lock = || GameFiles::lock(install_dir.clone(), title);
    let held = match install_dir.is_dir() {
        true => Some(lock().await?),
        false => None,
    };
    let plan = plan_delta_async(
        &install_dir,
        depots,
        options.os,
        Patches::default(),
        progress,
        cancel,
    )
    .await?;
    let secure_links = make_secure_link_cache(library_client, tokens, auth_refresher);
    let http = library_client.http_client();
    let before = load_install_record(&install_dir);
    // The same depots, so only missing and damaged files are written.
    let repairs_same_game = matches!(
        &before,
        Ok(Some(record)) if record.build_id == latest.build_id
            && full_language_code(&record.language) == full_language_code(&options.lang)
            && record.installed_dlcs == installed_dlcs
    );
    let over_game = held.as_ref().filter(|files| {
        let has_game = !matches!(read_local_build_info(&install_dir, product_id), Ok(None));
        // Without a record, the first installation was cut off. It just goes on.
        let was_never_complete = files.is_unfinished() && matches!(before, Ok(None));
        has_game && !was_never_complete && !repairs_same_game
    });
    let (plan, final_prog, change) = if let Some(files) = over_game {
        change_installed_game(
            files,
            plan,
            options.in_place,
            &secure_links,
            http,
            options.concurrency,
            progress,
            cancel,
        )
        .await?
    } else {
        // Before the folders, so that a refused installation leaves none behind.
        check_room_for(&install_dir, &plan)?;
        fs::create_dir_all(container).await?;
        fs::create_dir_all(&install_dir).await?;
        let files = match held {
            Some(files) => files,
            None => lock().await?,
        };
        let change = if repairs_same_game {
            files.begin_unmarked_change()
        } else {
            until_cancelled(cancel, fetch_links(&plan, &secure_links)).await?;
            files.begin_change_async().await?
        };
        let final_prog = execute_delta_plan_with_finishing(
            &change,
            &plan,
            &secure_links,
            http,
            options.concurrency,
            progress.sender(),
            Finishing::Uninterrupted,
            cancel,
        )
        .await?;
        (plan, final_prog, change)
    };

    progress.enter_critical_phase(DownloadPhase::Finalizing);
    let files_removed = change
        .remove_obsolete(
            record_of_product(before, product_id),
            &plan.tracked_relative_paths,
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
        change,
        record,
        exe,
        working_dir,
        bytes_downloaded: final_prog.bytes_downloaded,
        bytes_reused: final_prog.bytes_reused,
        files_removed,
    })
}

/// Whether a game can only be changed by writing its files directly. That is an error
/// unless the user agreed to it, and also if even that has no room.
fn must_change_in_place(room: Room, size: &UpdateSize, agreed: bool) -> Result<bool, NebulaError> {
    match room {
        Room::Enough => Ok(false),
        Room::OnlyInPlace { .. } if agreed => Ok(true),
        Room::OnlyInPlace { available } => Err(NebulaError::NoRoomToDownloadFirst {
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

/// Gets the links that the download needs, and keeps them in `links`, so that no
/// file of an installed game is changed if GOG cannot be reached.
async fn fetch_links(plan: &DeltaPlan, links: &SecureLinkCache) -> Result<(), NebulaError> {
    let chunks = plan.chunks_to_download.iter();
    let chunks = chunks.map(|planned| (&planned.product_id, &planned.chunk));
    let small_files = plan.small_files.iter();
    let containers = small_files.flat_map(|s| s.container.iter().map(|c| (&s.product_id, c)));
    let one_of_each_product: BTreeMap<_, _> = chunks.chain(containers).collect();
    for (product_id, chunk) in one_of_each_product {
        links.chunk_url(product_id, &chunk.compressed_md5).await?;
    }
    Ok(())
}

/// From here on the update cannot be cancelled, and the game cannot be played until
/// it is finished.
async fn begin_update_in_place(
    files: &GameFiles,
    progress: &ProgressReporter,
) -> Result<FileChange, NebulaError> {
    progress.enter_critical_phase(DownloadPhase::Downloading);
    let staging = Staging::new(files.dir());
    let cleared = tokio::task::spawn_blocking(move || staging.clear()).await;
    cleared.map_err(|e| NebulaError::Download(format!("update cleanup task failed: {e}")))??;
    files.begin_change_async().await
}

/// Downloads everything and only then changes the game, which stays as it was if the
/// download fails or is cancelled. Without room for that it is
/// changed in place, if that is allowed.
#[allow(clippy::too_many_arguments)]
async fn change_installed_game<F: Future<Output = ()> + Unpin>(
    files: &GameFiles,
    plan: DeltaPlan,
    may_change_in_place: bool,
    secure_links: &SecureLinkCache,
    http: &reqwest::Client,
    concurrency: ConcurrencyMode,
    progress: &ProgressReporter,
    cancel: &mut F,
) -> Result<(DeltaPlan, DownloadProgress, FileChange), NebulaError> {
    let install_dir = files.dir();
    let (mut plan, mut staged) = prepare_staged_update(install_dir, plan, cancel).await?;
    let mut in_place = must_change_in_place(staged.room, &staged.size, may_change_in_place)?;

    let sender = progress.sender();
    if !in_place && !plan.patches.is_empty() {
        let downloaded = staged
            .download_patches(
                &plan,
                secure_links,
                http,
                concurrency,
                sender.clone(),
                cancel,
            )
            .await;
        match downloaded {
            Ok(()) => {}
            // Without a connection or room on the disk the chunks can't be downloaded either.
            Err(error @ (NebulaError::Cancelled | NebulaError::Http(_) | NebulaError::Io(_))) => {
                return Err(error)
            }
            Err(error) => {
                warn!(%error, "no patches from GOG; updating without them");
                (plan, staged) =
                    prepare_staged_update(install_dir, plan.without_patches(), cancel).await?;
                in_place = must_change_in_place(staged.room, &staged.size, may_change_in_place)?;
            }
        }
    }
    if in_place {
        // There is no room to build files beside the old ones.
        plan = plan.without_patches();
        until_cancelled(cancel, fetch_links(&plan, secure_links)).await?;
        let change = begin_update_in_place(files, progress).await?;
        let final_prog = execute_delta_plan_with_finishing(
            &change,
            &plan,
            secure_links,
            http,
            concurrency,
            sender,
            Finishing::Uninterrupted,
            std::future::pending(),
        )
        .await?;
        Ok((plan, final_prog, change))
    } else {
        let (final_prog, change) = execute_staged_update(
            files,
            &plan,
            staged,
            secure_links,
            http,
            concurrency,
            sender,
            cancel,
        )
        .await?;
        Ok((plan, final_prog, change))
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn update<F: Future<Output = ()> + Unpin>(
    library_client: &LibraryClient,
    gog_id: &str,
    os: GameOs,
    files: &GameFiles,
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
    let install_dir = files.dir();
    // The files that an interrupted update did not reach can still be patched.
    let installed_build = local.map(|local| local.build_id.as_str());
    // After an interrupted update the files are not as the list of that build says.
    let local = local.filter(|_| !files.is_unfinished());
    let ((_, mut depots, installed_dlcs), installed, patches) = until_cancelled(cancel, async {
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
        let patches = async {
            let Some(from) = installed_build else {
                return Patches::default();
            };
            fetch_patches(
                library_client,
                gog_id,
                from,
                &latest.build_id,
                owned_ids,
                &effective_lang,
                effective_include_dlcs,
            )
            .await
        };
        let (new, installed, patches) = tokio::join!(new, installed, patches);
        Ok((new?, installed, patches))
    })
    .await?;

    // Ask now if possible, as reading the installed files can take minutes.
    let (dir, id) = (install_dir.to_path_buf(), gog_id.to_string());
    let (depots, patches, estimate) = tokio::task::spawn_blocking(move || {
        let size = installed
            .and_then(|mut old| update_size(&dir, &id, os, &mut old, &mut depots, &patches).ok());
        let estimate = size
            .map(|size| room_for_update(&dir, &size).map(|room| (size, room)))
            .transpose();
        (depots, patches, estimate)
    })
    .await
    .map_err(|e| NebulaError::Download(format!("update size task failed: {e}")))?;
    if let Some((size, room)) = estimate? {
        must_change_in_place(room, &size, may_update_in_place)?;
    }

    let mut plan = plan_delta_async(install_dir, depots, os, patches, progress, cancel).await?;
    preserve_existing_goggame_info(install_dir, gog_id, &mut plan);
    let (plan, final_prog, change) = change_installed_game(
        files,
        plan,
        may_update_in_place,
        &make_secure_link_cache(library_client, tokens, auth_refresher),
        library_client.http_client(),
        concurrency,
        progress,
        cancel,
    )
    .await?;

    progress.enter_critical_phase(DownloadPhase::Finalizing);
    let files_removed = change
        .remove_obsolete(prior_record, &plan.tracked_relative_paths)
        .await?;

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
        change,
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
    files: &GameFiles,
    local: LocalBuildInfo,
    owned_ids: &HashSet<u64>,
    tokens: &AuthTokens,
    auth_refresher: Option<(&AuthClient, Option<&Path>)>,
    concurrency: ConcurrencyMode,
    progress: &ProgressReporter,
    cancel: &mut F,
) -> Result<VerifyOutcome, NebulaError> {
    let install_dir = files.dir();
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

    let (_, depots, _) = until_cancelled(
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

    let mut plan = plan_delta_async(
        install_dir,
        depots,
        os,
        Patches::default(),
        progress,
        cancel,
    )
    .await?;
    preserve_existing_goggame_info(install_dir, gog_id, &mut plan);
    if !plan.chunks_to_download.is_empty() || !plan.small_files.is_empty() {
        ensure_product_owned(
            slug,
            gog_id,
            owned_ids,
            "local verification found missing/corrupt files that cannot be repaired without ownership",
        )?;
    }
    check_room_for(install_dir, &plan)?;
    let change = files.begin_unmarked_change();
    let final_prog = execute_delta_plan_with_finishing(
        &change,
        &plan,
        &make_secure_link_cache(library_client, tokens, auth_refresher),
        library_client.http_client(),
        concurrency,
        progress.sender(),
        Finishing::Cancellable,
        cancel,
    )
    .await?;

    Ok(VerifyOutcome {
        change,
        build_id: target_build.build_id.clone(),
        version_name: target_build.version_name.clone(),
        record: None,
        bytes_downloaded: final_prog.bytes_downloaded,
        bytes_reused: final_prog.bytes_reused,
    })
}
