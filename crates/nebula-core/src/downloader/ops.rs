use std::collections::{BTreeMap, HashSet};
use std::future::Future;
use std::path::{Path, PathBuf};

use tokio::sync::watch;
use tracing::warn;

use crate::auth::{AuthClient, AuthTokens};
use crate::config::{AppConfig, GameConfig, GameOs};
use crate::error::NebulaError;
use crate::fs_util::sync_disk_of;
use crate::game_lock::GameLock;
use crate::library::{LibraryCache, LibraryClient};
use crate::manifest::{
    load_install_record, read_local_build_info, save_install_record_atomic,
    update_goggame_info_build_id, BuildItem, InstallRecord, InstallSource,
};
use crate::update_marker::{clear_update_unfinished, update_is_unfinished};

use super::gen2::{fetch_build_and_depots, installed_depots};
use super::size::{update_size, UpdateSize};
use super::staging::Staging;
use super::{
    ensure_product_owned, gen2, mojosetup, until_cancelled, ConcurrencyMode, DownloadOptions,
    DownloadPhase, DownloadProgress, InstallSummary, ProgressReporter, UpdateOptions,
    UpdateOutcome,
};

/// Launch customizations of an existing config entry to carry over on (re)install: `env` and
/// `use_wayland` are always kept, `args` only when the entry already belongs to the same GOG
/// product.
fn existing_launch_overrides(
    config: &AppConfig,
    slug: &str,
    product_id: &str,
) -> (BTreeMap<String, String>, Vec<String>, Option<bool>) {
    match config.games.get(slug) {
        Some(g) => {
            let same_product = g.gog_id.as_deref() == Some(product_id);
            (
                g.env.clone(),
                if same_product {
                    g.args.clone()
                } else {
                    Vec::new()
                },
                g.use_wayland,
            )
        }
        None => (BTreeMap::new(), Vec::new(), None),
    }
}

/// Writes `nebula-install.json` (and updates `goggame-<id>.info` for Gen 2 installs)
/// on a blocking worker thread so double `fsync()` calls never stall async runtimes.
async fn persist_install_metadata_async(
    install_dir: PathBuf,
    record: InstallRecord,
    gen2_gog_id: Option<String>,
) -> Result<(), NebulaError> {
    tokio::task::spawn_blocking(move || {
        save_install_record_atomic(&install_dir, &record)?;
        if let Some(gog_id) = gen2_gog_id {
            // Nebula reads the record first, so the game is complete without this.
            if let Err(e) = update_goggame_info_build_id(&install_dir, &gog_id, &record.build_id) {
                warn!("could not update the build in goggame-{gog_id}.info: {e}");
            }
        }
        Ok(())
    })
    .await
    .map_err(|e| NebulaError::Download(format!("metadata persistence task failed: {e}")))?
}

/// Without builds, a Linux game is updated with its installer.
pub(super) async fn fetch_builds(
    library_client: &LibraryClient,
    gog_id: &str,
    os: GameOs,
) -> Result<Vec<BuildItem>, NebulaError> {
    match library_client.fetch_builds(gog_id, os).await {
        Err(_) if os == GameOs::Linux => Ok(Vec::new()),
        builds => builds,
    }
}

/// About how large an update is: files that were changed since the installation
/// add to it. `None` if GOG does not say.
pub async fn estimate_update_size(
    config: &AppConfig,
    slug: &str,
    library_client: &LibraryClient,
    owned_ids: &HashSet<u64>,
    tokens: Option<&AuthTokens>,
    auth_refresher: Option<(&AuthClient, Option<&Path>)>,
) -> Result<Option<UpdateSize>, NebulaError> {
    let game = config.get_game(slug)?;
    let (Some(gog_id), Some(install_dir)) = (game.gog_id.as_deref(), game.resolve_install_dir())
    else {
        return Ok(None);
    };
    let is_owned = gog_id.parse().is_ok_and(|id| owned_ids.contains(&id));
    let Some(local) = read_local_build_info(&install_dir, gog_id)?.filter(|_| is_owned) else {
        return Ok(None);
    };
    let lang = local.language.as_deref().unwrap_or("en-US");
    let include_dlcs = local.include_dlcs.unwrap_or(true);

    let builds = fetch_builds(library_client, gog_id, game.os).await?;
    let Some(latest) = LibraryClient::select_latest_public_build(&builds) else {
        let Some(tokens) = tokens.filter(|_| game.os == GameOs::Linux) else {
            return Ok(None);
        };
        let download = mojosetup::download_size(
            library_client,
            gog_id,
            owned_ids,
            lang,
            include_dlcs,
            tokens,
            auth_refresher,
        )
        .await?;
        return Ok(download.map(|download| UpdateSize {
            download,
            growth: download,
            can_update_in_place: false,
        }));
    };

    let (installed, (new_build, new, _)) = tokio::try_join!(
        installed_depots(library_client, gog_id, &builds, &local, owned_ids),
        fetch_build_and_depots(library_client, &latest.link, owned_ids, lang, include_dlcs),
    )?;
    let Some(installed) = installed else {
        return Ok(None);
    };
    let gog_id = gog_id.to_string();
    tokio::task::spawn_blocking(move || {
        let container = new_build.small_files_container.as_ref();
        update_size(&install_dir, &gog_id, &installed, &new, container).map(Some)
    })
    .await
    .map_err(|e| NebulaError::Download(format!("update size task failed: {e}")))?
}

/// Call this once the files and the install record belong to one version.
async fn finish_update(install_dir: &Path) -> Result<(), NebulaError> {
    let dir = install_dir.to_path_buf();
    tokio::task::spawn_blocking(move || {
        if update_is_unfinished(&dir) {
            // Else a power cut could leave old content in files without the mark.
            sync_disk_of(&dir)?;
            clear_update_unfinished(&dir)?;
        }
        if let Err(e) = Staging::new(&dir).clear() {
            warn!("could not delete the downloaded update: {e}");
        }
        Ok(())
    })
    .await
    .map_err(|e| NebulaError::Download(format!("update cleanup task failed: {e}")))?
}

fn unresolved_install_dir_error(slug: &str, game: &GameConfig) -> NebulaError {
    NebulaError::InstallDirNotFound {
        slug: slug.to_string(),
        depth: crate::config::INSTALL_DIR_SEARCH_DEPTH,
        exe: game.exe.clone(),
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn install_game<F: Future<Output = ()>>(
    config: &mut AppConfig,
    config_path: &Path,
    library_client: &LibraryClient,
    cache: &LibraryCache,
    tokens: &AuthTokens,
    auth_refresher: Option<(&AuthClient, Option<&Path>)>,
    id_or_slug: &str,
    dir_override: Option<&Path>,
    options: DownloadOptions,
    progress_tx: Option<watch::Sender<DownloadProgress>>,
    cancel: F,
) -> Result<InstallSummary, NebulaError> {
    tokio::pin!(cancel);
    // Validate existing config.toml up front without creating a default file so
    // a syntax error fails in milliseconds instead of after downloading gigabytes.
    match tokio::fs::read_to_string(config_path).await {
        Ok(raw) => {
            toml::from_str::<AppConfig>(&raw).map_err(|e| {
                NebulaError::Config(format!(
                    "cannot start install while {} is invalid: {e}",
                    config_path.display()
                ))
            })?;
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => {
            return Err(NebulaError::Config(format!(
                "cannot start install while {} is invalid: {e}",
                config_path.display()
            )));
        }
    }
    let owned = cache
        .resolve_game(id_or_slug)
        .ok_or_else(|| NebulaError::GameNotFound(id_or_slug.to_string()))?;
    let product_id = owned.id.to_string();
    let owned_ids = cache.owned_id_set();
    let container = config.resolve_install_container(&owned.slug, dir_override);
    let progress = ProgressReporter::new(progress_tx);

    progress.phase(DownloadPhase::FetchingManifest);
    let builds = until_cancelled(
        &mut cancel,
        fetch_builds(library_client, &product_id, options.os),
    )
    .await?;
    let latest_opt = LibraryClient::select_latest_public_build(&builds);

    let outcome = if latest_opt.is_none() && options.os == GameOs::Linux {
        mojosetup::install(
            library_client,
            &product_id,
            &owned.title,
            container.clone(),
            &owned_ids,
            tokens,
            auth_refresher,
            &options,
            &progress,
            &mut cancel,
        )
        .await?
    } else {
        let latest = latest_opt.ok_or_else(|| {
            NebulaError::BuildNotFound(format!(
                "no public Gen 2 {} build found for {}",
                options.os.as_gog_os(),
                owned.title
            ))
        })?;
        gen2::install(
            library_client,
            &product_id,
            &owned.slug,
            &owned.title,
            latest,
            &owned_ids,
            tokens,
            auth_refresher,
            &container,
            &options,
            &progress,
            &mut cancel,
        )
        .await?
    };

    progress.enter_critical_phase(DownloadPhase::Finalizing);
    let gen2_gog_id = (outcome.record.source == InstallSource::Gen2).then(|| product_id.clone());
    persist_install_metadata_async(
        outcome.install_dir.clone(),
        outcome.record.clone(),
        gen2_gog_id,
    )
    .await?;
    // The folder can hold an update that was interrupted.
    finish_update(&outcome.install_dir).await?;

    let prefix = if options.os == GameOs::Windows {
        container
    } else {
        PathBuf::new()
    };
    let mut new_game = GameConfig {
        name: owned.title.clone(),
        gog_id: Some(product_id),
        os: options.os,
        exe: outcome.exe.clone(),
        prefix,
        install_dir: Some(outcome.install_dir.clone()),
        working_dir: outcome.working_dir,
        use_wayland: None,
        args: Vec::new(),
        env: BTreeMap::new(),
    };
    let cfg_path_owned = config_path.to_path_buf();
    let fallback_cfg = config.clone();
    let slug_owned = owned.slug.clone();
    let install_dir_display = outcome.install_dir.display().to_string();
    let (fresh_config, ()) = tokio::task::spawn_blocking(move || {
        AppConfig::update_locked_with_fallback(&cfg_path_owned, fallback_cfg, |fresh_config| {
            let pid = new_game.gog_id.as_deref().unwrap_or_default();
            let (existing_env, existing_args, existing_use_wayland) =
                existing_launch_overrides(fresh_config, &slug_owned, pid);
            new_game.args = existing_args;
            new_game.env = existing_env;
            new_game.use_wayland = existing_use_wayland;
            fresh_config.add_game(slug_owned, new_game);
            Ok(())
        })
        .map_err(|e| {
            NebulaError::Config(format!(
                "game files were installed to {install_dir_display}, but {} could not be updated to register the game ({e}); fix config.toml and add the folder without re-downloading",
                cfg_path_owned.display()
            ))
        })
    })
    .await
    .map_err(|e| NebulaError::Config(format!("config update task failed: {e}")))??;
    *config = fresh_config;
    progress.phase(DownloadPhase::Completed);

    Ok(InstallSummary {
        slug: owned.slug.clone(),
        name: owned.title.clone(),
        build_id: outcome.record.build_id,
        version_name: outcome.record.version_name,
        install_dir: outcome.install_dir,
        exe: outcome.exe,
        bytes_downloaded: outcome.bytes_downloaded,
        bytes_reused: outcome.bytes_reused,
        files_removed: 0,
    })
}

#[allow(clippy::too_many_arguments)]
pub async fn update_game<F: Future<Output = ()>>(
    config: &AppConfig,
    slug: &str,
    library_client: &LibraryClient,
    owned_ids: &HashSet<u64>,
    tokens: &AuthTokens,
    auth_refresher: Option<(&AuthClient, Option<&Path>)>,
    options: UpdateOptions,
    progress_tx: Option<watch::Sender<DownloadProgress>>,
    cancel: F,
) -> Result<InstallSummary, NebulaError> {
    tokio::pin!(cancel);
    let game = config.get_game(slug)?;
    let gog_id = game
        .gog_id
        .as_deref()
        .ok_or_else(|| NebulaError::Config(format!("game {slug} has no gog_id configured")))?;
    let install_dir = game
        .resolve_install_dir()
        .ok_or_else(|| unresolved_install_dir_error(slug, game))?;
    if !install_dir.is_dir() {
        return Err(NebulaError::InvalidPath {
            field: "install_dir",
            path: install_dir,
        });
    }
    ensure_product_owned(slug, gog_id, owned_ids, "cannot update")?;
    let _lock = GameLock::acquire_async(install_dir.clone(), game.name.clone()).await?;

    let prior_record = load_install_record(&install_dir)?;
    let local_info = read_local_build_info(&install_dir, gog_id)?;
    let effective_lang = options
        .lang
        .or_else(|| local_info.as_ref().and_then(|l| l.language.clone()))
        .unwrap_or_else(|| "en-US".to_string());
    let effective_include_dlcs = options
        .include_dlcs
        .or_else(|| local_info.as_ref().and_then(|l| l.include_dlcs))
        .unwrap_or(true);

    let progress = ProgressReporter::new(progress_tx);
    progress.phase(DownloadPhase::FetchingManifest);
    let builds =
        until_cancelled(&mut cancel, fetch_builds(library_client, gog_id, game.os)).await?;
    let latest_opt = LibraryClient::select_latest_public_build(&builds);

    let outcome = if latest_opt.is_none() && game.os == GameOs::Linux {
        mojosetup::update(
            library_client,
            gog_id,
            &install_dir,
            prior_record,
            local_info.as_ref(),
            owned_ids,
            effective_lang,
            effective_include_dlcs,
            tokens,
            auth_refresher,
            &progress,
            &mut cancel,
        )
        .await?
    } else {
        let latest = latest_opt.ok_or_else(|| {
            NebulaError::BuildNotFound(format!(
                "no public Gen 2 {} build found for {slug}",
                game.os.as_gog_os()
            ))
        })?;
        gen2::update(
            library_client,
            slug,
            gog_id,
            game.os,
            &install_dir,
            &builds,
            latest,
            local_info.as_ref(),
            prior_record,
            owned_ids,
            effective_lang,
            effective_include_dlcs,
            options.concurrency,
            options.in_place,
            tokens,
            auth_refresher,
            &progress,
            &mut cancel,
        )
        .await?
    };

    let (build_id, version_name, bytes_downloaded, bytes_reused, files_removed) = match outcome {
        UpdateOutcome::UpToDate {
            build_id,
            version_name,
        } => (build_id, version_name, 0, 0, 0),
        UpdateOutcome::Updated {
            record,
            bytes_downloaded,
            bytes_reused,
            files_removed,
        } => {
            let gen2_gog_id = (record.source == InstallSource::Gen2).then(|| gog_id.to_string());
            persist_install_metadata_async(install_dir.clone(), record.clone(), gen2_gog_id)
                .await?;
            (
                record.build_id,
                record.version_name,
                bytes_downloaded,
                bytes_reused,
                files_removed,
            )
        }
    };
    finish_update(&install_dir).await?;
    progress.phase(DownloadPhase::Completed);

    Ok(InstallSummary {
        slug: slug.to_string(),
        name: game.name.clone(),
        build_id,
        version_name,
        install_dir,
        exe: game.exe.clone(),
        bytes_downloaded,
        bytes_reused,
        files_removed,
    })
}

#[allow(clippy::too_many_arguments)]
pub async fn verify_game<F: Future<Output = ()>>(
    config: &AppConfig,
    slug: &str,
    library_client: &LibraryClient,
    owned_ids: &HashSet<u64>,
    tokens: &AuthTokens,
    auth_refresher: Option<(&AuthClient, Option<&Path>)>,
    concurrency: ConcurrencyMode,
    progress_tx: Option<watch::Sender<DownloadProgress>>,
    cancel: F,
) -> Result<InstallSummary, NebulaError> {
    tokio::pin!(cancel);
    let game = config.get_game(slug)?;
    let gog_id = game
        .gog_id
        .as_deref()
        .ok_or_else(|| NebulaError::Config(format!("game {slug} has no gog_id configured")))?;
    let install_dir = game
        .resolve_install_dir()
        .ok_or_else(|| unresolved_install_dir_error(slug, game))?;
    if !install_dir.is_dir() {
        return Err(NebulaError::InvalidPath {
            field: "install_dir",
            path: install_dir,
        });
    }

    let _lock = GameLock::acquire_async(install_dir.clone(), game.name.clone()).await?;

    let prior_record = load_install_record(&install_dir)?;
    let local = read_local_build_info(&install_dir, gog_id)?.ok_or_else(|| {
        NebulaError::BuildNotFound(format!(
            "cannot detect installed build_id for {slug} — update the game first"
        ))
    })?;

    let progress = ProgressReporter::new(progress_tx);
    let outcome = if local.source == InstallSource::MojoSetup {
        mojosetup::verify(
            library_client,
            slug,
            gog_id,
            &install_dir,
            prior_record.as_ref(),
            local,
            owned_ids,
            tokens,
            auth_refresher,
            &progress,
            &mut cancel,
        )
        .await?
    } else {
        gen2::verify(
            library_client,
            slug,
            gog_id,
            game.os,
            &install_dir,
            local,
            owned_ids,
            tokens,
            auth_refresher,
            concurrency,
            &progress,
            &mut cancel,
        )
        .await?
    };

    if let Some(record) = outcome.record {
        progress.enter_critical_phase(DownloadPhase::Finalizing);
        persist_install_metadata_async(install_dir.clone(), record, None).await?;
    }
    finish_update(&install_dir).await?;
    progress.phase(DownloadPhase::Completed);

    Ok(InstallSummary {
        slug: slug.to_string(),
        name: game.name.clone(),
        build_id: outcome.build_id,
        version_name: outcome.version_name,
        install_dir,
        exe: game.exe.clone(),
        bytes_downloaded: outcome.bytes_downloaded,
        bytes_reused: outcome.bytes_reused,
        files_removed: 0,
    })
}
