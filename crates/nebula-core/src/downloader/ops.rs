use std::collections::{BTreeMap, HashSet};
use std::future::Future;
use std::path::{Path, PathBuf};

use tokio::sync::watch;

use crate::auth::{AuthClient, AuthTokens};
use crate::config::{AppConfig, GameConfig, GameOs};
use crate::error::NebulaError;
use crate::library::{LibraryCache, LibraryClient};
use crate::manifest::{
    load_install_record, read_local_build_info, save_install_record_atomic,
    update_goggame_info_build_id, InstallSource,
};

use super::{
    ensure_product_owned, gen2, mojosetup, until_cancelled, ConcurrencyMode, DownloadOptions,
    DownloadPhase, DownloadProgress, InstallSummary, ProgressReporter, UpdateOptions,
    UpdateOutcome,
};

/// Launch customizations of an existing config entry to carry over on (re)install: `env` is
/// always kept, `args` only when the entry already belongs to the same GOG product.
fn existing_launch_overrides(
    config: &AppConfig,
    slug: &str,
    product_id: &str,
) -> (BTreeMap<String, String>, Vec<String>) {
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
            )
        }
        None => (BTreeMap::new(), Vec::new()),
    }
}

fn unresolved_install_dir_error(slug: &str, game: &GameConfig) -> NebulaError {
    NebulaError::Config(format!(
        "could not find the install directory for `{slug}`: no nebula-install.json, gameinfo or goggame-*.info within {} levels of {} — set `install_dir` in config.toml or re-run `gog-nebula add --slug {slug} --dir <game folder>`",
        crate::config::INSTALL_DIR_SEARCH_DEPTH,
        game.exe.display()
    ))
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
    // Validate existing config.toml up front so a syntax error fails in
    // milliseconds instead of after downloading gigabytes of game data.
    if tokio::fs::try_exists(config_path).await? {
        AppConfig::load_or_init(config_path).map_err(|e| {
            NebulaError::Config(format!(
                "cannot start install while {} is invalid: {e}",
                config_path.display()
            ))
        })?;
    }
    let owned = cache
        .resolve_game(id_or_slug)
        .ok_or_else(|| NebulaError::GameNotFound(id_or_slug.to_string()))?;
    let product_id = owned.id.to_string();
    let owned_ids = cache.owned_id_set();
    let container = config.resolve_install_container(&owned.slug, dir_override);
    let progress = ProgressReporter::new(progress_tx);

    progress.phase(DownloadPhase::FetchingManifest);
    let builds = match until_cancelled(
        &mut cancel,
        library_client.fetch_builds(&product_id, options.os),
    )
    .await
    {
        Ok(b) => b,
        // Checked before the Linux fallback, which would otherwise swallow it.
        Err(NebulaError::Cancelled) => return Err(NebulaError::Cancelled),
        Err(_) if options.os == GameOs::Linux => Vec::new(),
        Err(e) => return Err(e),
    };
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
                "no public Gen 2 {} build found for `{}` ({product_id})",
                options.os.as_gog_os(),
                owned.title
            ))
        })?;
        gen2::install(
            library_client,
            &product_id,
            &owned.slug,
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

    progress.phase(DownloadPhase::Finalizing);
    save_install_record_atomic(&outcome.install_dir, &outcome.record)?;
    if outcome.record.source == InstallSource::Gen2 {
        let _ = update_goggame_info_build_id(
            &outcome.install_dir,
            &product_id,
            &outcome.record.build_id,
        )?;
    }

    let prefix = if options.os == GameOs::Windows {
        container
    } else {
        PathBuf::new()
    };
    let cfg_path_owned = config_path.to_path_buf();
    let fallback_cfg = config.clone();
    let slug_owned = owned.slug.clone();
    let title_owned = owned.title.clone();
    let product_id_owned = product_id.clone();
    let install_dir_for_cfg = outcome.install_dir.clone();
    let exe_for_cfg = outcome.exe.clone();
    let working_dir_for_cfg = outcome.working_dir;
    let os_for_cfg = options.os;
    let (fresh_config, ()) = tokio::task::spawn_blocking(move || {
        AppConfig::update_locked_with_fallback(&cfg_path_owned, fallback_cfg, |fresh_config| {
            let (existing_env, existing_args) =
                existing_launch_overrides(fresh_config, &slug_owned, &product_id_owned);
            fresh_config.add_game(
                slug_owned,
                GameConfig {
                    name: title_owned,
                    gog_id: Some(product_id_owned),
                    os: os_for_cfg,
                    exe: exe_for_cfg,
                    prefix,
                    install_dir: Some(install_dir_for_cfg.clone()),
                    working_dir: working_dir_for_cfg,
                    args: existing_args,
                    env: existing_env,
                },
            );
            Ok(())
        })
        .map_err(|e| {
            NebulaError::Config(format!(
                "game files were installed to {}, but {} could not be updated to register the game ({e}); fix config.toml and add the folder without re-downloading",
                install_dir_for_cfg.display(),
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
        .ok_or_else(|| NebulaError::Config(format!("game `{slug}` has no `gog_id` configured")))?;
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
        match until_cancelled(&mut cancel, library_client.fetch_builds(gog_id, game.os)).await {
            Ok(b) => b,
            // Checked before the Linux fallback, which would otherwise swallow it.
            Err(NebulaError::Cancelled) => return Err(NebulaError::Cancelled),
            Err(_) if game.os == GameOs::Linux => Vec::new(),
            Err(e) => return Err(e),
        };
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
                "no public Gen 2 {} build found for `{slug}` ({gog_id})",
                game.os.as_gog_os()
            ))
        })?;
        gen2::update(
            library_client,
            gog_id,
            game.os,
            &install_dir,
            latest,
            prior_record,
            owned_ids,
            effective_lang,
            effective_include_dlcs,
            options.concurrency,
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
            save_install_record_atomic(&install_dir, &record)?;
            if record.source == InstallSource::Gen2 {
                let _ = update_goggame_info_build_id(&install_dir, gog_id, &record.build_id)?;
            }
            (
                record.build_id,
                record.version_name,
                bytes_downloaded,
                bytes_reused,
                files_removed,
            )
        }
    };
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
        .ok_or_else(|| NebulaError::Config(format!("game `{slug}` has no `gog_id` configured")))?;
    let install_dir = game
        .resolve_install_dir()
        .ok_or_else(|| unresolved_install_dir_error(slug, game))?;
    if !install_dir.is_dir() {
        return Err(NebulaError::InvalidPath {
            field: "install_dir",
            path: install_dir,
        });
    }

    let prior_record = load_install_record(&install_dir)?;
    let local = read_local_build_info(&install_dir, gog_id)?.ok_or_else(|| {
        NebulaError::BuildNotFound(format!(
            "cannot detect installed build_id for `{slug}` — run `gog-nebula update {slug}`"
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

    if let Some(ref record) = outcome.record {
        progress.phase(DownloadPhase::Finalizing);
        save_install_record_atomic(&install_dir, record)?;
    }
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
