use std::collections::BTreeMap;
use std::path::PathBuf;

use nebula_core::auth::{
    authorization_url, current_unix_secs, extract_auth_code, load_tokens, save_tokens_atomic,
    AuthTokens,
};
use nebula_core::config::{AppConfig, GameConfig};
use nebula_core::downloader::{install_game, ConcurrencyMode, DownloadOptions, DownloadProgress};
use nebula_core::error::NebulaError;
use nebula_core::launcher::{
    launch_game_with_progress, LaunchOptions, LaunchPhase, LaunchProgress,
};
use nebula_core::library::load_library_cache;
use nebula_core::manifest::{require_addable_gog_game, slugify_game_name};
use tokio::sync::{mpsc, oneshot, watch};
use tracing::info;

use crate::state::{
    add_refusal_text, default_tab, detect_add_existing, format_args_lines, format_env_lines,
    parse_args_lines, parse_env_lines, parse_parallel_update_checks, DetectSource, GameKey,
    JobKind, JobView, LaunchOptionsDraft, RunnerSettingsDraft, TabKind,
};

use super::events::InternalEvent;
use super::jobs::{spawn_progress_forwarder, ActiveJobHandle};
use super::updates::{ManualUpdateBatch, UpdatePriority};
use super::{ModalKind, PickContext, PickerTarget, RunningGameHandle, UiCommand, WorkerState};

/// Runs Add Existing detection off the worker loop and sends `AutoDetectReady`.
fn spawn_add_detect(
    ev_tx: mpsc::UnboundedSender<InternalEvent>,
    config_dir: PathBuf,
    source: DetectSource,
    path: PathBuf,
    generation: u64,
) {
    tokio::spawn(async move {
        let result =
            tokio::task::spawn_blocking(move || detect_add_existing(&config_dir, source, &path))
                .await
                .map_err(|e| format!("auto-detect task failed: {e}"));
        let _ = ev_tx.send(InternalEvent::AutoDetectReady { generation, result });
    });
}

impl WorkerState {
    fn load_fresh_config_for_open(&self) -> Result<AppConfig, String> {
        AppConfig::load_or_init(&self.cfg_path())
            .map_err(|e| format!("Cannot read config.toml: {e}"))
    }

    pub(super) async fn handle_command(&mut self, cmd: UiCommand) -> bool {
        match cmd {
            UiCommand::Init => {
                match AppConfig::load_or_init(&self.cfg_path()) {
                    Ok(cfg) => self.config = cfg,
                    Err(e) => {
                        self.config.games.clear();
                        self.banner_err(format!("Failed to load config.toml: {e}"));
                    }
                }
                self.library_cache = load_library_cache(&self.cache_path()).ok().flatten();
                self.reload_auth_view();
                let cache_owner_mismatch = self.auth_view.logged_in
                    && self
                        .library_cache
                        .as_ref()
                        .and_then(|c| c.user_id.as_deref())
                        .is_some_and(|uid| uid != self.auth_view.user_id);
                if cache_owner_mismatch {
                    self.drop_library_cache("another account's");
                }
                self.refresh_local_builds();
                self.tab = default_tab(&self.config);
                self.push_snapshot_and_maybe_cover();
                if cache_owner_mismatch {
                    let _ = self.start_library_sync();
                }
                // Quietly refresh an expired/near-expiry token in the background on GUI startup
                // so the token is already valid before the user clicks Play or Sync.
                if let Ok(tokens) = load_tokens(&self.auth_path()) {
                    if tokens.is_expired_or_near(current_unix_secs()) {
                        let auth_client = self.auth_client.clone();
                        let auth_path = self.auth_path();
                        let ev_tx = self.ev_tx.clone();
                        self.token_warm_task = Some(tokio::spawn(async move {
                            if auth_client.ensure_fresh_tokens(&auth_path).await.is_ok() {
                                let _ = ev_tx.send(InternalEvent::TokenWarmed);
                            }
                        }));
                    }
                }
                if self.config.updates.auto_check_updates {
                    self.enqueue_auto_update_checks();
                }
            }
            UiCommand::SetTab(tab) => {
                self.tab = tab;
                self.push_snapshot_and_maybe_cover();
            }
            UiCommand::SetSearch(q) => {
                self.search = q;
                self.push_snapshot_and_maybe_cover();
            }
            UiCommand::SelectGame(key) => {
                self.selected_key = Some(key);
                self.push_snapshot_and_maybe_cover();
            }
            UiCommand::OpenBrowserLogin => {
                let url = authorization_url();
                let spawn_res = tokio::task::spawn_blocking(move || {
                    std::process::Command::new("xdg-open").arg(&url).spawn()
                })
                .await;
                match spawn_res {
                    Ok(Ok(mut child)) => {
                        self.sink.push_modal_error(ModalKind::Login, String::new());
                        tokio::task::spawn_blocking(move || {
                            let _ = child.wait();
                        });
                    }
                    Ok(Err(e)) => self.sink.push_modal_error(
                        ModalKind::Login,
                        format!(
                            "Could not run xdg-open ({e}); copy the sign-in URL above into your browser."
                        ),
                    ),
                    Err(e) => self.sink.push_modal_error(
                        ModalKind::Login,
                        format!(
                            "Could not run xdg-open ({e}); copy the sign-in URL above into your browser."
                        ),
                    ),
                }
            }
            UiCommand::SubmitLoginCode(raw) => {
                if self.login_in_flight {
                    return true;
                }
                let code = match extract_auth_code(&raw) {
                    Ok(c) => c,
                    Err(e) => {
                        self.sink.push_modal_error(ModalKind::Login, e.to_string());
                        return true;
                    }
                };
                self.login_in_flight = true;
                self.sink.push_modal_error(ModalKind::Login, String::new());
                self.sink.push_login_busy(true);
                let auth_client = self.auth_client.clone();
                let auth_path = self.auth_path();
                let ev_tx = self.ev_tx.clone();
                tokio::spawn(async move {
                    let res = async {
                        let tokens = auth_client.exchange_code(&code).await?;
                        let p = auth_path.clone();
                        let t = tokens.clone();
                        tokio::task::spawn_blocking(move || save_tokens_atomic(&p, &t))
                            .await
                            .map_err(|e| {
                                NebulaError::Auth(format!("token save task failed: {e}"))
                            })??;
                        Ok::<AuthTokens, NebulaError>(tokens)
                    }
                    .await
                    .map_err(|e| e.to_string());
                    let _ = ev_tx.send(InternalEvent::LoginFinished(res));
                });
            }
            UiCommand::SignOut { remove_library } => {
                let path = self.auth_path();
                if let Err(e) = self.auth_client.sign_out(&path).await {
                    self.banner_err(format!("Failed to remove auth.json: {e}"));
                    return true;
                }
                self.sync_gen = self.sync_gen.wrapping_add(1);
                if let Some(handle) = self.sync_task.take() {
                    handle.abort();
                }
                self.syncing_library = false;
                if remove_library {
                    self.drop_library_cache("signed-out");
                }
                self.reset_cover();
                self.reload_auth_view();
                if remove_library {
                    self.banner_ok("Signed out of GOG and removed cached library.");
                } else {
                    self.banner_ok("Signed out of GOG.");
                }
                self.push_snapshot_and_maybe_cover();
            }
            UiCommand::SyncLibrary => {
                let _ = self.start_library_sync();
            }
            UiCommand::CheckUpdatesAll => {
                let any_gog = self.config.games.values().any(|g| g.gog_id.is_some());
                let slugs: Vec<String> = self
                    .config
                    .games
                    .iter()
                    .filter(|(s, g)| {
                        g.gog_id.is_some() && !self.is_job_on_game(s, g.gog_id.as_deref())
                    })
                    .map(|(s, _)| s.clone())
                    .collect();
                if slugs.is_empty() {
                    if any_gog {
                        self.banner_ok("Skipped update check for games with an active job.");
                    } else {
                        self.banner_ok("No configured GOG games to check for updates.");
                    }
                    return true;
                }
                let mut batch = ManualUpdateBatch::default();
                for slug in slugs {
                    batch.remaining.insert(slug.clone());
                    self.update_scheduler
                        .enqueue(slug, UpdatePriority::Low, true);
                }
                self.manual_update_batch = Some(batch);
                self.drain_update_queue();
                self.push_snapshot_and_maybe_cover();
            }
            UiCommand::CheckUpdatesOne(slug) => {
                if !self
                    .config
                    .games
                    .get(&slug)
                    .is_some_and(|g| g.gog_id.is_some())
                {
                    self.banner_ok(
                        "This game isn't linked to a GOG game, so it can't be checked for updates.",
                    );
                    return true;
                }
                if self.is_job_on_configured_slug(&slug) {
                    self.banner_err(format!(
                        "Cannot check for updates for {slug} while an active job is running on it."
                    ));
                    return true;
                }
                self.update_scheduler
                    .enqueue(slug, UpdatePriority::High, true);
                self.drain_update_queue();
                self.push_snapshot_and_maybe_cover();
            }
            UiCommand::LaunchGame { slug, offline } => {
                if self.running_games.contains_key(&slug) {
                    self.banner_err(format!("Game {slug} is already running."));
                    return true;
                }
                if self.is_job_on_configured_slug(&slug) {
                    self.banner_err(format!(
                        "Cannot launch {slug} while an install/update/verify job is running on it."
                    ));
                    return true;
                }
                if !offline && self.running_games.values().any(|h| h.online) {
                    self.banner_err(
                        "Another game is already running online on 127.0.0.1:9977. Stop it first or use Play Offline.",
                    );
                    return true;
                }
                let game_name = match self.config.get_game(&slug) {
                    Ok(g) => g.name.clone(),
                    Err(e) => {
                        self.banner_err(e.to_string());
                        return true;
                    }
                };
                if let Err(e) = self.config.validate_game(&slug) {
                    self.banner_err(e.to_string());
                    return true;
                }

                let (stop_tx, stop_rx) = oneshot::channel();
                let initial_progress = LaunchProgress::new(LaunchPhase::Validating);
                let (prog_tx, mut prog_rx) = watch::channel(initial_progress.clone());
                let slug_for_prog = slug.clone();
                let ev_tx_prog = self.ev_tx.clone();
                tokio::spawn(async move {
                    while prog_rx.changed().await.is_ok() {
                        let progress = prog_rx.borrow().clone();
                        if ev_tx_prog
                            .send(InternalEvent::LaunchProgress {
                                slug: slug_for_prog.clone(),
                                progress,
                            })
                            .is_err()
                        {
                            break;
                        }
                    }
                });

                let cfg_clone = self.config.clone();
                let auth_client = self.auth_client.clone();
                let auth_path = self.auth_path();
                let slug_clone = slug.clone();
                let ev_tx = self.ev_tx.clone();
                let join = tokio::spawn(async move {
                    let opts = LaunchOptions {
                        offline,
                        ..LaunchOptions::default()
                    };
                    let shutdown = async move {
                        let _ = stop_rx.await;
                    };
                    let res = launch_game_with_progress(
                        &cfg_clone,
                        &slug_clone,
                        &auth_client,
                        &auth_path,
                        opts,
                        Some(prog_tx),
                        shutdown,
                    )
                    .await
                    .map_err(|e| e.to_string());
                    let _ = ev_tx.send(InternalEvent::GameExited {
                        slug: slug_clone,
                        result: res,
                    });
                });

                self.running_games.insert(
                    slug.clone(),
                    RunningGameHandle {
                        online: !offline,
                        name: game_name.clone(),
                        launch_progress: initial_progress,
                        stop_requested: false,
                        stop_tx: Some(stop_tx),
                        join,
                    },
                );
                info!(slug = %slug, offline, "launched game from GUI");
                self.push_snapshot_and_maybe_cover();
            }
            UiCommand::StopGame { slug } => {
                if let Some((tx, name)) = self.running_games.get_mut(&slug).and_then(|h| {
                    h.stop_requested = true;
                    h.stop_tx.take().map(|tx| (tx, h.name.clone()))
                }) {
                    let _ = tx.send(());
                    self.banner_ok(format!("Stopping {name}..."));
                }
            }
            UiCommand::InstallGame {
                id_or_slug,
                os,
                lang,
                include_dlcs,
                dir_override,
            } => {
                if self.active_job.is_some() {
                    self.banner_err("Another download/verify job is already running.");
                    return true;
                }
                let Some(cache) = self.library_cache.clone() else {
                    self.banner_err("Sync your GOG library first before installing.");
                    return true;
                };
                let Some(owned) = cache.resolve_game(&id_or_slug).cloned() else {
                    // `id_or_slug` is often the GOG ID, which is never shown.
                    self.banner_err(
                        "This game is no longer in your synced library. Sync Library and try again.",
                    );
                    return true;
                };
                let id_str = owned.id.to_string();
                let conflicting_running = self.running_games.contains_key(&owned.slug)
                    || self.config.games.iter().any(|(s, g)| {
                        g.gog_id.as_deref() == Some(&id_str) && self.running_games.contains_key(s)
                    });
                if conflicting_running {
                    self.banner_err(format!(
                        "Cannot install {} while it is running.",
                        owned.title
                    ));
                    return true;
                }

                let job_id = self.alloc_job_id();
                let (cancel_tx, cancel_rx) = oneshot::channel();
                let (prog_tx, prog_rx) = watch::channel(DownloadProgress::default());
                let state_progress_rx = prog_tx.subscribe();
                let initial_view = JobView::from_progress(
                    owned.slug.clone(),
                    Some(id_str.clone()),
                    owned.title.clone(),
                    JobKind::Install,
                    &DownloadProgress::default(),
                    0,
                );
                let progress_task = spawn_progress_forwarder(
                    job_id,
                    owned.slug.clone(),
                    Some(id_str.clone()),
                    owned.title.clone(),
                    JobKind::Install,
                    prog_rx,
                    self.ev_tx.clone(),
                );

                let mut cfg_clone = self.config.clone();
                let cfg_path = self.cfg_path();
                let lib_client = self.library_client.clone();
                let auth_client = self.auth_client.clone();
                let auth_path = self.auth_path();
                let slug_for_ev = owned.slug.clone();
                let ev_tx = self.ev_tx.clone();
                let join = tokio::spawn(async move {
                    let mut cancel_rx = cancel_rx;
                    let res = async {
                        let tokens = tokio::select! {
                            biased;
                            _ = &mut cancel_rx => return Err(NebulaError::Cancelled),
                            res = auth_client.ensure_fresh_tokens(&auth_path) => res?,
                        };
                        install_game(
                            &mut cfg_clone,
                            &cfg_path,
                            &lib_client,
                            &cache,
                            &tokens,
                            Some((&auth_client, Some(auth_path.as_path()))),
                            &id_or_slug,
                            dir_override.as_deref(),
                            DownloadOptions {
                                lang,
                                include_dlcs,
                                concurrency: ConcurrencyMode::default(),
                                os,
                            },
                            Some(prog_tx),
                            async move {
                                let _ = cancel_rx.await;
                            },
                        )
                        .await
                    }
                    .await;
                    let _ = ev_tx.send(InternalEvent::JobFinished {
                        job_id,
                        kind: JobKind::Install,
                        slug: slug_for_ev,
                        outcome: res.into(),
                    });
                });

                self.sink.push_job(Some(initial_view.clone()));
                self.active_job = Some(ActiveJobHandle {
                    id: job_id,
                    slug: owned.slug,
                    gog_id: Some(id_str),
                    kind: JobKind::Install,
                    cancel_tx: Some(cancel_tx),
                    progress_rx: Some(state_progress_rx),
                    progress_task,
                    join,
                    latest_view: initial_view,
                });
                self.cancel_update_checks_for_active_job();
                self.push_snapshot_and_maybe_cover();
            }
            UiCommand::UpdateGame { slug } => {
                self.start_existing_game_job(slug, JobKind::Update);
            }
            UiCommand::VerifyGame { slug } => {
                self.start_existing_game_job(slug, JobKind::Verify);
            }
            UiCommand::CancelActiveJob => {
                if let Some(ref mut job) = self.active_job {
                    if job.is_in_critical_phase() {
                        return true;
                    }
                    if let Some(tx) = job.cancel_tx.take() {
                        let _ = tx.send(());
                        self.banner_ok("Cancelling active job...");
                    }
                }
            }
            UiCommand::DetectExistingDir { generation, path } => {
                spawn_add_detect(
                    self.ev_tx.clone(),
                    self.config_dir.clone(),
                    DetectSource::Dir,
                    path,
                    generation,
                );
            }
            UiCommand::DetectExistingExe { generation, path } => {
                spawn_add_detect(
                    self.ev_tx.clone(),
                    self.config_dir.clone(),
                    DetectSource::Exe,
                    path,
                    generation,
                );
            }
            UiCommand::SaveAddedGame(draft) => {
                let name = draft.name.trim().to_string();
                if name.is_empty() {
                    self.sink
                        .push_modal_error(ModalKind::AddExisting, "Game name is required.".into());
                    return true;
                }
                let slug = if draft.slug.trim().is_empty() {
                    slugify_game_name(&name)
                } else {
                    draft.slug.trim().to_string()
                };
                if slug.is_empty() {
                    self.sink
                        .push_modal_error(ModalKind::AddExisting, "Game slug is required.".into());
                    return true;
                }
                let exe = PathBuf::from(draft.exe.trim());
                let prefix = PathBuf::from(draft.prefix.trim());
                let form_dir =
                    (!draft.dir.trim().is_empty()).then(|| PathBuf::from(draft.dir.trim()));
                let working_dir = (!draft.working_dir.trim().is_empty())
                    .then(|| PathBuf::from(draft.working_dir.trim()));
                let args = parse_args_lines(&draft.args);

                // Owned GOG games only: the same check as CLI `add`. The GOG ID and
                // install folder stored are the ones this check finds.
                let exe_given = (!draft.exe.trim().is_empty()).then_some(exe.as_path());
                let install = match require_addable_gog_game(
                    &self.config_dir,
                    form_dir.as_deref(),
                    exe_given,
                ) {
                    Ok(install) => install,
                    Err(e) => {
                        self.sink
                            .push_modal_error(ModalKind::AddExisting, add_refusal_text(&e));
                        return true;
                    }
                };
                let gog_id = install.gog_id;
                let install_dir = Some(install.install_dir);

                if self.running_games.contains_key(&slug)
                    || self.is_job_on_game(&slug, gog_id.as_deref())
                {
                    self.sink.push_modal_error(
                        ModalKind::AddExisting,
                        format!("Cannot modify {slug} while it is running or has an active job."),
                    );
                    return true;
                }

                let slug_for_update = slug.clone();
                let name_for_update = name.clone();
                let updated = AppConfig::update_locked(&self.cfg_path(), move |candidate| {
                    if candidate.games.contains_key(&slug_for_update) {
                        return Err(NebulaError::Config(format!(
                            "A game with slug {slug_for_update} already exists — edit it in Launch Options, or choose a different slug."
                        )));
                    }
                    candidate.add_game(
                        slug_for_update.clone(),
                        GameConfig {
                            name: name_for_update,
                            gog_id,
                            os: draft.os,
                            exe,
                            prefix,
                            install_dir,
                            working_dir,
                            args,
                            env: BTreeMap::new(),
                        },
                    );
                    candidate.validate_game(&slug_for_update)?;
                    Ok(())
                });
                let candidate = match updated {
                    Ok((cfg, ())) => cfg,
                    Err(NebulaError::TomlDe(e)) => {
                        self.sink.push_modal_error(
                            ModalKind::AddExisting,
                            format!("Cannot save while config.toml is unreadable or invalid: {e}"),
                        );
                        return true;
                    }
                    Err(e) => {
                        self.sink
                            .push_modal_error(ModalKind::AddExisting, e.to_string());
                        return true;
                    }
                };
                self.config = candidate;
                self.invalidate_update_state_for_slug(&slug);
                self.refresh_local_builds();
                self.tab = TabKind::Installed;
                self.selected_key = Some(GameKey::Installed(slug.clone()));
                self.sink.push_modal_closed(ModalKind::AddExisting);
                self.banner_ok(format!("Added {name} ({slug}) to GoG-Nebula."));
                self.push_snapshot_and_maybe_cover();
            }
            UiCommand::OpenLaunchOptions(slug) => {
                let fresh = match self.load_fresh_config_for_open() {
                    Ok(cfg) => cfg,
                    Err(msg) => {
                        self.banner_err(msg);
                        return true;
                    }
                };
                self.config = fresh;
                self.refresh_local_builds();
                self.push_snapshot_and_maybe_cover();
                if self.running_games.contains_key(&slug) || self.is_job_on_configured_slug(&slug) {
                    self.banner_err(format!(
                        "Cannot edit Launch Options for {slug} while it is running or has an active job."
                    ));
                    return true;
                }
                if let Some(game) = self.config.games.get(&slug) {
                    self.sink
                        .push_launch_options(LaunchOptionsDraft::from_game(&slug, game));
                } else {
                    self.banner_err(format!("Game {slug} is no longer in config.toml."));
                }
            }
            UiCommand::SaveLaunchOptions(draft) => {
                let slug = draft.slug.trim().to_string();
                if self.running_games.contains_key(&slug) || self.is_job_on_configured_slug(&slug) {
                    self.sink.push_modal_error(
                        ModalKind::LaunchOptions,
                        format!(
                            "Cannot save Launch Options for {slug} while it is running or has an active job."
                        ),
                    );
                    return true;
                }
                let name = draft.name.trim().to_string();
                if name.is_empty() {
                    self.sink.push_modal_error(
                        ModalKind::LaunchOptions,
                        "Game name cannot be empty.".into(),
                    );
                    return true;
                }
                let slug_for_update = slug.clone();
                let name_for_update = name.clone();
                let updated = AppConfig::update_locked(&self.cfg_path(), move |candidate| {
                    // Removed while the form was open: saving would re-add it
                    // without its GOG ID (the form has none).
                    let existing = candidate
                        .games
                        .get(&slug_for_update)
                        .ok_or_else(|| NebulaError::GameNotFound(slug_for_update.clone()))?;
                    let args = if draft.args == format_args_lines(&existing.args) {
                        existing.args.clone()
                    } else {
                        parse_args_lines(&draft.args)
                    };
                    let env = if draft.env == format_env_lines(&existing.env) {
                        existing.env.clone()
                    } else {
                        parse_env_lines(&draft.env).map_err(NebulaError::Config)?
                    };
                    // The GOG ID isn't in the form (never shown): keep the stored one.
                    let gog_id = existing.gog_id.clone();
                    candidate.add_game(
                        slug_for_update.clone(),
                        GameConfig {
                            name: name_for_update,
                            gog_id,
                            os: draft.os,
                            exe: PathBuf::from(draft.exe.trim()),
                            prefix: PathBuf::from(draft.prefix.trim()),
                            install_dir: (!draft.install_dir.trim().is_empty())
                                .then(|| PathBuf::from(draft.install_dir.trim())),
                            working_dir: (!draft.working_dir.trim().is_empty())
                                .then(|| PathBuf::from(draft.working_dir.trim())),
                            args,
                            env,
                        },
                    );
                    candidate.validate_game(&slug_for_update)?;
                    Ok(())
                });
                let candidate = match updated {
                    Ok((cfg, ())) => cfg,
                    Err(NebulaError::GameNotFound(_)) => {
                        self.sink.push_modal_error(
                            ModalKind::LaunchOptions,
                            format!("Game {slug} is no longer in config.toml."),
                        );
                        return true;
                    }
                    Err(NebulaError::TomlDe(e)) => {
                        self.sink.push_modal_error(
                            ModalKind::LaunchOptions,
                            format!("Cannot save while config.toml is unreadable or invalid: {e}"),
                        );
                        return true;
                    }
                    Err(e) => {
                        self.sink
                            .push_modal_error(ModalKind::LaunchOptions, e.to_string());
                        return true;
                    }
                };
                self.config = candidate;
                self.invalidate_update_state_for_slug(&slug);
                self.refresh_local_builds();
                self.sink.push_modal_closed(ModalKind::LaunchOptions);
                self.banner_ok(format!("Saved launch options for {name}."));
                self.push_snapshot_and_maybe_cover();
            }
            UiCommand::RemoveGame { slug } => {
                if self.running_games.contains_key(&slug) {
                    self.sink.push_modal_error(
                        ModalKind::LaunchOptions,
                        format!("Cannot remove {slug} while it is running."),
                    );
                    return true;
                }
                if self.is_job_on_configured_slug(&slug) {
                    self.sink.push_modal_error(
                        ModalKind::LaunchOptions,
                        format!("Cannot remove {slug} while an active job is running on it."),
                    );
                    return true;
                }
                let slug_for_update = slug.clone();
                let updated = AppConfig::update_locked(&self.cfg_path(), move |candidate| {
                    candidate.remove_game(&slug_for_update).ok_or_else(|| {
                        NebulaError::Config(format!("Game {slug_for_update} not found in config."))
                    })
                });
                let (candidate, removed) = match updated {
                    Ok(pair) => pair,
                    Err(NebulaError::TomlDe(e)) => {
                        self.sink.push_modal_error(
                            ModalKind::LaunchOptions,
                            format!("Cannot save while config.toml is unreadable or invalid: {e}"),
                        );
                        return true;
                    }
                    Err(e) => {
                        self.sink
                            .push_modal_error(ModalKind::LaunchOptions, e.to_string());
                        return true;
                    }
                };
                self.config = candidate;
                self.refresh_local_builds();
                self.sink.push_modal_closed(ModalKind::LaunchOptions);
                self.banner_ok(format!(
                    "Removed {} from Nebula (game files on disk were not deleted).",
                    removed.name
                ));
                self.invalidate_update_state_for_slug(&slug);
                self.push_snapshot_and_maybe_cover();
            }
            UiCommand::OpenRunnerSettings => {
                let fresh = match self.load_fresh_config_for_open() {
                    Ok(cfg) => cfg,
                    Err(msg) => {
                        self.banner_err(msg);
                        return true;
                    }
                };
                self.config = fresh;
                self.refresh_local_builds();
                self.push_snapshot_and_maybe_cover();
                self.sink
                    .push_runner_settings(RunnerSettingsDraft::from_config(&self.config));
            }
            UiCommand::SaveRunnerSettings(draft) => {
                let env = match parse_env_lines(&draft.env) {
                    Ok(e) => e,
                    Err(msg) => {
                        self.sink.push_modal_error(ModalKind::RunnerSettings, msg);
                        return true;
                    }
                };
                let max_parallel =
                    match parse_parallel_update_checks(&draft.max_parallel_update_checks) {
                        Ok(n) => n,
                        Err(msg) => {
                            self.sink.push_modal_error(ModalKind::RunnerSettings, msg);
                            return true;
                        }
                    };
                let was_auto = self.config.updates.auto_check_updates;
                let updated = AppConfig::update_locked(&self.cfg_path(), move |candidate| {
                    candidate.runner.umu_path = PathBuf::from(draft.umu_path.trim());
                    candidate.runner.proton_path = draft.proton_path.trim().to_string();
                    candidate.runner.install_root = PathBuf::from(draft.install_root.trim());
                    candidate.runner.env = env;
                    candidate.updates.auto_check_updates = draft.auto_check_updates;
                    candidate.updates.max_parallel_checks = max_parallel;
                    Ok(())
                });
                let candidate = match updated {
                    Ok((cfg, ())) => cfg,
                    Err(NebulaError::TomlDe(e)) => {
                        self.sink.push_modal_error(
                            ModalKind::RunnerSettings,
                            format!("Cannot save while config.toml is unreadable or invalid: {e}"),
                        );
                        return true;
                    }
                    Err(e) => {
                        self.sink.push_modal_error(
                            ModalKind::RunnerSettings,
                            format!("Failed to save runner settings: {e}"),
                        );
                        return true;
                    }
                };
                self.config = candidate;
                self.refresh_local_builds();
                self.sink.push_modal_closed(ModalKind::RunnerSettings);
                self.banner_ok("Saved settings.");
                if !was_auto && self.config.updates.auto_check_updates {
                    self.enqueue_auto_update_checks();
                } else {
                    self.drain_update_queue();
                }
                self.push_snapshot_and_maybe_cover();
            }
            UiCommand::PickPath { target, context } => {
                let sink = self.sink.clone();
                let ev_tx = self.ev_tx.clone();
                let config_dir = self.config_dir.clone();
                tokio::spawn(async move {
                    let is_folder = matches!(
                        target,
                        PickerTarget::InstallDir
                            | PickerTarget::AddDir
                            | PickerTarget::AddPrefix
                            | PickerTarget::LaunchWorkingDir
                            | PickerTarget::LaunchPrefix
                            | PickerTarget::RunnerInstallRoot
                    );
                    let picked = if is_folder {
                        rfd::AsyncFileDialog::new()
                            .pick_folder()
                            .await
                            .map(|h| h.path().to_path_buf())
                    } else {
                        rfd::AsyncFileDialog::new()
                            .pick_file()
                            .await
                            .map(|h| h.path().to_path_buf())
                    };
                    if let Some(path) = picked {
                        let detect_generation = match context {
                            PickContext::AddExisting {
                                generation: Some(generation),
                                ..
                            } => Some(generation),
                            _ => None,
                        };
                        sink.push_picked_path(target, context, path.to_string_lossy().into_owned());
                        if let (Some(source), Some(generation)) =
                            (target.add_detect_source(), detect_generation)
                        {
                            spawn_add_detect(ev_tx, config_dir, source, path, generation);
                        }
                    }
                });
            }
            UiCommand::RequestQuit { force_stop } => {
                if !force_stop && (!self.running_games.is_empty() || self.active_job.is_some()) {
                    // The window may not have processed the latest `has_active_work`
                    // snapshot yet (e.g. close clicked right after Play). Push a fresh
                    // snapshot and ask the UI to show the confirm-close prompt instead
                    // of silently dropping the close click.
                    self.push_snapshot_and_maybe_cover();
                    self.sink.push_confirm_close();
                    return true;
                }
                self.perform_quit().await;
                return false;
            }
        }
        true
    }
}
