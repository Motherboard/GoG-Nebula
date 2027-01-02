use std::path::PathBuf;

use nebula_core::auth::{
    authorization_url, extract_auth_code, save_tokens_atomic, AuthTokens, SignOutOutcome,
};
use nebula_core::comm::DEFAULT_COMM_ADDR;
use nebula_core::config::AppConfig;
use nebula_core::downloader::{install_game, ConcurrencyMode, DownloadOptions};
use nebula_core::error::NebulaError;
use nebula_core::http::configure_network;
use nebula_core::launcher::{
    build_launch_env, is_wayland_session, launch_game_with_hooks, LaunchHooks, LaunchOptions,
    LaunchPhase,
};
use nebula_core::library::load_library_cache;
use nebula_core::manifest::require_addable_gog_game;
use nebula_core::proton::newest_installed;
use nebula_core::redacted::RedactedString;
use tokio::sync::{mpsc, oneshot, watch};
use tracing::info;

use crate::state::{
    add_refusal_text, default_tab, detect_add_existing, parse_env_lines, parse_ipv4_timeout_ms,
    parse_parallel_update_checks, DetectSource, GameKey, GameTab, JobKind, LaunchOptionsDraft,
    RunnerSettingsDraft, TabKind,
};

use super::events::InternalEvent;
use super::jobs::{ExistingJobKind, JobSpec};
use super::updates::UpdatePriority;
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
    async fn load_fresh_config_for_open(&self) -> Result<AppConfig, String> {
        let cfg_path = self.cfg_path();
        tokio::task::spawn_blocking(move || AppConfig::load_or_init(&cfg_path))
            .await
            .map_err(|e| format!("Cannot read config.toml: {e}"))?
            .map_err(|e| format!("Cannot read config.toml: {e}"))
    }

    async fn commit_config_edit<T, F>(
        &mut self,
        modal: ModalKind,
        other_error_prefix: Option<&str>,
        mutator: F,
    ) -> Option<T>
    where
        T: Send + 'static,
        F: FnOnce(&mut AppConfig) -> Result<T, NebulaError> + Send + 'static,
    {
        let cfg_path = self.cfg_path();
        let res =
            tokio::task::spawn_blocking(move || AppConfig::update_locked(&cfg_path, mutator)).await;
        match res {
            Ok(Ok((candidate, out))) => {
                self.set_config(candidate);
                self.refresh_local_info().await;
                self.sink.push_modal_closed(modal);
                Some(out)
            }
            Ok(Err(NebulaError::GameNotFound(slug))) => {
                self.sink
                    .push_modal_error(modal, format!("Game {slug} is no longer in config.toml."));
                None
            }
            Ok(Err(NebulaError::TomlDe(e))) => {
                self.sink.push_modal_error(
                    modal,
                    format!("Cannot save while config.toml is unreadable or invalid: {e}"),
                );
                None
            }
            Ok(Err(e)) => {
                let msg = match other_error_prefix {
                    Some(prefix) => format!("{prefix}: {e}"),
                    None => e.to_string(),
                };
                self.sink.push_modal_error(modal, msg);
                None
            }
            Err(e) => {
                let msg = match other_error_prefix {
                    Some(prefix) => format!("{prefix}: {e}"),
                    None => format!("Config save task failed: {e}"),
                };
                self.sink.push_modal_error(modal, msg);
                None
            }
        }
    }

    /// Without games if `config.toml` cannot be read.
    pub(super) async fn load_settings(&mut self) -> Result<(), NebulaError> {
        let cfg_path = self.cfg_path();
        let cache_path = self.cache_path();
        let (cfg_res, cache_opt) = tokio::task::spawn_blocking(move || {
            let cfg_res = AppConfig::load_or_init(&cfg_path);
            let cache_opt = load_library_cache(&cache_path).ok().flatten();
            (cfg_res, cache_opt)
        })
        .await
        .unwrap_or_else(|e| {
            (
                Err(NebulaError::Config(format!("Init task failed: {e}"))),
                None,
            )
        });
        self.library_cache = cache_opt;
        match cfg_res {
            Ok(cfg) => {
                configure_network(cfg.network);
                self.set_config(cfg);
                Ok(())
            }
            Err(e) => {
                self.config.games.clear();
                // The user may have turned either off.
                self.config.social.appear_online = false;
                self.config.social.desktop_notifications = false;
                Err(e)
            }
        }
    }

    /// Goes on with the account that is signed in.
    pub(super) async fn restore_session(&mut self) {
        let token_needs_refresh = self.load_auth_view().await;
        let cache_owner_mismatch = self.auth_view.logged_in
            && self
                .library_cache
                .as_ref()
                .is_some_and(|c| c.owned_by_other(&self.auth_view.user_id));
        if cache_owner_mismatch {
            self.drop_library_cache("another account's");
        }
        self.refresh_local_info().await;
        self.start_social();
        self.push_snapshot_and_maybe_cover();
        if cache_owner_mismatch {
            let _ = self.start_library_sync();
        }
        // Quietly refresh an expired/near-expiry token in the background on GUI startup
        // so the token is already valid before the user clicks Play or Sync.
        if token_needs_refresh {
            let auth_client = self.auth_client.clone();
            let auth_path = self.auth_path();
            let user_id = self.auth_view.user_id.clone();
            let social_generation = self.social_generation;
            let ev_tx = self.ev_tx.clone();
            tokio::spawn(async move {
                let result = auth_client
                    .ensure_fresh_tokens_for_user(&auth_path, &user_id)
                    .await;
                let _ = ev_tx.send(InternalEvent::TokensChecked {
                    social_generation,
                    result,
                });
            });
        }
    }

    /// If it cannot be launched, the banner says why.
    pub(super) fn start_game_launch(
        &mut self,
        slug: &str,
        offline: bool,
        join_session: Option<RedactedString>,
    ) {
        let guards = self.session_guards_for_configured_slug(slug);
        let allowed = if offline {
            guards.can_play_offline
        } else {
            guards.can_play_online
        };
        if !allowed {
            if self.running_games.contains_key(slug) {
                self.banner_err(format!("Game {slug} is already running."));
            } else if self.is_job_on_configured_slug(slug) {
                self.banner_err(format!(
                    "Cannot launch {slug} while an install/update/verify job is running on it."
                ));
            } else {
                self.banner_err(format!(
                    "Another game is already running online on {DEFAULT_COMM_ADDR}. Stop it first or use Play Offline."
                ));
            }
            return;
        }
        let game = match self.config.get_game(slug) {
            Ok(game) => game.clone(),
            Err(e) => {
                self.banner_err(e.to_string());
                return;
            }
        };
        if let Err(e) = self.config.validate_game(slug) {
            self.banner_err(e.to_string());
            return;
        }

        let (stop_tx, stop_rx) = oneshot::channel();
        let initial_phase = LaunchPhase::Validating;
        let (prog_tx, mut prog_rx) = watch::channel(initial_phase.clone());
        let last_phase = prog_rx.clone();
        let slug_for_prog = slug.to_string();
        let ev_tx_prog = self.ev_tx.clone();
        tokio::spawn(async move {
            while prog_rx.changed().await.is_ok() {
                let phase = prog_rx.borrow().clone();
                if ev_tx_prog
                    .send(InternalEvent::LaunchProgress {
                        slug: slug_for_prog.clone(),
                        phase,
                    })
                    .is_err()
                {
                    break;
                }
            }
        });

        let user_id =
            (!offline && self.auth_view.logged_in).then(|| self.auth_view.user_id.clone());
        let expected_user_id = user_id.clone();
        let cfg_clone = self.config.clone();
        let auth_client = self.auth_client.clone();
        let auth_path = self.auth_path();
        let comm_addr = self.comm_addr;
        let slug_clone = slug.to_string();
        let ev_tx = self.ev_tx.clone();
        let on_comm_ready = self.game_ready_hook(slug);
        let launch_env = build_launch_env(&self.config.runner, &game, is_wayland_session());
        let join = tokio::spawn(async move {
            let opts = LaunchOptions {
                offline,
                expected_user_id,
                join: join_session,
                comm_addr,
                proton: newest_installed(&launch_env).await,
            };
            let shutdown = async move {
                let _ = stop_rx.await;
            };
            let hooks = LaunchHooks {
                progress_tx: Some(prog_tx),
                on_comm_ready: Some(on_comm_ready),
                ..LaunchHooks::default()
            };
            let res = launch_game_with_hooks(
                &cfg_clone,
                &slug_clone,
                &auth_client,
                &auth_path,
                opts,
                hooks,
                shutdown,
            )
            .await;
            let _ = ev_tx.send(InternalEvent::GameExited {
                slug: slug_clone,
                result: res,
                was_running: last_phase.borrow().is_running(),
            });
        });

        self.running_games.insert(
            slug.to_string(),
            RunningGameHandle {
                user_id,
                social_generation: self.social_generation,
                online: !offline,
                name: game.name,
                launch_phase: initial_phase,
                comm: None,
                lobby: None,
                stop_requested: false,
                stop_tx: Some(stop_tx),
                join,
            },
        );
        info!(slug = %slug, offline, "launched game from GUI");
        self.push_snapshot_and_maybe_cover();
    }

    pub(super) async fn handle_command(&mut self, cmd: UiCommand) -> bool {
        match cmd {
            UiCommand::Init => {
                if let Err(e) = self.load_settings().await {
                    self.banner_err(format!("Failed to load config.toml: {e}"));
                }
                self.tab = default_tab(&self.config);
                self.restore_session().await;
                if self.config.updates.auto_check_updates {
                    self.enqueue_auto_update_checks();
                }
            }
            UiCommand::InitPlay { slug, check_limit } => self.init_play(slug, check_limit).await,
            UiCommand::Play(command) => self.handle_play_command(command).await,
            UiCommand::SetTab(tab) => {
                self.friends_open = tab == TabKind::Friends;
                match tab {
                    TabKind::Installed => self.tab = GameTab::Installed,
                    TabKind::Library => self.tab = GameTab::Library,
                    TabKind::Friends => {}
                }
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
            UiCommand::SignOut {
                expected_user_id,
                remove_library,
            } => {
                // The account may have changed since the dialog was opened.
                if !self.auth_view.logged_in || self.auth_view.user_id != expected_user_id {
                    return true;
                }
                let path = self.auth_path();
                match self
                    .auth_client
                    .sign_out_for_user(&path, &expected_user_id)
                    .await
                {
                    Ok(SignOutOutcome::SignedOut) => self.complete_sign_out(remove_library),
                    Ok(SignOutOutcome::AccountSwitched(tokens)) => {
                        self.switch_active_account(tokens)
                    }
                    Err(e) => self.banner_err(format!("Could not sign out: {e}")),
                }
            }
            UiCommand::Social(command) => self.handle_social_command(command),
            UiCommand::SyncLibrary => {
                let _ = self.start_library_sync();
            }
            UiCommand::DownloadProton => self.download_proton(),
            UiCommand::CancelProton => self.cancel_proton(),
            UiCommand::DismissProton => self.dismiss_proton().await,
            UiCommand::CheckUpdatesAll => {
                self.check_for_newer_proton(true);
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
                self.update_scheduler.start_manual_batch(slugs);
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
                self.start_game_launch(&slug, offline, None);
            }
            UiCommand::StopGame { slug } => {
                if let Some((tx, name)) = self.running_games.get_mut(&slug).and_then(|h| {
                    h.stop_requested = true;
                    h.stop_tx.take().map(|tx| (tx, h.name.clone()))
                }) {
                    let _ = tx.send(());
                    self.banner_ok(format!("Stopping {name}..."));
                }
                if let Some(runtime) = self.social_runtime.as_mut() {
                    runtime.disconnect_game(&slug);
                }
                self.push_social();
            }
            UiCommand::InstallGame {
                id_or_slug,
                os,
                lang,
                include_dlcs,
                dir_override,
                in_place,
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
                let guards = self.session_guards(Some(&owned.slug), Some(&id_str), false);
                let conflicting_gog_running = self.config.games.iter().any(|(s, g)| {
                    g.gog_id.as_deref() == Some(&id_str) && self.running_games.contains_key(s)
                });
                if !guards.can_install || conflicting_gog_running {
                    self.banner_err(format!(
                        "Cannot install {} while it is running.",
                        owned.title
                    ));
                    return true;
                }

                self.in_place_job = Some(UiCommand::InstallGame {
                    id_or_slug: id_or_slug.clone(),
                    os,
                    lang: lang.clone(),
                    include_dlcs,
                    dir_override: dir_override.clone(),
                    in_place: true,
                });
                let mut cfg_clone = self.config.clone();
                let cfg_path = self.cfg_path();
                let lib_client = self.library_client.clone();
                let auth_client = self.auth_client.clone();
                let auth_path = self.auth_path();
                self.spawn_job(
                    JobSpec {
                        slug: owned.slug,
                        gog_id: Some(id_str),
                        title: owned.title,
                        kind: JobKind::Install,
                    },
                    move |tokens, prog_tx, cancel_rx| async move {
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
                                in_place,
                            },
                            Some(prog_tx),
                            async move {
                                let _ = cancel_rx.await;
                            },
                        )
                        .await
                    },
                );
                self.install_first_proton(os).await;
            }
            UiCommand::ChangeInPlace => {
                if let Some(job) = self.in_place_job.take() {
                    return Box::pin(self.handle_command(job)).await;
                }
            }
            UiCommand::UpdateGame { slug, in_place } => {
                self.start_existing_game_job(slug, ExistingJobKind::Update { in_place });
            }
            UiCommand::VerifyGame { slug } => {
                self.start_existing_game_job(slug, ExistingJobKind::Verify);
            }
            UiCommand::CancelActiveJob => {
                if self.cancel_active_job() {
                    self.banner_ok("Cancelling active job...");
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
                let (slug, mut game_cfg) = match draft.to_game_config(None, None) {
                    Ok(pair) => pair,
                    Err(msg) => {
                        self.sink.push_modal_error(ModalKind::AddExisting, msg);
                        return true;
                    }
                };
                let form_dir =
                    (!draft.dir.trim().is_empty()).then(|| PathBuf::from(draft.dir.trim()));

                // Owned GOG games only: the same check as CLI `add`. The GOG ID and
                // install folder stored are the ones this check finds.
                let exe_given = (!draft.exe.trim().is_empty()).then(|| game_cfg.exe.clone());
                let cfg_dir = self.config_dir.clone();
                let install_res = tokio::task::spawn_blocking(move || {
                    require_addable_gog_game(&cfg_dir, form_dir.as_deref(), exe_given.as_deref())
                })
                .await;
                let install = match install_res {
                    Ok(Ok(install)) => install,
                    Ok(Err(e)) => {
                        self.sink
                            .push_modal_error(ModalKind::AddExisting, add_refusal_text(&e));
                        return true;
                    }
                    Err(e) => {
                        self.sink.push_modal_error(
                            ModalKind::AddExisting,
                            format!("Game detection task failed: {e}"),
                        );
                        return true;
                    }
                };
                game_cfg.gog_id = install.gog_id;
                game_cfg.install_dir = Some(install.install_dir);

                if !self
                    .session_guards(Some(&slug), game_cfg.gog_id.as_deref(), true)
                    .can_edit_launch_options
                {
                    self.sink.push_modal_error(
                        ModalKind::AddExisting,
                        format!("Cannot modify {slug} while it is running or has an active job."),
                    );
                    return true;
                }

                let name = game_cfg.name.clone();
                let os = game_cfg.os;
                let slug_for_update = slug.clone();
                if self
                    .commit_config_edit(ModalKind::AddExisting, None, move |candidate| {
                        if candidate.games.contains_key(&slug_for_update) {
                            return Err(NebulaError::Config(format!(
                                "A game with slug {slug_for_update} already exists — edit it in Launch Options, or choose a different slug."
                            )));
                        }
                        candidate.add_game(slug_for_update.clone(), game_cfg);
                        candidate.validate_game(&slug_for_update)?;
                        Ok(())
                    })
                    .await
                    .is_none()
                {
                    return true;
                }
                self.invalidate_update_state_for_slug(&slug);
                self.tab = GameTab::Installed;
                self.friends_open = false;
                self.selected_key = Some(GameKey::Installed(slug.clone()));
                self.banner_ok(format!("Added {name} ({slug}) to GoG-Nebula."));
                self.install_first_proton(os).await;
                self.push_snapshot_and_maybe_cover();
            }
            UiCommand::OpenLaunchOptions(slug) => {
                let fresh = match self.load_fresh_config_for_open().await {
                    Ok(cfg) => cfg,
                    Err(msg) => {
                        self.banner_err(msg);
                        return true;
                    }
                };
                self.set_config(fresh);
                self.refresh_local_info().await;
                self.push_snapshot_and_maybe_cover();
                if !self
                    .session_guards_for_configured_slug(&slug)
                    .can_edit_launch_options
                {
                    self.banner_err(format!(
                        "Cannot edit Launch Options for {slug} while it is running or has an active job."
                    ));
                    return true;
                }
                if let Some(game) = self.config.games.get(&slug) {
                    self.sink.push_launch_options(LaunchOptionsDraft::from_game(
                        &slug,
                        game,
                        self.config.runner.use_wayland,
                    ));
                } else {
                    self.banner_err(format!("Game {slug} is no longer in config.toml."));
                }
            }
            UiCommand::SaveLaunchOptions(draft) => {
                let slug = draft.slug.trim().to_string();
                if !self
                    .session_guards_for_configured_slug(&slug)
                    .can_edit_launch_options
                {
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
                if self
                    .commit_config_edit(ModalKind::LaunchOptions, None, move |candidate| {
                        // Removed while the form was open: saving would re-add it
                        // without its GOG ID (the form has none).
                        let existing = candidate
                            .games
                            .get(&slug_for_update)
                            .ok_or_else(|| NebulaError::GameNotFound(slug_for_update.clone()))?;
                        let updated_cfg = draft
                            .to_game_config(existing)
                            .map_err(NebulaError::Config)?;
                        candidate.add_game(slug_for_update.clone(), updated_cfg);
                        candidate.validate_game(&slug_for_update)?;
                        Ok(())
                    })
                    .await
                    .is_none()
                {
                    return true;
                }
                self.invalidate_update_state_for_slug(&slug);
                self.banner_ok(format!("Saved launch options for {name}."));
                self.push_snapshot_and_maybe_cover();
            }
            UiCommand::RemoveGame { slug } => {
                if !self.session_guards_for_configured_slug(&slug).can_remove {
                    let msg = if self.running_games.contains_key(&slug) {
                        format!("Cannot remove {slug} while it is running.")
                    } else {
                        format!("Cannot remove {slug} while an active job is running on it.")
                    };
                    self.sink.push_modal_error(ModalKind::LaunchOptions, msg);
                    return true;
                }
                let slug_for_update = slug.clone();
                let Some(removed) = self
                    .commit_config_edit(ModalKind::LaunchOptions, None, move |candidate| {
                        candidate.remove_game(&slug_for_update).ok_or_else(|| {
                            NebulaError::Config(format!(
                                "Game {slug_for_update} not found in config."
                            ))
                        })
                    })
                    .await
                else {
                    return true;
                };
                self.remove_shortcut(&slug).await;
                self.banner_ok(format!(
                    "Removed {} from Nebula (game files on disk were not deleted).",
                    removed.name
                ));
                self.invalidate_update_state_for_slug(&slug);
                self.push_snapshot_and_maybe_cover();
            }
            UiCommand::CreateShortcut { slug } => self.create_shortcut(slug),
            UiCommand::OpenRunnerSettings => {
                let fresh = match self.load_fresh_config_for_open().await {
                    Ok(cfg) => cfg,
                    Err(msg) => {
                        self.banner_err(msg);
                        return true;
                    }
                };
                self.set_config(fresh);
                self.refresh_local_info().await;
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
                let ipv4_timeout_ms = match parse_ipv4_timeout_ms(&draft.ipv4_timeout_ms) {
                    Ok(ms) => ms,
                    Err(msg) => {
                        self.sink.push_modal_error(ModalKind::RunnerSettings, msg);
                        return true;
                    }
                };
                let was_auto = self.config.updates.auto_check_updates;
                if self
                    .commit_config_edit(
                        ModalKind::RunnerSettings,
                        Some("Failed to save runner settings"),
                        move |candidate| {
                            candidate.runner.umu_path = PathBuf::from(draft.umu_path.trim());
                            candidate.runner.proton_path = draft.proton_path.trim().to_string();
                            candidate.runner.install_root =
                                PathBuf::from(draft.install_root.trim());
                            candidate.runner.use_wayland = draft.use_wayland;
                            candidate.runner.env = env;
                            candidate.updates.auto_check_updates = draft.auto_check_updates;
                            candidate.updates.max_parallel_checks = max_parallel;
                            candidate.social.appear_online = draft.appear_online;
                            candidate.social.desktop_notifications = draft.desktop_notifications;
                            candidate.network.prefer_ipv4 = draft.prefer_ipv4;
                            candidate.network.ipv4_timeout_ms = ipv4_timeout_ms;
                            Ok(())
                        },
                    )
                    .await
                    .is_none()
                {
                    return true;
                }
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
