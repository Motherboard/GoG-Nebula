use std::path::PathBuf;

use nebula_core::auth::{is_terminal_auth_error, AuthTokens};
use nebula_core::comm::CommHandle;
use nebula_core::config::AppConfig;
use nebula_core::error::NebulaError;
use nebula_core::launcher::LaunchPhase;
use nebula_core::library::{save_library_cache_atomic, LibraryCache, UpdateCheckStatus};
use nebula_core::update_marker::update_is_unfinished;
use tracing::{debug, info, warn};

use crate::covers::DecodedCover;
use crate::shortcut::ShortcutError;
use crate::state::{
    format_bytes, AddDetection, GameKey, GameTab, JobKind, JobView, UpdateCheckRecord,
};

use super::jobs::JobOutcome;
use super::play::PlayEvent;
use super::proton::ProtonEvent;
use super::social::{Lobby, SocialEvent};
use super::InPlaceQuestion;
use super::{ModalKind, WorkerState};

pub(super) enum InternalEvent {
    Social {
        social_generation: u64,
        event: SocialEvent,
    },
    /// The comm server of an online game is up.
    GameReady {
        social_generation: u64,
        slug: String,
        comm: CommHandle,
    },
    /// A game wants to invite friends. Not a `SocialEvent`, because the game
    /// keeps its lobby while the GOG session is expired.
    LobbyOpened {
        slug: String,
        lobby: Lobby,
    },
    Proton(ProtonEvent),
    Play(PlayEvent),
    LoginFinished(Result<AuthTokens, String>),
    /// The saved tokens of the account on screen were read, and refreshed if needed.
    TokensChecked {
        social_generation: u64,
        result: Result<AuthTokens, NebulaError>,
    },
    SyncFinished {
        generation: u64,
        result: Result<LibraryCache, NebulaError>,
    },
    UpdateCheckFinished {
        check_id: u64,
        slug: String,
        result: Result<UpdateCheckStatus, String>,
    },
    LaunchProgress {
        slug: String,
        phase: LaunchPhase,
    },
    GameExited {
        slug: String,
        result: Result<i32, NebulaError>,
        /// Whether its launch had come as far as [`LaunchPhase::Running`].
        was_running: bool,
    },
    JobProgress {
        job_id: u64,
        view: JobView,
        update_snapshot: bool,
    },
    JobFinished {
        job_id: u64,
        kind: JobKind,
        slug: String,
        outcome: JobOutcome,
    },
    CoverReady {
        generation: u64,
        cover: Option<DecodedCover>,
    },
    AutoDetectReady {
        generation: u64,
        result: Result<AddDetection, String>,
    },
    ShortcutCreated {
        slug: String,
        name: String,
        result: Result<PathBuf, ShortcutError>,
    },
}

impl WorkerState {
    pub(super) async fn handle_internal(&mut self, ev: InternalEvent) {
        match ev {
            InternalEvent::ShortcutCreated { slug, name, result } => {
                self.shortcut_created(&slug, &name, result).await;
            }
            InternalEvent::Social {
                social_generation,
                event,
            } => {
                if social_generation == self.social_generation {
                    self.handle_social_event(event).await;
                }
            }
            InternalEvent::GameReady {
                social_generation,
                slug,
                comm,
            } => {
                if social_generation == self.social_generation {
                    self.connect_game(slug, comm).await;
                }
            }
            InternalEvent::LobbyOpened { slug, lobby } => self.lobby_opened(&slug, lobby),
            InternalEvent::Proton(event) => self.handle_proton_event(event),
            InternalEvent::Play(event) => self.handle_play_event(event),
            InternalEvent::LoginFinished(Ok(tokens)) => {
                self.login_in_flight = false;
                self.sink.push_login_busy(false);
                self.complete_login(tokens);
            }
            InternalEvent::LoginFinished(Err(msg)) => {
                self.login_in_flight = false;
                self.sink.push_login_busy(false);
                self.sink
                    .push_modal_error(ModalKind::Login, format!("Sign-in failed: {msg}"));
            }
            InternalEvent::TokensChecked {
                social_generation,
                result,
            } => {
                if social_generation != self.social_generation {
                    return;
                }
                match result {
                    Ok(tokens) => self.confirm_sign_in(&tokens),
                    Err(e) if is_terminal_auth_error(&e) => {
                        self.reconcile_shown_account().await;
                    }
                    Err(e) => info!("could not refresh the GOG sign-in yet: {e}"),
                }
            }
            InternalEvent::SyncFinished { generation, result } => {
                if !self.sync_slot.finish_if_current(generation) {
                    // Late result from a sync invalidated by SignOut; ignore.
                    return;
                }
                match result {
                    Ok(cache) => {
                        let cache_path = self.cache_path();
                        let cache_to_save = cache.clone();
                        match tokio::task::spawn_blocking(move || {
                            save_library_cache_atomic(&cache_path, &cache_to_save)
                        })
                        .await
                        {
                            Ok(Ok(())) => {}
                            Ok(Err(e)) => warn!("failed to save library_cache.json: {e}"),
                            Err(e) => warn!("library_cache.json save task failed: {e}"),
                        }
                        let count = cache.games.len();
                        self.library_cache = Some(cache);
                        self.reset_cover();
                        self.banner_ok(format!("Synced {count} owned GOG games."));
                        self.play_synced(None);
                    }
                    Err(e) => {
                        self.banner_err(format!("Library sync failed: {e}"));
                        self.play_synced(Some(&e));
                    }
                }
                self.push_snapshot_and_maybe_cover();
            }
            InternalEvent::UpdateCheckFinished {
                check_id,
                slug,
                result,
            } => {
                let Some(manual) = self.update_scheduler.complete(&slug, check_id) else {
                    // Late result from a check cancelled by RemoveGame or superseded by a newer check.
                    return;
                };
                if !self.config.games.contains_key(&slug) {
                    if let Some(finished) = self.update_scheduler.remove_from_batch(&slug) {
                        self.report_finished_batch(finished);
                    }
                    self.drain_update_queue();
                    self.push_snapshot_and_maybe_cover();
                    return;
                }
                match &result {
                    Ok(status) => {
                        self.updates
                            .insert(slug.clone(), UpdateCheckRecord::Checked(status.clone()));
                    }
                    Err(err) => {
                        self.updates
                            .insert(slug.clone(), UpdateCheckRecord::Failed(err.clone()));
                    }
                }

                self.play_checked(&result);

                // Batch summary reporting for manual bulk `↑ Updates`
                let (handled_by_batch, finished_batch) =
                    self.update_scheduler.record_batch_result(&slug, &result);
                if let Some(finished) = finished_batch {
                    self.report_finished_batch(finished);
                }

                // Single-game manual Check Update reports immediately via banner;
                // automatic background checks stay completely silent (badge only).
                if manual && !handled_by_batch {
                    let display = self
                        .config
                        .games
                        .get(&slug)
                        .map(|g| g.name.as_str())
                        .unwrap_or(&slug);
                    match result {
                        Ok(UpdateCheckStatus::UpdateAvailable {
                            latest_version_name,
                            ..
                        }) => self.banner_ok(format!(
                            "Update available for {display}: {latest_version_name}"
                        )),
                        Ok(UpdateCheckStatus::UpToDate { version_name, .. }) => {
                            self.banner_ok(format!("{display} is up to date ({version_name})."))
                        }
                        Ok(UpdateCheckStatus::UnknownLocalBuild {
                            latest_version_name,
                            ..
                        }) => self.banner_ok(format!(
                            "Latest on GOG for {display}: {latest_version_name}"
                        )),
                        Err(e) => {
                            self.banner_err(format!("Update check failed for {display}: {e}"))
                        }
                    }
                }

                self.drain_update_queue();
                self.push_snapshot_and_maybe_cover();
            }
            InternalEvent::LaunchProgress { slug, phase } => {
                if let Some(handle) = self.running_games.get_mut(&slug) {
                    if handle.launch_phase != phase {
                        handle.launch_phase = phase;
                        self.push_snapshot_and_maybe_cover();
                    }
                }
            }
            InternalEvent::GameExited {
                slug,
                result,
                was_running,
            } => {
                // It did not start because its account is no longer signed in.
                let auth_lost = result.as_ref().is_err_and(is_terminal_auth_error);
                let handle = self.running_games.remove(&slug);
                self.play_exited(&slug, &result, was_running);
                if let Some(social) = &mut self.social_runtime {
                    social.disconnect_game(&slug);
                }
                let lost = handle
                    .as_ref()
                    .filter(|h| auth_lost && h.social_generation == self.social_generation)
                    .and_then(|h| h.user_id.as_deref().zip(Some(&h.name)));
                if let Some((user_id, name)) = lost {
                    if self.reconcile_external_auth_change(user_id).await {
                        if self.auth_view.logged_in && self.auth_view.user_id != user_id {
                            self.banner_err(format!(
                                "{name} was not started, because the GOG account changed to {}.",
                                self.auth_view.username
                            ));
                        }
                        return;
                    }
                }
                let was_stopped = handle.as_ref().is_some_and(|h| h.stop_requested);
                let display = handle.as_ref().map(|h| h.name.as_str()).unwrap_or(&slug);
                match result {
                    Ok(0) => debug!(slug = %slug, "game exited cleanly"),
                    Ok(_) if was_stopped => {
                        debug!(slug = %slug, "game stopped by user");
                        self.banner_ok(format!("Stopped {display}."));
                    }
                    Ok(code) => {
                        self.banner_err(format!("Game {display} exited with status {code}."))
                    }
                    Err(e) => self.banner_err(format!("Game {display} failed: {e}")),
                }
                self.push_snapshot_and_maybe_cover();
            }
            InternalEvent::JobProgress {
                job_id,
                view,
                update_snapshot,
            } => {
                if let Some(ref mut job) = self.active_job {
                    if job.id != job_id {
                        return;
                    }
                    self.sink.push_job(Some(view.clone()));
                    job.latest_view = view;
                    if update_snapshot || self.play.is_some() {
                        self.push_snapshot_and_maybe_cover();
                    }
                }
            }
            InternalEvent::JobFinished {
                job_id,
                kind,
                slug,
                outcome,
            } => {
                match self.active_job.take() {
                    Some(job) if job.id != job_id => {
                        self.active_job = Some(job);
                        return;
                    }
                    Some(job) => job.progress_task.abort(),
                    None => {}
                }
                self.sink.push_job(None);
                match &outcome {
                    JobOutcome::Done(summary) => {
                        let cfg_path = self.cfg_path();
                        if let Ok(Ok(reloaded)) =
                            tokio::task::spawn_blocking(move || AppConfig::load_or_init(&cfg_path))
                                .await
                        {
                            self.set_config(reloaded);
                        }
                        self.refresh_local_info().await;
                        if kind == JobKind::Install {
                            self.tab = GameTab::Installed;
                            self.selected_key = Some(GameKey::Installed(summary.slug.clone()));
                            self.reset_cover();
                        }
                        if matches!(kind, JobKind::Install | JobKind::Update) {
                            self.invalidate_update_state_for_slug(&summary.slug);
                            self.updates.insert(
                                summary.slug.clone(),
                                UpdateCheckRecord::Checked(UpdateCheckStatus::UpToDate {
                                    build_id: summary.build_id.clone(),
                                    version_name: summary.version_name.clone(),
                                }),
                            );
                        }
                        self.banner_ok(format!(
                            "{} {} finished ({} downloaded, {} reused).",
                            kind.verb(),
                            summary.name,
                            format_bytes(summary.bytes_downloaded),
                            format_bytes(summary.bytes_reused)
                        ));
                    }
                    JobOutcome::Cancelled => {
                        let updated = self.config.games.get(&slug);
                        match updated.filter(|_| kind == JobKind::Update) {
                            Some(game) => {
                                let dir = game.resolve_install_dir();
                                let text = format!("Updating {} cancelled.", game.name);
                                // Left behind by an earlier update: cancelling
                                // this one changed nothing.
                                if dir.is_some_and(|dir| update_is_unfinished(&dir)) {
                                    self.banner_err(format!("{text} Update it before you play."));
                                } else {
                                    self.banner_ok(format!(
                                        "{text} You can still play the installed version."
                                    ));
                                }
                            }
                            None => self.banner_ok(format!("{} {slug} cancelled.", kind.verb())),
                        }
                    }
                    // Only changing the game's files directly is possible.
                    JobOutcome::Failed(NebulaError::NoRoomToDownloadFirst {
                        download,
                        available,
                        ..
                    }) => {
                        let installed = self.config.games.get(&slug).map(|g| &g.name);
                        let library = self.library_cache.as_ref();
                        let owned = library.and_then(|library| library.resolve_game(&slug));
                        let title = installed.or(owned.map(|game| &game.title));
                        self.sink.push_in_place_question(InPlaceQuestion {
                            title: title.unwrap_or(&slug).clone(),
                            is_install: kind == JobKind::Install,
                            download: *download,
                            available: *available,
                        });
                    }
                    JobOutcome::Failed(e) => {
                        self.banner_err(format!("{} {slug} failed: {e}", kind.verb()));
                    }
                }
                self.play_job_finished(&outcome).await;
                self.push_snapshot_and_maybe_cover();
            }
            InternalEvent::CoverReady { generation, cover } => {
                if self.cover_slot.finish_if_current(generation) {
                    self.sink.push_cover(generation, cover);
                }
            }
            InternalEvent::AutoDetectReady {
                generation,
                result: Ok(detection),
            } => {
                self.sink.push_add_draft(generation, detection);
            }
            InternalEvent::AutoDetectReady {
                result: Err(msg), ..
            } => {
                self.banner_err(msg);
            }
        }
    }
}
