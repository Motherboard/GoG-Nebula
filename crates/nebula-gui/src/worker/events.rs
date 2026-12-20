use nebula_core::auth::AuthTokens;
use nebula_core::config::AppConfig;
use nebula_core::launcher::LaunchProgress;
use nebula_core::library::{save_library_cache_atomic, LibraryCache, UpdateCheckStatus};
use tracing::{debug, warn};

use crate::covers::DecodedCover;
use crate::state::{
    format_bytes, AddDetection, GameKey, JobKind, JobView, TabKind, UpdateCheckRecord,
};

use super::jobs::JobOutcome;
use super::{ModalKind, WorkerState};

pub(super) enum InternalEvent {
    LoginFinished(Result<AuthTokens, String>),
    TokenWarmed,
    SyncFinished {
        generation: u64,
        result: Result<LibraryCache, String>,
    },
    UpdateCheckFinished {
        check_id: u64,
        slug: String,
        result: Result<UpdateCheckStatus, String>,
    },
    LaunchProgress {
        slug: String,
        progress: LaunchProgress,
    },
    GameExited {
        slug: String,
        result: Result<i32, String>,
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
}

impl WorkerState {
    pub(super) fn handle_internal(&mut self, ev: InternalEvent) {
        match ev {
            InternalEvent::LoginFinished(Ok(tokens)) => {
                self.login_in_flight = false;
                self.sink.push_login_busy(false);
                // If a kept library cache belongs to a different GOG user, clear it
                // before starting the fresh sync so the new user never sees another
                // account's library.
                let different_owner = self
                    .library_cache
                    .as_ref()
                    .and_then(|c| c.user_id.as_deref())
                    .is_some_and(|uid| uid != tokens.user_id);
                if different_owner {
                    self.drop_library_cache("previous account's");
                    self.reset_cover();
                }
                self.reload_auth_view();
                self.sink.push_modal_closed(ModalKind::Login);
                self.banner_ok(format!("Signed in as {}.", tokens.username));
                self.push_snapshot_and_maybe_cover();
                let _ = self.start_library_sync();
            }
            InternalEvent::LoginFinished(Err(msg)) => {
                self.login_in_flight = false;
                self.sink.push_login_busy(false);
                self.sink
                    .push_modal_error(ModalKind::Login, format!("Sign-in failed: {msg}"));
            }
            InternalEvent::TokenWarmed => {
                self.token_warm_task = None;
                self.reload_auth_view();
                self.push_snapshot_and_maybe_cover();
            }
            InternalEvent::SyncFinished { generation, result } => {
                if generation != self.sync_gen {
                    // Late result from a sync invalidated by SignOut; ignore.
                    return;
                }
                self.sync_task = None;
                self.syncing_library = false;
                match result {
                    Ok(cache) => {
                        if let Err(e) = save_library_cache_atomic(&self.cache_path(), &cache) {
                            warn!("failed to save library_cache.json: {e}");
                        }
                        let count = cache.games.len();
                        self.library_cache = Some(cache);
                        self.reset_cover();
                        self.banner_ok(format!("Synced {count} owned GOG games."));
                    }
                    Err(msg) => {
                        self.banner_err(format!("Library sync failed: {msg}"));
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

                // Batch summary reporting for manual bulk `↑ Updates`
                let mut handled_by_batch = false;
                if let Some(ref mut batch) = self.manual_update_batch {
                    if batch.remaining.remove(&slug) {
                        handled_by_batch = true;
                        batch.completed_count += 1;
                        match &result {
                            Ok(UpdateCheckStatus::UpdateAvailable { .. }) => batch.avail += 1,
                            Err(e) => batch.errs.push(format!("{slug}: {e}")),
                            Ok(_) => {}
                        }
                    }
                }
                self.finish_manual_batch_if_complete();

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
            InternalEvent::LaunchProgress { slug, progress } => {
                if let Some(handle) = self.running_games.get_mut(&slug) {
                    if handle.launch_progress != progress {
                        handle.launch_progress = progress;
                        self.push_snapshot_and_maybe_cover();
                    }
                }
            }
            InternalEvent::GameExited { slug, result } => {
                let handle = self.running_games.remove(&slug);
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
                    if update_snapshot {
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
                let finished_job = match self.active_job.take() {
                    Some(job) if job.id != job_id => {
                        self.active_job = Some(job);
                        return;
                    }
                    Some(job) => {
                        job.progress_task.abort();
                        Some(job)
                    }
                    None => None,
                };
                self.sink.push_job(None);
                match outcome {
                    JobOutcome::Done(summary) => {
                        if let Ok(reloaded) = AppConfig::load_or_init(&self.cfg_path()) {
                            self.config = reloaded;
                        }
                        self.refresh_local_builds();
                        if kind == JobKind::Install {
                            self.tab = TabKind::Installed;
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
                        if kind == JobKind::Update
                            && finished_job
                                .as_ref()
                                .is_some_and(super::jobs::ActiveJobHandle::cancel_leaves_unplayable)
                        {
                            let title = finished_job
                                .as_ref()
                                .map(|j| j.latest_view.title.as_str())
                                .filter(|t| !t.is_empty())
                                .unwrap_or(&slug);
                            self.banner_err(format!(
                                "Updating {title} cancelled. The game will not be playable until the update is resumed and completed."
                            ));
                        } else {
                            self.banner_ok(format!("{} {slug} cancelled.", kind.verb()));
                        }
                    }
                    JobOutcome::Failed(msg) => {
                        self.banner_err(format!("{} {slug} failed: {msg}", kind.verb()));
                    }
                }
                self.push_snapshot_and_maybe_cover();
            }
            InternalEvent::CoverReady { generation, cover } => {
                if generation == self.cover_gen {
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
