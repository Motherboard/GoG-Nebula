//! Starts one game for the small window: looks for an update, asks about it, and
//! stays until the game ends.

#[cfg(test)]
mod tests;

use std::process::Command;
use std::time::Duration;

use nebula_core::auth::load_tokens;
use nebula_core::config::AppConfig;
use nebula_core::downloader::{estimate_update_size, room_for_update, Room};
use nebula_core::error::NebulaError;
use nebula_core::game_lock::ensure_game_is_free;
use nebula_core::library::{LibraryCache, UpdateCheckStatus};
use nebula_core::update_marker::update_is_unfinished;
use tokio::task::JoinSet;
use tracing::{debug, info, warn};

use crate::play_state::{
    exit_problem, settings_problem, start_problem, update_problem, PlayAction, PlayStateView,
    PlayView, Problem, NEBULA,
};
use crate::state::{launch_percent_label, launch_phase_label, launch_phase_progress_milli};

use super::events::InternalEvent;
use super::jobs::{ExistingJobKind, JobOutcome};
use super::updates::UpdatePriority;
use super::{PlayCommand, WorkerState};

pub(super) enum PlayEvent {
    /// The player has waited long enough for GOG.
    TimedOut,
    /// How much the update downloads, and the room for it. `None` if not known.
    Measured(Option<(u64, Room)>),
}

pub(super) struct PlayFlow {
    slug: String,
    title: String,
    check_limit: Duration,
    /// An update began to change the game's files, so it has to end first.
    unfinished: bool,
    /// Of the update that was found.
    version: Option<String>,
    step: Step,
    shown: Option<PlayView>,
}

enum Step {
    /// What it waits for ends with this step.
    Checking(JoinSet<()>),
    Asking {
        size: Option<u64>,
        room: Option<Room>,
    },
    /// The update waits for the library, which says what the player owns.
    Syncing {
        in_place: bool,
    },
    Updating {
        in_place: bool,
    },
    Playing {
        offline: bool,
    },
    Problem {
        problem: Problem,
        retry: Retry,
    },
    /// Nothing is left to do for this window.
    Over,
}

#[derive(Clone, Copy)]
enum Retry {
    Launch { offline: bool },
    Update { in_place: bool },
}

impl WorkerState {
    pub(super) async fn init_play(&mut self, slug: String, check_limit: Duration) {
        let loaded = self.load_settings().await;
        let game = self.config.games.get(&slug);
        let has_gog_id = game.is_some_and(|game| game.gog_id.is_some());
        self.play = Some(PlayFlow {
            title: game.map_or(NEBULA, |game| &game.name).to_string(),
            slug: slug.clone(),
            check_limit,
            unfinished: false,
            version: None,
            step: Step::Checking(JoinSet::new()),
            shown: None,
        });
        self.push_play();
        if let Err(e) = loaded {
            warn!("cannot read config.toml: {e}");
            let retry = Retry::Launch { offline: false };
            return self.show_problem(settings_problem(), retry);
        }
        if let Err(e) = self.config.get_game(&slug) {
            return self.start_failed(&e, false);
        }
        if let Err(e) = self.game_is_free().await {
            return self.start_failed(&e, false);
        }

        let unfinished = self.files_are_unfinished().await;
        self.flow().unfinished = unfinished;
        let is_checked = !unfinished && has_gog_id && self.config.updates.auto_check_updates;
        // GOG is asked at once, and not after everything below.
        if is_checked {
            self.wait_for_gog();
            self.update_scheduler
                .enqueue(slug, UpdatePriority::High, false);
            self.drain_update_queue();
        }
        self.restore_session().await;
        if unfinished {
            self.wait_for_gog();
            self.measure_update();
        } else if !is_checked {
            self.play_now(false);
        }
    }

    pub(super) async fn handle_play_command(&mut self, command: PlayCommand) {
        let Some(flow) = &self.play else {
            return;
        };
        let can_play = !flow.unfinished;
        match (command, &flow.step) {
            (PlayCommand::Skip, Step::Checking(_)) if can_play => self.play_now(false),
            (PlayCommand::Skip, Step::Checking(_)) => self.stop_waiting(None),
            (
                PlayCommand::Update,
                Step::Asking {
                    room: None | Some(Room::Enough),
                    ..
                },
            ) => self.begin_update(false),
            (
                PlayCommand::UpdateInPlace,
                Step::Asking {
                    room: Some(Room::OnlyInPlace { .. }),
                    ..
                },
            ) => self.begin_update(true),
            (PlayCommand::Action(PlayAction::PlayWithoutUpdate), Step::Asking { .. })
                if can_play =>
            {
                self.play_now(false);
            }
            (
                PlayCommand::Action(PlayAction::TryAgain),
                Step::Asking {
                    room: Some(Room::TooLittle { .. }),
                    ..
                },
            ) => {
                self.wait_for_gog();
                self.measure_update();
            }
            (PlayCommand::CancelAndPlay, Step::Syncing { .. }) if can_play => self.play_now(false),
            // The game starts when the job has ended, whether or not it still
            // could be cancelled.
            (PlayCommand::CancelAndPlay, Step::Updating { .. }) if can_play => {
                self.cancel_active_job();
            }
            (PlayCommand::Action(action), Step::Problem { problem, retry })
                if problem.actions.contains(&action) =>
            {
                let retry = *retry;
                match (action, retry) {
                    (PlayAction::TryAgain, Retry::Launch { offline }) => {
                        self.play_again(offline).await;
                    }
                    (PlayAction::TryAgain, Retry::Update { in_place }) => {
                        self.begin_update(in_place);
                    }
                    (PlayAction::PlayOffline, _) => self.play_now(true),
                    (PlayAction::PlayWithoutUpdate, _) => self.play_now(false),
                    (PlayAction::OpenNebula, _) => self.open_main_window().await,
                }
            }
            // A click on what was on screen a moment ago.
            _ => debug!(?command, "does not fit what the window shows"),
        }
    }

    pub(super) fn handle_play_event(&mut self, event: PlayEvent) {
        self.stop_waiting(match event {
            PlayEvent::TimedOut => None,
            PlayEvent::Measured(measured) => measured,
        });
    }

    /// Only while the window for one game is open.
    fn flow(&mut self) -> &mut PlayFlow {
        self.play.as_mut().expect("no game to play")
    }

    /// The window for one game leaves the others alone.
    pub(super) fn shows_game(&self, slug: &str) -> bool {
        self.play.as_ref().is_none_or(|flow| flow.slug == slug)
    }

    fn set_step(&mut self, step: Step) {
        self.flow().step = step;
        self.push_play();
    }

    pub(super) fn play_is_over(&self) -> bool {
        self.play
            .as_ref()
            .is_some_and(|flow| matches!(flow.step, Step::Over))
    }

    fn wait_for_gog(&mut self) {
        let (limit, events) = (self.flow().check_limit, self.ev_tx.clone());
        let mut tasks = JoinSet::new();
        tasks.spawn(async move {
            tokio::time::sleep(limit).await;
            let _ = events.send(InternalEvent::Play(PlayEvent::TimedOut));
        });
        self.set_step(Step::Checking(tasks));
    }

    /// Goes on without what is not known by now.
    fn stop_waiting(&mut self, measured: Option<(u64, Room)>) {
        let Some(flow) = &self.play else {
            return;
        };
        if !matches!(flow.step, Step::Checking(_)) {
            return;
        }
        if flow.unfinished || flow.version.is_some() {
            let (size, room) = measured.unzip();
            self.set_step(Step::Asking { size, room });
        } else {
            self.play_now(false);
        }
    }

    pub(super) fn play_checked(&mut self, result: &Result<UpdateCheckStatus, String>) {
        let Some(flow) = &mut self.play else {
            return;
        };
        if !matches!(flow.step, Step::Checking(_)) || flow.unfinished {
            return;
        }
        match result {
            Ok(UpdateCheckStatus::UpdateAvailable {
                latest_version_name,
                ..
            }) => {
                flow.version = Some(latest_version_name.clone());
                self.measure_update();
            }
            // Nobody can say whether a version that is not known is older.
            _ => self.play_now(false),
        }
    }

    /// Finds out how large the update is and whether there is room for it.
    fn measure_update(&mut self) {
        let owned = self.library_cache.as_ref().map(LibraryCache::owned_id_set);
        let (config, library) = (self.config.clone(), self.library_client.clone());
        let (auth, auth_path) = (self.auth_client.clone(), self.auth_path());
        let events = self.ev_tx.clone();
        let flow = self.flow();
        let slug = flow.slug.clone();
        let Step::Checking(tasks) = &mut flow.step else {
            return;
        };
        tasks.spawn(async move {
            let measure = async {
                let (owned, game) = (owned?, config.games.get(&slug)?);
                // Only for some Linux games, so nothing waits for a refresh here.
                let path = auth_path.clone();
                let tokens = tokio::task::spawn_blocking(move || load_tokens(&path)).await;
                let tokens = tokens.ok()?.ok();
                let refresher = Some((&auth, Some(auth_path.as_path())));
                let size = estimate_update_size(
                    &config,
                    &slug,
                    &library,
                    &owned,
                    tokens.as_ref(),
                    refresher,
                );
                let size = match size.await {
                    Ok(size) => size?,
                    Err(e) => {
                        info!("the size of the update is not known: {e}");
                        return None;
                    }
                };
                let dir = game.resolve_install_dir()?;
                let room = tokio::task::spawn_blocking(move || room_for_update(&dir, &size));
                Some((size.download, room.await.ok()?.ok()?))
            };
            let measured = PlayEvent::Measured(measure.await);
            let _ = events.send(InternalEvent::Play(measured));
        });
    }

    /// Whoever clicks twice should not be asked about an update first.
    async fn game_is_free(&mut self) -> Result<(), NebulaError> {
        let slug = &self.flow().slug.clone();
        let game = self.config.get_game(slug)?.clone();
        let look = move || match game.resolve_install_dir().filter(|dir| dir.is_dir()) {
            Some(dir) => ensure_game_is_free(&dir, &game.name),
            None => Ok(()),
        };
        // The launch looks again.
        tokio::task::spawn_blocking(look).await.unwrap_or(Ok(()))
    }

    async fn files_are_unfinished(&mut self) -> bool {
        let slug = &self.flow().slug.clone();
        let game = self.config.games.get(slug).cloned();
        let look = move || {
            let dir = game.and_then(|game| game.resolve_install_dir());
            dir.is_some_and(|dir| update_is_unfinished(&dir))
        };
        tokio::task::spawn_blocking(look).await.unwrap_or_default()
    }

    /// `in_place` only if the player agreed to it.
    fn begin_update(&mut self, in_place: bool) {
        let slug = self.flow().slug.clone();
        let Some(library) = &self.library_cache else {
            self.set_step(Step::Syncing { in_place });
            if !self.start_library_sync() && !self.sync_slot.is_running() {
                self.update_failed(&NebulaError::NotLoggedIn, in_place);
            }
            return;
        };
        let id = self
            .config
            .games
            .get(&slug)
            .and_then(|game| game.gog_id.as_ref()?.parse().ok());
        if !id.is_some_and(|id| library.owned_id_set().contains(&id)) {
            let name = self.flow().title.clone();
            return self.update_failed(&NebulaError::NotOwned { name }, in_place);
        }
        self.set_step(Step::Updating { in_place });
        self.start_existing_game_job(slug, ExistingJobKind::Update { in_place });
    }

    pub(super) fn play_synced(&mut self, error: Option<&NebulaError>) {
        if let Some(Step::Syncing { in_place }) = self.play.as_ref().map(|flow| &flow.step) {
            let in_place = *in_place;
            match error {
                None => self.begin_update(in_place),
                Some(e) => self.update_failed(e, in_place),
            }
        }
    }

    pub(super) async fn play_job_finished(&mut self, outcome: &JobOutcome) {
        let Some(Step::Updating { in_place }) = self.play.as_ref().map(|flow| &flow.step) else {
            return;
        };
        let in_place = *in_place;
        self.flow().unfinished = self.files_are_unfinished().await;
        let error = match outcome {
            // It is only cancelled to play.
            JobOutcome::Done(_) | JobOutcome::Cancelled => return self.play_now(false),
            JobOutcome::Failed(e) => e,
        };
        let (size, room) = match *error {
            NebulaError::NoRoomToDownloadFirst {
                download,
                available,
                ..
            } => (Some(download), Room::OnlyInPlace { available }),
            NebulaError::InsufficientSpace {
                required,
                available,
            } => {
                let room = Room::TooLittle {
                    required,
                    available,
                };
                (None, room)
            }
            _ => return self.update_failed(error, in_place),
        };
        let room = Some(room);
        self.set_step(Step::Asking { size, room });
    }

    fn play_now(&mut self, offline: bool) {
        let slug = self.flow().slug.clone();
        if let Err(e) = self.config.validate_game(&slug) {
            return self.start_failed(&e, offline);
        }
        self.set_step(Step::Playing { offline });
        self.start_game_launch(&slug, offline, None);
    }

    /// The player may have changed the settings in the main window meanwhile.
    async fn play_again(&mut self, offline: bool) {
        let path = self.cfg_path();
        let load = move || AppConfig::load_or_init(&path);
        match tokio::task::spawn_blocking(load).await {
            Ok(Ok(config)) => {
                self.set_config(config);
                self.play_now(offline);
            }
            failed => {
                warn!("cannot read config.toml: {:?}", failed.map(|r| r.err()));
                self.show_problem(settings_problem(), Retry::Launch { offline });
            }
        }
    }

    pub(super) fn play_exited(
        &mut self,
        slug: &str,
        result: &Result<i32, NebulaError>,
        was_running: bool,
    ) {
        let Some(flow) = &mut self.play else {
            return;
        };
        let Step::Playing { offline } = flow.step else {
            return;
        };
        if flow.slug != slug {
            return;
        }
        match result {
            Ok(code) if was_running => {
                info!(code, "the game has ended");
                self.set_step(Step::Over);
            }
            Ok(code) => {
                let problem = exit_problem(&flow.title, *code);
                self.show_problem(problem, Retry::Launch { offline });
            }
            // Another program began one in the meantime.
            Err(NebulaError::UpdateUnfinished { .. }) => {
                flow.unfinished = true;
                self.wait_for_gog();
                self.measure_update();
            }
            Err(e) => self.start_failed(e, offline),
        }
    }

    fn start_failed(&mut self, error: &NebulaError, offline: bool) {
        warn!("the game did not start: {error}");
        let problem = start_problem(&self.flow().title, error);
        self.show_problem(problem, Retry::Launch { offline });
    }

    fn update_failed(&mut self, error: &NebulaError, in_place: bool) {
        warn!("the update failed: {error}");
        let flow = self.flow();
        let problem = update_problem(&flow.title, error, !flow.unfinished);
        self.show_problem(problem, Retry::Update { in_place });
    }

    fn show_problem(&mut self, problem: Problem, retry: Retry) {
        self.set_step(Step::Problem { problem, retry });
    }

    async fn open_main_window(&mut self) {
        let (program, config_dir) = (self.program.clone(), self.config_dir.clone());
        let open = move || {
            let program = program.ok_or(std::io::ErrorKind::NotFound)?;
            Command::new(program)
                .arg("--config-dir")
                .arg(config_dir)
                .spawn()
        };
        match tokio::task::spawn_blocking(open).await {
            Ok(Ok(_)) => self.set_step(Step::Over),
            failed => {
                warn!("could not open the main window: {failed:?}");
                if let Step::Problem { problem, .. } = &mut self.flow().step {
                    problem.text = "GoG-Nebula could not be opened.".into();
                }
                self.push_play();
            }
        }
    }

    /// `None` while there is nothing new to show.
    fn play_view(&self, flow: &PlayFlow) -> Option<PlayStateView> {
        let can_play = !flow.unfinished;
        Some(match &flow.step {
            Step::Checking(_) => PlayStateView::Checking,
            Step::Asking { size, room } if can_play => PlayStateView::Asking {
                version: flow.version.clone().unwrap_or_default(),
                size: *size,
                room: *room,
            },
            Step::Asking { size, room } => PlayStateView::Unfinished {
                size: *size,
                room: *room,
            },
            Step::Syncing { .. } => PlayStateView::Updating {
                job: None,
                can_play,
            },
            Step::Updating { .. } => {
                let job = self.active_job.as_ref()?.latest_view.clone();
                PlayStateView::Updating {
                    can_play: can_play && job.can_cancel,
                    job: Some(job),
                }
            }
            Step::Playing { .. } => {
                let phase = &self.running_games.get(&flow.slug)?.launch_phase;
                if phase.is_running() {
                    PlayStateView::Running
                } else {
                    PlayStateView::Starting {
                        phase: launch_phase_label(phase, &self.config.runner.proton_path),
                        fraction_milli: launch_phase_progress_milli(phase),
                        percent: launch_percent_label(phase),
                    }
                }
            }
            Step::Problem { problem, .. } => PlayStateView::Problem {
                text: problem.text.clone(),
                actions: problem.actions.clone(),
            },
            Step::Over => return None,
        })
    }

    /// Shows how the game is doing, if that looks different now.
    pub(super) fn push_play(&mut self) {
        let Some(flow) = &self.play else {
            return;
        };
        let view = self.play_view(flow).map(|state| PlayView {
            title: flow.title.clone(),
            state,
        });
        if view.is_some() && view != flow.shown {
            self.flow().shown = view.clone();
            view.into_iter().for_each(|view| self.sink.push_play(view));
        }
    }
}
