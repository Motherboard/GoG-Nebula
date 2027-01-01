//! The small window that starts one game, and goes away once the game runs.

use std::cell::RefCell;
use std::mem::discriminant;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use nebula_core::config::default_cache_dir;
use nebula_core::downloader::Room;
use slint::{CloseRequestResponse, ComponentHandle, ModelRc, PlatformError, VecModel};
use tokio::sync::mpsc::{unbounded_channel, UnboundedSender};
use tracing::{info, warn};

use crate::covers::DecodedCover;
use crate::panel::{self, PanelHandle};
use crate::play_state::PlayCommand::{Action, CancelAndPlay, Skip, Update, UpdateInPlace};
use crate::play_state::{PlayAction, PlayCommand, PlayStateView, PlayView, NEBULA};
use crate::shortcut::entry_id;
use crate::social_state::SocialSnapshot;
use crate::state::{
    AddDetection, BannerMessage, JobView, LaunchOptionsDraft, ProtonBannerView, RunnerSettingsDraft,
};
use crate::worker::{
    spawn_worker, InPlaceQuestion, ModalKind, PickContext, PickerTarget, UiCommand, UiSink,
    UiSnapshot,
};
use crate::{PlayWindow, SlintPlayButton, SlintPlayCard, SlintPlayPage};

/// How long the player waits for GOG at most.
const CHECK_LIMIT: Duration = Duration::from_secs(5);

/// How far apart the clicks of a double click are at most.
const DOUBLE_CLICK: Duration = Duration::from_millis(500);

/// Returns when the game has ended, or the player does not want to play it.
pub fn run(config_dir: PathBuf, slug: String) {
    let (commands, received) = unbounded_channel();
    let panel = panel::start(commands.clone());
    let mut screen = Screen::new(commands.clone(), &slug);
    // At once, because a click that seems to do nothing gets clicked again.
    screen.show(PlayView {
        title: NEBULA.into(),
        state: PlayStateView::Checking,
    });
    SCREEN.set(Some(screen));
    let _ = commands.send(UiCommand::InitPlay {
        slug,
        check_limit: CHECK_LIMIT,
    });
    spawn_worker(
        config_dir,
        default_cache_dir(),
        Arc::new(PlaySink { panel }),
        received,
    );
    // Also without a window, as long as the game runs.
    slint::run_event_loop_until_quit().expect("Slint event loop failed");
}

thread_local! {
    /// Of the thread that shows windows.
    static SCREEN: RefCell<Option<Screen>> = const { RefCell::new(None) };
}

fn with_screen(act: impl FnOnce(&mut Screen)) {
    SCREEN.with_borrow_mut(|screen| screen.as_mut().map(act));
}

struct Screen {
    commands: UnboundedSender<UiCommand>,
    app_id: String,
    /// What the window shows.
    state: PlayStateView,
    /// Not while the game runs.
    window: Option<PlayWindow>,
    /// Since when this kind of page is there.
    since: Instant,
    /// The player is done with it. The rest ends without a window.
    left: bool,
}

impl Screen {
    fn new(commands: UnboundedSender<UiCommand>, slug: &str) -> Self {
        Self {
            commands,
            app_id: entry_id(slug),
            state: PlayStateView::Checking,
            window: None,
            since: Instant::now(),
            left: false,
        }
    }

    fn show(&mut self, view: PlayView) {
        if self.left {
            return;
        }
        if view.state == PlayStateView::Running {
            if let Some(window) = self.window.take() {
                let _ = window.hide();
            }
        } else if let Err(e) = self.show_window(&view) {
            warn!("cannot show the window: {e}");
        }
        if discriminant(&self.state) != discriminant(&view.state) {
            self.since = Instant::now();
        }
        self.state = view.state;
    }

    fn show_window(&mut self, view: &PlayView) -> Result<(), PlatformError> {
        let window = match self.window.take() {
            Some(window) => window,
            None => new_window(&self.app_id)?,
        };
        window.set_game(view.title.as_str().into());
        window.set_page(page(view));
        window.show()?;
        self.window = Some(window);
        Ok(())
    }

    fn send(&self, command: UiCommand) {
        // Without the worker there is nothing left to wait for.
        if self.commands.send(command).is_err() {
            let _ = slint::quit_event_loop();
        }
    }

    fn play(&self, command: PlayCommand) {
        self.send(UiCommand::Play(command));
    }

    /// Then a click was meant for the button that was there before.
    fn is_new_page(&self) -> bool {
        self.since.elapsed() < DOUBLE_CLICK
    }

    fn leave(&mut self) {
        if self.left || !may_close(&self.state) {
            return;
        }
        self.left = true;
        if let Some(window) = &self.window {
            let _ = window.hide();
        }
        self.send(UiCommand::RequestQuit { force_stop: true });
    }
}

fn new_window(app_id: &str) -> Result<PlayWindow, PlatformError> {
    let window = PlayWindow::new()?;
    let _ = slint::set_xdg_app_id(app_id);
    window.on_button_clicked(|index| {
        with_screen(|screen| {
            if screen.is_new_page() {
                return;
            }
            let command = screen.state.commands().get(index as usize).copied();
            command.into_iter().for_each(|command| screen.play(command));
        });
    });
    window.on_card_clicked(|| {
        with_screen(|screen| match screen.state.commands().first() {
            _ if screen.is_new_page() => {}
            Some(command) => screen.play(*command),
            None => screen.leave(),
        });
    });
    window.on_enter_pressed(|| {
        with_screen(|screen| {
            let command = enter_action(&screen.state);
            command.into_iter().for_each(|command| screen.play(command));
        });
    });
    window.on_leave(|| with_screen(Screen::leave));
    window.window().on_close_requested(|| {
        with_screen(Screen::leave);
        // It is hidden already, unless it has to stay.
        CloseRequestResponse::KeepWindowShown
    });
    Ok(window)
}

/// An update that changes the game's files has to end first.
fn may_close(state: &PlayStateView) -> bool {
    !matches!(state, PlayStateView::Updating { job: Some(job), .. } if !job.can_cancel)
}

/// What Enter does. Never what cannot be cancelled.
fn enter_action(state: &PlayStateView) -> Option<PlayCommand> {
    match state {
        PlayStateView::Asking {
            room: Some(Room::OnlyInPlace { .. } | Room::TooLittle { .. }),
            ..
        } => Some(Action(PlayAction::PlayWithoutUpdate)),
        PlayStateView::Unfinished {
            room: Some(Room::OnlyInPlace { .. } | Room::TooLittle { .. }),
            ..
        } => None,
        PlayStateView::Asking { .. } | PlayStateView::Unfinished { .. } => Some(Update),
        PlayStateView::Problem { actions, .. } => actions.first().copied().map(Action),
        _ => None,
    }
}

/// Without the detail that nobody needs to decide something.
fn about(bytes: u64) -> String {
    let (mut size, mut unit) = (bytes as f64, "B");
    for larger in ["KiB", "MiB", "GiB"] {
        if size < 1000.0 {
            break;
        }
        (size, unit) = (size / 1024.0, larger);
    }
    let tenths = (size * 10.0).round() / 10.0;
    let size = if tenths < 10.0 { tenths } else { size.round() };
    format!("{size} {unit}")
}

fn size_text(size: Option<u64>, room: Option<Room>) -> String {
    let download = size.map(|size| format!("About {} to download", about(size)));
    match (download, room) {
        (
            _,
            Some(Room::TooLittle {
                required,
                available,
            }),
        ) => format!(
            "This update needs about {} of free disk space. {} are free.",
            about(required),
            about(available)
        ),
        (Some(download), Some(Room::OnlyInPlace { available })) => {
            format!("{download}, {} free", about(available))
        }
        (None, Some(Room::OnlyInPlace { available })) => format!("{} free", about(available)),
        (Some(download), _) => download,
        (None, _) => "The size of the update is not known".into(),
    }
}

fn button_label(state: &PlayStateView, command: PlayCommand) -> &'static str {
    let unfinished = matches!(state, PlayStateView::Unfinished { .. });
    match command {
        Skip => "Skip",
        Update | UpdateInPlace if unfinished => "Finish Update & Play",
        Update => "Update & Play",
        UpdateInPlace => "Update Directly",
        CancelAndPlay => "Cancel & Play",
        Action(PlayAction::TryAgain) => "Try Again",
        Action(PlayAction::PlayOffline) => "Play Offline",
        Action(PlayAction::PlayWithoutUpdate) => "Play Without It",
        Action(PlayAction::OpenNebula) => "Open GoG-Nebula",
    }
}

fn page(view: &PlayView) -> SlintPlayPage {
    let PlayView { title, state } = view;
    let only_in_place = |room: &Option<Room>| matches!(room, Some(Room::OnlyInPlace { .. }));
    let page = match state {
        PlayStateView::Checking => SlintPlayPage {
            heading: "Checking for updates...".into(),
            ..SlintPlayPage::default()
        },
        PlayStateView::Asking {
            version,
            size,
            room,
        } => {
            let (heading, text) = if only_in_place(room) {
                (
                    "An update is available, but there is little free disk space",
                    "It can still be updated by changing the game's files directly. This can't be cancelled, and the game can't be played until the update is finished.",
                )
            } else {
                ("An update is available", "")
            };
            SlintPlayPage {
                heading: heading.into(),
                version: version.as_str().into(),
                size: size_text(*size, *room).into(),
                text: text.into(),
                ..SlintPlayPage::default()
            }
        }
        PlayStateView::Unfinished { size, room } => {
            let text = if only_in_place(room) {
                "The game can't be played until the update is finished. There is little free disk space, so this changes the game's files directly and can't be cancelled."
            } else {
                "The game can't be played until the update is finished."
            };
            SlintPlayPage {
                heading: "The last update was not finished".into(),
                size: size_text(*size, *room).into(),
                text: text.into(),
                ..SlintPlayPage::default()
            }
        }
        PlayStateView::Updating { job, .. } => {
            let may_close = may_close(state);
            let page = SlintPlayPage {
                card: SlintPlayCard::Update,
                heading: format!("Updating {title}").into(),
                text: if may_close {
                    ""
                } else {
                    "This can't be cancelled."
                }
                .into(),
                can_cancel: may_close,
                ..SlintPlayPage::default()
            };
            match job {
                Some(job) => SlintPlayPage {
                    phase: job.phase_label.as_str().into(),
                    fraction_milli: job.progress_fraction_milli,
                    bytes_label: job.bytes_label.as_str().into(),
                    speed_label: job.speed_label.as_str().into(),
                    eta_label: job.eta_label.as_str().into(),
                    concurrency_label: job.concurrency_label.as_str().into(),
                    ..page
                },
                None => SlintPlayPage {
                    phase: "Loading your GOG library...".into(),
                    ..page
                },
            }
        }
        PlayStateView::Starting {
            phase,
            fraction_milli,
            percent,
        } => SlintPlayPage {
            card: SlintPlayCard::Launch,
            heading: format!("Starting {title}").into(),
            phase: phase.as_str().into(),
            fraction_milli: *fraction_milli,
            percent: percent.as_str().into(),
            ..SlintPlayPage::default()
        },
        PlayStateView::Running => SlintPlayPage::default(),
        PlayStateView::Problem { text, .. } => SlintPlayPage {
            heading: title.as_str().into(),
            text: text.as_str().into(),
            ..SlintPlayPage::default()
        },
    };
    if page.card != SlintPlayCard::None {
        let command = state.commands().first().copied();
        let label = command.map_or("Cancel", |command| button_label(state, command));
        return SlintPlayPage {
            card_action: label.into(),
            ..page
        };
    }
    let on_enter = enter_action(state);
    let buttons = state.commands().into_iter().map(|command| SlintPlayButton {
        label: button_label(state, command).into(),
        primary: on_enter == Some(command),
        danger: command == UpdateInPlace,
    });
    let is_problem = matches!(state, PlayStateView::Problem { .. });
    SlintPlayPage {
        buttons: ModelRc::new(VecModel::from_iter(buttons)),
        close_label: if is_problem { "Close" } else { "Cancel" }.into(),
        ..page
    }
}

/// Shows one game. It has no lists, covers or dialogs.
struct PlaySink {
    /// Missing on desktops that cannot show it.
    panel: Option<PanelHandle>,
}

impl UiSink for PlaySink {
    fn push_play(&self, view: PlayView) {
        let _ = slint::invoke_from_event_loop(move || with_screen(|screen| screen.show(view)));
    }

    fn push_social(&self, snapshot: SocialSnapshot) {
        if let Some(panel) = &self.panel {
            panel.show(snapshot.over_game);
        }
    }

    fn shows_over_games(&self) -> bool {
        self.panel.as_ref().is_some_and(PanelHandle::is_running)
    }

    fn push_banner(&self, banner: BannerMessage) {
        // Not the text, because it may name friends.
        info!(is_error = banner.is_error, "no place for a banner");
    }

    fn push_quit_ready(&self) {
        let _ = slint::invoke_from_event_loop(|| {
            let _ = slint::quit_event_loop();
        });
    }

    fn push_snapshot(&self, _: UiSnapshot) {}
    fn clear_search(&self) {}
    fn push_cover(&self, _: u64, _: Option<DecodedCover>) {}
    fn push_job(&self, _: Option<JobView>) {}
    fn push_proton(&self, _: Option<ProtonBannerView>) {}
    fn push_add_draft(&self, _: u64, _: AddDetection) {}
    fn push_launch_options(&self, _: LaunchOptionsDraft) {}
    fn push_runner_settings(&self, _: RunnerSettingsDraft) {}
    fn push_picked_path(&self, _: PickerTarget, _: PickContext, _: String) {}
    fn push_modal_error(&self, _: ModalKind, _: String) {}
    fn push_modal_closed(&self, _: ModalKind) {}
    fn push_login_busy(&self, _: bool) {}
    fn push_in_place_question(&self, _: InPlaceQuestion) {}
    fn push_confirm_close(&self) {}
    fn push_shutting_down(&self) {}
}

#[cfg(test)]
mod tests {
    use nebula_core::downloader::{DownloadPhase, DownloadProgress};
    use slint::platform::software_renderer::MinimalSoftwareWindow;
    use slint::platform::WindowEvent;
    use slint::{LogicalSize, Model};
    use tokio::sync::mpsc::UnboundedReceiver;

    use super::*;
    use crate::state::JobKind;
    use crate::ui_test::{click, draw, window_in_memory};

    const NAME: &str = "Baldur's Gate 3";
    const MIB: u64 = 1 << 20;
    const ONLY_IN_PLACE: Room = Room::OnlyInPlace {
        available: 8499 * MIB,
    };
    const TOO_LITTLE: Room = Room::TooLittle {
        required: 14 * 1024 * MIB,
        available: 8499 * MIB,
    };

    fn asking(size: Option<u64>, room: Option<Room>) -> PlayStateView {
        PlayStateView::Asking {
            version: "v2".into(),
            size,
            room,
        }
    }

    fn unfinished(room: Option<Room>) -> PlayStateView {
        PlayStateView::Unfinished { size: None, room }
    }

    fn updating(in_critical_phase: bool, can_play: bool) -> PlayStateView {
        let progress = DownloadProgress {
            phase: DownloadPhase::Downloading,
            in_critical_phase,
            ..DownloadProgress::default()
        };
        let (slug, title) = ("bg3".into(), NAME.into());
        let job = JobView::from_progress(slug, None, title, JobKind::Update, &progress, 0);
        PlayStateView::Updating {
            job: Some(job),
            can_play,
        }
    }

    fn syncing(can_play: bool) -> PlayStateView {
        PlayStateView::Updating {
            job: None,
            can_play,
        }
    }

    fn starting() -> PlayStateView {
        PlayStateView::Starting {
            phase: "Preparing Proton runtime...".into(),
            fraction_milli: 250,
            percent: "25%".into(),
        }
    }

    fn problem(actions: &[PlayAction]) -> PlayStateView {
        PlayStateView::Problem {
            text: "GOG cannot be reached.".into(),
            actions: actions.to_vec(),
        }
    }

    fn view(state: PlayStateView) -> PlayView {
        let title = NAME.into();
        PlayView { title, state }
    }

    #[test]
    fn test_closing_during_an_update() {
        for (state, may) in [
            (PlayStateView::Checking, true),
            (asking(None, None), true),
            (unfinished(None), true),
            (syncing(false), true),
            (updating(false, true), true),
            (updating(false, false), true),
            (updating(true, false), false),
            (starting(), true),
            (problem(&[]), true),
        ] {
            assert_eq!(may_close(&state), may, "{state:?}");
        }
    }

    #[test]
    fn test_button_of_a_card() {
        for (state, label) in [
            (updating(false, true), "Cancel & Play"),
            (syncing(true), "Cancel & Play"),
            (updating(false, false), "Cancel"),
            (updating(true, false), "Cancel"),
            (starting(), "Cancel"),
        ] {
            let page = page(&view(state.clone()));
            assert_eq!(page.card_action, label, "{state:?}");
        }
    }

    #[test]
    fn test_size_text() {
        for (mib, text) in [
            (120.0, "About 120 MiB to download"),
            (1536.0, "About 1.5 GiB to download"),
            (2048.0, "About 2 GiB to download"),
            (1023.9, "About 1 GiB to download"),
            (12.0 * 1024.0, "About 12 GiB to download"),
            (0.25, "About 256 KiB to download"),
        ] {
            let size = Some((mib * MIB as f64) as u64);
            assert_eq!(size_text(size, Some(Room::Enough)), text);
        }
        let unknown = "The size of the update is not known";
        assert_eq!(size_text(None, None), unknown);
        let size = Some(12 * 1024 * MIB);
        for (size, room, text) in [
            (
                size,
                ONLY_IN_PLACE,
                "About 12 GiB to download, 8.3 GiB free",
            ),
            (None, ONLY_IN_PLACE, "8.3 GiB free"),
            (
                size,
                TOO_LITTLE,
                "This update needs about 14 GiB of free disk space. 8.3 GiB are free.",
            ),
        ] {
            assert_eq!(size_text(size, Some(room)), text);
        }
    }

    #[test]
    fn test_enter_never_updates_in_place() {
        let without = Some(Action(PlayAction::PlayWithoutUpdate));
        for (state, command) in [
            (PlayStateView::Checking, None),
            (asking(None, None), Some(Update)),
            (asking(Some(1), Some(Room::Enough)), Some(Update)),
            (asking(Some(1), Some(ONLY_IN_PLACE)), without),
            (asking(Some(1), Some(TOO_LITTLE)), without),
            (unfinished(None), Some(Update)),
            (unfinished(Some(Room::Enough)), Some(Update)),
            (unfinished(Some(ONLY_IN_PLACE)), None),
            (unfinished(Some(TOO_LITTLE)), None),
            (updating(false, true), None),
            (starting(), None),
            (
                problem(&[PlayAction::TryAgain, PlayAction::PlayOffline]),
                Some(Action(PlayAction::TryAgain)),
            ),
            (problem(&[]), None),
        ] {
            assert_eq!(enter_action(&state), command, "{state:?}");
        }
    }

    /// Everything the player can read, with the main button in brackets.
    fn text_of(state: PlayStateView) -> String {
        let page = page(&view(state));
        let mut lines = vec![page.heading, page.version, page.size, page.text];
        lines.retain(|line| !line.is_empty());
        let mut buttons = vec![page.close_label.to_string()];
        buttons.extend(page.buttons.iter().map(|b| {
            assert!(!(b.primary && b.danger));
            match (b.primary, b.danger) {
                (true, _) => format!("[{}]", b.label),
                (_, true) => format!("!{}!", b.label),
                _ => b.label.into(),
            }
        }));
        lines.push(buttons.join(" | ").into());
        lines.join("\n")
    }

    #[test]
    fn test_pages_that_ask() {
        let size = Some(12 * 1024 * MIB);
        for (state, text) in [
            (
                PlayStateView::Checking,
                "Checking for updates...\nCancel | Skip",
            ),
            (
                asking(Some(120 * MIB), Some(Room::Enough)),
                "An update is available\nv2\nAbout 120 MiB to download\nCancel | Play Without It | [Update & Play]",
            ),
            (
                asking(size, Some(ONLY_IN_PLACE)),
                "An update is available, but there is little free disk space\nv2\nAbout 12 GiB to download, 8.3 GiB free\nIt can still be updated by changing the game's files directly. This can't be cancelled, and the game can't be played until the update is finished.\nCancel | [Play Without It] | !Update Directly!",
            ),
            (
                asking(size, Some(TOO_LITTLE)),
                "An update is available\nv2\nThis update needs about 14 GiB of free disk space. 8.3 GiB are free.\nCancel | [Play Without It] | Try Again",
            ),
            (
                unfinished(None),
                "The last update was not finished\nThe size of the update is not known\nThe game can't be played until the update is finished.\nCancel | [Finish Update & Play]",
            ),
            (
                unfinished(Some(ONLY_IN_PLACE)),
                "The last update was not finished\n8.3 GiB free\nThe game can't be played until the update is finished. There is little free disk space, so this changes the game's files directly and can't be cancelled.\nCancel | !Finish Update & Play!",
            ),
            (
                unfinished(Some(TOO_LITTLE)),
                "The last update was not finished\nThis update needs about 14 GiB of free disk space. 8.3 GiB are free.\nThe game can't be played until the update is finished.\nCancel | Try Again",
            ),
            (
                problem(&[PlayAction::TryAgain, PlayAction::PlayOffline]),
                "Baldur's Gate 3\nGOG cannot be reached.\nClose | Play Offline | [Try Again]",
            ),
            (
                problem(&[PlayAction::OpenNebula, PlayAction::PlayWithoutUpdate]),
                "Baldur's Gate 3\nGOG cannot be reached.\nClose | Play Without It | [Open GoG-Nebula]",
            ),
        ] {
            assert_eq!(text_of(state), text);
        }
        // GOG has builds without a name.
        let version = String::new();
        let no_name = PlayStateView::Asking {
            version,
            size: None,
            room: None,
        };
        assert_eq!(page(&view(no_name)).version, "");
    }

    #[test]
    fn test_pages_with_progress() {
        let page_of = |state| page(&view(state));
        let update = page_of(updating(false, true));
        assert_eq!(update.card, SlintPlayCard::Update);
        assert_eq!(update.heading, "Updating Baldur's Gate 3");
        assert_eq!(
            (update.phase.as_str(), update.can_cancel),
            ("Downloading", true)
        );
        assert_eq!(
            (update.card_action.as_str(), update.text.as_str()),
            ("Cancel & Play", "")
        );
        let critical = page_of(updating(true, false));
        assert!(!critical.can_cancel);
        assert_eq!(critical.text, "This can't be cancelled.");
        let sync = page_of(syncing(false));
        assert_eq!(sync.phase, "Loading your GOG library...");
        assert!(sync.can_cancel);
        let start = page_of(starting());
        assert_eq!(start.card, SlintPlayCard::Launch);
        assert_eq!(start.heading, "Starting Baldur's Gate 3");
        assert_eq!((start.percent.as_str(), start.fraction_milli), ("25%", 250));
        assert_eq!(start.card_action, "Cancel");
    }

    /// Runs `test` with a screen of its own, which Slint has one of per thread.
    fn on_screen(test: impl FnOnce(&mut UnboundedReceiver<UiCommand>) + Send + 'static) {
        on_drawn_screen(|_, sent| test(sent));
    }

    fn on_drawn_screen(
        test: impl FnOnce(&MinimalSoftwareWindow, &mut UnboundedReceiver<UiCommand>) + Send + 'static,
    ) {
        let run = || {
            let memory = window_in_memory();
            let (commands, mut sent) = unbounded_channel();
            SCREEN.set(Some(Screen::new(commands, "bg3")));
            test(&memory, &mut sent);
        };
        std::thread::spawn(run).join().unwrap();
    }

    fn show_state(state: PlayStateView) {
        with_screen(|screen| screen.show(view(state)));
    }

    fn window() -> Option<PlayWindow> {
        SCREEN.with_borrow(|screen| screen.as_ref()?.window.as_ref().map(|w| w.clone_strong()))
    }

    fn press(key: slint::platform::Key, held: bool) {
        let text: slint::SharedString = key.into();
        let event = match held {
            true => WindowEvent::KeyPressRepeated { text },
            false => WindowEvent::KeyPressed { text },
        };
        window().unwrap().window().dispatch_event(event);
    }

    fn close() {
        let window = window().unwrap();
        window.window().dispatch_event(WindowEvent::CloseRequested);
    }

    fn played(sent: &mut UnboundedReceiver<UiCommand>) -> Option<PlayCommand> {
        match sent.try_recv().ok()? {
            UiCommand::Play(command) => Some(command),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn test_buttons_and_enter_send_what_they_say() {
        use slint::platform::Key::Return;
        on_screen(|sent| {
            show_state(asking(None, None));
            wait_a_moment();
            window().unwrap().invoke_button_clicked(0);
            assert_eq!(played(sent), Some(Action(PlayAction::PlayWithoutUpdate)));
            window().unwrap().invoke_button_clicked(1);
            assert_eq!(played(sent), Some(Update));
            // Enter may still be held from starting this window.
            press(Return, true);
            assert_eq!(played(sent), None);
            press(Return, false);
            assert_eq!(played(sent), Some(Update));

            show_state(asking(None, Some(ONLY_IN_PLACE)));
            press(Return, false);
            assert_eq!(played(sent), Some(Action(PlayAction::PlayWithoutUpdate)));
            show_state(updating(false, true));
            press(Return, false);
            assert_eq!(played(sent), None);
        });
    }

    /// As if the page had been there for a while.
    fn wait_a_moment() {
        with_screen(|screen| screen.since -= Duration::from_secs(1));
    }

    #[test]
    fn test_clicks_reach_the_buttons() {
        const LEAVE: (f32, f32) = (52.0, 207.0);
        const LEFT: (f32, f32) = (250.0, 207.0);
        const RIGHT: (f32, f32) = (380.0, 207.0);
        const ON_CARD: (f32, f32) = (400.0, 42.0);
        let drawn = |memory: &MinimalSoftwareWindow, state| {
            show_state(state);
            wait_a_moment();
            memory.set_size(LogicalSize::new(460.0, 240.0));
            // Next to the button's text.
            draw(memory)[460 * 42 + 376]
        };
        on_drawn_screen(move |memory, sent| {
            drawn(memory, asking(None, Some(ONLY_IN_PLACE)));
            click(memory, LEFT);
            assert_eq!(played(sent), Some(Action(PlayAction::PlayWithoutUpdate)));
            click(memory, RIGHT);
            assert_eq!(played(sent), Some(UpdateInPlace));
            let can_cancel = drawn(memory, updating(false, false));
            assert_ne!(drawn(memory, updating(true, false)), can_cancel);
            click(memory, ON_CARD);
            assert!(sent.try_recv().is_err());
            drawn(memory, updating(false, true));
            click(memory, ON_CARD);
            assert_eq!(played(sent), Some(CancelAndPlay));
            drawn(memory, starting());
            click(memory, ON_CARD);
            assert!(!window().unwrap().window().is_visible());
        });
        on_drawn_screen(move |memory, _| {
            drawn(memory, asking(None, None));
            click(memory, LEAVE);
            assert!(!window().unwrap().window().is_visible());
        });
    }

    /// "Cancel" of the next card is where "Cancel & Play" was.
    #[test]
    fn test_double_click_does_not_cancel_the_game() {
        on_screen(|sent| {
            show_state(updating(false, true));
            wait_a_moment();
            window().unwrap().invoke_card_clicked();
            assert_eq!(played(sent), Some(CancelAndPlay));
            show_state(starting());
            window().unwrap().invoke_card_clicked();
            assert!(window().unwrap().window().is_visible());
            assert!(sent.try_recv().is_err());

            wait_a_moment();
            // Progress is not a new page.
            show_state(starting());
            window().unwrap().invoke_card_clicked();
            assert!(!window().unwrap().window().is_visible());
        });
    }

    /// The last button of each page is in the same place.
    #[test]
    fn test_click_for_the_page_before_does_nothing() {
        on_screen(|sent| {
            show_state(asking(None, Some(TOO_LITTLE)));
            wait_a_moment();
            window().unwrap().invoke_button_clicked(1);
            assert_eq!(played(sent), Some(Action(PlayAction::TryAgain)));
            show_state(PlayStateView::Checking);
            window().unwrap().invoke_button_clicked(0);
            assert_eq!(played(sent), None, "Skip");
            wait_a_moment();
            show_state(asking(None, None));
            window().unwrap().invoke_button_clicked(1);
            assert_eq!(played(sent), None, "Update & Play");
            wait_a_moment();
            window().unwrap().invoke_button_clicked(1);
            assert_eq!(played(sent), Some(Update));
        });
    }

    #[test]
    fn test_window_shows_the_size_and_the_warning() {
        on_drawn_screen(|memory, _| {
            let question = asking(Some(12 * 1024 * MIB), Some(ONLY_IN_PLACE));
            show_state(question.clone());
            memory.set_size(LogicalSize::new(460.0, 240.0));
            let drawn = |page| {
                window().unwrap().set_page(page);
                draw(memory)
            };
            let whole = page(&view(question));
            let picture = drawn(whole.clone());
            assert!(drawn(whole.clone()) == picture);
            let no_size = SlintPlayPage {
                size: "".into(),
                ..whole.clone()
            };
            assert!(drawn(no_size) != picture);
            let no_warning = SlintPlayPage {
                text: "".into(),
                ..whole
            };
            assert!(drawn(no_warning) != picture);
        });
    }

    #[test]
    fn test_leaving_hides_the_window_at_once() {
        use slint::platform::Key::Escape;
        on_screen(|sent| {
            show_state(updating(true, false));
            press(Escape, false);
            close();
            assert!(window().unwrap().window().is_visible());
            assert!(sent.try_recv().is_err());

            // This card has no other way out.
            show_state(starting());
            wait_a_moment();
            window().unwrap().invoke_card_clicked();
            assert!(!window().unwrap().window().is_visible());
            let quit = sent.try_recv().unwrap();
            assert!(matches!(quit, UiCommand::RequestQuit { force_stop: true }));

            show_state(problem(&[]));
            assert!(!window().unwrap().window().is_visible());
        });
        on_screen(|sent| {
            show_state(asking(None, None));
            press(Escape, false);
            assert!(!window().unwrap().window().is_visible());
            assert!(sent.try_recv().is_ok());
        });
        on_screen(|sent| {
            show_state(updating(false, true));
            close();
            assert!(!window().unwrap().window().is_visible());
            assert!(sent.try_recv().is_ok());
        });
    }

    #[test]
    fn test_window_goes_when_the_game_runs() {
        on_screen(|_| {
            show_state(starting());
            assert!(window().unwrap().window().is_visible());
            assert_eq!(window().unwrap().get_game(), NAME);
            show_state(PlayStateView::Running);
            assert!(window().is_none());
            // umu can give up later than Nebula thinks.
            show_state(problem(&[]));
            assert!(window().unwrap().window().is_visible());
        });
    }
}
