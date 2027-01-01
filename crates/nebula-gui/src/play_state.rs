//! What the small window for one game shows. Views and texts only, no I/O.

use nebula_core::auth::is_terminal_auth_error;
use nebula_core::downloader::Room;
use nebula_core::error::NebulaError;

use crate::state::JobView;

use self::PlayAction::{OpenNebula, PlayOffline, PlayWithoutUpdate, TryAgain};

/// For the window's title while the game's name is not known.
pub const NEBULA: &str = "GoG-Nebula";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlayAction {
    TryAgain,
    PlayOffline,
    PlayWithoutUpdate,
    /// The main window.
    OpenNebula,
}

/// What the player clicked in the window for one game.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlayCommand {
    /// Not to wait for GOG any longer.
    Skip,
    Update,
    /// Update by changing the game's files directly.
    UpdateInPlace,
    /// Stop the update and start the installed version.
    CancelAndPlay,
    Action(PlayAction),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlayStateView {
    Checking,
    /// `room` is `None` if the size is not known.
    Asking {
        version: String,
        size: Option<u64>,
        room: Option<Room>,
    },
    /// The game can only be played after its update.
    Unfinished {
        size: Option<u64>,
        room: Option<Room>,
    },
    /// Without a job while the library is synced.
    Updating {
        job: Option<JobView>,
        /// Cancelling starts the installed version.
        can_play: bool,
    },
    Starting {
        phase: String,
        fraction_milli: i32,
        /// Empty while nobody knows how much is done.
        percent: String,
    },
    Running,
    /// "Close" is always there as well.
    Problem {
        text: String,
        actions: Vec<PlayAction>,
    },
}

impl PlayStateView {
    /// What the player can click, the main one last. All else is for a state that
    /// is over.
    pub fn commands(&self) -> Vec<PlayCommand> {
        use PlayCommand::{Action, CancelAndPlay, Skip, Update, UpdateInPlace};
        let update = |room: &Option<Room>| match room {
            None | Some(Room::Enough) => Update,
            Some(Room::OnlyInPlace { .. }) => UpdateInPlace,
            Some(Room::TooLittle { .. }) => Action(TryAgain),
        };
        match self {
            Self::Checking => vec![Skip],
            Self::Asking { room, .. } => vec![Action(PlayWithoutUpdate), update(room)],
            Self::Unfinished { room, .. } => vec![update(room)],
            Self::Updating { can_play: true, .. } => vec![CancelAndPlay],
            Self::Updating { .. } | Self::Starting { .. } | Self::Running => Vec::new(),
            Self::Problem { actions, .. } => actions.iter().rev().copied().map(Action).collect(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlayView {
    /// The game's name.
    pub title: String,
    pub state: PlayStateView,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Problem {
    pub text: String,
    pub actions: Vec<PlayAction>,
}

impl Problem {
    fn new(text: impl Into<String>, actions: &[PlayAction]) -> Self {
        let (text, actions) = (text.into(), actions.to_vec());
        Self { text, actions }
    }
}

pub fn settings_problem() -> Problem {
    let text = "The settings of GoG-Nebula could not be read.";
    Problem::new(text, &[OpenNebula])
}

/// Why the game did not start.
pub fn start_problem(name: &str, error: &NebulaError) -> Problem {
    if let Some(problem) = problem_of_game(name, error) {
        return problem;
    }
    match error {
        e if is_terminal_auth_error(e) => {
            let text = "Sign in to GOG to play online.";
            Problem::new(text, &[PlayOffline, OpenNebula])
        }
        NebulaError::Http(_) | NebulaError::AuthHttp { status: 500.., .. } => {
            Problem::new("GOG cannot be reached.", &[TryAgain, PlayOffline])
        }
        NebulaError::PortInUse(_) => {
            let text = "Another online game or GOG Galaxy is running.";
            Problem::new(text, &[TryAgain, PlayOffline])
        }
        // Their own texts are for the main window and for config.toml.
        NebulaError::UmuNotFound { .. } => {
            let text = "umu-run, which starts Windows games, was not found. Install umu-launcher 1.4 or newer, or set its path in the settings of GoG-Nebula.";
            Problem::new(text, &[TryAgain, OpenNebula])
        }
        NebulaError::RunnerGaveUp => {
            let text = "umu-run stopped before the game started. If Proton or the Steam Runtime is not installed yet, connect to the internet, open GoG-Nebula, press Updates to download GE-Proton, and try again. Otherwise check the Proton version in its settings.";
            Problem::new(text, &[TryAgain, OpenNebula])
        }
        e => Problem::new(e.to_string(), &[TryAgain, OpenNebula]),
    }
}

/// The game ended before it ran.
pub fn exit_problem(name: &str, code: i32) -> Problem {
    let text = format!("{name} closed before it started (code {code}).");
    Problem::new(text, &[TryAgain, OpenNebula])
}

/// `can_play`: the files are still those of the installed version.
pub fn update_problem(name: &str, error: &NebulaError, can_play: bool) -> Problem {
    let mut problem = problem_of_game(name, error).unwrap_or_else(|| match error {
        e if is_terminal_auth_error(e) => {
            Problem::new(format!("Sign in to GOG to update {name}."), &[OpenNebula])
        }
        NebulaError::NotOwned { .. } => {
            Problem::new(format!("{name} isn't in your GOG library."), &[OpenNebula])
        }
        // Its own text names the game as in config.toml.
        NebulaError::BuildNotFound(_) => Problem::new(
            format!("The update failed: GOG offers no version of {name} for this system."),
            &[TryAgain],
        ),
        e => Problem::new(format!("The update failed: {e}"), &[TryAgain]),
    });
    if can_play && !matches!(error, NebulaError::GameBusy { .. }) {
        problem.actions.push(PlayWithoutUpdate);
    }
    problem
}

/// What keeps the game from being played as well as from being updated.
fn problem_of_game(name: &str, error: &NebulaError) -> Option<Problem> {
    Some(match error {
        NebulaError::GameBusy { .. } => {
            Problem::new(format!("{name} is running or being updated."), &[])
        }
        NebulaError::GameNotFound(_) => {
            Problem::new("This game is no longer in GoG-Nebula.", &[OpenNebula])
        }
        // Said only if the game's program was found.
        NebulaError::PrefixNotFound { .. } => Problem::new(
            format!("The Wine prefix of {name} was not found. Choose a folder for it in the game's Launch Options in GoG-Nebula."),
            &[OpenNebula],
        ),
        NebulaError::InstallDirNotFound { .. }
        | NebulaError::InvalidPath {
            field: "exe" | "working_dir" | "install_dir",
            ..
        } => Problem::new(
            format!("The files of {name} were not found."),
            &[OpenNebula],
        ),
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const NAME: &str = "Baldur's Gate 3";
    const SLUG: &str = "bg3-slug";

    async fn no_network() -> NebulaError {
        let answer = reqwest::get("http://127.0.0.1:1").await;
        NebulaError::Http(answer.unwrap_err())
    }

    fn auth_http(status: u16) -> NebulaError {
        let message = "no".into();
        NebulaError::AuthHttp { status, message }
    }

    fn bad_path(field: &'static str) -> NebulaError {
        let path = "/games/bg3".into();
        NebulaError::InvalidPath { field, path }
    }

    fn no_folder() -> NebulaError {
        NebulaError::InstallDirNotFound {
            slug: SLUG.into(),
            depth: 3,
            exe: "/games/bg3".into(),
        }
    }

    fn corrupt_sign_in() -> NebulaError {
        NebulaError::CorruptAuthFile {
            path: "/auth.json".into(),
            reason: "no".into(),
        }
    }

    fn busy() -> NebulaError {
        NebulaError::GameBusy { name: NAME.into() }
    }

    fn check(what: &str, problem: &Problem, text: &str, actions: &[PlayAction]) {
        assert_eq!(problem.text, text, "{what}");
        assert_eq!(problem.actions, actions, "{what}");
        assert!(!problem.text.contains(SLUG), "{what}");
        assert!(!problem.text.contains('`'), "{what}");
    }

    #[test]
    fn test_each_state_has_its_commands() {
        use PlayCommand::{Action, CancelAndPlay, Skip, Update, UpdateInPlace};
        let only_in_place = Some(Room::OnlyInPlace { available: 1 });
        let too_little = Some(Room::TooLittle {
            required: 2,
            available: 1,
        });
        let asking = |room| PlayStateView::Asking {
            version: "v2".into(),
            size: None,
            room,
        };
        let unfinished = |room| PlayStateView::Unfinished { size: None, room };
        let updating = |can_play| PlayStateView::Updating {
            job: None,
            can_play,
        };
        let starting = PlayStateView::Starting {
            phase: String::new(),
            fraction_milli: 0,
            percent: String::new(),
        };
        let problem = |actions: &[PlayAction]| PlayStateView::Problem {
            text: String::new(),
            actions: actions.to_vec(),
        };
        let without = Action(PlayWithoutUpdate);
        let cases: &[(PlayStateView, &[PlayCommand])] = &[
            (PlayStateView::Checking, &[Skip]),
            (asking(None), &[without, Update]),
            (asking(Some(Room::Enough)), &[without, Update]),
            (asking(only_in_place), &[without, UpdateInPlace]),
            (asking(too_little), &[without, Action(TryAgain)]),
            (unfinished(None), &[Update]),
            (unfinished(Some(Room::Enough)), &[Update]),
            (unfinished(only_in_place), &[UpdateInPlace]),
            (unfinished(too_little), &[Action(TryAgain)]),
            (updating(true), &[CancelAndPlay]),
            (updating(false), &[]),
            (starting, &[]),
            (PlayStateView::Running, &[]),
            (problem(&[]), &[]),
            (
                problem(&[TryAgain, PlayOffline]),
                &[Action(PlayOffline), Action(TryAgain)],
            ),
        ];
        for (state, commands) in cases {
            assert_eq!(state.commands(), *commands, "{state:?}");
        }
    }

    #[tokio::test]
    async fn test_problems_offer_the_right_way_out() {
        let sign_in = "Sign in to GOG to play online.";
        let unreachable = "GOG cannot be reached.";
        let missing = "The files of Baldur's Gate 3 were not found.";
        let is_busy = "Baldur's Gate 3 is running or being updated.";
        let gone = "This game is no longer in GoG-Nebula.";
        let on_start: &[(NebulaError, &str, &[PlayAction])] = &[
            (
                NebulaError::NotLoggedIn,
                sign_in,
                &[PlayOffline, OpenNebula],
            ),
            (corrupt_sign_in(), sign_in, &[PlayOffline, OpenNebula]),
            (auth_http(401), sign_in, &[PlayOffline, OpenNebula]),
            (no_network().await, unreachable, &[TryAgain, PlayOffline]),
            (auth_http(503), unreachable, &[TryAgain, PlayOffline]),
            (
                NebulaError::PortInUse("127.0.0.1:9977".parse().unwrap()),
                "Another online game or GOG Galaxy is running.",
                &[TryAgain, PlayOffline],
            ),
            (busy(), is_busy, &[]),
            (NebulaError::GameNotFound(SLUG.into()), gone, &[OpenNebula]),
            (bad_path("exe"), missing, &[OpenNebula]),
            (
                NebulaError::PrefixNotFound {
                    path: "/gone".into(),
                },
                "The Wine prefix of Baldur's Gate 3 was not found. Choose a folder for it in the game's Launch Options in GoG-Nebula.",
                &[OpenNebula],
            ),
            (bad_path("working_dir"), missing, &[OpenNebula]),
            (no_folder(), missing, &[OpenNebula]),
            (
                NebulaError::UmuNotFound {
                    path: "umu-run".into(),
                },
                "umu-run, which starts Windows games, was not found. Install umu-launcher 1.4 or newer, or set its path in the settings of GoG-Nebula.",
                &[TryAgain, OpenNebula],
            ),
            (
                NebulaError::RunnerGaveUp,
                "umu-run stopped before the game started. If Proton or the Steam Runtime is not installed yet, connect to the internet, open GoG-Nebula, press Updates to download GE-Proton, and try again. Otherwise check the Proton version in its settings.",
                &[TryAgain, OpenNebula],
            ),
            (
                NebulaError::ProtonLocked,
                "Proton is already being installed",
                &[TryAgain, OpenNebula],
            ),
        ];
        for (error, text, actions) in on_start {
            let problem = start_problem(NAME, error);
            check(&format!("start: {error:?}"), &problem, text, actions);
        }

        let sign_in = "Sign in to GOG to update Baldur's Gate 3.";
        let on_update: &[(NebulaError, &str, &[PlayAction], bool)] = &[
            (NebulaError::NotLoggedIn, sign_in, &[OpenNebula], true),
            (auth_http(401), sign_in, &[OpenNebula], true),
            (busy(), is_busy, &[], false),
            (
                NebulaError::NotOwned { name: NAME.into() },
                "Baldur's Gate 3 isn't in your GOG library.",
                &[OpenNebula],
                true,
            ),
            (
                NebulaError::DamagedDownload,
                "The update failed: The download is damaged. Try again",
                &[TryAgain],
                true,
            ),
            (
                NebulaError::BuildNotFound(format!("no build found for {SLUG}")),
                "The update failed: GOG offers no version of Baldur's Gate 3 for this system.",
                &[TryAgain],
                true,
            ),
            (no_folder(), missing, &[OpenNebula], true),
        ];
        for (error, text, actions, playable) in on_update {
            let what = format!("update: {error:?}");
            check(&what, &update_problem(NAME, error, false), text, actions);
            let mut actions = actions.to_vec();
            if *playable {
                actions.push(PlayWithoutUpdate);
            }
            check(&what, &update_problem(NAME, error, true), text, &actions);
        }

        check(
            "exit",
            &exit_problem(NAME, 3),
            "Baldur's Gate 3 closed before it started (code 3).",
            &[TryAgain, OpenNebula],
        );
        check(
            "settings",
            &settings_problem(),
            "The settings of GoG-Nebula could not be read.",
            &[OpenNebula],
        );
    }
}
