//! What can be done about a friend's open game session, whether they sent an
//! invite to it or their status shows it.

use std::collections::HashMap;

use nebula_core::launcher::join_arguments;
use nebula_core::redacted::RedactedString;
use nebula_core::social::games::KnownGames;

use crate::state::{job_matches_game, JobRef};

/// A friend's game session.
pub struct JoinTarget<'a> {
    pub client_id: &'a str,
    /// The game's GOG product ID.
    pub game_id: Option<&'a str>,
}

/// How a running game can be reached.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GameRun {
    /// Online in the GOG session on screen.
    Online,
    /// The same, but it has not signed in to GOG, or has disconnected.
    NotConnected,
    Offline,
    /// It was told to stop.
    Closing,
}

/// What decides whether a session can be joined.
pub struct JoinContext<'a> {
    pub known: KnownGames<'a>,
    /// The running games by slug.
    pub running: HashMap<&'a str, GameRun>,
    pub job: Option<JobRef>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JoinAction {
    /// The game runs.
    Join {
        slug: String,
    },
    LaunchAndJoin {
        slug: String,
    },
    /// Not now, and why.
    Disabled(&'static str),
    /// It is not installed.
    ViewInLibrary {
        game_id: String,
    },
    NotOwned,
}

/// The button for something that can be done with a friend and a game.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ActionView {
    /// Empty if there is nothing to click.
    pub label: &'static str,
    /// Why it cannot be done.
    pub hint: &'static str,
    pub enabled: bool,
}

impl JoinAction {
    pub fn view(&self) -> ActionView {
        let button = |label, enabled| ActionView {
            label,
            hint: "",
            enabled,
        };
        match self {
            Self::Join { .. } => button("Join Game", true),
            Self::LaunchAndJoin { .. } => button("Launch & Join", true),
            Self::Disabled(hint) => ActionView {
                hint,
                ..button("Join Game", false)
            },
            Self::ViewInLibrary { .. } => button("View in Library", true),
            Self::NotOwned => ActionView {
                hint: "Not in your library",
                ..button("", false)
            },
        }
    }
}

pub fn resolve_join(target: &JoinTarget<'_>, ctx: &JoinContext<'_>) -> JoinAction {
    let copies = ctx.known.copies(Some(target.client_id), target.game_id);
    let running = copies
        .iter()
        .find(|(slug, _)| ctx.running.contains_key(slug));
    let Some(&(slug, game)) = running.or(copies.first()) else {
        return match target.game_id {
            Some(id) if ctx.known.owned(id).is_some() => {
                let game_id = id.to_string();
                JoinAction::ViewInLibrary { game_id }
            }
            Some(_) if ctx.known.library.is_some() => JoinAction::NotOwned,
            // It may be owned all the same.
            _ => JoinAction::Disabled("Not found among your installed games"),
        };
    };
    let slug = slug.to_string();
    let job = ctx.job.as_ref();
    match ctx.running.get(slug.as_str()) {
        Some(GameRun::Online) => JoinAction::Join { slug },
        Some(GameRun::NotConnected) => JoinAction::Disabled("The game is not connected to GOG yet"),
        Some(GameRun::Closing) => JoinAction::Disabled("The game is closing"),
        Some(GameRun::Offline) => JoinAction::Disabled("Stop the current session to join online"),
        None if !ctx.running.is_empty() => JoinAction::Disabled("Another game is running"),
        None if job.is_some_and(|j| job_matches_game(j, Some(&slug), game.gog_id.as_deref())) => {
            JoinAction::Disabled("The game is being updated or verified")
        }
        None => JoinAction::LaunchAndJoin { slug },
    }
}

/// Whether a friend's `code` for a session looks like nothing but the ID of a
/// lobby, so that a game can be started with it unseen.
///
/// GOG leaves the text to each game, and the launcher passes every word of it as
/// an argument, so a friend could send any launch option.
pub fn is_plain_code(code: &RedactedString) -> bool {
    /// The one ID seen so far, from Baldur's Gate 3, has 18 digits.
    const LONG_NUMBER: usize = 16;
    let is_plain_word = |word: &str| {
        let allowed = |c: char| c.is_ascii_alphanumeric() || "+-_=".contains(c);
        let digits = word.bytes().rev().take_while(u8::is_ascii_digit).count();
        word.chars().all(allowed) && digits >= LONG_NUMBER
    };
    let words: Vec<&str> = join_arguments(code).collect();
    match words[..] {
        [word] => is_plain_word(word),
        ["+connect_lobby", id] => is_plain_word(id) && id.bytes().all(|b| b.is_ascii_digit()),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::PathBuf;

    use nebula_core::config::{GameConfig, GameOs};
    use nebula_core::library::{LibraryCache, OwnedGame};

    use super::*;
    use crate::state::{sample_game, JobKind};

    /// The game `g1` with the product ID `900` signs in as `555`. The library
    /// also has `901`, which is not installed.
    struct Known {
        games: BTreeMap<String, GameConfig>,
        client_ids: HashMap<String, String>,
        library: LibraryCache,
    }

    impl Known {
        fn new() -> Self {
            let game = |name, id| sample_game(name, Some(id), GameOs::Linux, PathBuf::new());
            let owned = |id| OwnedGame {
                id,
                title: String::new(),
                slug: String::new(),
                image: None,
                works_on: Default::default(),
                dlc_count: 0,
            };
            Self {
                games: BTreeMap::from([
                    ("g1".into(), game("Game One", "900")),
                    ("g2".into(), game("Game Two", "902")),
                ]),
                client_ids: HashMap::from([("g1".into(), "555".into())]),
                library: LibraryCache {
                    synced_at: 1,
                    user_id: None,
                    games: vec![owned(900), owned(901)],
                    owned_ids: vec![],
                },
            }
        }

        fn context(&self) -> JoinContext<'_> {
            JoinContext {
                known: KnownGames {
                    configured: &self.games,
                    client_ids: &self.client_ids,
                    library: Some(&self.library),
                },
                running: HashMap::new(),
                job: None,
            }
        }
    }

    fn resolve(client_id: &str, game_id: Option<&str>, ctx: &JoinContext<'_>) -> JoinAction {
        let target = JoinTarget { client_id, game_id };
        resolve_join(&target, ctx)
    }

    fn launch(slug: &str) -> JoinAction {
        JoinAction::LaunchAndJoin { slug: slug.into() }
    }

    #[test]
    fn test_game_is_found_by_client_id_and_then_by_product_id() {
        let known = Known::new();
        let ctx = known.context();
        assert_eq!(resolve("555", None, &ctx), launch("g1"));
        assert_eq!(resolve("555", Some("902"), &ctx), launch("g1"));
        assert_eq!(resolve("777", Some("902"), &ctx), launch("g2"));
    }

    #[test]
    fn test_running_game_joins_only_in_the_session_on_screen() {
        let known = Known::new();
        let mut ctx = known.context();
        ctx.running.insert("g1", GameRun::Online);
        let join = JoinAction::Join { slug: "g1".into() };
        assert_eq!(resolve("555", None, &ctx), join);
        ctx.running.insert("g1", GameRun::NotConnected);
        let too_early = JoinAction::Disabled("The game is not connected to GOG yet");
        assert_eq!(resolve("555", None, &ctx), too_early);
        ctx.running.insert("g1", GameRun::Offline);
        let stop_first = JoinAction::Disabled("Stop the current session to join online");
        assert_eq!(resolve("555", None, &ctx), stop_first);
    }

    #[test]
    fn test_of_two_copies_of_a_game_the_running_one_joins() {
        let mut known = Known::new();
        let copy = known.games["g1"].clone();
        known.games.insert("g1-windows".into(), copy);
        // Both are known by their client ID, then by their product ID only.
        known.client_ids.insert("g1-windows".into(), "555".into());
        for client_id in ["555", "777"] {
            let mut ctx = known.context();
            assert_eq!(resolve(client_id, Some("900"), &ctx), launch("g1"));
            ctx.running.insert("g1-windows", GameRun::Online);
            let slug = "g1-windows".into();
            let join = JoinAction::Join { slug };
            assert_eq!(resolve(client_id, Some("900"), &ctx), join);
        }
    }

    #[test]
    fn test_launch_waits_for_other_games_and_jobs() {
        let known = Known::new();
        let mut ctx = known.context();
        ctx.running.insert("g2", GameRun::Online);
        let other = JoinAction::Disabled("Another game is running");
        assert_eq!(resolve("555", None, &ctx), other);

        let mut ctx = known.context();
        let job = |slug: &str| {
            Some(JobRef {
                slug: slug.into(),
                gog_id: None,
                kind: JobKind::Update,
            })
        };
        ctx.job = job("g1");
        assert!(matches!(
            resolve("555", None, &ctx),
            JoinAction::Disabled(_)
        ));
        ctx.job = job("g2");
        assert_eq!(resolve("555", None, &ctx), launch("g1"));
    }

    #[test]
    fn test_codes_of_real_games_are_plain() {
        for code in [
            // Baldur's Gate 3.
            "109775243012345678",
            // The guide to GOG's SDK, and Stardew Valley.
            "-connect-lobby-109775243012345678",
            // GOG's demo for C++, and its tutorial for Unity.
            "+connect_109775243012345678",
            "--JoinLobby=109775243012345678",
            "+connect_lobby 109775243012345678",
        ] {
            assert!(is_plain_code(&code.to_string().into()), "{code}");
        }
    }

    #[test]
    fn test_other_launch_options_are_not_plain() {
        for code in [
            "",
            " ",
            "lobby",
            "-batchmode",
            "-logFile save.dat",
            r"-logFile Z:\home\you\.bashrc",
            "-logFile 109775243012345678",
            "-logFile=/tmp/109775243012345678",
            "-logFile=..109775243012345678",
            r"-logFile=Z:\109775243012345678",
            // Not at the end, or too short for an ID.
            "109775243012345678-batchmode",
            "-screen-width=100000",
            "-seed=109775243012345",
            "+connect_lobby 7",
            "+connect_lobby -109775243012345678",
            "+connect_lobby 109775243012345678 -batchmode",
            "-batchmode +connect_lobby 109775243012345678",
            "-batchmode 109775243012345678",
            // Digits and letters of other scripts.
            "\u{661}09775243012345678\u{661}",
            "\u{451}109775243012345678",
        ] {
            assert!(!is_plain_code(&code.to_string().into()), "{code}");
        }
    }

    #[test]
    fn test_game_that_is_not_installed() {
        let known = Known::new();
        let mut ctx = known.context();
        let view = JoinAction::ViewInLibrary {
            game_id: "901".into(),
        };
        assert_eq!(resolve("777", Some("901"), &ctx), view);
        assert_eq!(resolve("777", Some("999"), &ctx), JoinAction::NotOwned);
        // Nobody knows whether it is owned.
        let unknown = || JoinAction::Disabled("Not found among your installed games");
        assert_eq!(resolve("777", None, &ctx), unknown());
        // It can be looked at whatever else goes on.
        ctx.running.insert("g2", GameRun::Online);
        assert_eq!(resolve("777", Some("901"), &ctx), view);
        ctx.known.library = None;
        assert_eq!(resolve("777", Some("901"), &ctx), unknown());
    }
}
