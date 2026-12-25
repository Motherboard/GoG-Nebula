//! What can be done about a friend's open game session, whether they sent an
//! invite to it or their status shows it.

use std::collections::{BTreeMap, HashMap};

use nebula_core::config::GameConfig;
use nebula_core::library::LibraryCache;

use crate::state::{job_matches_game, JobRef};

/// A friend's game session.
pub struct JoinTarget<'a> {
    pub user_id: &'a str,
    pub client_id: &'a str,
    /// The game's GOG product ID.
    pub game_id: Option<&'a str>,
}

/// The join under way.
pub struct ActiveJoin<'a> {
    pub slug: &'a str,
    /// The friend it joins.
    pub user_id: &'a str,
    /// The game has not signed in yet.
    pub waiting: bool,
}

/// How a running game can be reached.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GameRun {
    /// Online in the GOG session on screen.
    Online,
    Offline,
    /// It was told to stop.
    Closing,
}

/// What decides whether a session can be joined.
pub struct JoinContext<'a> {
    pub games: &'a BTreeMap<String, GameConfig>,
    /// What the installed games sign in with, by slug.
    pub client_ids: &'a HashMap<String, String>,
    pub library: Option<&'a LibraryCache>,
    /// The running games by slug.
    pub running: HashMap<&'a str, GameRun>,
    pub job: Option<JobRef>,
    pub active: Option<ActiveJoin<'a>>,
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
    /// This is the join under way.
    Waiting(&'static str),
    /// Not now, and why.
    Disabled(&'static str),
    /// It is not installed.
    ViewInLibrary {
        game_id: String,
    },
    NotOwned,
}

/// The button for a session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JoinView {
    /// Empty if there is nothing to click.
    pub label: &'static str,
    /// Why it cannot be joined.
    pub hint: &'static str,
    pub enabled: bool,
}

impl JoinAction {
    pub fn view(&self) -> JoinView {
        let button = |label, enabled| JoinView {
            label,
            hint: "",
            enabled,
        };
        match self {
            Self::Join { .. } => button("Join Game", true),
            Self::LaunchAndJoin { .. } => button("Launch & Join", true),
            Self::Waiting(label) => button(label, false),
            Self::Disabled(hint) => JoinView {
                hint,
                ..button("Join Game", false)
            },
            Self::ViewInLibrary { .. } => button("View in Library", true),
            Self::NotOwned => JoinView {
                hint: "Not in your library",
                ..button("", false)
            },
        }
    }
}

pub fn resolve_join(target: &JoinTarget<'_>, ctx: &JoinContext<'_>) -> JoinAction {
    let Some((slug, game)) = installed_game(target, ctx) else {
        let game_id = target.game_id.filter(|id| {
            let owned = ctx.library.iter().flat_map(|l| &l.games);
            id.parse::<u64>()
                .is_ok_and(|id| owned.map(|g| g.id).any(|o| o == id))
        });
        return game_id.map_or(JoinAction::NotOwned, |id| JoinAction::ViewInLibrary {
            game_id: id.to_string(),
        });
    };
    if let Some(active) = &ctx.active {
        let is_this = active.slug == slug && active.user_id == target.user_id;
        return match (is_this, active.waiting) {
            (true, true) => JoinAction::Waiting("Launching & joining..."),
            (true, false) => JoinAction::Waiting("Joining..."),
            (false, _) => JoinAction::Disabled("Another join is under way"),
        };
    }
    let slug = slug.to_string();
    let job = ctx.job.as_ref();
    match ctx.running.get(slug.as_str()) {
        Some(GameRun::Online) => JoinAction::Join { slug },
        Some(GameRun::Closing) => JoinAction::Disabled("The game is closing"),
        Some(GameRun::Offline) => JoinAction::Disabled("Stop the current session to join online"),
        None if !ctx.running.is_empty() => JoinAction::Disabled("Another game is running"),
        None if job.is_some_and(|j| job_matches_game(j, Some(&slug), game.gog_id.as_deref())) => {
            JoinAction::Disabled("The game is being updated or verified")
        }
        None => JoinAction::LaunchAndJoin { slug },
    }
}

fn installed_game<'a>(
    target: &JoinTarget<'_>,
    ctx: &JoinContext<'a>,
) -> Option<(&'a str, &'a GameConfig)> {
    let games = || ctx.games.iter().map(|(slug, game)| (slug.as_str(), game));
    let client_id = |slug: &str| ctx.client_ids.get(slug).map(String::as_str);
    games()
        .find(|(slug, _)| client_id(slug) == Some(target.client_id))
        .or_else(|| {
            games().find(|(_, g)| target.game_id.is_some() && g.gog_id.as_deref() == target.game_id)
        })
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use nebula_core::config::GameOs;
    use nebula_core::library::OwnedGame;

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
                games: &self.games,
                client_ids: &self.client_ids,
                library: Some(&self.library),
                running: HashMap::new(),
                job: None,
                active: None,
            }
        }
    }

    fn resolve(client_id: &str, game_id: Option<&str>, ctx: &JoinContext<'_>) -> JoinAction {
        let target = JoinTarget {
            user_id: "2",
            client_id,
            game_id,
        };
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
        ctx.running.insert("g1", GameRun::Offline);
        let stop_first = JoinAction::Disabled("Stop the current session to join online");
        assert_eq!(resolve("555", None, &ctx), stop_first);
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
    fn test_game_that_is_not_installed() {
        let known = Known::new();
        let mut ctx = known.context();
        let view = JoinAction::ViewInLibrary {
            game_id: "901".into(),
        };
        assert_eq!(resolve("777", Some("901"), &ctx), view);
        assert_eq!(resolve("777", Some("999"), &ctx), JoinAction::NotOwned);
        assert_eq!(resolve("777", None, &ctx), JoinAction::NotOwned);
        // It can be looked at whatever else goes on.
        ctx.running.insert("g2", GameRun::Online);
        ctx.active = Some(ActiveJoin {
            slug: "g2",
            user_id: "3",
            waiting: true,
        });
        assert_eq!(resolve("777", Some("901"), &ctx), view);
        ctx.library = None;
        assert_eq!(resolve("777", Some("901"), &ctx), JoinAction::NotOwned);
    }

    #[test]
    fn test_a_join_under_way_disables_all_others() {
        let known = Known::new();
        let mut ctx = known.context();
        ctx.running.insert("g1", GameRun::Online);
        let mut with = |user_id, waiting| {
            ctx.active = Some(ActiveJoin {
                slug: "g1",
                user_id,
                waiting,
            });
            (
                resolve("555", None, &ctx),
                resolve("777", Some("902"), &ctx),
            )
        };
        let other = || JoinAction::Disabled("Another join is under way");
        assert_eq!(
            with("2", true),
            (JoinAction::Waiting("Launching & joining..."), other())
        );
        assert_eq!(
            with("2", false),
            (JoinAction::Waiting("Joining..."), other())
        );
        // Someone else's session in the same game.
        assert_eq!(with("3", false), (other(), other()));
    }
}
