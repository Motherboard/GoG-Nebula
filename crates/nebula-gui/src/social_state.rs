//! What the worker knows about GOG friends, and what the window shows of it.

use std::collections::{HashMap, HashSet};
use std::time::Instant;

use nebula_core::launcher::join_arguments;
use nebula_core::redacted::RedactedString;
use nebula_core::social::games::KnownGames;
use nebula_core::social::invites::{GameInvite, InviteKey, ListedInvite};
use nebula_core::social::models::{
    Friend, FriendPresence, FriendRequest, PresenceState, Relationship, UserSearchResult,
};

use crate::join_state::{resolve_join, ActionView, JoinAction, JoinContext, JoinTarget};
use crate::state::AuthView;

pub const WAITING_FOR_FRIENDS: &str = "Waiting for GOG...";
pub const NO_FRIENDS: &str = "No friends yet.";

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum LiveStatus {
    #[default]
    Connecting,
    Connected,
    Reconnecting,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum SearchState {
    #[default]
    Idle,
    /// Waits for the answer with this number.
    Searching(u64),
    NotFound,
    Failed(String),
    Found(UserSearchResult),
}

/// Lists and presence only ever hold what GOG last answered.
#[derive(Default)]
pub struct SocialState {
    /// Why the last refresh failed, if it did.
    pub problem: String,
    /// Whether GOG has answered with the friends at least once.
    pub loaded: bool,
    pub friends: Vec<Friend>,
    /// Also has an entry for friends who are offline.
    pub presence: HashMap<String, FriendPresence>,
    pub incoming: Vec<FriendRequest>,
    pub outgoing: Vec<FriendRequest>,
    pub filter: String,
    /// The user on the right-hand side; none shows the search for new friends.
    pub selected: Option<String>,
    /// Users with a change under way.
    pub busy: HashSet<String>,
    /// Friends whose invite to our game is under way.
    pub inviting: HashSet<String>,
    /// Friends who were invited to the lobby that is open now.
    pub invited: HashSet<String>,
    pub panel: Option<PanelState>,
    /// New game invites for over the running game. The newest is shown.
    pub announced: Vec<InviteKey>,
    pub search: SearchState,
    pub live: LiveStatus,
}

/// The friends shown over the game, from a click on its invite button until the
/// user closes them.
pub struct PanelState {
    /// When the player clicked.
    pub clicked: Instant,
    /// Why the last invite failed, if it did.
    pub problem: String,
}

pub struct SocialProjectionContext<'a> {
    pub auth: &'a AuthView,
    pub social_generation: u64,
    /// Newest first.
    pub invites: &'a [ListedInvite],
    pub joins: JoinContext<'a>,
    /// The title of our game if friends can be invited to it, or why not.
    pub lobby: Result<&'a str, &'static str>,
    pub held_launch: Option<HeldLaunchView>,
}

/// Everything the window shows about friends. `user_id` fields are keys for
/// commands and are never shown.
#[derive(Debug, Clone, PartialEq)]
pub struct SocialSnapshot {
    pub social_generation: u64,
    pub signed_in: bool,
    pub auth_expired: bool,
    /// The text in the status bar.
    pub pill: String,
    /// Someone waits for an answer.
    pub has_attention: bool,
    /// The newest one.
    pub invite: Option<InviteView>,
    pub loaded: bool,
    /// Why what is shown may be old.
    pub problem: String,
    /// Whether live events arrive.
    pub live: bool,
    pub friend_count: usize,
    pub incoming: Vec<PersonRow>,
    pub friends: Vec<FriendRow>,
    pub outgoing: Vec<PersonRow>,
    pub detail: Option<FriendDetail>,
    pub search: SearchView,
    pub over_game: OverGame,
    pub held_launch: Option<HeldLaunchView>,
}

/// A game that is not started before the user has agreed to the launch options
/// that came with a friend's session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeldLaunchView {
    pub key: u64,
    /// The friend.
    pub from: String,
    /// The game's title.
    pub game: String,
    pub options: Vec<LaunchOptionView>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LaunchOptionView {
    /// One argument, with nothing in it hidden.
    pub text: RedactedString,
    pub has_path: bool,
}

/// What is shown over the running game.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OverGame {
    /// The friends, while the user can invite them.
    pub friends: Option<PanelView>,
    /// A game invite that has just come.
    pub invite: Option<InviteView>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PanelView {
    /// When the player clicked. The panel opens where the mouse is then.
    pub clicked: Instant,
    /// The title of the game to invite friends to.
    pub game: String,
    /// Said in place of the friends, if there are none.
    pub note: &'static str,
    /// Why the last invite failed, if it did.
    pub problem: String,
    pub friends: Vec<PanelRow>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PanelRow {
    pub user_id: String,
    pub username: String,
    /// `None` until GOG has told us.
    pub state: Option<PresenceState>,
    pub subtitle: String,
    pub invite: ActionView,
}

/// A game invite.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InviteView {
    pub key: InviteKey,
    /// Who sent it.
    pub from: String,
    /// The game's title.
    pub game: String,
    pub join: ActionView,
    /// How many others wait.
    pub more: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersonRow {
    pub user_id: String,
    pub username: String,
    pub selected: bool,
    pub busy: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FriendRow {
    pub user_id: String,
    pub username: String,
    /// `None` until GOG has told us.
    pub state: Option<PresenceState>,
    pub subtitle: String,
    pub joinable: bool,
    pub selected: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FriendDetail {
    pub user_id: String,
    pub username: String,
    pub relationship: Relationship,
    /// Known for friends only.
    pub state: Option<PresenceState>,
    /// The game's title, if it is known.
    pub game: String,
    /// What the game says about them.
    pub status_text: String,
    /// For a friend whose game session is open.
    pub join: Option<ActionView>,
    /// For friends: invites them to our game.
    pub invite: Option<ActionView>,
    pub busy: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SearchView {
    pub searching: bool,
    pub message: String,
    pub is_error: bool,
    pub result: Option<SearchRow>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SearchRow {
    pub user_id: String,
    pub username: String,
    pub is_self: bool,
    pub relationship: Relationship,
    pub busy: bool,
}

impl SocialState {
    /// What the lists say we are to `user_id`, and their name there.
    pub fn relationship(&self, user_id: &str) -> (Relationship, Option<&str>) {
        let friend = self.friends.iter().find(|f| f.user_id == user_id);
        if let Some(friend) = friend {
            return (Relationship::Friends, Some(&friend.username));
        }
        for (relationship, list) in [
            (Relationship::RequestReceived, &self.incoming),
            (Relationship::RequestSent, &self.outgoing),
        ] {
            if let Some(request) = list.iter().find(|r| r.user_id == user_id) {
                return (relationship, Some(&request.username));
            }
        }
        (Relationship::None, None)
    }
}

impl HeldLaunchView {
    pub fn new(key: u64, username: &str, game: &str, code: &RedactedString) -> Self {
        Self {
            key,
            from: sender_name(username),
            game: one_line(game),
            options: join_arguments(code)
                .map(|option| LaunchOptionView {
                    text: show_hidden(option).into(),
                    has_path: option.contains(['/', '\\']),
                })
                .collect(),
        }
    }
}

/// Spells out everything but visible ASCII, since other characters can look like
/// nothing or change the order of the text.
fn show_hidden(text: &str) -> String {
    let mut shown = String::new();
    for c in text.chars() {
        if c.is_ascii_graphic() {
            shown.push(c);
        } else {
            shown.extend(c.escape_unicode());
        }
    }
    shown
}

pub fn project_social(state: &SocialState, ctx: &SocialProjectionContext<'_>) -> SocialSnapshot {
    let signed_in = ctx.auth.logged_in;
    let mut snapshot = SocialSnapshot {
        social_generation: ctx.social_generation,
        signed_in,
        auth_expired: ctx.auth.expired,
        pill: pill(state, ctx),
        has_attention: false,
        invite: None,
        loaded: false,
        problem: String::new(),
        live: false,
        friend_count: 0,
        incoming: vec![],
        friends: vec![],
        outgoing: vec![],
        detail: None,
        search: SearchView::default(),
        over_game: OverGame::default(),
        held_launch: None,
    };
    if !signed_in || ctx.auth.expired {
        return snapshot;
    }
    let people = |list: &[FriendRequest]| {
        let mut rows: Vec<PersonRow> = list
            .iter()
            .map(|r| PersonRow {
                user_id: r.user_id.clone(),
                username: one_line(&r.username),
                selected: state.selected.as_ref() == Some(&r.user_id),
                busy: state.busy.contains(&r.user_id),
            })
            .collect();
        rows.sort_by_cached_key(|r| r.username.to_lowercase());
        rows
    };
    snapshot.has_attention = !state.incoming.is_empty() || !ctx.invites.is_empty();
    snapshot.invite = newest_invite(ctx);
    snapshot.loaded = state.loaded;
    snapshot.problem = one_line(&state.problem);
    snapshot.live = state.live == LiveStatus::Connected;
    snapshot.friend_count = state.friends.len();
    snapshot.incoming = people(&state.incoming);
    snapshot.friends = friend_rows(state, ctx.joins.known, &state.filter);
    snapshot.outgoing = people(&state.outgoing);
    snapshot.detail = detail(state, ctx);
    snapshot.search = search(state, ctx.auth);
    snapshot.over_game = OverGame {
        friends: panel(state, ctx),
        invite: announced_invite(state, ctx),
    };
    snapshot.held_launch = ctx.held_launch.clone();
    snapshot
}

fn pill(state: &SocialState, ctx: &SocialProjectionContext<'_>) -> String {
    if !ctx.auth.logged_in {
        return "Friends (Sign in)".into();
    }
    if ctx.auth.expired {
        return "○ Friends: Session expired".into();
    }
    match state.live {
        LiveStatus::Connecting => "○ Friends: Connecting".into(),
        LiveStatus::Reconnecting => "○ Friends: Reconnecting".into(),
        LiveStatus::Connected => {
            let online = state
                .friends
                .iter()
                .filter_map(|f| state.presence.get(&f.user_id))
                .filter(|p| p.state != PresenceState::Offline)
                .count();
            let has_presence = |f: &Friend| state.presence.contains_key(&f.user_id);
            let known = state.loaded
                && (state.friends.is_empty() || state.friends.iter().any(has_presence));
            let mut text = if known {
                format!("● Friends: {online} online")
            } else {
                "● Friends: Connected".into()
            };
            if !state.incoming.is_empty() {
                text += &format!(" · {} req", state.incoming.len());
            }
            match ctx.invites.len() {
                0 => {}
                1 => text += " · 1 invite",
                n => text += &format!(" · {n} invites"),
            }
            text
        }
    }
}

/// Those whose name contains `filter`, online first.
fn friend_rows(state: &SocialState, known: KnownGames<'_>, filter: &str) -> Vec<FriendRow> {
    let filter = filter.trim().to_lowercase();
    let mut rows: Vec<FriendRow> = state
        .friends
        .iter()
        .filter(|f| f.username.to_lowercase().contains(&filter))
        .map(|f| {
            let presence = state.presence.get(&f.user_id);
            FriendRow {
                user_id: f.user_id.clone(),
                username: one_line(&f.username),
                state: presence.map(|p| p.state),
                subtitle: subtitle(presence, known),
                joinable: presence.is_some_and(|p| p.open_session().is_some()),
                selected: state.selected.as_ref() == Some(&f.user_id),
            }
        })
        .collect();
    let rank = |state| match state {
        Some(PresenceState::InGame) => 0,
        Some(PresenceState::Online) => 1,
        Some(PresenceState::Offline) | None => 2,
    };
    rows.sort_by_cached_key(|r| (rank(r.state), r.username.to_lowercase()));
    rows
}

/// The title of the game that `invite` is for, if anyone knows it.
pub fn invite_title<'a>(invite: &'a GameInvite, known: KnownGames<'a>) -> Option<&'a str> {
    let title = known.title(Some(&invite.client_id), invite.game_id.as_deref());
    title.or(invite.game_title.as_deref())
}

fn newest_invite(ctx: &SocialProjectionContext<'_>) -> Option<InviteView> {
    let newest = ctx.invites.first()?;
    Some(InviteView {
        more: ctx.invites.len() - 1,
        ..invite_view(newest, &join_action(&newest.invite, ctx), ctx)
    })
}

fn announced_invite(state: &SocialState, ctx: &SocialProjectionContext<'_>) -> Option<InviteView> {
    if ctx.joins.running.is_empty() {
        return None;
    }
    let is_new = |listed: &&ListedInvite| state.announced.contains(&listed.key);
    let mut new = ctx.invites.iter().filter(is_new);
    let listed = new.next()?;
    let join = match join_action(&listed.invite, ctx) {
        // The library is behind the game.
        JoinAction::ViewInLibrary { .. } => JoinAction::Disabled("This game is not installed"),
        join => join,
    };
    Some(InviteView {
        more: new.count(),
        ..invite_view(listed, &join, ctx)
    })
}

fn join_action(invite: &GameInvite, ctx: &SocialProjectionContext<'_>) -> JoinAction {
    let target = JoinTarget {
        client_id: &invite.client_id,
        game_id: invite.game_id.as_deref(),
    };
    resolve_join(&target, &ctx.joins)
}

fn invite_view(
    listed: &ListedInvite,
    join: &JoinAction,
    ctx: &SocialProjectionContext<'_>,
) -> InviteView {
    let ListedInvite { key, invite, .. } = listed;
    let title = invite_title(invite, ctx.joins.known).unwrap_or_default();
    InviteView {
        key: *key,
        from: sender_name(&invite.sender_username),
        game: one_line_or(title, "Multiplayer Game"),
        join: join.view(),
        more: 0,
    }
}

fn sender_name(username: &str) -> String {
    one_line_or(username, "a GOG friend")
}

fn title<'a>(presence: Option<&FriendPresence>, known: KnownGames<'a>) -> Option<&'a str> {
    let presence = presence?;
    known.title(presence.client_id.as_deref(), presence.game_id.as_deref())
}

fn status_text(presence: Option<&FriendPresence>) -> String {
    one_line(
        presence
            .and_then(|p| p.status_text.as_deref())
            .unwrap_or(""),
    )
}

fn subtitle(presence: Option<&FriendPresence>, known: KnownGames<'_>) -> String {
    match presence.map(|p| p.state) {
        None => String::new(),
        Some(PresenceState::Offline) => "Offline".into(),
        Some(PresenceState::Online) => "Online".into(),
        Some(PresenceState::InGame) => match (title(presence, known), status_text(presence)) {
            (Some(title), _) => title.into(),
            (None, text) if text.is_empty() => "In Game".into(),
            (None, text) => format!("In Game · {text}"),
        },
    }
}

fn detail(state: &SocialState, ctx: &SocialProjectionContext<'_>) -> Option<FriendDetail> {
    let user_id = state.selected.as_deref()?;
    let (relationship, username) = state.relationship(user_id);
    // GOG tells us about friends only; what we know of anyone else is old.
    let presence = state.presence.get(user_id);
    let presence = presence.filter(|_| relationship == Relationship::Friends);
    let playing = presence.filter(|p| p.state == PresenceState::InGame);
    let session = presence.and_then(FriendPresence::open_session);
    let target = session.map(|session| JoinTarget {
        client_id: session.client_id,
        game_id: session.product_id,
    });
    Some(FriendDetail {
        user_id: user_id.to_string(),
        username: one_line(username?),
        relationship,
        state: presence.map(|p| p.state),
        game: title(playing, ctx.joins.known)
            .unwrap_or_default()
            .to_string(),
        status_text: status_text(playing),
        join: target.map(|target| resolve_join(&target, &ctx.joins).view()),
        invite: (relationship == Relationship::Friends)
            .then(|| invite_action(state, ctx, user_id, "Invite to Game")),
        busy: state.busy.contains(user_id),
    })
}

/// What the button that invites a friend says; `first` until they were invited.
fn invite_action(
    state: &SocialState,
    ctx: &SocialProjectionContext<'_>,
    user_id: &str,
    first: &'static str,
) -> ActionView {
    let inviting = state.inviting.contains(user_id);
    ActionView {
        label: if inviting {
            "Inviting..."
        } else if ctx.lobby.is_ok() && state.invited.contains(user_id) {
            // Whether they came is not known.
            "Invite Again"
        } else {
            first
        },
        hint: ctx.lobby.err().unwrap_or_default(),
        enabled: ctx.lobby.is_ok() && !inviting,
    }
}

fn panel(state: &SocialState, ctx: &SocialProjectionContext<'_>) -> Option<PanelView> {
    let (panel, game) = state.panel.as_ref().zip(ctx.lobby.ok())?;
    let friends = friend_rows(state, ctx.joins.known, "").into_iter();
    let friends: Vec<PanelRow> = friends
        .map(|f| PanelRow {
            invite: invite_action(state, ctx, &f.user_id, "Invite"),
            user_id: f.user_id,
            username: f.username,
            state: f.state,
            subtitle: f.subtitle,
        })
        .collect();
    Some(PanelView {
        clicked: panel.clicked,
        game: one_line(game),
        note: match (friends.is_empty(), state.loaded) {
            (false, _) => "",
            (true, false) => WAITING_FOR_FRIENDS,
            (true, true) => NO_FRIENDS,
        },
        problem: one_line(&panel.problem),
        friends,
    })
}

fn search(state: &SocialState, auth: &AuthView) -> SearchView {
    let message = |text: &str, is_error| SearchView {
        message: text.into(),
        is_error,
        ..SearchView::default()
    };
    match &state.search {
        SearchState::Idle => SearchView::default(),
        SearchState::Searching(_) => SearchView {
            searching: true,
            ..message("Searching...", false)
        },
        SearchState::NotFound => message(
            "No one found. Enter the exact username. Some people have chosen not to be found.",
            false,
        ),
        SearchState::Failed(error) => message(error, true),
        SearchState::Found(user) => SearchView {
            result: Some(SearchRow {
                user_id: user.user_id.clone(),
                username: one_line(&user.username),
                is_self: user.user_id == auth.user_id,
                relationship: state.relationship(&user.user_id).0,
                busy: state.busy.contains(&user.user_id),
            }),
            ..SearchView::default()
        },
    }
}

/// Text from GOG on one line, so that it cannot break the layout.
fn one_line_or(text: &str, fallback: &str) -> String {
    match one_line(text) {
        empty if empty.is_empty() => fallback.into(),
        text => text,
    }
}

fn one_line(text: &str) -> String {
    let spaced = text.replace(char::is_control, " ");
    spaced.split_whitespace().collect::<Vec<_>>().join(" ")
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::PathBuf;

    use nebula_core::config::{GameConfig, GameOs};
    use nebula_core::library::{LibraryCache, OwnedGame};
    use nebula_core::social::invites::{InviteSource, InviteTracker};

    use super::*;
    use crate::state::sample_game;

    const ME: &str = "12345678901234567";
    const GAME: &str = "1207658924";
    const CLIENT: &str = "50001000200030004";

    fn person(user_id: &str, username: &str) -> FriendRequest {
        FriendRequest {
            user_id: user_id.into(),
            username: username.into(),
        }
    }

    fn presence(state: PresenceState, text: Option<&str>) -> FriendPresence {
        let in_game = state == PresenceState::InGame;
        FriendPresence {
            state,
            client_id: in_game.then(|| CLIENT.into()),
            game_id: in_game.then(|| GAME.into()),
            status_text: text.map(Into::into),
            connect: None,
        }
    }

    fn state_with(people: &[(&str, &str, Option<FriendPresence>)]) -> SocialState {
        let mut state = SocialState {
            live: LiveStatus::Connected,
            loaded: true,
            ..SocialState::default()
        };
        for (user_id, username, presence) in people {
            state.friends.push(Friend {
                user_id: user_id.to_string(),
                username: username.to_string(),
            });
            if let Some(presence) = presence {
                state.presence.insert(user_id.to_string(), presence.clone());
            }
        }
        state
    }

    /// The games on this machine.
    #[derive(Default)]
    struct Machine {
        configured: BTreeMap<String, GameConfig>,
        client_ids: HashMap<String, String>,
        library: LibraryCache,
    }

    impl Machine {
        /// The IDs and titles of games in the library.
        fn with_library(games: &[(&str, &str)]) -> Self {
            let mut machine = Self::default();
            let games = games.iter().map(|(id, title)| OwnedGame {
                id: id.parse().unwrap(),
                title: title.to_string(),
                slug: String::new(),
                image: None,
                works_on: Default::default(),
                dlc_count: 0,
            });
            machine.library.games = games.collect();
            machine
        }
    }

    /// Nothing runs.
    fn idle(machine: &Machine) -> JoinContext<'_> {
        JoinContext {
            known: KnownGames {
                configured: &machine.configured,
                client_ids: &machine.client_ids,
                library: Some(&machine.library),
            },
            running: HashMap::new(),
            job: None,
        }
    }

    fn project(state: &SocialState, known: &[(&str, &str)]) -> SocialSnapshot {
        let auth = AuthView {
            logged_in: true,
            username: "me".into(),
            user_id: ME.into(),
            token_status: "Valid".into(),
            expired: false,
        };
        project_social(
            state,
            &SocialProjectionContext {
                held_launch: None,
                lobby: Err("no lobby"),
                auth: &auth,
                social_generation: 3,
                invites: &[],
                joins: idle(&Machine::with_library(known)),
            },
        )
    }

    #[test]
    fn test_friends_sort_in_game_then_online_then_offline() {
        let online = || Some(presence(PresenceState::Online, None));
        let mut state = state_with(&[
            ("1", "zoe", None),
            ("2", "Bea", online()),
            ("3", "adam", online()),
            ("4", "Yan", Some(presence(PresenceState::InGame, None))),
            ("5", "Abe", Some(presence(PresenceState::Offline, None))),
        ]);
        let names = |state: &SocialState| -> Vec<String> {
            let rows = project(state, &[]).friends.into_iter();
            rows.map(|f| f.username).collect()
        };
        assert_eq!(names(&state), ["Yan", "adam", "Bea", "Abe", "zoe"]);
        state.filter = " A ".into();
        assert_eq!(names(&state), ["Yan", "adam", "Bea", "Abe"]);
        assert_eq!(project(&state, &[]).friend_count, 5);
    }

    #[test]
    fn test_friend_subtitles() {
        let subtitle = |p, known: &[(&str, &str)]| {
            let state = state_with(&[("1", "Bea", p)]);
            project(&state, known).friends[0].subtitle.clone()
        };
        let in_game = |text| Some(presence(PresenceState::InGame, text));
        let known = [(GAME, "Hollow Knight")];
        assert_eq!(subtitle(in_game(Some("Deepnest")), &known), "Hollow Knight");
        assert_eq!(subtitle(in_game(None), &[]), "In Game");
        assert_eq!(
            subtitle(in_game(Some(" Deep\nnest ")), &[]),
            "In Game · Deep nest"
        );
        let online = Some(presence(PresenceState::Online, Some("text")));
        assert_eq!(subtitle(online, &known), "Online");
        let offline = Some(presence(PresenceState::Offline, None));
        assert_eq!(subtitle(offline, &known), "Offline");
        assert_eq!(subtitle(None, &known), "", "not known yet");
    }

    #[test]
    fn test_pill_text() {
        let online = || Some(presence(PresenceState::Online, None));
        let in_game = Some(presence(PresenceState::InGame, None));
        let mut state = state_with(&[
            ("1", "a", online()),
            ("2", "b", online()),
            ("3", "c", in_game),
            ("4", "d", None),
        ]);
        assert_eq!(project(&state, &[]).pill, "● Friends: 3 online");
        assert!(!project(&state, &[]).has_attention);
        state.incoming = vec![person("9", "x")];
        assert_eq!(project(&state, &[]).pill, "● Friends: 3 online · 1 req");
        assert!(project(&state, &[]).has_attention);
        // Not "0 online" before anything is known.
        let known = std::mem::take(&mut state.presence);
        // Left over from a former friend.
        let old = presence(PresenceState::Online, None);
        state.presence.insert("gone".into(), old);
        assert_eq!(project(&state, &[]).pill, "● Friends: Connected · 1 req");
        state.presence = known;
        state.loaded = false;
        assert_eq!(project(&state, &[]).pill, "● Friends: Connected · 1 req");
        state.live = LiveStatus::Reconnecting;
        assert_eq!(project(&state, &[]).pill, "○ Friends: Reconnecting");

        let expired = AuthView {
            logged_in: true,
            expired: true,
            ..AuthView::default()
        };
        for (auth, pill) in [
            (&expired, "○ Friends: Session expired"),
            (&AuthView::default(), "Friends (Sign in)"),
        ] {
            let snapshot = project_social(
                &state,
                &SocialProjectionContext {
                    lobby: Err("no lobby"),
                    held_launch: None,
                    auth,
                    social_generation: 0,
                    invites: &[],
                    joins: idle(&Machine::default()),
                },
            );
            assert_eq!(snapshot.pill, pill);
            assert!(snapshot.friends.is_empty() && !snapshot.has_attention);
        }
    }

    #[test]
    fn test_newest_invite_is_shown_and_all_are_counted() {
        let invite = |sender: &str, username: &str, title: Option<&str>, sent| GameInvite {
            sender_id: sender.into(),
            sender_username: username.into(),
            client_id: CLIENT.into(),
            connection_string: "lobby".to_string().into(),
            game_id: None,
            game_title: title.map(Into::into),
            published_at: Some(sent),
        };
        let mut tracker = InviteTracker::new(0);
        let mut show = |invite: GameInvite, machine: &Machine| {
            tracker.observe(invite, InviteSource::Push, 1000);
            let snapshot = project_social(
                &state_with(&[]),
                &SocialProjectionContext {
                    lobby: Err("no lobby"),
                    held_launch: None,
                    auth: &AuthView {
                        logged_in: true,
                        ..AuthView::default()
                    },
                    social_generation: 0,
                    invites: tracker.invites(),
                    joins: idle(machine),
                },
            );
            let shown = snapshot.invite.unwrap();
            assert!(snapshot.has_attention);
            (snapshot.pill, shown.from, shown.game, shown.more)
        };
        let nothing = Machine::default();
        let mut mine = Machine::default();
        let game = sample_game("My Game", None, GameOs::Linux, PathBuf::new());
        mine.configured.insert("g".into(), game);
        mine.client_ids.insert("g".into(), CLIENT.into());
        let row = |pill: &str, from: &str, game: &str, more| {
            let pill = format!("● Friends: 0 online · {pill}");
            (pill, from.to_string(), game.to_string(), more)
        };
        let first = invite("1", "Al\nice", Some("Their Game"), 1);
        assert_eq!(show(first, &mine), row("1 invite", "Al ice", "My Game", 0));
        let second = invite("2", " ", Some("Their\nGame"), 2);
        let expected = row("2 invites", "a GOG friend", "Their Game", 1);
        assert_eq!(show(second, &nothing), expected);
        let third = invite("3", "Cleo", None, 3);
        let expected = row("3 invites", "Cleo", "Multiplayer Game", 2);
        assert_eq!(show(third, &nothing), expected);
    }

    #[test]
    fn test_no_gog_id_in_any_view_string() {
        let ids = [
            "46899977096215651",
            "46899977096215652",
            "46899977096215653",
            "46899977096215654",
        ];
        let mut state = state_with(&[(
            ids[0],
            "Bea",
            Some(presence(PresenceState::InGame, Some("Deepnest"))),
        )]);
        state.incoming = vec![person(ids[1], "Dan")];
        state.outgoing = vec![person(ids[2], "Eve")];
        state.selected = Some(ids[0].into());
        state.search = SearchState::Found(UserSearchResult {
            user_id: ids[3].into(),
            username: "Finn".into(),
        });
        let snapshot = project(&state, &[]);
        assert!(snapshot.detail.is_some() && snapshot.search.result.is_some());
        let mut shown = format!("{snapshot:?}");
        for id in ids {
            let key = format!("user_id: {id:?}");
            assert!(shown.contains(&key));
            shown = shown.replace(&key, "");
        }
        let longest = shown.split(|c: char| !c.is_ascii_digit()).map(str::len);
        assert!(longest.max() < Some(9), "{shown}");
    }

    #[test]
    fn test_detail_and_search_know_the_relationship() {
        let playing = Some(presence(PresenceState::InGame, Some("Deepnest")));
        let mut state = state_with(&[("1", "Bea", playing)]);
        state.incoming = vec![person("2", "Dan")];
        state.outgoing = vec![person("3", "Eve")];
        state.busy.insert("2".into());
        // Someone who was a friend until just now.
        let playing = presence(PresenceState::InGame, Some("Deepnest"));
        state.presence.insert("2".into(), playing);
        for (user_id, relationship, username) in [
            ("1", Relationship::Friends, "Bea"),
            ("2", Relationship::RequestReceived, "Dan"),
            ("3", Relationship::RequestSent, "Eve"),
        ] {
            state.selected = Some(user_id.into());
            let user = UserSearchResult {
                user_id: user_id.into(),
                username: username.into(),
            };
            state.search = SearchState::Found(user);
            let snapshot = project(&state, &[(GAME, "Hollow Knight")]);
            let detail = snapshot.detail.unwrap();
            assert_eq!(detail.username, username);
            assert_eq!(detail.relationship, relationship);
            assert_eq!(detail.busy, user_id == "2");
            assert_eq!(detail.game == "Hollow Knight", user_id == "1");
            assert_eq!(detail.status_text == "Deepnest", user_id == "1");
            let found = snapshot.search.result.unwrap();
            assert_eq!(found.relationship, relationship);
            assert!(!found.is_self);
        }
        state.selected = Some("1".into());
        state.presence.clear();
        assert_eq!(
            project(&state, &[]).detail.unwrap().state,
            None,
            "not known"
        );
        assert_eq!(project(&state, &[]).friends[0].state, None);
        // Someone who is on no list any more.
        state.selected = Some("4".into());
        assert_eq!(project(&state, &[]).detail, None);
        state.search = SearchState::Found(UserSearchResult {
            user_id: ME.into(),
            username: "me".into(),
        });
        assert!(project(&state, &[]).search.result.unwrap().is_self);
    }
}
