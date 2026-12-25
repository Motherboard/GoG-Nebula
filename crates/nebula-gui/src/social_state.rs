//! What the worker knows about GOG friends, and what the window shows of it.

use std::collections::{HashMap, HashSet};

use nebula_core::config::AppConfig;
use nebula_core::library::LibraryCache;
use nebula_core::social::invites::{GameInvite, InviteKey, ListedInvite};
use nebula_core::social::models::{
    resolve_game_title, Friend, FriendPresence, FriendRequest, KnownGame, PresenceState,
    Relationship, UserSearchResult,
};

use crate::join_state::{resolve_join, JoinContext, JoinTarget, JoinView};
use crate::state::AuthView;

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
    pub search: SearchState,
    pub live: LiveStatus,
}

/// The titles of all games known on this machine.
pub struct GameTitles<'a> {
    /// Client ID, product ID and title. What the user calls a game comes first.
    games: Vec<(Option<&'a str>, String, &'a str)>,
}

impl<'a> GameTitles<'a> {
    /// `client_ids` has what the installed games sign in with, by slug.
    pub fn new(
        config: &'a AppConfig,
        client_ids: &'a HashMap<String, String>,
        library: Option<&'a LibraryCache>,
    ) -> Self {
        let configured = config.games.iter().filter_map(|(slug, game)| {
            let client_id = client_ids.get(slug).map(String::as_str);
            Some((client_id, game.gog_id.clone()?, game.name.as_str()))
        });
        let owned = library.into_iter().flat_map(|l| &l.games);
        let owned = owned.map(|g| (None, g.id.to_string(), g.title.as_str()));
        Self {
            games: configured.chain(owned).collect(),
        }
    }

    pub fn known(&self) -> Vec<KnownGame<'_>> {
        let known = self
            .games
            .iter()
            .map(|(client_id, product_id, title)| KnownGame {
                client_id: *client_id,
                product_id: Some(product_id),
                title,
            });
        known.collect()
    }
}

pub struct SocialProjectionContext<'a> {
    pub auth: &'a AuthView,
    pub auth_expired: bool,
    pub social_generation: u64,
    pub known_games: &'a [KnownGame<'a>],
    /// Newest first.
    pub invites: &'a [ListedInvite],
    pub joins: JoinContext<'a>,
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
}

/// A game invite.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InviteView {
    pub key: InviteKey,
    /// Who sent it.
    pub from: String,
    /// The game's title.
    pub game: String,
    pub join: JoinView,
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
    pub join: Option<JoinView>,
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

pub fn project_social(state: &SocialState, ctx: &SocialProjectionContext<'_>) -> SocialSnapshot {
    let signed_in = ctx.auth.logged_in;
    let mut snapshot = SocialSnapshot {
        social_generation: ctx.social_generation,
        signed_in,
        auth_expired: signed_in && ctx.auth_expired,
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
    };
    if !signed_in || ctx.auth_expired {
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
    snapshot.friends = friend_rows(state, ctx.known_games);
    snapshot.outgoing = people(&state.outgoing);
    snapshot.detail = detail(state, ctx);
    snapshot.search = search(state, ctx.auth);
    snapshot
}

fn pill(state: &SocialState, ctx: &SocialProjectionContext<'_>) -> String {
    if !ctx.auth.logged_in {
        return "Friends (Sign in)".into();
    }
    if ctx.auth_expired {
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

fn friend_rows(state: &SocialState, known: &[KnownGame<'_>]) -> Vec<FriendRow> {
    let filter = state.filter.trim().to_lowercase();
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
                joinable: presence.is_some_and(|p| p.connect.is_some()),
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
pub fn invite_title<'a>(invite: &'a GameInvite, known: &[KnownGame<'a>]) -> Option<&'a str> {
    let game_id = invite.game_id.as_deref();
    resolve_game_title(Some(&invite.client_id), game_id, known).or(invite.game_title.as_deref())
}

fn newest_invite(ctx: &SocialProjectionContext<'_>) -> Option<InviteView> {
    let ListedInvite { key, invite, .. } = ctx.invites.first()?;
    let target = JoinTarget {
        user_id: &invite.sender_id,
        client_id: &invite.client_id,
        game_id: invite.game_id.as_deref(),
    };
    let or = |text: String, fallback: &str| {
        if text.is_empty() {
            fallback.into()
        } else {
            text
        }
    };
    let title = invite_title(invite, ctx.known_games).unwrap_or_default();
    Some(InviteView {
        key: *key,
        from: or(one_line(&invite.sender_username), "a GOG friend"),
        game: or(one_line(title), "Multiplayer Game"),
        join: resolve_join(&target, &ctx.joins).view(),
        more: ctx.invites.len() - 1,
    })
}

fn title<'a>(presence: Option<&FriendPresence>, known: &[KnownGame<'a>]) -> Option<&'a str> {
    let presence = presence?;
    resolve_game_title(
        presence.client_id.as_deref(),
        presence.game_id.as_deref(),
        known,
    )
}

fn status_text(presence: Option<&FriendPresence>) -> String {
    one_line(
        presence
            .and_then(|p| p.status_text.as_deref())
            .unwrap_or(""),
    )
}

fn subtitle(presence: Option<&FriendPresence>, known: &[KnownGame<'_>]) -> String {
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
    let open = playing.filter(|p| p.connect.is_some());
    let target = open.and_then(|p| {
        Some(JoinTarget {
            user_id,
            client_id: p.client_id.as_deref()?,
            game_id: p.game_id.as_deref(),
        })
    });
    Some(FriendDetail {
        user_id: user_id.to_string(),
        username: one_line(username?),
        relationship,
        state: presence.map(|p| p.state),
        game: title(playing, ctx.known_games)
            .unwrap_or_default()
            .to_string(),
        status_text: status_text(playing),
        join: target.map(|target| resolve_join(&target, &ctx.joins).view()),
        busy: state.busy.contains(user_id),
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
fn one_line(text: &str) -> String {
    let spaced = text.replace(char::is_control, " ");
    spaced.split_whitespace().collect::<Vec<_>>().join(" ")
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use nebula_core::config::GameConfig;
    use nebula_core::social::invites::{InviteSource, InviteTracker};

    use super::*;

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

    /// Nothing is installed.
    fn no_joins<'a>(
        games: &'a BTreeMap<String, GameConfig>,
        client_ids: &'a HashMap<String, String>,
    ) -> JoinContext<'a> {
        JoinContext {
            games,
            client_ids,
            library: None,
            running: HashMap::new(),
            job: None,
            active: None,
        }
    }

    fn project(state: &SocialState, known: &[(&str, &str)]) -> SocialSnapshot {
        let (games, client_ids) = (BTreeMap::new(), HashMap::new());
        let auth = AuthView {
            logged_in: true,
            username: "me".into(),
            user_id: ME.into(),
            token_status: "Valid".into(),
        };
        let known: Vec<KnownGame<'_>> = known
            .iter()
            .map(|(id, title)| KnownGame {
                client_id: None,
                product_id: Some(id),
                title,
            })
            .collect();
        project_social(
            state,
            &SocialProjectionContext {
                auth: &auth,
                auth_expired: false,
                social_generation: 3,
                known_games: &known,
                invites: &[],
                joins: no_joins(&games, &client_ids),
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

        let signed_in = AuthView {
            logged_in: true,
            ..AuthView::default()
        };
        for (auth, auth_expired, pill) in [
            (&signed_in, true, "○ Friends: Session expired"),
            (&AuthView::default(), false, "Friends (Sign in)"),
        ] {
            let snapshot = project_social(
                &state,
                &SocialProjectionContext {
                    auth,
                    auth_expired,
                    social_generation: 0,
                    known_games: &[],
                    invites: &[],
                    joins: no_joins(&BTreeMap::new(), &HashMap::new()),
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
        let mut show = |invite: GameInvite, known: &[KnownGame<'_>]| {
            tracker.observe(invite, InviteSource::Push, 1000);
            let (games, client_ids) = (BTreeMap::new(), HashMap::new());
            let snapshot = project_social(
                &state_with(&[]),
                &SocialProjectionContext {
                    auth: &AuthView {
                        logged_in: true,
                        ..AuthView::default()
                    },
                    auth_expired: false,
                    social_generation: 0,
                    known_games: known,
                    invites: tracker.invites(),
                    joins: no_joins(&games, &client_ids),
                },
            );
            let shown = snapshot.invite.unwrap();
            assert!(snapshot.has_attention);
            (snapshot.pill, shown.from, shown.game, shown.more)
        };
        let mine = KnownGame {
            client_id: Some(CLIENT),
            product_id: None,
            title: "My Game",
        };
        let row = |pill: &str, from: &str, game: &str, more| {
            let pill = format!("● Friends: 0 online · {pill}");
            (pill, from.to_string(), game.to_string(), more)
        };
        let first = invite("1", "Al\nice", Some("Their Game"), 1);
        assert_eq!(
            show(first, &[mine]),
            row("1 invite", "Al ice", "My Game", 0)
        );
        let second = invite("2", " ", Some("Their\nGame"), 2);
        let expected = row("2 invites", "a GOG friend", "Their Game", 1);
        assert_eq!(show(second, &[]), expected);
        let third = invite("3", "Cleo", None, 3);
        let expected = row("3 invites", "Cleo", "Multiplayer Game", 2);
        assert_eq!(show(third, &[]), expected);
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
