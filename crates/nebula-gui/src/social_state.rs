//! What the worker knows about GOG friends, and what the window shows of it.

use std::collections::{HashMap, HashSet};

use nebula_core::social::models::{
    resolve_game_title, Friend, FriendPresence, FriendRequest, KnownGame, PresenceState,
    Relationship, UserSearchResult,
};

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

pub struct SocialProjectionContext<'a> {
    pub auth: &'a AuthView,
    pub auth_expired: bool,
    pub social_generation: u64,
    pub known_games: &'a [KnownGame<'a>],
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
    pub state: PresenceState,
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
    fn presence_of(&self, user_id: &str) -> (PresenceState, Option<&FriendPresence>) {
        let presence = self.presence.get(user_id);
        let state = presence.map_or(PresenceState::Offline, |p| p.state);
        (state, presence)
    }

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
    snapshot.has_attention = !state.incoming.is_empty();
    snapshot.loaded = state.loaded;
    snapshot.problem = one_line(&state.problem);
    snapshot.live = state.live == LiveStatus::Connected;
    snapshot.friend_count = state.friends.len();
    snapshot.incoming = people(&state.incoming);
    snapshot.friends = friend_rows(state, ctx.known_games);
    snapshot.outgoing = people(&state.outgoing);
    snapshot.detail = detail(state, ctx.known_games);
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
                .filter(|f| state.presence_of(&f.user_id).0 != PresenceState::Offline)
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
            let (presence_state, presence) = state.presence_of(&f.user_id);
            FriendRow {
                user_id: f.user_id.clone(),
                username: one_line(&f.username),
                state: presence_state,
                subtitle: subtitle(presence_state, presence, known),
                joinable: presence.is_some_and(|p| p.connect.is_some()),
                selected: state.selected.as_ref() == Some(&f.user_id),
            }
        })
        .collect();
    let rank = |state| match state {
        PresenceState::InGame => 0,
        PresenceState::Online => 1,
        PresenceState::Offline => 2,
    };
    rows.sort_by_cached_key(|r| (rank(r.state), r.username.to_lowercase()));
    rows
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

fn subtitle(
    state: PresenceState,
    presence: Option<&FriendPresence>,
    known: &[KnownGame<'_>],
) -> String {
    match state {
        PresenceState::Offline if presence.is_none() => String::new(),
        PresenceState::Offline => "Offline".into(),
        PresenceState::Online => "Online".into(),
        PresenceState::InGame => match (title(presence, known), status_text(presence)) {
            (Some(title), _) => title.into(),
            (None, text) if text.is_empty() => "In Game".into(),
            (None, text) => format!("In Game · {text}"),
        },
    }
}

fn detail(state: &SocialState, known: &[KnownGame<'_>]) -> Option<FriendDetail> {
    let user_id = state.selected.as_deref()?;
    let (relationship, username) = state.relationship(user_id);
    // GOG tells us about friends only; what we know of anyone else is old.
    let presence = state.presence.get(user_id);
    let presence = presence.filter(|_| relationship == Relationship::Friends);
    let playing = presence.filter(|p| p.state == PresenceState::InGame);
    Some(FriendDetail {
        user_id: user_id.to_string(),
        username: one_line(username?),
        relationship,
        state: presence.map(|p| p.state),
        game: title(playing, known).unwrap_or_default().to_string(),
        status_text: status_text(playing),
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
    use super::*;

    const ME: &str = "48628349957132247";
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

    fn project(state: &SocialState, known: &[(&str, &str)]) -> SocialSnapshot {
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
                },
            );
            assert_eq!(snapshot.pill, pill);
            assert!(snapshot.friends.is_empty() && !snapshot.has_attention);
        }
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
