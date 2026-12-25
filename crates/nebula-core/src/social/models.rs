//! Social data types and the pure rules on them.

use std::fmt;

use serde::{Deserialize, Deserializer};

use crate::auth::GALAXY_CLIENT_ID;

/// The client ID GOG reports for a game its player keeps hidden.
const HIDDEN_GAME_CLIENT_ID: &str = "0";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Friend {
    pub user_id: String,
    pub username: String,
}

/// A pending friend request. `user_id` is the other user, whoever sent it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FriendRequest {
    pub user_id: String,
    pub username: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UserSearchResult {
    pub user_id: String,
    pub username: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Relationship {
    None,
    RequestSent,
    RequestReceived,
    Friends,
}

/// What adding a friend did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AddFriendOutcome {
    RequestSent,
    /// They had already asked us, so we are friends now.
    Accepted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PresenceState {
    Offline,
    Online,
    InGame,
}

/// One status GOG lists for a user.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct PresenceEntry {
    pub client_id: Option<String>,
    pub game_id: Option<String>,
    pub status: Option<String>,
    pub connect: Option<String>,
}

/// What a user is doing, over all their [`PresenceEntry`]s.
#[derive(Clone, PartialEq, Eq)]
pub struct FriendPresence {
    pub state: PresenceState,
    pub client_id: Option<String>,
    pub game_id: Option<String>,
    pub status_text: Option<String>,
    /// The string that joins the user's game session, if it is open.
    pub connect: Option<String>,
}

// `connect` lets anyone join the session, so `Debug` never prints it.
impl fmt::Debug for PresenceEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PresenceEntry")
            .field("client_id", &self.client_id)
            .field("game_id", &self.game_id)
            .field("status", &self.status)
            .field("connect", &self.connect.as_ref().map(|_| "[REDACTED]"))
            .finish()
    }
}

impl fmt::Debug for FriendPresence {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FriendPresence")
            .field("state", &self.state)
            .field("client_id", &self.client_id)
            .field("game_id", &self.game_id)
            .field("status_text", &self.status_text)
            .field("connect", &self.connect.as_ref().map(|_| "[REDACTED]"))
            .finish()
    }
}

impl PresenceEntry {
    fn client(&self) -> Option<&str> {
        self.client_id.as_deref().filter(|id| !id.is_empty())
    }

    fn is_game(&self) -> bool {
        self.client().is_some_and(|id| id != GALAXY_CLIENT_ID)
            || self.game_id.as_deref().is_some_and(|id| !id.is_empty())
    }

    fn join_string(&self) -> Option<&str> {
        let hidden = self.client() == Some(HIDDEN_GAME_CLIENT_ID);
        self.connect
            .as_deref()
            .filter(|c| self.is_game() && !hidden && !c.is_empty())
    }
}

/// Combines a user's entries: one that can be joined wins over any other game,
/// and a game wins over a bare Galaxy client.
pub fn merge_presence(entries: &[PresenceEntry]) -> FriendPresence {
    let best = entries
        .iter()
        .max_by_key(|e| (e.is_game(), e.join_string().is_some()));
    let Some(best) = best else {
        return FriendPresence {
            state: PresenceState::Offline,
            client_id: None,
            game_id: None,
            status_text: None,
            connect: None,
        };
    };
    FriendPresence {
        state: if best.is_game() {
            PresenceState::InGame
        } else {
            PresenceState::Online
        },
        client_id: best.client_id.clone(),
        game_id: best.game_id.clone(),
        status_text: best.status.clone().filter(|s| !s.is_empty()),
        connect: best.join_string().map(str::to_string),
    }
}

/// A game whose title is known on this machine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KnownGame<'a> {
    pub client_id: Option<&'a str>,
    pub product_id: Option<&'a str>,
    pub title: &'a str,
}

/// The title of a friend's game: by client ID if any game has it, otherwise by
/// product ID.
pub fn resolve_game_title<'a>(
    client_id: Option<&str>,
    game_id: Option<&str>,
    known: &[KnownGame<'a>],
) -> Option<&'a str> {
    let by_client = known
        .iter()
        .find(|g| client_id.is_some() && g.client_id == client_id);
    let by_product = || {
        known
            .iter()
            .find(|g| game_id.is_some() && g.product_id == game_id)
    };
    by_client.or_else(by_product).map(|g| g.title)
}

#[derive(Deserialize)]
#[serde(untagged)]
enum IdRepr {
    Text(String),
    Number(u64),
}

impl From<IdRepr> for String {
    fn from(id: IdRepr) -> Self {
        match id {
            IdRepr::Text(s) => s,
            IdRepr::Number(n) => n.to_string(),
        }
    }
}

/// Deserializes an ID that GOG may send as a string or as a number.
pub(crate) fn gog_id<'de, D: Deserializer<'de>>(deserializer: D) -> Result<String, D::Error> {
    IdRepr::deserialize(deserializer).map(Into::into)
}

/// [`gog_id`] for an ID that may be `null`. Use with `#[serde(default)]`.
pub(crate) fn optional_gog_id<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<String>, D::Error> {
    Ok(Option::<IdRepr>::deserialize(deserializer)?.map(Into::into))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::GALAXY_CLIENT_ID;

    fn entry(client_id: &str, connect: Option<&str>) -> PresenceEntry {
        PresenceEntry {
            client_id: Some(client_id.into()),
            connect: connect.map(Into::into),
            ..PresenceEntry::default()
        }
    }

    #[test]
    fn test_merge_presence() {
        let galaxy = entry(GALAXY_CLIENT_ID, None);
        let game = entry("555", Some("lobby"));

        assert_eq!(merge_presence(&[]).state, PresenceState::Offline);
        let online = merge_presence(std::slice::from_ref(&galaxy));
        assert_eq!(online.state, PresenceState::Online);
        let unknown_client = merge_presence(&[PresenceEntry::default()]);
        assert_eq!(unknown_client.state, PresenceState::Online);

        for entries in [[galaxy.clone(), game.clone()], [game, galaxy]] {
            let merged = merge_presence(&entries);
            assert_eq!(merged.state, PresenceState::InGame);
            assert_eq!(merged.client_id.as_deref(), Some("555"));
            assert_eq!(merged.connect.as_deref(), Some("lobby"));
        }

        let (lobby, other) = (entry("555", Some("lobby")), entry("666", None));
        for entries in [[lobby.clone(), other.clone()], [other, lobby]] {
            let merged = merge_presence(&entries);
            assert_eq!(merged.client_id.as_deref(), Some("555"));
            assert_eq!(merged.connect.as_deref(), Some("lobby"));
        }

        // Client "0" is a hidden game: in game, but never joinable.
        let secret = merge_presence(&[entry("0", Some("lobby"))]);
        assert_eq!(secret.state, PresenceState::InGame);
        assert_eq!(secret.connect, None);
    }

    #[test]
    fn test_debug_hides_the_join_string() {
        let entry = entry("555", Some("lobby-secret"));
        let merged = merge_presence(std::slice::from_ref(&entry));
        assert!(!format!("{entry:?} {merged:?}").contains("lobby-secret"));
    }

    #[test]
    fn test_resolve_game_title() {
        let known = [
            KnownGame {
                client_id: None,
                product_id: Some("9"),
                title: "By product",
            },
            KnownGame {
                client_id: Some("555"),
                product_id: Some("10"),
                title: "By client",
            },
        ];
        let title = |client, game| resolve_game_title(client, game, &known);
        assert_eq!(title(Some("555"), Some("9")), Some("By client"));
        assert_eq!(title(Some("1"), Some("9")), Some("By product"));
        assert_eq!(title(Some("1"), Some("2")), None);
        assert_eq!(title(None, None), None);
    }
}
