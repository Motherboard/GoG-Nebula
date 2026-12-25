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

/// What a user is doing.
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

impl FriendPresence {
    pub const OFFLINE: Self = Self {
        state: PresenceState::Offline,
        client_id: None,
        game_id: None,
        status_text: None,
        connect: None,
    };

    /// From the status GOG lists for a user.
    pub(crate) fn from_status(
        client_id: Option<String>,
        game_id: Option<String>,
        status_text: Option<String>,
        connect: Option<String>,
    ) -> Self {
        let filled = |text: Option<String>| text.filter(|t| !t.is_empty());
        let (client_id, game_id) = (filled(client_id), filled(game_id));
        let client = client_id.as_deref();
        let in_game = game_id.is_some() || client.is_some_and(|id| id != GALAXY_CLIENT_ID);
        let joinable = in_game && client != Some(HIDDEN_GAME_CLIENT_ID);
        Self {
            state: if in_game {
                PresenceState::InGame
            } else {
                PresenceState::Online
            },
            status_text: filled(status_text),
            connect: filled(connect).filter(|_| joinable),
            client_id,
            game_id,
        }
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

    fn status(client_id: &str, connect: Option<&str>) -> FriendPresence {
        let connect = connect.map(Into::into);
        FriendPresence::from_status(Some(client_id.into()), None, None, connect)
    }

    #[test]
    fn test_presence_from_status() {
        assert_eq!(status(GALAXY_CLIENT_ID, None).state, PresenceState::Online);
        let unknown_client = FriendPresence::from_status(None, None, None, None);
        assert_eq!(unknown_client.state, PresenceState::Online);

        let game = status("555", Some("lobby"));
        assert_eq!(game.state, PresenceState::InGame);
        assert_eq!(game.connect.as_deref(), Some("lobby"));
        assert_eq!(status("555", Some("")).connect, None);

        // Client "0" is a hidden game: in game, but never joinable.
        let secret = status("0", Some("lobby"));
        assert_eq!(secret.state, PresenceState::InGame);
        assert_eq!(secret.connect, None);
    }

    #[test]
    fn test_debug_hides_the_join_string() {
        let presence = status("555", Some("lobby-secret"));
        assert!(!format!("{presence:?}").contains("lobby-secret"));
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
