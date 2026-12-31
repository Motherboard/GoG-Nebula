//! GOG friends: what the window can ask for, and what comes back.

mod handlers;
mod inviting;
mod joins;
mod runtime;

#[cfg(test)]
mod tests;

use std::collections::HashMap;

use nebula_core::error::NebulaError;
use nebula_core::pusher::transport::PusherEvent;
use nebula_core::social::invites::{GameInvite, InviteKey};
use nebula_core::social::models::{Friend, FriendPresence, FriendRequest, UserSearchResult};

pub(super) use inviting::Lobby;
pub(super) use runtime::SocialRuntime;

/// People are named by their GOG user ID.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SocialCommand {
    Refresh,
    SetFilter(String),
    /// An empty ID selects nobody.
    SelectFriend(String),
    Accept(String),
    Decline(String),
    Remove(String),
    Search(String),
    SendRequest(String),
    /// Whatever the button of the invite says.
    JoinInvite(InviteKey),
    DismissInvite(InviteKey),
    JoinFriend(String),
    /// To the lobby of the running game.
    InviteFriend(String),
    /// The friends shown over the game.
    ClosePanel,
    /// Starts the game with the launch options the user has seen.
    LaunchHeld(u64),
    CancelHeld(u64),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Change {
    Accept,
    Decline,
    Remove,
    SendRequest,
}

/// Answers from GOG carry the `number` of their request; see
/// [`SocialRuntime::is_newest`].
pub(super) enum SocialEvent {
    Live(PusherEvent),
    /// Live events were lost.
    LiveLagged,
    /// The online status found that the GOG session is over.
    SignInLost,
    Friends {
        number: u64,
        friends: Vec<Friend>,
    },
    Incoming {
        number: u64,
        requests: Vec<FriendRequest>,
    },
    Outgoing {
        number: u64,
        requests: Vec<FriendRequest>,
    },
    Presence {
        number: u64,
        presence: HashMap<String, FriendPresence>,
    },
    /// The invites GOG kept for us.
    InviteInbox(Result<Vec<GameInvite>, NebulaError>),
    /// A refresh ended.
    Loaded {
        /// Friends and both kinds of requests are up to date.
        lists_fetched: bool,
        result: Result<(), NebulaError>,
    },
    /// Fetching presence alone failed.
    PresenceFailed(NebulaError),
    /// Time to fetch what live events said has changed.
    FetchChanges,
    /// Once a minute.
    Tick,
    Searched {
        number: u64,
        result: Result<Option<UserSearchResult>, NebulaError>,
    },
    Changed {
        user_id: String,
        username: String,
        change: Change,
        /// `true` if we are friends now.
        result: Result<bool, NebulaError>,
    },
    /// An online game signed in to the comm server.
    GameSignedIn {
        slug: String,
        client_id: String,
    },
    /// A running game was told to join a friend, or could not be told.
    JoinDelivered {
        slug: String,
        username: String,
        delivered: bool,
    },
    /// A game invite has been over the game for long enough.
    AnnouncementEnded(InviteKey),
    /// GOG has answered to an invite of ours.
    Invited {
        user_id: String,
        username: String,
        /// The game's.
        title: String,
        result: Result<(), NebulaError>,
    },
}

impl SocialEvent {
    /// The error of a request that failed.
    fn error(&self) -> Option<&NebulaError> {
        match self {
            Self::PresenceFailed(e) => Some(e),
            Self::InviteInbox(result) => result.as_ref().err(),
            Self::Loaded { result, .. } => result.as_ref().err(),
            Self::Searched { result, .. } => result.as_ref().err(),
            Self::Changed { result, .. } => result.as_ref().err(),
            Self::Invited { result, .. } => result.as_ref().err(),
            _ => None,
        }
    }
}
