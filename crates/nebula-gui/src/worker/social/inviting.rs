//! Inviting friends to the user's own game.

use nebula_core::error::NebulaError;
use nebula_core::notify::notify_lobby;
use nebula_core::redacted::RedactedString;

use super::SocialEvent;
use crate::join_state::GameRun;
use crate::worker::{RunningGameHandle, WorkerState};

const NO_LOBBY: &str = "To invite friends, click invite in your game's multiplayer lobby.";

/// What the game gave us to invite friends with.
#[derive(Debug, PartialEq, Eq)]
pub(in crate::worker) struct Lobby {
    /// Of the game.
    pub client_id: String,
    pub connection_string: RedactedString,
}

impl WorkerState {
    /// The lobby that friends can be invited to, with its game, or why there is
    /// none.
    pub(super) fn open_lobby(&self) -> Result<(&RunningGameHandle, &Lobby), &'static str> {
        let mut reason = NO_LOBBY;
        for game in self.running_games.values() {
            match game.run(self.social_generation, &self.auth_view.user_id) {
                // There is only one of these at a time.
                GameRun::Online => {
                    let lobby = game.lobby.as_ref().ok_or(NO_LOBBY)?;
                    return Ok((game, lobby));
                }
                GameRun::Offline => reason = "Restart the game online to invite friends",
                GameRun::Closing => reason = "The game is closing",
            }
        }
        Err(reason)
    }

    /// The player clicked invite in a lobby. The game leaves it to us to show
    /// friends.
    pub(in crate::worker) fn lobby_opened(&mut self, slug: &str, lobby: Lobby) {
        let Some(game) = self.running_games.get_mut(slug) else {
            return;
        };
        // It comes with every click.
        if game.lobby.as_ref() == Some(&lobby) {
            return;
        }
        game.lobby = Some(lobby);
        let notify = self.social_runtime.is_some() && self.config.social.desktop_notifications;
        if let (true, Ok((game, _))) = (notify, self.open_lobby()) {
            notify_lobby(self.notifier.as_ref(), &game.name);
        }
        // Also if they cannot be invited now: it says why.
        self.friends_open = true;
        self.push_snapshot_and_maybe_cover();
    }

    pub(super) fn invite_friend(&mut self, user_id: String) {
        let friends = &self.social.friends;
        let friend = friends.iter().find(|f| f.user_id == user_id);
        // Gone since the click.
        let (Some(friend), Ok((game, lobby))) = (friend, self.open_lobby()) else {
            return;
        };
        let (username, title) = (friend.username.clone(), game.name.clone());
        let connection_string = lobby.connection_string.clone();
        let comm = game.comm.as_ref();
        let Some(credentials) = comm.and_then(|c| c.game_credentials(&lobby.client_id)) else {
            return self.banner_err(format!(
                "Could not invite {username}: {title} is no longer connected."
            ));
        };
        let Some(runtime) = self.social_runtime.as_mut() else {
            return;
        };
        // A second click while the first one is under way does nothing.
        if !self.social.inviting.insert(user_id.clone()) {
            return;
        }
        runtime.spawn(|requests| async move {
            let account = &requests.account;
            let result = async {
                let mut tokens = account.tokens().await?;
                let auth = account.auth(&mut tokens);
                let social = &account.social;
                social
                    .send_game_invitation(&auth, &credentials, &user_id, &connection_string)
                    .await
            }
            .await;
            requests.send(SocialEvent::Invited {
                user_id,
                username,
                title,
                result,
            });
        });
    }

    pub(super) fn finish_invite(
        &mut self,
        user_id: &str,
        username: &str,
        title: &str,
        result: Result<(), NebulaError>,
    ) {
        self.social.inviting.remove(user_id);
        match result {
            Ok(()) => self.banner_ok(format!("Invited {username} to {title}.")),
            Err(e) => self.banner_err(format!("Could not invite {username}: {e}")),
        }
    }
}
