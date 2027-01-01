//! Inviting friends to the user's own game.

use std::time::Instant;

use nebula_core::error::NebulaError;
use nebula_core::notify::{notify_lobby, notify_lobby_needs_window};
use nebula_core::redacted::RedactedString;
use tracing::debug;

use crate::join_state::GameRun;
use crate::social_state::PanelState;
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
                GameRun::Online | GameRun::NotConnected => {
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
        let repeated = game.lobby.as_ref() == Some(&lobby);
        game.lobby = Some(lobby);
        if !repeated {
            self.social.invited.clear();
        }
        let signed_in = self.social_runtime.is_some();
        let problem = self.open_lobby().err();
        debug!(slug, repeated, signed_in, problem, "a game opened a lobby");
        match self.open_lobby() {
            Ok(_) if signed_in && self.sink.shows_over_games() => {
                debug!("showing friends over the game");
                self.social.panel = Some(PanelState {
                    clicked: Instant::now(),
                    problem: String::new(),
                });
                return self.push_social();
            }
            // It comes with every click.
            Ok(_) if repeated => return,
            // The window for one game has no friends.
            lobby if self.play.is_some() => {
                if lobby.is_ok() && signed_in && self.config.social.desktop_notifications {
                    notify_lobby_needs_window(self.notifier.as_ref());
                }
                return;
            }
            Ok((game, _)) if signed_in && self.config.social.desktop_notifications => {
                notify_lobby(self.notifier.as_ref(), &game.name);
            }
            Err(reason) if signed_in => self.banner_err(reason),
            // The tab says that the user has to sign in.
            _ => {}
        }
        debug!("switching to the Friends tab");
        self.friends_open = true;
        self.push_snapshot_and_maybe_cover();
    }

    pub(super) fn invite_friend(&mut self, user_id: String) {
        let friends = &self.social.friends;
        let friend = friends.iter().find(|f| f.user_id == user_id);
        // Gone since the click.
        let (Some(friend), Ok((game, lobby))) = (friend, self.open_lobby()) else {
            debug!("cannot invite: the friend or the lobby is gone");
            return;
        };
        let (username, title) = (friend.username.clone(), game.name.clone());
        let connection_string = lobby.connection_string.clone();
        let comm = game.comm.as_ref();
        let Some(credentials) = comm.and_then(|c| c.game_credentials(&lobby.client_id)) else {
            debug!("cannot invite: the game is not connected");
            return self.invite_failed(format!(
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
        debug!("inviting a friend");
        if let Some(panel) = &mut self.social.panel {
            panel.problem.clear();
        }
        runtime.invite(credentials, connection_string, user_id, username, title);
    }

    pub(super) fn finish_invite(
        &mut self,
        user_id: &str,
        username: &str,
        title: &str,
        result: Result<(), NebulaError>,
    ) {
        self.social.inviting.remove(user_id);
        let error = result.as_ref().err().map(tracing::field::display);
        debug!(ok = result.is_ok(), error, "GOG answered to our invite");
        match result {
            Ok(()) => {
                self.social.invited.insert(user_id.to_string());
                self.banner_ok(format!("Invited {username} to {title}."));
            }
            Err(e) => self.invite_failed(format!("Could not invite {username}: {e}")),
        }
    }

    /// Says so in the window and over the game.
    fn invite_failed(&mut self, problem: String) {
        if let Some(panel) = &mut self.social.panel {
            panel.problem.clone_from(&problem);
        }
        self.banner_err(problem);
    }
}
