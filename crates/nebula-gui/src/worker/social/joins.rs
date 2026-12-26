//! Game invites, and joining a friend's game session.
//!
//! A game that runs is told to join; one that does not is started with the
//! session. Nobody tells us whether it then joins, so invites stay on screen
//! and can be used again.

use nebula_core::auth::current_unix_secs;
use nebula_core::notify::notify_game_invite;
use nebula_core::redacted::RedactedString;
use nebula_core::social::games::KnownGames;
use nebula_core::social::invites::{GameInvite, InviteKey, InviteSource};
use nebula_core::social::models::FriendPresence;
use tracing::debug;

use crate::join_state::{resolve_join, ActiveJoin, JoinAction, JoinContext, JoinTarget};
use crate::social_state::invite_title;
use crate::state::{GameKey, GameTab};
use crate::worker::jobs::ActiveJobHandle;
use crate::worker::WorkerState;

/// A friend's game session to join.
pub(super) struct Session {
    /// The friend.
    pub(super) user_id: String,
    username: String,
    pub(super) client_id: String,
    game_id: Option<String>,
    pub(super) connection_string: RedactedString,
}

/// A running game is being told to join.
pub(super) struct PendingJoin {
    id: u64,
    pub(super) slug: String,
    /// The friend.
    user_id: String,
    username: String,
}

impl WorkerState {
    pub(super) fn join_context(&self) -> JoinContext<'_> {
        let runtime = self.social_runtime.as_ref();
        JoinContext {
            known: KnownGames {
                configured: &self.config.games,
                client_ids: &self.local_client_ids,
                library: self.library_cache.as_ref(),
            },
            running: self
                .running_games
                .iter()
                .map(|(slug, game)| {
                    let run = game.run(self.social_generation, &self.auth_view.user_id);
                    (slug.as_str(), run)
                })
                .collect(),
            job: self.active_job.as_ref().map(ActiveJobHandle::as_job_ref),
            active: runtime
                .and_then(|r| r.join.as_ref())
                .map(|join| ActiveJoin {
                    slug: &join.slug,
                    user_id: &join.user_id,
                }),
        }
    }

    pub(super) fn receive_invites(&mut self, invites: Vec<GameInvite>, source: InviteSource) {
        let Some(runtime) = self.social_runtime.as_mut() else {
            return;
        };
        let known = KnownGames {
            configured: &self.config.games,
            client_ids: &self.local_client_ids,
            library: self.library_cache.as_ref(),
        };
        let now = current_unix_secs();
        for invite in invites {
            let new = runtime.invites.observe(invite.clone(), source, now);
            debug!(
                ?source,
                client_id = invite.client_id,
                from_us = invite.sender_id == self.auth_view.user_id,
                new = new.is_some(),
                "a game invite came"
            );
            let Some(new) = new else {
                continue;
            };
            if new.notify && self.config.social.desktop_notifications {
                let title = invite_title(&invite, known).unwrap_or_default();
                notify_game_invite(self.notifier.as_ref(), &invite.sender_username, title);
            }
        }
    }

    pub(super) fn join_invite(&mut self, key: InviteKey) {
        let runtime = self.social_runtime.as_ref();
        let listed = runtime.and_then(|r| r.invites.invites().iter().find(|l| l.key == key));
        // Gone or replaced since the click.
        let Some(invite) = listed.map(|l| l.invite.clone()) else {
            debug!("cannot join: the invite is gone");
            return;
        };
        self.join_session(Session {
            user_id: invite.sender_id,
            username: invite.sender_username,
            client_id: invite.client_id,
            game_id: invite.game_id,
            connection_string: invite.connection_string,
        });
    }

    /// Whatever was started for it goes on.
    pub(super) fn dismiss_invite(&mut self, key: InviteKey) {
        if let Some(runtime) = self.social_runtime.as_mut() {
            let was_listed = runtime.invites.remove(key).is_some();
            debug!(was_listed, "dismissed a game invite");
        }
    }

    pub(super) fn join_friend(&mut self, user_id: String) {
        let friends = &self.social.friends;
        let friend = friends.iter().find(|f| f.user_id == user_id);
        let presence = self.social.presence.get(&user_id);
        let open = presence.and_then(FriendPresence::open_session);
        if let Some((friend, open)) = friend.zip(open) {
            let session = Session {
                username: friend.username.clone(),
                client_id: open.client_id.into(),
                game_id: open.product_id.map(Into::into),
                connection_string: open.connect.clone(),
                user_id,
            };
            self.join_session(session);
        }
    }

    fn join_session(&mut self, session: Session) {
        let target = JoinTarget {
            user_id: &session.user_id,
            client_id: &session.client_id,
            game_id: session.game_id.as_deref(),
        };
        let action = resolve_join(&target, &self.join_context());
        debug!(?action, "clicked to join a friend");
        match action {
            JoinAction::Join { slug } => self.tell_to_join(slug, session),
            JoinAction::LaunchAndJoin { slug } => {
                self.start_game_launch(&slug, false, Some(session.connection_string));
            }
            JoinAction::ViewInLibrary { game_id } => self.show_in_library(game_id),
            JoinAction::Waiting(_) | JoinAction::Disabled(_) | JoinAction::NotOwned => {}
        }
    }

    fn tell_to_join(&mut self, slug: String, session: Session) {
        let game = self.running_games.get(&slug);
        let comm = game.and_then(|game| game.comm.clone());
        let Some((runtime, comm)) = self.social_runtime.as_mut().zip(comm) else {
            return;
        };
        debug!(slug, "telling the game to join");
        let id = runtime.next_join_id();
        runtime.join = Some(PendingJoin {
            id,
            slug,
            user_id: session.user_id.clone(),
            username: session.username.clone(),
        });
        runtime.deliver_join(id, session, comm);
    }

    pub(super) fn finish_join(&mut self, join_id: u64, delivered: bool) {
        let runtime = self.social_runtime.as_mut();
        let Some(join) = runtime.and_then(|r| r.join.take_if(|join| join.id == join_id)) else {
            return;
        };
        debug!(slug = join.slug, delivered, "the join ended");
        if !delivered {
            let game = self.game_name(&join.slug);
            let friend = known_name(&join.username);
            self.banner_err(format!(
                "{game} could not be told to join {friend}. Try again."
            ));
        }
    }

    fn game_name(&self, slug: &str) -> String {
        let game = self.running_games.get(slug);
        game.map_or_else(|| "The game".into(), |game| game.name.clone())
    }

    fn show_in_library(&mut self, game_id: String) {
        self.friends_open = false;
        self.tab = GameTab::Library;
        self.selected_key = Some(GameKey::Library(game_id));
        self.search.clear();
        self.sink.clear_search();
        self.push_snapshot_and_maybe_cover();
    }
}

fn known_name(username: &str) -> &str {
    match username.trim() {
        "" => "your friend",
        name => name,
    }
}
