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

use super::SocialRuntime;
use crate::join_state::{is_plain_code, resolve_join, JoinAction, JoinContext, JoinTarget};
use crate::social_state::{invite_title, HeldLaunchView};
use crate::state::{GameKey, GameTab};
use crate::worker::jobs::ActiveJobHandle;
use crate::worker::WorkerState;

/// A friend's game session to join.
pub(super) struct Session {
    /// The friend.
    pub(super) user_id: String,
    pub(super) username: String,
    pub(super) client_id: String,
    game_id: Option<String>,
    pub(super) connection_string: RedactedString,
    /// None if their status showed it.
    invite: Option<InviteKey>,
}

/// A game to start with a friend's session once the user has agreed to the
/// launch options in it.
pub(super) struct HeldLaunch {
    /// Of the question to the user, so that a late click answers no other.
    pub(super) key: u64,
    pub(super) slug: String,
    pub(super) session: Session,
}

impl WorkerState {
    pub(super) fn join_context(&self) -> JoinContext<'_> {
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
                // A full-screen game hides the notification.
                if !self.running_games.is_empty() && self.sink.shows_over_games() {
                    debug!("showing an invite over the game");
                    self.social.announced.push(new.key);
                    runtime.end_announcement_later(new.key);
                }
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
        self.end_announcement(key);
        self.join_session(Session {
            user_id: invite.sender_id,
            username: invite.sender_username,
            client_id: invite.client_id,
            game_id: invite.game_id,
            connection_string: invite.connection_string,
            invite: Some(key),
        });
    }

    /// Takes the invite off the game. It stays in the window.
    pub(super) fn end_announcement(&mut self, key: InviteKey) {
        self.social.announced.retain(|announced| *announced != key);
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
                invite: None,
                user_id,
            };
            self.join_session(session);
        }
    }

    fn resolve_session(&self, session: &Session) -> JoinAction {
        let target = JoinTarget {
            client_id: &session.client_id,
            game_id: session.game_id.as_deref(),
        };
        resolve_join(&target, &self.join_context())
    }

    fn join_session(&mut self, session: Session) {
        let action = self.resolve_session(&session);
        debug!(?action, "clicked to join a friend");
        match action {
            JoinAction::Join { slug } => self.tell_to_join(slug, session),
            JoinAction::LaunchAndJoin { slug }
                if is_plain_code(session.connection_string.expose()) =>
            {
                self.start_game_launch(&slug, false, Some(session.connection_string));
            }
            JoinAction::LaunchAndJoin { slug } => {
                debug!(slug, "asking about unusual launch options");
                if let Some(runtime) = self.social_runtime.as_mut() {
                    runtime.hold_launch(slug, session);
                }
            }
            JoinAction::ViewInLibrary { game_id } => self.show_in_library(game_id),
            JoinAction::Disabled(_) | JoinAction::NotOwned => {}
        }
    }

    pub(super) fn held_launch_view(&self) -> Option<HeldLaunchView> {
        let held = self.social_runtime.as_ref()?.held_launch.as_ref()?;
        let game = self.config.games.get(&held.slug)?;
        let session = &held.session;
        let code = &session.connection_string;
        Some(HeldLaunchView::new(
            held.key,
            &session.username,
            &game.name,
            code,
        ))
    }

    /// Forgets the launch when its invite is gone or the game can no longer be
    /// started with it.
    pub(super) fn drop_old_held_launch(&mut self) {
        let is_old = |runtime: &SocialRuntime, held: &HeldLaunch| {
            let listed = |key| runtime.invites.invites().iter().any(|l| l.key == key);
            let slug = held.slug.clone();
            !held.session.invite.is_none_or(listed)
                || self.resolve_session(&held.session) != JoinAction::LaunchAndJoin { slug }
        };
        let runtime = self.social_runtime.as_ref();
        let held = runtime.and_then(|r| Some((r, r.held_launch.as_ref()?)));
        if held.is_some_and(|(runtime, held)| is_old(runtime, held)) {
            self.take_held_launch();
        }
    }

    fn take_held_launch(&mut self) -> Option<HeldLaunch> {
        self.social_runtime.as_mut()?.held_launch.take()
    }

    fn is_held(&self, key: u64) -> bool {
        let held = self.social_runtime.as_ref().map(|r| &r.held_launch);
        held.is_some_and(|held| held.as_ref().is_some_and(|h| h.key == key))
    }

    /// The user has seen the launch options and wants the game to start.
    pub(super) fn launch_held(&mut self, key: u64) {
        // Things may have changed since the click.
        self.drop_old_held_launch();
        if !self.is_held(key) {
            debug!("cannot launch: the question is gone");
            return;
        }
        if let Some(held) = self.take_held_launch() {
            debug!(slug = held.slug, "the launch options were accepted");
            let code = held.session.connection_string;
            self.start_game_launch(&held.slug, false, Some(code));
        }
    }

    pub(super) fn cancel_held(&mut self, key: u64) {
        if self.is_held(key) {
            debug!("the launch options were refused");
            self.take_held_launch();
        }
    }

    fn tell_to_join(&mut self, slug: String, session: Session) {
        let game = self.running_games.get(&slug);
        let comm = game.and_then(|game| game.comm.clone());
        let Some((runtime, comm)) = self.social_runtime.as_mut().zip(comm) else {
            return;
        };
        debug!(slug, "telling the game to join");
        runtime.deliver_join(slug, session, comm);
    }

    pub(super) fn finish_join(&mut self, slug: &str, username: &str, delivered: bool) {
        debug!(slug, delivered, "the join ended");
        // Nobody needs an error about a game that was stopped.
        let game = self.running_games.get(slug).filter(|g| !g.stop_requested);
        if let (Some(game), false) = (game, delivered) {
            let (game, friend) = (&game.name, known_name(username));
            self.banner_err(format!(
                "{game} could not be told to join {friend}. Try again."
            ));
        }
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
