//! Game invites, and joining a friend's game session.
//!
//! A join waits until the game has signed in to our comm server, then a moment
//! more, and is then handed to the game. Only one is under way at a time.

use std::time::Duration;

use nebula_core::auth::current_unix_secs;
use nebula_core::notify::notify_game_invite;
use nebula_core::redacted::RedactedString;
use nebula_core::social::games::KnownGames;
use nebula_core::social::invites::{GameInvite, InviteKey, InviteSource};
use nebula_core::social::models::FriendPresence;
use tracing::debug;

use super::runtime::OwnedTask;
use super::{SocialEvent, SocialRuntime};
use crate::join_state::{resolve_join, ActiveJoin, JoinAction, JoinContext, JoinTarget};
use crate::social_state::invite_title;
use crate::state::{GameKey, GameTab};
use crate::worker::jobs::ActiveJobHandle;
use crate::worker::WorkerState;

/// A first launch may download Proton before the game starts.
const JOIN_DEADLINE: Duration = Duration::from_secs(600);
/// Between a game's sign-in and the join, so that the game is ready for it.
const SETTLE_DELAY: Duration = Duration::from_millis(500);

/// A game session to join.
pub(super) struct Session {
    /// The listed invite to it, which goes once the join has succeeded.
    invite: Option<InviteKey>,
    /// The connection string is from the friend's status.
    from_status: bool,
    /// The friend.
    pub(super) user_id: String,
    username: String,
    pub(super) client_id: String,
    game_id: Option<String>,
    pub(super) connection_string: RedactedString,
}

impl Session {
    fn from_invite(key: InviteKey, invite: GameInvite) -> Self {
        Self {
            invite: Some(key),
            from_status: false,
            user_id: invite.sender_id,
            username: invite.sender_username,
            client_id: invite.client_id,
            game_id: invite.game_id,
            connection_string: invite.connection_string,
        }
    }
    /// Takes the newest connection string from the friend's status. GOG leaves
    /// an open session out of it at times, so that changes nothing.
    fn update(&mut self, presence: Option<&FriendPresence>) {
        let open = presence.and_then(FriendPresence::open_session);
        if let Some(open) = open.filter(|open| open.client_id == self.client_id) {
            self.connection_string = open.connect.clone();
        }
    }
}

/// Holds all it needs, because the invite may expire or be replaced meanwhile.
pub(super) struct PendingJoin {
    pub(super) id: u64,
    pub(super) slug: String,
    pub(super) session: Session,
    stage: JoinStage,
}

enum JoinStage {
    /// Until the game signs in, or for ten minutes.
    WaitingForGame(#[allow(dead_code)] OwnedTask),
    Settling(#[allow(dead_code)] OwnedTask),
    Delivering,
}

impl PendingJoin {
    /// Whether `invite` is from the friend it joins, to the same game, and the
    /// game has not been told to join yet.
    fn can_change_by(&self, invite: &GameInvite) -> bool {
        invite.is_from(&self.session.user_id, &self.session.client_id)
            && !matches!(self.stage, JoinStage::Delivering)
    }

    /// Joins by a newer `invite` instead, if it is from the same friend to the
    /// same game: they may have closed the first session.
    fn take_over(&mut self, key: InviteKey, invite: &GameInvite, source: InviteSource) {
        // What the inbox has may be older than a friend's status.
        let newer = !self.session.from_status || source == InviteSource::Push;
        if newer && self.can_change_by(invite) {
            debug!(slug = self.slug, "the join uses a newer invite");
            self.session = Session::from_invite(key, invite.clone());
        }
    }
}

impl SocialRuntime {
    fn join_with_id(&mut self, join_id: u64) -> Option<&mut PendingJoin> {
        self.join.as_mut().filter(|join| join.id == join_id)
    }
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
                    user_id: &join.session.user_id,
                    waiting: matches!(join.stage, JoinStage::WaitingForGame(_)),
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
            if let Some(join) = &mut runtime.join {
                join.take_over(new.key, &invite, source);
            }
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
        self.join_session(Session::from_invite(key, invite));
    }

    /// Also cancels a join of the same friend in the same game, as the invite
    /// shows it, unless the game may know of it already. A game that was launched
    /// for it keeps running.
    pub(super) fn dismiss_invite(&mut self, key: InviteKey) {
        let Some(runtime) = self.social_runtime.as_mut() else {
            return;
        };
        if let Some(invite) = runtime.invites.remove(key) {
            let cancelled = runtime.join.take_if(|join| join.can_change_by(&invite));
            debug!(
                cancelled_join = cancelled.is_some(),
                "dismissed a game invite"
            );
        }
    }

    pub(super) fn join_friend(&mut self, user_id: String) {
        let friends = &self.social.friends;
        let friend = friends.iter().find(|f| f.user_id == user_id);
        let presence = self.social.presence.get(&user_id);
        let open = presence.and_then(FriendPresence::open_session);
        if let Some((friend, open)) = friend.zip(open) {
            let runtime = self.social_runtime.as_ref();
            let mut invites = runtime.iter().flat_map(|r| r.invites.invites());
            let invite = invites.find(|listed| listed.invite.is_from(&user_id, open.client_id));
            let session = Session {
                invite: invite.map(|listed| listed.key),
                from_status: true,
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
        let from_status = session.from_status;
        debug!(?action, from_status, "clicked to join a friend");
        match action {
            JoinAction::Join { slug } => self.begin_join(slug, session),
            JoinAction::LaunchAndJoin { slug } => {
                if self.start_game_launch(&slug, false) {
                    self.begin_join(slug, session);
                }
            }
            JoinAction::ViewInLibrary { game_id } => self.show_in_library(game_id),
            JoinAction::Waiting(_) | JoinAction::Disabled(_) | JoinAction::NotOwned => {}
        }
    }

    /// `slug` runs or was just launched.
    fn begin_join(&mut self, slug: String, session: Session) {
        let Some(runtime) = self.social_runtime.as_mut() else {
            return;
        };
        let game = self.running_games.get(&slug);
        let comm = game.and_then(|game| game.comm.as_ref());
        let signed_in = comm.is_some_and(|comm| comm.is_signed_in(&session.client_id));
        debug!(slug, signed_in, "starting a join");
        let id = runtime.next_join_id();
        let deadline = runtime.send_after(JOIN_DEADLINE, SocialEvent::JoinTimedOut { join_id: id });
        runtime.join = Some(PendingJoin {
            id,
            slug,
            session,
            stage: JoinStage::WaitingForGame(deadline),
        });
        if signed_in {
            self.deliver_join(id);
        }
    }

    pub(super) fn game_signed_in(&mut self, slug: &str, client_id: &str) {
        let Some(runtime) = self.social_runtime.as_mut() else {
            return;
        };
        let waits_for_it = |join: &PendingJoin| {
            join.slug == slug
                && join.session.client_id == client_id
                && matches!(join.stage, JoinStage::WaitingForGame(_))
        };
        let Some(join_id) = runtime
            .join
            .as_ref()
            .filter(|j| waits_for_it(j))
            .map(|j| j.id)
        else {
            debug!(slug, client_id, "a game signed in; no join waits for it");
            return;
        };
        debug!(slug, client_id, "a game signed in; its join comes next");
        let settled = runtime.send_after(SETTLE_DELAY, SocialEvent::JoinSettled { join_id });
        if let Some(join) = runtime.join_with_id(join_id) {
            join.stage = JoinStage::Settling(settled);
        }
    }

    pub(super) fn deliver_join(&mut self, join_id: u64) {
        let Some(runtime) = self.social_runtime.as_mut() else {
            return;
        };
        let Some(mut join) = runtime.join.take_if(|join| join.id == join_id) else {
            return;
        };
        let game = self.running_games.get(&join.slug);
        // It has signed in, so its comm server is known.
        if let Some(comm) = game.and_then(|game| game.comm.clone()) {
            if join.session.from_status {
                let presence = self.social.presence.get(&join.session.user_id);
                join.session.update(presence);
            }
            debug!(slug = join.slug, "telling the game to join");
            join.stage = JoinStage::Delivering;
            runtime.deliver_join(&join, comm);
            runtime.join = Some(join);
        } else {
            debug!(slug = join.slug, "cannot join: the game is gone");
        }
    }

    pub(super) fn finish_join(&mut self, join_id: u64, delivered: bool) {
        let Some(join) = self.take_join(join_id) else {
            return;
        };
        debug!(slug = join.slug, delivered, "the join ended");
        if !delivered {
            let game = self.game_name(&join.slug);
            let friend = known_name(&join.session.username);
            self.banner_err(format!(
                "{game} could not be told to join {friend}. Try again."
            ));
        } else if let (Some(key), Some(runtime)) =
            (join.session.invite, self.social_runtime.as_mut())
        {
            runtime.invites.remove(key);
        }
    }

    pub(super) fn give_up_join(&mut self, join_id: u64) {
        if let Some(join) = self.take_join(join_id) {
            debug!(slug = join.slug, "gave up a join: the game never signed in");
            let game = self.game_name(&join.slug);
            let friend = known_name(&join.session.username);
            self.banner_err(format!(
                "{game} did not connect to GOG within 10 minutes, so it was not told to join {friend}."
            ));
        }
    }

    fn take_join(&mut self, join_id: u64) -> Option<PendingJoin> {
        let runtime = self.social_runtime.as_mut()?;
        runtime.join.take_if(|join| join.id == join_id)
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
