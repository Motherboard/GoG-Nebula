use nebula_core::auth::is_terminal_auth_error;
use nebula_core::comm::{CommEvent, CommHandle};
use nebula_core::error::NebulaError;
use nebula_core::launcher::CommReadyHook;
use nebula_core::notify::notify_friend_request;
use nebula_core::pusher::protocol::ParsedTopicEvent;
use nebula_core::pusher::transport::PusherEvent;
use nebula_core::social::invites::InviteSource;
use nebula_core::social::AccountClient;
use tokio::sync::broadcast::error::RecvError;
use tracing::debug;

use super::runtime::Requests;
use super::{Change, Lobby, SocialCommand, SocialEvent, SocialRuntime};
use crate::social_state::{
    project_social, LiveStatus, SearchState, SocialProjectionContext, SocialState,
};
use crate::worker::events::InternalEvent;
use crate::worker::WorkerState;

impl WorkerState {
    /// Starts friends, live events and the online status for the account on
    /// screen, unless they run already or GOG refuses the account.
    pub(in crate::worker) fn start_social(&mut self) {
        if self.social_runtime.is_some() || !self.auth_view.logged_in || self.auth_view.expired {
            return;
        }
        let requests = Requests {
            account: AccountClient {
                social: self.social_client.clone(),
                auth_client: self.auth_client.clone(),
                auth_path: self.auth_path(),
                user_id: self.auth_view.user_id.clone(),
            },
            social_generation: self.social_generation,
            events: self.ev_tx.clone(),
            numbers: Default::default(),
        };
        let appear_online = self.config.social.appear_online;
        debug!(appear_online, "starting friends and live events");
        let mut runtime = SocialRuntime::start(requests, self.pusher_url.clone(), appear_online);
        runtime.refresh();
        self.social_runtime = Some(runtime);
    }

    pub(in crate::worker) fn stop_social(&mut self) {
        if let Some(runtime) = self.social_runtime.take() {
            debug!("stopping friends and live events");
            runtime.stop();
        }
        self.social = SocialState::default();
    }

    /// Shows friends, if anything about them looks different now.
    pub(in crate::worker) fn push_social(&mut self) {
        self.drop_old_held_launch();
        let runtime = self.social_runtime.as_ref();
        let snapshot = project_social(
            &self.social,
            &SocialProjectionContext {
                auth: &self.auth_view,
                social_generation: self.social_generation,
                invites: runtime.map_or(&[], |r| r.invites.invites()),
                joins: self.join_context(),
                lobby: self.open_lobby().map(|(game, _)| game.name.as_str()),
                held_launch: self.held_launch_view(),
            },
        );
        if self.last_social.as_ref() != Some(&snapshot) {
            self.sink.push_social(snapshot.clone());
            self.last_social = Some(snapshot);
        }
    }

    pub(in crate::worker) fn handle_social_command(&mut self, command: SocialCommand) {
        let Some(runtime) = self.social_runtime.as_mut() else {
            return;
        };
        match command {
            SocialCommand::Refresh => runtime.refresh(),
            SocialCommand::SetFilter(filter) => self.social.filter = filter,
            SocialCommand::SelectFriend(user_id) => {
                self.social.selected = Some(user_id).filter(|id| !id.is_empty());
            }
            SocialCommand::Accept(user_id) => self.change_friend(user_id, Change::Accept),
            SocialCommand::Decline(user_id) => self.change_friend(user_id, Change::Decline),
            SocialCommand::Remove(user_id) => self.change_friend(user_id, Change::Remove),
            SocialCommand::SendRequest(user_id) => {
                self.change_friend(user_id, Change::SendRequest);
            }
            SocialCommand::Search(username) => {
                let username = username.trim();
                self.social.search = if username.is_empty() {
                    SearchState::Idle
                } else {
                    SearchState::Searching(runtime.search(username.to_string()))
                };
            }
            SocialCommand::JoinInvite(key) => self.join_invite(key),
            SocialCommand::DismissInvite(key) => self.dismiss_invite(key),
            SocialCommand::JoinFriend(user_id) => self.join_friend(user_id),
            SocialCommand::InviteFriend(user_id) => self.invite_friend(user_id),
            SocialCommand::ClosePanel => self.social.panel = None,
            SocialCommand::LaunchHeld(key) => self.launch_held(key),
            SocialCommand::CancelHeld(key) => self.cancel_held(key),
        }
        self.push_social();
    }

    /// Reports the comm server of an online game, when the game signs in to it,
    /// and its lobbies.
    pub(in crate::worker) fn game_ready_hook(&self, slug: &str) -> CommReadyHook {
        let (events, slug) = (self.ev_tx.clone(), slug.to_string());
        let social_generation = self.social_generation;
        Box::new(move |comm: CommHandle| {
            // Before the game starts, so that no sign-in is missed.
            let mut game_events = comm.subscribe_events();
            comm.announce_overlay();
            let _ = events.send(InternalEvent::GameReady {
                social_generation,
                slug: slug.clone(),
                comm,
            });
            tokio::spawn(async move {
                loop {
                    match game_events.recv().await {
                        Ok(CommEvent::ClientAuthenticated { client_id, .. }) => {
                            let slug = slug.clone();
                            let _ = events.send(InternalEvent::Social {
                                social_generation,
                                event: SocialEvent::GameSignedIn { slug, client_id },
                            });
                        }
                        Ok(CommEvent::InviteDialogRequested {
                            client_id,
                            connection_string,
                        }) => {
                            let _ = events.send(InternalEvent::LobbyOpened {
                                slug: slug.clone(),
                                lobby: Lobby {
                                    client_id,
                                    connection_string,
                                },
                            });
                        }
                        Ok(_) | Err(RecvError::Lagged(_)) => {}
                        Err(RecvError::Closed) => return,
                    }
                }
            });
        })
    }

    fn change_friend(&mut self, user_id: String, change: Change) {
        let Some(runtime) = self.social_runtime.as_mut() else {
            return;
        };
        let username = match (self.social.relationship(&user_id).1, &self.social.search) {
            (Some(username), _) => username.to_string(),
            (None, SearchState::Found(user)) if user.user_id == user_id => user.username.clone(),
            // Gone since the click.
            _ => return,
        };
        // A second click while the first one is under way does nothing.
        if self.social.busy.insert(user_id.clone()) {
            debug!(?change, "changing a friend");
            runtime.change(user_id, username, change);
        }
    }

    /// Connects an online game whose comm server is up.
    pub(in crate::worker) async fn connect_game(&mut self, slug: String, comm: CommHandle) {
        if !self.auth_view.logged_in || comm.user_id() != self.auth_view.user_id {
            debug!(slug, "a game of another account gets no friends");
            return;
        }
        if self.auth_view.expired {
            self.recover_shown_account().await;
        }
        if let Some(game) = self.running_games.get_mut(&slug) {
            game.comm = Some(comm.clone());
        }
        if let Some(runtime) = &mut self.social_runtime {
            debug!(slug, "connected a game to friends");
            runtime.connect_game(slug, comm);
        }
    }

    pub(in crate::worker) async fn handle_social_event(&mut self, event: SocialEvent) {
        let Some(runtime) = self.social_runtime.as_mut() else {
            return;
        };
        if event.error().is_some_and(is_terminal_auth_error) {
            return self.reconcile_shown_account().await;
        }
        match event {
            SocialEvent::Live(PusherEvent::AuthLost) | SocialEvent::SignInLost => {
                return self.reconcile_shown_account().await;
            }
            SocialEvent::Live(PusherEvent::Connected) => {
                self.social.live = LiveStatus::Connected;
                runtime.refresh();
            }
            SocialEvent::Live(PusherEvent::Disconnected) => {
                self.social.live = LiveStatus::Reconnecting;
            }
            SocialEvent::Live(PusherEvent::TopicMessage { parsed, .. }) => match parsed {
                Some(ParsedTopicEvent::FriendRequestReceived { username, .. }) => {
                    if self.config.social.desktop_notifications {
                        notify_friend_request(self.notifier.as_ref(), &username);
                    }
                    runtime.note_change(None);
                }
                Some(ParsedTopicEvent::FriendListChanged) => runtime.note_change(None),
                Some(ParsedTopicEvent::PresenceUpdated { user_id }) => {
                    runtime.note_change(Some(user_id));
                }
                Some(ParsedTopicEvent::GameInviteReceived(invite)) => {
                    self.receive_invites(vec![*invite], InviteSource::Push);
                }
                None => {}
            },
            SocialEvent::LiveLagged => runtime.note_change(None),
            SocialEvent::FetchChanges => {
                runtime.fetch_changes();
            }
            SocialEvent::Tick => {
                let connected = self.social.live == LiveStatus::Connected;
                runtime.tick(self.friends_open, connected);
            }
            SocialEvent::Friends { number, friends } => {
                if runtime.is_newest("friends", number) {
                    runtime.friends = friends.iter().map(|f| f.user_id.clone()).collect();
                    self.social.friends = friends;
                    self.social.loaded = true;
                }
            }
            SocialEvent::Incoming { number, requests } => {
                if runtime.is_newest("incoming", number) {
                    self.social.incoming = requests;
                }
            }
            SocialEvent::Outgoing { number, requests } => {
                if runtime.is_newest("outgoing", number) {
                    self.social.outgoing = requests;
                }
            }
            SocialEvent::Presence { number, presence } => {
                for (user_id, presence) in presence {
                    if runtime.is_newest(&user_id, number) {
                        self.social.presence.insert(user_id, presence);
                    }
                }
            }
            SocialEvent::InviteInbox(Ok(invites)) => {
                self.receive_invites(invites, InviteSource::Inbox);
            }
            SocialEvent::InviteInbox(Err(e)) => {
                debug!("could not read the invite inbox: {e}");
                runtime.inbox_missed = true;
            }
            SocialEvent::GameSignedIn { slug, client_id } => {
                // It can be told to join from now on.
                debug!(slug, client_id, "a game signed in");
            }
            SocialEvent::JoinDelivered {
                slug,
                username,
                delivered,
            } => self.finish_join(&slug, &username, delivered),
            SocialEvent::AnnouncementEnded(key) => self.end_announcement(key),
            SocialEvent::Invited {
                user_id,
                username,
                title,
                result,
            } => self.finish_invite(&user_id, &username, &title, result),
            SocialEvent::Loaded {
                lists_fetched,
                result,
            } => {
                self.finish_refresh(lists_fetched, result);
            }
            SocialEvent::PresenceFailed(e) => {
                debug!("could not fetch who is online: {e}");
                runtime.presence_failed();
            }
            SocialEvent::Searched { number, result } => {
                if self.social.search != SearchState::Searching(number) {
                    return;
                }
                self.social.search = match result {
                    Ok(Some(user)) => SearchState::Found(user),
                    Ok(None) => SearchState::NotFound,
                    Err(e) => SearchState::Failed(format!("Search failed: {e}")),
                };
            }
            SocialEvent::Changed {
                user_id,
                username,
                change,
                result,
            } => {
                self.finish_change(user_id, &username, change, result);
            }
        }
        self.push_social();
    }

    fn finish_refresh(&mut self, lists_fetched: bool, result: Result<(), NebulaError>) {
        let Some(runtime) = self.social_runtime.as_mut() else {
            return;
        };
        let another_follows = runtime.end_refresh(result.is_ok());
        let error = result.as_ref().err().map(tracing::field::display);
        debug!(lists_fetched, error, "refreshed friends");
        // Not a banner: nobody asked for most refreshes, and it could cover
        // something more important.
        self.social.problem = match result {
            Ok(()) => String::new(),
            Err(e) => format!("Could not update your friends: {e}"),
        };
        if another_follows || !lists_fetched {
            return;
        }
        for user_id in runtime.settling.drain(..) {
            self.social.busy.remove(&user_id);
        }
        // Else the page would turn by itself once they are on a list again.
        let selected = self.social.selected.as_deref();
        if selected.is_some_and(|id| self.social.relationship(id).1.is_none()) {
            self.social.selected = None;
        }
    }

    fn finish_change(
        &mut self,
        user_id: String,
        username: &str,
        change: Change,
        result: Result<bool, NebulaError>,
    ) {
        let Some(runtime) = self.social_runtime.as_mut() else {
            return;
        };
        let error = result.as_ref().err().map(tracing::field::display);
        debug!(?change, error, "GOG answered to a friend change");
        match &result {
            // The row stays disabled until the lists show the change.
            Ok(_) => runtime.settling.push(user_id),
            Err(_) => drop(self.social.busy.remove(&user_id)),
        }
        // After an error, too: GOG may refuse because our lists are old.
        runtime.refresh();
        match result {
            Ok(true) => self.banner_ok(format!("You and {username} are now friends.")),
            Ok(false) => self.banner_ok(match change {
                Change::SendRequest => format!("Friend request sent to {username}."),
                Change::Remove => format!("Removed {username} from your friends."),
                _ => format!("Declined {username}'s friend request."),
            }),
            Err(e) => {
                let what = match change {
                    Change::Accept => format!("accept {username}'s friend request"),
                    Change::Decline => format!("decline {username}'s friend request"),
                    Change::Remove => format!("remove {username} from your friends"),
                    Change::SendRequest => format!("send {username} a friend request"),
                };
                self.banner_err(format!("Could not {what}: {e}"));
            }
        }
    }
}
