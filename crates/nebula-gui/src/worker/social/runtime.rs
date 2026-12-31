use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use nebula_core::auth::{current_unix_secs, is_terminal_auth_error, GameCredentials};
use nebula_core::comm::CommHandle;
use nebula_core::error::NebulaError;
use nebula_core::pusher::bridge::spawn_bridge;
use nebula_core::pusher::transport::{
    spawn_pusher, PusherCommands, PusherEvent, PusherHandle, PusherOptions, PusherTimings,
};
use nebula_core::redacted::RedactedString;
use nebula_core::social::heartbeat::{
    AppearOnline, HeartbeatOptions, PresenceHeartbeat, HEARTBEAT_INTERVAL,
};
use nebula_core::social::invites::{InviteKey, InviteTracker};
use nebula_core::social::models::AddFriendOutcome;
use nebula_core::social::AccountClient;
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::{broadcast, mpsc, watch};
use tokio::task::{JoinHandle, JoinSet};

use super::joins::{HeldLaunch, Session};
use super::{Change, SocialEvent};
use crate::worker::events::InternalEvent;

/// Live events come in bursts; one request answers them all.
const FETCH_DELAY: Duration = Duration::from_millis(500);
/// How long a new game invite is shown over the running game.
const ANNOUNCED_FOR: Duration = Duration::from_secs(20);
const TICK: Duration = Duration::from_secs(60);

/// What a request to GOG needs, and where its answer goes.
#[derive(Clone)]
pub(in crate::worker) struct Requests {
    pub account: AccountClient,
    pub social_generation: u64,
    pub events: mpsc::UnboundedSender<InternalEvent>,
    pub numbers: Arc<AtomicU64>,
}

impl Requests {
    fn send(&self, event: SocialEvent) {
        let _ = self.events.send(InternalEvent::Social {
            social_generation: self.social_generation,
            event,
        });
    }

    fn next_number(&self) -> u64 {
        self.numbers.fetch_add(1, Ordering::Relaxed) + 1
    }

    /// Fetches everything, and sends each part as soon as it is there. GOG keeps
    /// the parts on different servers, so one that fails holds up no other.
    /// `known_friends` are asked about if the list of friends cannot be fetched.
    /// Returns whether all lists were fetched, and the first error.
    async fn load(&self, known_friends: Vec<String>) -> (bool, Result<(), NebulaError>) {
        let mut first_error = None;
        let lists_fetched = match self.load_parts(known_friends, &mut first_error).await {
            Ok(lists_fetched) => lists_fetched,
            // The sign-in is lost, which matters more than any other error.
            Err(e) => return (false, Err(e)),
        };
        (lists_fetched, first_error.map_or(Ok(()), Err))
    }

    async fn load_parts(
        &self,
        known_friends: Vec<String>,
        first_error: &mut Option<NebulaError>,
    ) -> Result<bool, NebulaError> {
        let mut pass_on = |part: Result<SocialEvent, NebulaError>| {
            match part {
                Ok(event) => self.send(event),
                Err(e) if is_terminal_auth_error(&e) => return Err(e),
                Err(e) => drop(first_error.get_or_insert(e)),
            }
            Ok(first_error.is_none())
        };
        let mut tokens = self.account.tokens().await?;
        let auth = &mut self.account.auth(&mut tokens);

        let number = self.next_number();
        let friends = self.account.social.fetch_friends(auth).await;
        let user_ids = friends.as_ref().map_or(known_friends, |friends| {
            friends.iter().map(|f| f.user_id.clone()).collect()
        });
        pass_on(friends.map(|friends| SocialEvent::Friends { number, friends }))?;

        let number = self.next_number();
        let requests = self.account.social.fetch_incoming_requests(auth).await;
        pass_on(requests.map(|requests| SocialEvent::Incoming { number, requests }))?;

        let number = self.next_number();
        let requests = self.account.social.fetch_outgoing_requests(auth).await;
        let lists_fetched =
            pass_on(requests.map(|requests| SocialEvent::Outgoing { number, requests }))?;

        let number = self.next_number();
        let presence = self.account.social.fetch_presence(auth, &user_ids).await;
        pass_on(presence.map(|presence| SocialEvent::Presence { number, presence }))?;
        Ok(lists_fetched)
    }

    async fn load_presence(&self, user_ids: &[String]) -> Result<(), NebulaError> {
        let mut tokens = self.account.tokens().await?;
        let number = self.next_number();
        let auth = &mut self.account.auth(&mut tokens);
        let presence = self.account.social.fetch_presence(auth, user_ids).await?;
        self.send(SocialEvent::Presence { number, presence });
        Ok(())
    }

    async fn change(&self, user_id: &str, change: Change) -> Result<bool, NebulaError> {
        let mut tokens = self.account.tokens().await?;
        let auth = &mut self.account.auth(&mut tokens);
        match change {
            Change::Accept => {
                self.account
                    .social
                    .accept_friend_request(auth, user_id)
                    .await?
            }
            Change::Decline => {
                self.account
                    .social
                    .decline_friend_request(auth, user_id)
                    .await?
            }
            Change::Remove => self.account.social.remove_friend(auth, user_id).await?,
            Change::SendRequest => {
                let outcome = self.account.social.add_friend(auth, user_id).await?;
                return Ok(outcome == AddFriendOutcome::Accepted);
            }
        }
        Ok(change == Change::Accept)
    }
}

/// A background task that ends when this is dropped.
struct OwnedTask(JoinHandle<()>);

impl Drop for OwnedTask {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Everything that runs for one GOG session. Dropping it stops all of it at once.
pub(in crate::worker) struct SocialRuntime {
    requests: Requests,
    pusher: PusherHandle,
    heartbeat: PresenceHeartbeat,
    appear_online: watch::Sender<bool>,
    /// All requests and timers.
    tasks: JoinSet<()>,
    /// What passes live events on to the running games, by slug.
    bridges: HashMap<String, OwnedTask>,
    pub(super) invites: InviteTracker,
    /// Waits until the user has seen its launch options.
    pub(super) held_launch: Option<HeldLaunch>,
    /// Reading the inbox failed, so an invite may be missing.
    pub(super) inbox_missed: bool,
    /// The highest request number whose answer was used, for each list or user.
    used: HashMap<String, u64>,
    refreshing: bool,
    /// User IDs of the friends on screen.
    pub(super) friends: Vec<String>,
    /// Something changed while a refresh was under way.
    refresh_again: bool,
    /// A request failed, so what is on screen may be old.
    out_of_date: bool,
    fetch_scheduled: bool,
    all_changed: bool,
    changed_users: HashSet<String>,
    /// Users whose change succeeded but is not in the lists yet.
    pub(super) settling: Vec<String>,
    minutes_waited: u32,
}

impl SocialRuntime {
    pub(in crate::worker) fn start(
        requests: Requests,
        pusher_url: String,
        appear_online: bool,
    ) -> Self {
        let account = requests.account.clone();
        let pusher = spawn_pusher(PusherOptions {
            url: pusher_url,
            auth_client: account.auth_client.clone(),
            auth_path: account.auth_path.clone(),
            user_id: account.user_id.clone(),
            timings: PusherTimings::default(),
        });
        let live = pusher.commands().subscribe_events();
        let (appear_online, setting) = watch::channel(appear_online);
        let (sign_in_lost_tx, sign_in_lost) = mpsc::unbounded_channel();
        let heartbeat = PresenceHeartbeat::spawn(
            HeartbeatOptions {
                account,
                appear_online: AppearOnline::Live(setting),
                interval: HEARTBEAT_INTERVAL,
            },
            sign_in_lost_tx,
        );
        let mut tasks = JoinSet::new();
        tasks.spawn(pass_on(requests.clone(), live, sign_in_lost));
        Self {
            requests,
            pusher,
            heartbeat,
            appear_online,
            tasks,
            bridges: HashMap::new(),
            invites: InviteTracker::new(current_unix_secs()),
            held_launch: None,
            inbox_missed: false,
            used: HashMap::new(),
            refreshing: false,
            friends: vec![],
            refresh_again: false,
            out_of_date: false,
            fetch_scheduled: false,
            all_changed: false,
            changed_users: HashSet::new(),
            settling: Vec::new(),
            minutes_waited: 0,
        }
    }

    /// Stops at once, and shows the user as offline in the background.
    pub(in crate::worker) fn stop(self) {
        self.heartbeat.stop_and_detach_clear();
    }

    /// Stops and shows the user as offline, in at most 3.5 seconds.
    pub(in crate::worker) async fn shutdown(self) {
        drop((self.tasks, self.bridges));
        self.pusher.shutdown().await;
        self.heartbeat.stop_and_clear_status().await;
    }

    pub(in crate::worker) fn set_appear_online(&self, appear_online: bool) {
        self.appear_online.send_if_modified(|current| {
            let changed = *current != appear_online;
            *current = appear_online;
            changed
        });
    }

    pub(super) fn hold_launch(&mut self, slug: String, session: Session) {
        self.held_launch = Some(HeldLaunch {
            key: self.requests.next_number(),
            slug,
            session,
        });
    }

    fn spawn<F, Fut>(&mut self, run: F)
    where
        F: FnOnce(Requests) -> Fut,
        Fut: std::future::Future<Output = ()> + Send + 'static,
    {
        while self.tasks.try_join_next().is_some() {}
        self.tasks.spawn(run(self.requests.clone()));
    }

    /// Whether the answer to request `number` is newer than the last one used for
    /// `what` (a list or a user), and marks it as used. A slow old answer must
    /// not replace a newer one.
    pub(super) fn is_newest(&mut self, what: &str, number: u64) -> bool {
        let used = self.used.entry(what.to_string()).or_default();
        let newest = number > *used;
        *used = number.max(*used);
        newest
    }

    /// Reports when an invite has been over the game for long enough.
    pub(super) fn end_announcement_later(&mut self, key: InviteKey) {
        self.spawn(move |requests| async move {
            tokio::time::sleep(ANNOUNCED_FOR).await;
            requests.send(SocialEvent::AnnouncementEnded(key));
        });
    }

    /// On its own, as it is on a server that friends do not need.
    fn read_inbox(&mut self) {
        self.inbox_missed = false;
        self.spawn(|requests| async move {
            let result = requests.account.load_invite_inbox().await;
            requests.send(SocialEvent::InviteInbox(result));
        });
    }

    /// Fetches all lists, now or right after the refresh under way, and the
    /// invites.
    pub(in crate::worker) fn refresh(&mut self) {
        if self.refreshing {
            self.refresh_again = true;
            return;
        }
        self.refreshing = true;
        self.minutes_waited = 0;
        self.read_inbox();
        let friends = self.friends.clone();
        self.spawn(|requests| async move {
            let (lists_fetched, result) = requests.load(friends).await;
            requests.send(SocialEvent::Loaded {
                lists_fetched,
                result,
            });
        });
    }

    /// Call when a refresh has ended. Without `success`, what is on screen may be
    /// old. Returns whether another one follows.
    pub(super) fn end_refresh(&mut self, success: bool) -> bool {
        self.out_of_date = !success;
        self.refreshing = false;
        let again = std::mem::take(&mut self.refresh_again);
        if again {
            self.refresh();
        }
        again
    }

    /// Notes that the presence of `user_id` changed, or without one that anything
    /// may have, and fetches it soon.
    pub(super) fn note_change(&mut self, user_id: Option<String>) {
        match user_id {
            Some(user_id) => drop(self.changed_users.insert(user_id)),
            None => self.all_changed = true,
        }
        if !self.fetch_scheduled {
            self.fetch_scheduled = true;
            self.spawn(|requests| async move {
                tokio::time::sleep(FETCH_DELAY).await;
                requests.send(SocialEvent::FetchChanges);
            });
        }
    }

    /// Fetches what changed. Only friends' presence is shown.
    pub(super) fn fetch_changes(&mut self) {
        self.fetch_scheduled = false;
        let mut user_ids: Vec<String> = self.changed_users.drain().collect();
        if std::mem::take(&mut self.all_changed) {
            return self.refresh();
        }
        user_ids.retain(|id| self.friends.contains(id));
        self.fetch_presence(user_ids);
    }

    /// Call once a minute. Fetches what live events do not say: every minute while
    /// someone is `watching`, else every other minute.
    pub(super) fn tick(&mut self, watching: bool, connected: bool) {
        self.invites.expire(current_unix_secs());
        self.minutes_waited += 1;
        if !watching && self.minutes_waited < 2 {
            return;
        }
        // While connected, live events say when a list changes.
        if connected && !self.out_of_date {
            self.recheck_presence();
            if self.inbox_missed {
                self.read_inbox();
            }
        } else {
            self.refresh();
        }
    }

    /// Call when fetching presence alone has failed.
    pub(super) fn presence_failed(&mut self) {
        self.out_of_date = true;
        if self.refreshing {
            // It may have asked before the change that this was about.
            self.refresh();
        }
    }

    /// Fetches the presence of all friends. GOG announces who comes online, but
    /// not who leaves.
    fn recheck_presence(&mut self) {
        self.minutes_waited = 0;
        self.fetch_presence(self.friends.clone());
    }

    fn fetch_presence(&mut self, user_ids: Vec<String>) {
        if user_ids.is_empty() {
            return;
        }
        self.spawn(|requests| async move {
            if let Err(e) = requests.load_presence(&user_ids).await {
                requests.send(SocialEvent::PresenceFailed(e));
            }
        });
    }

    pub(super) fn change(&mut self, user_id: String, username: String, change: Change) {
        self.spawn(|requests| async move {
            let result = requests.change(&user_id, change).await;
            requests.send(SocialEvent::Changed {
                user_id,
                username,
                change,
                result,
            });
        });
    }

    /// Invites the friend to the session of the game `title`.
    pub(super) fn invite(
        &mut self,
        credentials: GameCredentials,
        connection_string: RedactedString,
        user_id: String,
        username: String,
        title: String,
    ) {
        self.spawn(|requests| async move {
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

    /// Returns the number that the answer will carry.
    pub(super) fn search(&mut self, username: String) -> u64 {
        let number = self.requests.next_number();
        self.spawn(|requests| async move {
            let result = async {
                let mut tokens = requests.account.tokens().await?;
                let auth = &mut requests.account.auth(&mut tokens);
                requests.account.social.find_user(auth, &username).await
            }
            .await;
            requests.send(SocialEvent::Searched { number, result });
        });
        number
    }

    pub(super) fn connect_game(&mut self, slug: String, comm: CommHandle) {
        let commands: PusherCommands = self.pusher.commands();
        self.bridges
            .insert(slug, OwnedTask(spawn_bridge(comm, commands)));
    }

    /// Call when a game ends or was told to.
    pub(in crate::worker) fn disconnect_game(&mut self, slug: &str) {
        self.bridges.remove(slug);
    }

    /// Tells the game behind `comm` to join, and reports whether it was told.
    pub(super) fn deliver_join(&mut self, slug: String, session: Session, comm: CommHandle) {
        self.spawn(move |requests| async move {
            let delivered = match session.user_id.parse() {
                Ok(inviter_id) => {
                    let code = session.connection_string.expose();
                    let sent = comm.send_game_join_request(&session.client_id, inviter_id, code);
                    sent.await > 0
                }
                Err(_) => false,
            };
            requests.send(SocialEvent::JoinDelivered {
                slug,
                username: session.username,
                delivered,
            });
        });
    }

    #[cfg(test)]
    pub(super) fn is_refreshing(&self) -> bool {
        self.refreshing
    }

    #[cfg(test)]
    pub(super) fn bridge(&self, slug: &str) -> Option<tokio::task::AbortHandle> {
        self.bridges.get(slug).map(|b| b.0.abort_handle())
    }
}

/// Turns everything that happens by itself into events for the worker.
async fn pass_on(
    requests: Requests,
    mut live: broadcast::Receiver<PusherEvent>,
    mut sign_in_lost: mpsc::UnboundedReceiver<NebulaError>,
) {
    let start = tokio::time::Instant::now() + TICK;
    let mut ticks = tokio::time::interval_at(start, TICK);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        requests.send(tokio::select! {
            event = live.recv() => match event {
                // Messages only games understand.
                Ok(PusherEvent::TopicMessage { parsed: None, .. }) => continue,
                Ok(event) => SocialEvent::Live(event),
                Err(RecvError::Lagged(_)) => SocialEvent::LiveLagged,
                Err(RecvError::Closed) => return,
            },
            Some(_) = sign_in_lost.recv() => SocialEvent::SignInLost,
            _ = ticks.tick() => SocialEvent::Tick,
        });
    }
}
