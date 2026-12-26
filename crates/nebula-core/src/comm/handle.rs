//! Access to the games connected to a [`CommServer`](super::CommServer) from the
//! rest of the program.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use std::time::Duration;

use futures_util::future::join_all;
use prost::Message;
use tokio::sync::{broadcast, mpsc, oneshot};
use tokio::time::timeout;
use tracing::{debug, warn};

use crate::auth::GameCredentials;
use crate::comm::framing::Frame;
use crate::comm::CommEvent;
use crate::encode_galaxy_user_id;
use crate::proto::{overlay, pb, webbroker};

/// Messages waiting for one game. A game that reads too slowly misses the ones
/// that do not fit.
const OUTBOUND_CAPACITY: usize = 64;

/// A join that the game has not been sent by then has failed.
const JOIN_TIMEOUT: Duration = Duration::from_millis(2500);

/// A message to write to a game.
pub(super) struct Outbound {
    pub(super) frame: Arc<Frame>,
    /// Tells the sender that it was written. A message whose sender has given up
    /// must not be written.
    pub(super) written: Option<oneshot::Sender<()>>,
}

/// A handle to a comm server. It works before the server runs, and keeps
/// working, with nothing connected, after it has stopped.
#[derive(Clone)]
pub struct CommHandle {
    user_id: Arc<str>,
    events: broadcast::Sender<CommEvent>,
    registry: Registry,
}

impl CommHandle {
    pub(super) fn new(user_id: &str, events: broadcast::Sender<CommEvent>) -> Self {
        Self {
            user_id: user_id.into(),
            events,
            registry: Registry::default(),
        }
    }

    /// Adds a connection, with the messages to write to it.
    pub(super) fn register(&self) -> (Registration, mpsc::Receiver<Outbound>) {
        let (outbound, outbound_rx) = mpsc::channel(OUTBOUND_CAPACITY);
        let mut connections = self.registry.lock();
        let id = connections.next_id;
        connections.next_id += 1;
        let connection = Connection {
            credentials: None,
            topics: HashSet::new(),
            outbound,
        };
        connections.by_id.insert(id, connection);
        let registry = self.registry.clone();
        (Registration { registry, id }, outbound_rx)
    }

    /// The GOG account the server was started for.
    pub fn user_id(&self) -> &str {
        &self.user_id
    }

    pub fn subscribe_events(&self) -> broadcast::Receiver<CommEvent> {
        self.events.subscribe()
    }

    /// The topics that connected games are subscribed to, each one once.
    pub fn subscribed_topics(&self) -> Vec<String> {
        let connections = self.registry.lock();
        let topics: HashSet<_> = connections.by_id.values().flat_map(|c| &c.topics).collect();
        topics.into_iter().cloned().collect()
    }

    /// Queues a message for every game subscribed to `topic`. Never waits.
    pub fn forward_topic_message(&self, topic: &str, content: &str, id: u64) {
        let subscribers: Vec<_> = {
            let connections = self.registry.lock();
            let subscribed = connections.by_id.values();
            subscribed
                .filter(|c| c.topics.contains(topic))
                .map(|c| c.outbound.clone())
                .collect()
        };
        if subscribers.is_empty() {
            return;
        }
        debug!(topic, games = subscribers.len(), "passing a live event on");
        let frame = Arc::new(topic_message_frame(topic, content, id));
        for outbound in subscribers {
            // A closed queue is a game that has just disconnected.
            let message = Outbound {
                frame: frame.clone(),
                written: None,
            };
            if let Err(mpsc::error::TrySendError::Full(_)) = outbound.try_send(message) {
                warn!(topic, "a game is not reading; dropped a message for it");
            }
        }
    }

    /// Whether the game with `client_id` is connected and signed in.
    pub fn is_signed_in(&self, client_id: &str) -> bool {
        let connections = self.registry.lock();
        let mut games = connections.by_id.values();
        games.any(|c| c.client_id() == Some(client_id))
    }

    /// What the game with `client_id` has signed in with, while it is connected.
    pub fn game_credentials(&self, client_id: &str) -> Option<GameCredentials> {
        let connections = self.registry.lock();
        let mut games = connections.by_id.values();
        let game = games.find(|c| c.client_id() == Some(client_id))?;
        game.credentials.clone()
    }

    /// Tells the game with `client_id` to join a friend's session, if it is
    /// signed in. Returns how many connections it was written to, after at most
    /// 2.5 seconds. It is not written any more after that.
    pub async fn send_game_join_request(
        &self,
        client_id: &str,
        inviter_id: u64,
        connection_string: &str,
    ) -> usize {
        let games: Vec<_> = {
            let connections = self.registry.lock();
            let signed_in = connections.by_id.values();
            signed_in
                .filter(|c| c.client_id() == Some(client_id))
                .map(|c| c.outbound.clone())
                .collect()
        };
        let frame = Arc::new(join_request_frame(client_id, inviter_id, connection_string));
        let sent = games.into_iter().map(|outbound| {
            let (written, was_written) = oneshot::channel();
            let message = Outbound {
                frame: frame.clone(),
                written: Some(written),
            };
            timeout(JOIN_TIMEOUT, async move {
                outbound.send(message).await.is_ok() && was_written.await.is_ok()
            })
        });
        let sent = join_all(sent).await;
        let written = sent.iter().filter(|sent| **sent == Ok(true)).count();
        debug!(
            connections = sent.len(),
            written, "wrote a join to the game"
        );
        written
    }

    /// Makes games that sign in from now on ask us to invite friends, with
    /// [`CommEvent::InviteDialogRequested`], instead of doing nothing. We must
    /// then let the user choose whom.
    pub fn announce_overlay(&self) {
        self.registry.lock().overlay_announced = true;
    }
}

fn topic_message_frame(topic: &str, content: &str, id: u64) -> Frame {
    let payload = webbroker::MessageFromTopic {
        topic: Some(topic.to_string()),
        content: Some(content.to_string()),
        id: Some(id),
    }
    .encode_to_vec();
    notification_frame(
        webbroker::MessageSort::MessageSort as u32,
        webbroker::MessageType::MessageFromTopic as u32,
        payload,
    )
}

fn join_request_frame(client_id: &str, inviter_id: u64, connection_string: &str) -> Frame {
    let payload = overlay::GameJoinRequestNotification {
        inviter_id: Some(encode_galaxy_user_id(inviter_id)),
        connection_string: Some(connection_string.to_string()),
        // A game ignores a join that is not for its own client ID.
        client_id: Some(client_id.to_string()),
    }
    .encode_to_vec();
    notification_frame(
        overlay::MessageSort::MessageSort as u32,
        overlay::MessageType::GameJoinRequestNotification as u32,
        payload,
    )
}

/// A message that is not an answer.
pub(super) fn notification_frame(sort: u32, msg_type: u32, payload: Vec<u8>) -> Frame {
    let header = pb::Header {
        sort,
        r#type: msg_type,
        size: Some(payload.len() as u32),
        ..Default::default()
    };
    Frame { header, payload }
}

/// The games connected to one server. Locked only briefly, never while waiting.
#[derive(Clone, Default)]
struct Registry(Arc<Mutex<Connections>>);

#[derive(Default)]
struct Connections {
    next_id: u64,
    overlay_announced: bool,
    by_id: HashMap<u64, Connection>,
}

struct Connection {
    /// Set once the game has signed in.
    credentials: Option<GameCredentials>,
    topics: HashSet<String>,
    outbound: mpsc::Sender<Outbound>,
}

impl Connection {
    fn client_id(&self) -> Option<&str> {
        self.credentials.as_ref().map(|c| c.client_id.as_str())
    }
}

impl Registry {
    fn lock(&self) -> MutexGuard<'_, Connections> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// One connection's entry, removed when this is dropped.
pub(super) struct Registration {
    registry: Registry,
    id: u64,
}

impl Registration {
    pub(super) fn add_topic(&self, topic: &str) {
        if let Some(connection) = self.registry.lock().by_id.get_mut(&self.id) {
            connection.topics.insert(topic.to_string());
        }
    }

    pub(super) fn set_credentials(&self, credentials: GameCredentials) {
        if let Some(connection) = self.registry.lock().by_id.get_mut(&self.id) {
            connection.credentials = Some(credentials);
        }
    }

    pub(super) fn client_id(&self) -> Option<String> {
        let connections = self.registry.lock();
        let client_id = connections.by_id.get(&self.id)?.client_id()?;
        Some(client_id.to_string())
    }

    pub(super) fn overlay_announced(&self) -> bool {
        self.registry.lock().overlay_announced
    }
}

impl Drop for Registration {
    fn drop(&mut self) {
        self.registry.lock().by_id.remove(&self.id);
    }
}

#[cfg(test)]
pub(crate) mod test_util {
    use super::*;

    /// A game connected to a comm server, without the network.
    pub(crate) struct FakeGame {
        pub(crate) comm: CommHandle,
        registration: Registration,
        outbound: mpsc::Receiver<Outbound>,
    }

    impl FakeGame {
        pub(crate) fn connect() -> Self {
            let comm = CommHandle::new("111", broadcast::channel(64).0);
            let (registration, outbound) = comm.register();
            Self {
                comm,
                registration,
                outbound,
            }
        }

        pub(crate) fn subscribe(&self, topic: &str) {
            self.registration.add_topic(topic);
            let topic = topic.to_string();
            self.emit(CommEvent::TopicSubscribed { topic });
        }

        pub(crate) fn emit(&self, event: CommEvent) {
            let _ = self.comm.events.send(event);
        }

        pub(crate) async fn next_message(&mut self) -> webbroker::MessageFromTopic {
            let frame = self.outbound.recv().await.unwrap().frame;
            webbroker::MessageFromTopic::decode(frame.payload.as_slice()).unwrap()
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::auth::{AuthClient, AuthTokens};
    use crate::comm::handlers::{dispatch_frame, ConnectionState, HandlerState};

    #[test]
    fn test_registry_is_updated_before_the_event() {
        let (events, mut events_rx) = broadcast::channel(8);
        let comm = CommHandle::new("111", events.clone());
        let tokens = AuthTokens {
            user_id: "111".into(),
            username: "me".into(),
            access_token: "a".into(),
            refresh_token: "r".into(),
            expires_at: u64::MAX,
        };
        let state = HandlerState {
            auth_client: AuthClient::new().unwrap(),
            tokens: Arc::new(tokio::sync::Mutex::new(tokens)),
            auth_path: None,
            events,
        };
        let (registration, _outbound) = comm.register();
        let mut conn = ConnectionState::new(registration);
        let payload = webbroker::SubscribeTopicRequest {
            topic: Some("friends".into()),
        }
        .encode_to_vec();
        let mut request = topic_message_frame("", "", 0);
        request.header.r#type = webbroker::MessageType::SubscribeTopicRequest as u32;
        request.header.size = Some(payload.len() as u32);
        request.payload = payload;

        // While the registry is locked the request cannot update it, so there
        // must be no event yet either.
        let locked = comm.registry.lock();
        let early = std::thread::scope(|scope| {
            scope.spawn(|| {
                let runtime = tokio::runtime::Builder::new_current_thread().build();
                runtime
                    .unwrap()
                    .block_on(dispatch_frame(request, &state, &mut conn))
            });
            std::thread::sleep(Duration::from_millis(100));
            let early = events_rx.try_recv();
            drop(locked);
            early
        });
        assert!(early.is_err(), "{early:?}");
        assert_eq!(comm.subscribed_topics(), ["friends"]);
        let topic = "friends".to_string();
        let event = events_rx.try_recv().unwrap();
        assert_eq!(event, CommEvent::TopicSubscribed { topic });
    }
}
