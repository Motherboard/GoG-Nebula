//! Access to the games connected to a [`CommServer`](super::CommServer) from the
//! rest of the program.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use prost::Message;
use tokio::sync::{broadcast, mpsc};
use tracing::warn;

use crate::comm::framing::Frame;
use crate::comm::CommEvent;
use crate::proto::{pb, webbroker};

/// Messages waiting for one game. A game that reads too slowly misses the ones
/// that do not fit.
const OUTBOUND_CAPACITY: usize = 64;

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
    pub(super) fn register(&self) -> (Registration, mpsc::Receiver<Arc<Frame>>) {
        let (outbound, outbound_rx) = mpsc::channel(OUTBOUND_CAPACITY);
        let mut connections = self.registry.lock();
        let id = connections.next_id;
        connections.next_id += 1;
        let topics = HashSet::new();
        connections
            .by_id
            .insert(id, Connection { topics, outbound });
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
        let frame = Arc::new(topic_message_frame(topic, content, id));
        for outbound in subscribers {
            // A closed queue is a game that has just disconnected.
            if let Err(mpsc::error::TrySendError::Full(_)) = outbound.try_send(frame.clone()) {
                warn!(topic, "a game is not reading; dropped a message for it");
            }
        }
    }
}

fn topic_message_frame(topic: &str, content: &str, id: u64) -> Frame {
    let payload = webbroker::MessageFromTopic {
        topic: Some(topic.to_string()),
        content: Some(content.to_string()),
        id: Some(id),
    }
    .encode_to_vec();
    let header = pb::Header {
        sort: webbroker::MessageSort::MessageSort as u32,
        r#type: webbroker::MessageType::MessageFromTopic as u32,
        size: Some(payload.len() as u32),
        oseq: None,
        rseq: None,
        code: None,
        description: None,
        retry_after: None,
    };
    Frame { header, payload }
}

/// The games connected to one server. Locked only briefly, never while waiting.
#[derive(Clone, Default)]
struct Registry(Arc<Mutex<Connections>>);

#[derive(Default)]
struct Connections {
    next_id: u64,
    by_id: HashMap<u64, Connection>,
}

struct Connection {
    topics: HashSet<String>,
    outbound: mpsc::Sender<Arc<Frame>>,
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
}

impl Drop for Registration {
    fn drop(&mut self) {
        self.registry.lock().by_id.remove(&self.id);
    }
}
