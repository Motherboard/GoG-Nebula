//! The connection to GOG's live event service: sign in, subscribe, keep alive,
//! reconnect.

use std::collections::HashSet;
use std::fmt;
use std::path::PathBuf;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpStream;
use tokio::sync::{broadcast, mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::{interval_at, timeout, Instant, MissedTickBehavior};
use tokio_tungstenite::tungstenite::{Bytes, Message};
use tokio_tungstenite::{client_async_tls_with_config, Connector, MaybeTlsStream, WebSocketStream};
use tracing::{debug, warn};

use super::protocol::{
    auth_request, decode_server_message, parse_topic_event, subscribe_request, ParsedTopicEvent,
    ServerMessage,
};
use crate::auth::{is_terminal_auth_error, refresh_and_persist, AuthClient, AuthTokens};
use crate::error::NebulaError;
use crate::ip_order::IP_ORDER;

pub const PUSHER_URL: &str = "wss://notifications-pusher.gog.com/";
/// The topics every connection subscribes to.
pub const BASE_TOPICS: [&str; 4] = ["friends", "presence", "own_presence", "chat"];
const EVENT_CAPACITY: usize = 512;
const CLOSE_TIMEOUT: Duration = Duration::from_millis(300);
const SHUTDOWN_TIMEOUT: Duration = Duration::from_millis(500);

#[derive(Clone)]
pub enum PusherEvent {
    /// Signed in and subscribed to [`BASE_TOPICS`], and to nothing else yet.
    Connected,
    /// A connection that was `Connected` is gone. It will be retried.
    Disconnected,
    TopicMessage {
        topic: String,
        content: String,
        id: u64,
        /// `None` if Nebula has no use for the message; a game still might.
        parsed: Option<ParsedTopicEvent>,
    },
    /// The GOG session is over. Nothing follows; only a new sign-in helps.
    AuthLost,
}

// `content` can hold a game invite's join string, so `Debug` never prints it.
impl fmt::Debug for PusherEvent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Connected => f.write_str("Connected"),
            Self::Disconnected => f.write_str("Disconnected"),
            Self::TopicMessage {
                topic, id, parsed, ..
            } => f
                .debug_struct("TopicMessage")
                .field("topic", topic)
                .field("content", &"[REDACTED]")
                .field("id", id)
                .field("parsed", parsed)
                .finish(),
            Self::AuthLost => f.write_str("AuthLost"),
        }
    }
}

pub struct PusherOptions {
    /// [`PUSHER_URL`], or a local server in tests.
    pub url: String,
    pub auth_client: AuthClient,
    pub auth_path: PathBuf,
    pub user_id: String,
    pub timings: PusherTimings,
}

pub struct PusherTimings {
    /// Limit for opening the WebSocket.
    pub connect: Duration,
    /// Limit for signing in and subscribing together.
    pub handshake: Duration,
    /// Time between pings, and the time the server has to answer one.
    pub keepalive: Duration,
    /// Limit for sending one message.
    pub send: Duration,
    /// Waits before the first, second, ... retry; the last one repeats.
    pub backoff: Vec<Duration>,
}

impl Default for PusherTimings {
    fn default() -> Self {
        Self {
            connect: Duration::from_secs(15),
            handshake: Duration::from_secs(15),
            keepalive: Duration::from_secs(30),
            send: Duration::from_secs(10),
            backoff: [2, 5, 15, 30, 60].map(Duration::from_secs).to_vec(),
        }
    }
}

enum Command {
    Subscribe(String),
    ReconnectNow,
}

/// Owner of the connection. Dropping it also ends the connection, but only
/// [`Self::shutdown`] waits for that.
pub struct PusherHandle {
    commands: PusherCommands,
    stop: oneshot::Sender<()>,
    task: JoinHandle<()>,
}

/// What the rest of the program can ask of the connection.
#[derive(Clone)]
pub struct PusherCommands {
    commands: mpsc::UnboundedSender<Command>,
    events: broadcast::Sender<PusherEvent>,
}

impl PusherCommands {
    /// Subscribes the current connection to one more topic. It does not carry
    /// over: subscribe again on every [`PusherEvent::Connected`].
    pub fn subscribe_topic(&self, topic: &str) {
        let _ = self.commands.send(Command::Subscribe(topic.to_string()));
    }

    /// Ends the wait before the next retry. Does nothing while connected.
    pub fn reconnect_now(&self) {
        let _ = self.commands.send(Command::ReconnectNow);
    }

    pub fn subscribe_events(&self) -> broadcast::Receiver<PusherEvent> {
        self.events.subscribe()
    }
}

impl PusherHandle {
    pub fn commands(&self) -> PusherCommands {
        self.commands.clone()
    }

    /// Closes the connection, in at most half a second.
    pub async fn shutdown(self) {
        let Self { stop, mut task, .. } = self;
        let _ = stop.send(());
        if timeout(SHUTDOWN_TIMEOUT, &mut task).await.is_err() {
            task.abort();
        }
    }
}

/// Connects to GOG's live event service, and keeps reconnecting until it is
/// stopped or the GOG session ends.
pub fn spawn_pusher(opts: PusherOptions) -> PusherHandle {
    let (events, _) = broadcast::channel(EVENT_CAPACITY);
    let (command_tx, commands) = mpsc::unbounded_channel();
    let (stop, stop_rx) = oneshot::channel();
    let pusher = Pusher {
        opts,
        events: events.clone(),
        commands,
        failures: 0,
    };
    PusherHandle {
        commands: PusherCommands {
            commands: command_tx,
            events,
        },
        stop,
        task: tokio::spawn(pusher.run(stop_rx)),
    }
}

struct Pusher {
    opts: PusherOptions,
    events: broadcast::Sender<PusherEvent>,
    commands: mpsc::UnboundedReceiver<Command>,
    /// Retries since a connection last proved healthy by answering a ping.
    failures: usize,
}

enum ConnectError {
    /// GOG refused these tokens' access token.
    TokenRejected(AuthTokens),
    Other(NebulaError),
}

impl From<NebulaError> for ConnectError {
    fn from(err: NebulaError) -> Self {
        Self::Other(err)
    }
}

impl Pusher {
    async fn run(mut self, stop: oneshot::Receiver<()>) {
        let mut connection = None;
        // Stopping drops whatever is under way, at any point. Only a token
        // refresh carries on, in a task of its own, so its result is not lost.
        tokio::select! {
            biased;
            _ = stop => {}
            () = self.keep_connected(&mut connection) => {}
        }
        if let Some(Connection { mut socket, .. }) = connection {
            // No waiting for the answer: the peer may be long gone.
            let _ = timeout(CLOSE_TIMEOUT, socket.send(Message::Close(None))).await;
        }
    }

    /// Returns only when the GOG session is over.
    async fn keep_connected(&mut self, connection: &mut Option<Connection>) {
        let mut refreshed = None;
        let mut warned = false;
        loop {
            let was_refreshed = refreshed.is_some();
            let mut was_connected = false;
            let error = match self.connect(connection, refreshed.take()).await {
                Ok(connection) => {
                    (was_connected, warned) = (true, false);
                    self.emit(PusherEvent::Connected);
                    let error = self.serve(connection).await;
                    self.emit(PusherEvent::Disconnected);
                    error
                }
                Err(ConnectError::TokenRejected(_)) if was_refreshed => {
                    warn!("GOG live events refused a new access token");
                    self.emit(PusherEvent::AuthLost);
                    return;
                }
                Err(ConnectError::TokenRejected(tokens)) => {
                    let auth_path = Some(self.opts.auth_path.as_path());
                    match refresh_and_persist(&self.opts.auth_client, &tokens, auth_path).await {
                        Ok(tokens) => {
                            refreshed = Some(tokens);
                            continue;
                        }
                        Err(e) => e,
                    }
                }
                Err(ConnectError::Other(e)) => e,
            };
            *connection = None;
            if is_terminal_auth_error(&error) {
                warn!("GOG live events stopped: {error}");
                self.emit(PusherEvent::AuthLost);
                return;
            }
            if was_connected || warned {
                debug!("GOG live events unavailable, retrying: {error}");
            } else {
                warned = true;
                warn!("cannot connect to GOG live events, retrying: {error}");
            }
            self.wait_before_retry().await;
        }
    }

    /// Opens a connection, signs in and subscribes, with `tokens` or else the
    /// saved ones.
    async fn connect<'c>(
        &mut self,
        slot: &'c mut Option<Connection>,
        tokens: Option<AuthTokens>,
    ) -> Result<&'c mut Connection, ConnectError> {
        let tokens = match tokens {
            Some(tokens) => tokens,
            None => {
                let PusherOptions {
                    auth_client,
                    auth_path,
                    user_id,
                    ..
                } = &self.opts;
                auth_client
                    .ensure_fresh_tokens_for_user(auth_path, user_id)
                    .await?
            }
        };
        let tls = tokio::task::spawn_blocking(crate::http::wss_tls_config)
            .await
            .map_err(failed)??;
        let url = self.opts.url.as_str();
        let host = address(url)?;
        let opening = async {
            let stream = IP_ORDER.connect(&host).await.map_err(failed)?;
            client_async_tls_with_config(url, stream, None, Some(Connector::Rustls(tls)))
                .await
                .map_err(failed)
        };
        let (socket, _) = timeout(self.opts.timings.connect, opening)
            .await
            .map_err(|_| failed("connecting timed out"))??;
        let connection = slot.insert(Connection {
            socket,
            send_timeout: self.opts.timings.send,
            last_oseq: 0,
            topics: HashSet::new(),
            awaiting_pong: false,
        });
        timeout(
            self.opts.timings.handshake,
            self.handshake(connection, tokens),
        )
        .await
        .map_err(|_| failed("signing in timed out"))??;
        // Subscribers subscribe again on `Connected`, so what they asked for
        // before that is out of date.
        while self.commands.try_recv().is_ok() {}
        Ok(connection)
    }

    async fn handshake(
        &mut self,
        connection: &mut Connection,
        tokens: AuthTokens,
    ) -> Result<(), ConnectError> {
        let oseq = connection.next_oseq();
        let request = auth_request(oseq, &tokens.access_token)?;
        connection.send(Message::Binary(request.into())).await?;
        loop {
            match self.receive(connection).await? {
                ServerMessage::AuthResponse { ok: true, .. } => break,
                ServerMessage::AuthResponse { code: 401, .. } => {
                    return Err(ConnectError::TokenRejected(tokens));
                }
                ServerMessage::AuthResponse { code, .. } => {
                    return Err(failed(format!("sign-in failed with status {code}")).into());
                }
                other => self.handle(other),
            }
        }

        for topic in BASE_TOPICS {
            connection.subscribe(topic).await?;
        }
        let mut unconfirmed = HashSet::from(BASE_TOPICS);
        while !unconfirmed.is_empty() {
            match self.receive(connection).await? {
                ServerMessage::SubscribeResponse { topic, ok: true } => {
                    unconfirmed.remove(topic.as_str());
                }
                ServerMessage::SubscribeResponse { topic, .. } => {
                    return Err(failed(format!("cannot subscribe to {topic:?}")).into());
                }
                other => self.handle(other),
            }
        }
        Ok(())
    }

    /// Runs a signed-in connection until it fails.
    async fn serve(&mut self, connection: &mut Connection) -> NebulaError {
        let period = self.opts.timings.keepalive;
        let mut keepalive = interval_at(Instant::now() + period, period);
        keepalive.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            let result = tokio::select! {
                message = connection.receive(&mut self.failures) => {
                    message.map(|message| self.handle(message))
                }
                _ = keepalive.tick() => connection.ping().await,
                Some(command) = self.commands.recv() => match command {
                    Command::Subscribe(topic) => connection.subscribe(&topic).await,
                    Command::ReconnectNow => Ok(()),
                },
            };
            if let Err(e) = result {
                return e;
            }
        }
    }

    async fn receive(&mut self, connection: &mut Connection) -> Result<ServerMessage, NebulaError> {
        connection.receive(&mut self.failures).await
    }

    fn handle(&self, message: ServerMessage) {
        match message {
            ServerMessage::Topic { topic, content, id } => {
                let parsed = parse_topic_event(&topic, &content);
                self.emit(PusherEvent::TopicMessage {
                    topic,
                    content,
                    id,
                    parsed,
                });
            }
            ServerMessage::SubscribeResponse { topic, ok: false } => {
                warn!("GOG live events refused topic {topic:?}");
            }
            _ => {}
        }
    }

    fn emit(&self, event: PusherEvent) {
        // Failing only means that nobody listens.
        let _ = self.events.send(event);
    }

    async fn wait_before_retry(&mut self) {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |now| now.subsec_nanos());
        let delay = retry_delay(&self.opts.timings.backoff, self.failures, nanos);
        self.failures += 1;
        let reconnect_now = async {
            while let Some(command) = self.commands.recv().await {
                if matches!(command, Command::ReconnectNow) {
                    return;
                }
            }
            std::future::pending().await
        };
        let _ = timeout(delay, reconnect_now).await;
    }
}

/// The wait after `failures` earlier ones, plus up to a quarter of it depending
/// on `nanos`, so that clients cut off together do not all return together.
fn retry_delay(backoff: &[Duration], failures: usize, nanos: u32) -> Duration {
    let wait = backoff.get(failures).or(backoff.last());
    let wait = wait.copied().unwrap_or_default();
    wait + wait.mul_f64(f64::from(nanos) / 4e9)
}

/// The `name:port` to connect to for a `ws` or `wss` URL.
fn address(url: &str) -> Result<String, NebulaError> {
    let url = url::Url::parse(url).map_err(failed)?;
    let host = url.host_str().ok_or_else(|| failed("no host in the URL"))?;
    let port = url.port_or_known_default();
    let port = port.ok_or_else(|| failed("no port in the URL"))?;
    Ok(format!("{host}:{port}"))
}

fn failed(reason: impl fmt::Display) -> NebulaError {
    NebulaError::Pusher(reason.to_string())
}

struct Connection {
    socket: WebSocketStream<MaybeTlsStream<TcpStream>>,
    send_timeout: Duration,
    last_oseq: u32,
    /// Topics requested on this connection.
    topics: HashSet<String>,
    awaiting_pong: bool,
}

impl Connection {
    fn next_oseq(&mut self) -> u32 {
        self.last_oseq += 1;
        self.last_oseq
    }

    async fn send(&mut self, message: Message) -> Result<(), NebulaError> {
        timeout(self.send_timeout, self.socket.send(message))
            .await
            .map_err(|_| failed("sending timed out"))?
            .map_err(failed)
    }

    async fn subscribe(&mut self, topic: &str) -> Result<(), NebulaError> {
        if topic.is_empty() || !self.topics.insert(topic.to_string()) {
            return Ok(());
        }
        let request = subscribe_request(self.next_oseq(), topic)?;
        self.send(Message::Binary(request.into())).await
    }

    /// Fails if the previous ping is still unanswered. It is a WebSocket ping:
    /// GOG closes the socket on the protocol's own ping message.
    async fn ping(&mut self) -> Result<(), NebulaError> {
        if self.awaiting_pong {
            return Err(failed("the server stopped answering"));
        }
        self.awaiting_pong = true;
        self.send(Message::Ping(Bytes::new())).await
    }

    /// The next readable message. A pong proves the connection healthy, which
    /// resets `failures`. The server's own pings are answered by the library
    /// while reading. Can be cancelled without losing a message.
    async fn receive(&mut self, failures: &mut usize) -> Result<ServerMessage, NebulaError> {
        loop {
            match self.socket.next().await {
                Some(Ok(Message::Binary(bytes))) => match decode_server_message(&bytes) {
                    Ok(message) => return Ok(message),
                    Err(e) => warn!("skipped a GOG live event: {e}"),
                },
                Some(Ok(Message::Pong(_))) => {
                    self.awaiting_pong = false;
                    *failures = 0;
                }
                // The socket itself can stay open long after this.
                Some(Ok(Message::Close(_))) | None => {
                    return Err(failed("the server closed the connection"));
                }
                Some(Ok(_)) => {}
                Some(Err(e)) => return Err(failed(e)),
            }
        }
    }
}

#[cfg(test)]
pub(super) mod test_util {
    use super::*;

    /// The commands and events of a connection, without the connection.
    pub(crate) struct FakePusher {
        pub(crate) commands: PusherCommands,
        requests: mpsc::UnboundedReceiver<Command>,
    }

    impl FakePusher {
        pub(crate) fn new() -> Self {
            let (commands, requests) = mpsc::unbounded_channel();
            let (events, _) = broadcast::channel(EVENT_CAPACITY);
            Self {
                commands: PusherCommands { commands, events },
                requests,
            }
        }

        pub(crate) fn emit(&self, event: PusherEvent) {
            let _ = self.commands.events.send(event);
        }

        /// Emits so many messages that a listener loses everything before them.
        pub(crate) fn flood(&self) {
            for id in 0..EVENT_CAPACITY as u64 {
                self.emit(PusherEvent::TopicMessage {
                    topic: "flood".into(),
                    content: String::new(),
                    id,
                    parsed: None,
                });
            }
        }

        pub(crate) async fn requested_topic(&mut self) -> String {
            match self.requests.recv().await {
                Some(Command::Subscribe(topic)) => topic,
                _ => panic!("not a subscription"),
            }
        }

        pub(crate) fn nothing_requested(&mut self) -> bool {
            self.requests.is_empty()
        }
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::atomic::Ordering;

    use futures_util::{SinkExt, StreamExt};
    use prost::Message as _;
    use tokio::net::{TcpListener, TcpStream};
    use tokio_tungstenite::{accept_async, WebSocketStream};

    use super::*;
    use crate::auth::{load_tokens, save_tokens_atomic};
    use crate::gogpb::{decode_frame_exact, Frame};
    use crate::ip_order::tests::{both_listeners, settle_ip_order};
    use crate::proto::webbroker;
    use crate::pusher::protocol::server_frame;
    use crate::social::test_util::Harness;
    use crate::test_support::{spawn_mock_token_server, MockTokenServer};

    const LONG: Duration = Duration::from_secs(5);
    const FAST: Duration = Duration::from_millis(20);
    const NEVER: Duration = Duration::from_secs(3600);

    async fn soon<T>(what: &str, future: impl std::future::Future<Output = T>) -> T {
        tokio::time::timeout(LONG, future)
            .await
            .unwrap_or_else(|_| panic!("timed out: {what}"))
    }

    struct Server(TcpListener);

    impl Server {
        async fn bind() -> Self {
            Self(TcpListener::bind("127.0.0.1:0").await.unwrap())
        }

        fn url(&self) -> String {
            format!("ws://{}/", self.0.local_addr().unwrap())
        }

        async fn accept(&self) -> Peer {
            soon("a connection", async {
                let (stream, _) = self.0.accept().await.unwrap();
                Peer(accept_async(stream).await.unwrap())
            })
            .await
        }

        async fn assert_no_connection(&self) {
            let waited = tokio::time::timeout(FAST * 8, self.0.accept()).await;
            assert!(waited.is_err(), "unexpected connection");
        }
    }

    /// GOG's end of one connection. It answers nothing by itself, not even a
    /// ping, unless it is being read.
    struct Peer(WebSocketStream<TcpStream>);

    impl Peer {
        async fn next(&mut self) -> Message {
            let message = soon("a message", self.0.next()).await;
            message.expect("closed").unwrap()
        }

        async fn request(&mut self) -> Frame {
            match self.next().await {
                Message::Binary(bytes) => decode_frame_exact(&bytes).unwrap(),
                other => panic!("not a request: {other:?}"),
            }
        }

        async fn topic_request(&mut self) -> String {
            let frame = self.request().await;
            assert_eq!(frame.header.r#type, 3);
            let request = webbroker::SubscribeTopicRequest::decode(&frame.payload[..]).unwrap();
            request.topic.unwrap()
        }

        async fn send(&mut self, msg_type: u32, code: Option<i32>, payload: Vec<u8>) {
            let frame = server_frame(msg_type, code, payload);
            self.0.send(Message::Binary(frame.into())).await.unwrap();
        }

        /// Reads the sign-in and returns its token.
        async fn read_auth(&mut self) -> String {
            let frame = self.request().await;
            assert_eq!(frame.header.r#type, 1);
            let auth = webbroker::AuthRequest::decode(&frame.payload[..]).unwrap();
            auth.auth_token.unwrap()
        }

        async fn confirm_topic(&mut self, topic: &str, code: Option<i32>) {
            let response = webbroker::SubscribeTopicResponse {
                topic: Some(topic.into()),
            };
            self.send(4, code, response.encode_to_vec()).await;
        }

        async fn push(&mut self, topic: &str, content: &str) {
            let message = webbroker::MessageFromTopic {
                topic: Some(topic.into()),
                content: Some(content.into()),
                id: Some(7),
            };
            self.send(5, None, message.encode_to_vec()).await;
        }

        async fn read_base_topics(&mut self) {
            for topic in BASE_TOPICS {
                assert_eq!(self.topic_request().await, topic);
            }
        }

        async fn accept_session(&mut self) {
            self.read_auth().await;
            self.send(2, None, vec![]).await;
            self.read_base_topics().await;
            for topic in BASE_TOPICS {
                self.confirm_topic(topic, None).await;
            }
        }

        /// Reads until the client closes, answering pings on the way.
        async fn drain(&mut self) -> Vec<Message> {
            let mut seen = Vec::new();
            while let Some(Ok(message)) = soon("the end", self.0.next()).await {
                seen.push(message);
            }
            seen
        }
    }

    struct Client {
        harness: Harness,
        handle: PusherHandle,
        events: broadcast::Receiver<PusherEvent>,
    }

    impl Client {
        async fn start(server: &Server, timings: PusherTimings) -> Self {
            Self::with_harness(Harness::new(vec![]).await, server, timings)
        }

        fn with_harness(harness: Harness, server: &Server, timings: PusherTimings) -> Self {
            let handle = spawn_pusher(PusherOptions {
                url: server.url(),
                auth_client: harness.auth_client.clone(),
                auth_path: harness.auth_path.clone(),
                user_id: "111".into(),
                timings,
            });
            let events = handle.commands().subscribe_events();
            Self {
                harness,
                handle,
                events,
            }
        }

        async fn event(&mut self) -> PusherEvent {
            soon("an event", self.events.recv()).await.unwrap()
        }

        async fn expect_connected(&mut self) {
            assert!(matches!(self.event().await, PusherEvent::Connected));
        }

        async fn expect_disconnected(&mut self) {
            assert!(matches!(self.event().await, PusherEvent::Disconnected));
        }

        fn no_event(&mut self) {
            let event = self.events.try_recv();
            assert!(event.is_err(), "unexpected event: {event:?}");
        }
    }

    /// Fast retries, and nothing else that happens by itself.
    fn timings() -> PusherTimings {
        PusherTimings {
            connect: LONG,
            handshake: LONG,
            keepalive: NEVER,
            send: LONG,
            backoff: vec![FAST],
        }
    }

    #[tokio::test]
    async fn test_connects_authenticates_and_subscribes() {
        let server = Server::bind().await;
        let mut client = Client::start(&server, timings()).await;
        let mut peer = server.accept().await;
        assert_eq!(peer.read_auth().await, "Bearer a");
        peer.send(2, None, vec![]).await;
        peer.read_base_topics().await;
        for topic in &BASE_TOPICS[..3] {
            peer.confirm_topic(topic, None).await;
        }
        tokio::time::sleep(FAST * 3).await;
        client.no_event();
        peer.confirm_topic(BASE_TOPICS[3], None).await;
        client.expect_connected().await;
    }

    /// Collects what libraries write to the `log` crate, which both binaries
    /// forward to their own log.
    struct LibraryLog(std::sync::Mutex<Vec<String>>);

    impl log::Log for LibraryLog {
        fn enabled(&self, _: &log::Metadata) -> bool {
            true
        }

        fn log(&self, record: &log::Record) {
            self.0.lock().unwrap().push(record.args().to_string());
        }

        fn flush(&self) {}
    }

    #[tokio::test]
    async fn test_libraries_never_log_the_token() {
        static LOG: LibraryLog = LibraryLog(std::sync::Mutex::new(Vec::new()));
        log::set_logger(&LOG).unwrap();
        log::set_max_level(log::LevelFilter::Trace); // as with RUST_LOG=trace

        let server = Server::bind().await;
        let mut client = Client::start(&server, timings()).await;
        let mut peer = server.accept().await;
        peer.accept_session().await;
        client.expect_connected().await;

        // Taken out of the lock, so that a failure here fails only this test.
        let lines = std::mem::take(&mut *LOG.0.lock().unwrap());
        assert!(!lines.is_empty(), "nothing captured");
        let leak = lines
            .iter()
            .find(|line| line.contains("Bearer") || line.contains("426561726572"));
        assert!(leak.is_none(), "{leak:?}");
    }

    #[derive(Clone, Default)]
    struct Warnings(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for Warnings {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().write(bytes)
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn test_each_outage_is_reported_once() {
        let warnings = Warnings::default();
        let writer = warnings.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::WARN)
            .with_writer(move || writer.clone())
            .finish();
        let _log = tracing::subscriber::set_default(subscriber);
        let count = || {
            let text = warnings.0.lock().unwrap().clone();
            String::from_utf8(text).unwrap().lines().count()
        };
        let server = Server::bind().await;
        let refuse = || async {
            for _ in 0..3 {
                drop(soon("a connection", server.0.accept()).await.unwrap());
            }
        };

        let mut client = Client::start(&server, timings()).await;
        refuse().await;
        assert_eq!(count(), 1);
        let mut peer = server.accept().await;
        peer.accept_session().await;
        client.expect_connected().await;
        drop(peer);
        refuse().await;
        assert_eq!(count(), 2);
    }

    #[tokio::test]
    async fn test_topic_message_during_handshake_is_not_lost() {
        let server = Server::bind().await;
        let mut client = Client::start(&server, timings()).await;
        let mut peer = server.accept().await;
        peer.read_auth().await;
        peer.send(2, None, vec![]).await;
        peer.read_base_topics().await;
        peer.confirm_topic("friends", None).await;
        peer.push("friends", r#"{"key":"new_friend","data":{}}"#)
            .await;
        for topic in &BASE_TOPICS[1..] {
            peer.confirm_topic(topic, None).await;
        }
        match client.event().await {
            PusherEvent::TopicMessage {
                topic, id, parsed, ..
            } => {
                assert_eq!((topic.as_str(), id), ("friends", 7));
                assert_eq!(parsed, Some(ParsedTopicEvent::FriendListChanged));
            }
            other => panic!("{other:?}"),
        }
        client.expect_connected().await;
    }

    #[tokio::test]
    async fn test_unreadable_messages_do_not_end_the_connection() {
        let server = Server::bind().await;
        let mut client = Client::start(&server, timings()).await;
        let mut peer = server.accept().await;
        peer.accept_session().await;
        client.expect_connected().await;
        peer.0
            .send(Message::Binary(vec![0xff; 5].into()))
            .await
            .unwrap();
        peer.0.send(Message::text("hello")).await.unwrap();
        peer.send(77, None, vec![1]).await;
        peer.push("chat", "not json").await;
        match client.event().await {
            PusherEvent::TopicMessage {
                content, parsed, ..
            } => assert_eq!((content.as_str(), parsed), ("not json", None)),
            other => panic!("{other:?}"),
        }
    }

    #[tokio::test]
    async fn test_missed_pong_reconnects() {
        let server = Server::bind().await;
        let keepalive = FAST;
        let mut client = Client::start(
            &server,
            PusherTimings {
                keepalive,
                ..timings()
            },
        )
        .await;
        let mut peer = server.accept().await;
        peer.accept_session().await;
        client.expect_connected().await;
        // Not reading from `peer` any more, so no ping is answered.
        client.expect_disconnected().await;
        let mut second = server.accept().await;
        second.accept_session().await;
        client.expect_connected().await;
    }

    #[tokio::test]
    async fn test_keepalive_is_a_websocket_ping() {
        let server = Server::bind().await;
        // Slow enough that a busy machine still answers in time.
        let keepalive = FAST * 10;
        let mut client = Client::start(
            &server,
            PusherTimings {
                keepalive,
                ..timings()
            },
        )
        .await;
        let mut peer = server.accept().await;
        peer.accept_session().await;
        client.expect_connected().await;
        // Reading a ping answers it, so the connection outlives many of them.
        for _ in 0..3 {
            assert!(matches!(peer.next().await, Message::Ping(_)));
        }
        client.no_event();
    }

    #[tokio::test]
    async fn test_server_ping_is_answered() {
        let server = Server::bind().await;
        let mut client = Client::start(&server, timings()).await;
        let mut peer = server.accept().await;
        peer.accept_session().await;
        client.expect_connected().await;
        let ping = Message::Ping("hi".into());
        peer.0.send(ping).await.unwrap();
        assert_eq!(peer.next().await, Message::Pong("hi".into()));
    }

    #[tokio::test]
    async fn test_connects_over_ipv4_first() {
        let Some((v4, _v6)) = both_listeners().await else {
            return;
        };
        settle_ip_order().await;
        let harness = Harness::new(vec![]).await;
        let _handle = spawn_pusher(PusherOptions {
            url: format!("ws://localhost:{}/", v4.local_addr().unwrap().port()),
            auth_client: harness.auth_client.clone(),
            auth_path: harness.auth_path.clone(),
            user_id: "111".into(),
            timings: timings(),
        });
        let mut peer = Server(v4).accept().await;
        assert_eq!(peer.read_auth().await, "Bearer a");
    }

    #[tokio::test]
    async fn test_closed_connection_reconnects() {
        let server = Server::bind().await;
        let mut client = Client::start(&server, timings()).await;
        let mut peer = server.accept().await;
        peer.accept_session().await;
        client.expect_connected().await;
        peer.0.close(None).await.unwrap();
        client.expect_disconnected().await;
        let mut second = server.accept().await;
        second.accept_session().await;
        client.expect_connected().await;
    }

    #[tokio::test]
    async fn test_silent_handshake_times_out_and_retries() {
        let server = Server::bind().await;
        let handshake = FAST * 2;
        let mut client = Client::start(
            &server,
            PusherTimings {
                handshake,
                ..timings()
            },
        )
        .await;
        let _silent = server.accept().await;
        let _second = server.accept().await;
        // It never was connected, so it cannot have been disconnected.
        client.no_event();
    }

    #[tokio::test]
    async fn test_rejected_token_refreshes_once_then_gives_up() {
        let server = Server::bind().await;
        let mut client = Client::start(&server, timings()).await;
        for token in ["Bearer a", "Bearer acc2"] {
            let mut peer = server.accept().await;
            assert_eq!(peer.read_auth().await, token);
            peer.send(2, Some(401), vec![]).await;
        }
        assert!(matches!(client.event().await, PusherEvent::AuthLost));
        assert_eq!(client.harness.token_server.hits.load(Ordering::SeqCst), 1);
        server.assert_no_connection().await;
    }

    #[tokio::test]
    async fn test_rejected_token_recovers_with_the_refreshed_one() {
        let server = Server::bind().await;
        // The wait would time the test out: a refreshed token is used at once.
        let backoff = vec![NEVER];
        let mut client = Client::start(
            &server,
            PusherTimings {
                backoff,
                ..timings()
            },
        )
        .await;
        let mut peer = server.accept().await;
        peer.read_auth().await;
        peer.send(2, Some(401), vec![]).await;
        let mut second = server.accept().await;
        second.accept_session().await;
        client.expect_connected().await;
        let saved = load_tokens(&client.harness.auth_path).unwrap();
        assert_eq!(saved.access_token, "acc2");
    }

    #[tokio::test]
    async fn test_signed_out_is_auth_lost_without_connecting() {
        let server = Server::bind().await;
        let mut harness = Harness::new(vec![]).await;
        harness.auth_path = PathBuf::from("/nonexistent/auth.json");
        let mut client = Client::with_harness(harness, &server, timings());
        assert!(matches!(client.event().await, PusherEvent::AuthLost));
        server.assert_no_connection().await;
    }

    #[tokio::test]
    async fn test_another_account_is_auth_lost_without_connecting() {
        let server = Server::bind().await;
        let mut harness = Harness::new(vec![]).await;
        harness.tokens.user_id = "222".into();
        save_tokens_atomic(&harness.auth_path, &harness.tokens).unwrap();
        let mut client = Client::with_harness(harness, &server, timings());
        assert!(matches!(client.event().await, PusherEvent::AuthLost));
        server.assert_no_connection().await;
    }

    async fn reject_token_with_refresh_answering(
        server: &Server,
        status: u16,
        body: &str,
    ) -> (Client, MockTokenServer) {
        let token_server = spawn_mock_token_server(status, body).await;
        let url = token_server.base_url.clone();
        let mut harness = Harness::new(vec![]).await;
        harness.auth_client = AuthClient::with_base_urls(url.clone(), url).unwrap();
        let client = Client::with_harness(harness, server, timings());
        let mut peer = server.accept().await;
        peer.read_auth().await;
        peer.send(2, Some(401), vec![]).await;
        (client, token_server)
    }

    #[tokio::test]
    async fn test_failed_refresh_is_retried_unless_gog_refuses_it() {
        let server = Server::bind().await;
        let (mut client, _tokens) = reject_token_with_refresh_answering(&server, 500, "{}").await;
        let mut second = server.accept().await;
        second.accept_session().await;
        client.expect_connected().await;

        let server = Server::bind().await;
        let refused = r#"{"error":"invalid_grant"}"#;
        let (mut client, _tokens) =
            reject_token_with_refresh_answering(&server, 400, refused).await;
        assert!(matches!(client.event().await, PusherEvent::AuthLost));
        server.assert_no_connection().await;
    }

    #[tokio::test]
    async fn test_unknown_status_code_is_not_connected() {
        let server = Server::bind().await;
        let mut client = Client::start(&server, timings()).await;
        for _ in 0..3 {
            let mut peer = server.accept().await;
            assert_eq!(peer.read_auth().await, "Bearer a");
            peer.send(2, Some(429), vec![]).await;
        }
        client.no_event();
        assert_eq!(client.harness.token_server.hits.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn test_refused_base_topic_is_retried() {
        let server = Server::bind().await;
        let mut client = Client::start(&server, timings()).await;
        let mut peer = server.accept().await;
        peer.read_auth().await;
        peer.send(2, None, vec![]).await;
        peer.read_base_topics().await;
        peer.confirm_topic("friends", Some(503)).await;
        let mut second = server.accept().await;
        second.accept_session().await;
        client.expect_connected().await;
        client.no_event();
    }

    #[tokio::test]
    async fn test_dynamic_topic_is_sent_once_per_connection() {
        let server = Server::bind().await;
        let mut client = Client::start(&server, timings()).await;
        let commands = client.handle.commands();
        let mut peer = server.accept().await;
        // Queued before the connection is up: dropped, as the caller subscribes
        // again on `Connected`.
        commands.subscribe_topic("stale");
        peer.accept_session().await;
        client.expect_connected().await;
        commands.reconnect_now(); // nothing to do while connected
        for topic in ["gameplay", "gameplay", "", "friends", "other"] {
            commands.subscribe_topic(topic);
        }
        assert_eq!(peer.topic_request().await, "gameplay");
        assert_eq!(peer.topic_request().await, "other");
        // A refusal only concerns that topic.
        peer.confirm_topic("gameplay", Some(403)).await;
        peer.push("chat", "{}").await;
        assert!(matches!(
            client.event().await,
            PusherEvent::TopicMessage { .. }
        ));

        drop(peer);
        client.expect_disconnected().await;
        let mut peer = server.accept().await;
        peer.accept_session().await;
        client.expect_connected().await;
        // Were "gameplay" sent again by itself, it would come first.
        for topic in ["new", "gameplay"] {
            commands.subscribe_topic(topic);
            assert_eq!(peer.topic_request().await, topic);
        }
    }

    #[tokio::test]
    async fn test_reconnect_now_skips_the_wait() {
        let server = Server::bind().await;
        let backoff = vec![NEVER];
        let client = Client::start(
            &server,
            PusherTimings {
                backoff,
                ..timings()
            },
        )
        .await;
        drop(server.accept().await);
        client.handle.commands().subscribe_topic("x"); // ends no wait
        server.assert_no_connection().await;
        client.handle.commands().reconnect_now();
        server.accept().await;
    }

    #[tokio::test]
    async fn test_shutdown_says_goodbye() {
        let server = Server::bind().await;
        let mut client = Client::start(&server, timings()).await;
        let mut peer = server.accept().await;
        peer.accept_session().await;
        client.expect_connected().await;
        client.handle.shutdown().await;
        assert_eq!(peer.drain().await, [Message::Close(None)]);
        server.assert_no_connection().await;
    }

    #[tokio::test]
    async fn test_dropped_handle_stops_the_task() {
        let server = Server::bind().await;
        let mut client = Client::start(&server, timings()).await;
        let _commands = client.handle.commands();
        let mut peer = server.accept().await;
        peer.accept_session().await;
        client.expect_connected().await;
        drop(client.handle);
        assert_eq!(peer.drain().await, [Message::Close(None)]);
        server.assert_no_connection().await;
    }

    #[tokio::test]
    async fn test_shutdown_is_bounded_with_a_dead_peer() {
        let server = Server::bind().await;
        let mut client = Client::start(&server, timings()).await;
        let mut peer = server.accept().await;
        peer.accept_session().await;
        client.expect_connected().await;
        // Fill the socket, so that the client is stuck sending.
        let commands = client.handle.commands();
        for i in 0..200 {
            commands.subscribe_topic(&format!("{i}{}", "x".repeat(100_000)));
        }
        tokio::time::sleep(FAST * 10).await;
        let started = std::time::Instant::now();
        client.handle.shutdown().await;
        let elapsed = started.elapsed();
        assert!(elapsed < Duration::from_secs(1), "{elapsed:?}");
        assert!(elapsed > Duration::from_millis(250), "peer was not dead");
    }

    #[test]
    fn test_retry_delay_grows_to_the_cap_with_some_jitter() {
        let backoff = PusherTimings::default().backoff;
        let seconds = |failures| retry_delay(&backoff, failures, 0).as_secs();
        assert_eq!(
            [0, 1, 2, 3, 4, 5, 99].map(seconds),
            [2, 5, 15, 30, 60, 60, 60]
        );
        let jittered = retry_delay(&backoff, 4, 999_999_999);
        assert!(jittered > Duration::from_secs(74), "{jittered:?}");
        assert!(jittered <= Duration::from_secs(75), "{jittered:?}");
    }

    #[tokio::test]
    async fn test_connection_that_keeps_dropping_backs_off() {
        let server = Server::bind().await;
        let backoff = vec![FAST, NEVER];
        let mut client = Client::start(
            &server,
            PusherTimings {
                backoff,
                ..timings()
            },
        )
        .await;
        for _ in 0..2 {
            let mut peer = server.accept().await;
            peer.accept_session().await;
            client.expect_connected().await;
            drop(peer);
            client.expect_disconnected().await;
        }
        server.assert_no_connection().await;
    }

    #[tokio::test]
    async fn test_answered_ping_resets_the_backoff() {
        let server = Server::bind().await;
        let mut client = Client::start(
            &server,
            PusherTimings {
                keepalive: FAST * 5,
                backoff: vec![FAST, NEVER],
                ..timings()
            },
        )
        .await;
        for _ in 0..2 {
            let mut peer = server.accept().await;
            peer.accept_session().await;
            client.expect_connected().await;
            // The second ping shows that the first was answered.
            for _ in 0..2 {
                assert!(matches!(peer.next().await, Message::Ping(_)));
            }
            drop(peer);
            client.expect_disconnected().await;
        }
        server.accept().await;
    }

    #[tokio::test]
    async fn test_server_that_never_answers_the_upgrade_is_given_up() {
        let server = Server::bind().await;
        let connect = FAST * 2;
        let _client = Client::start(
            &server,
            PusherTimings {
                connect,
                ..timings()
            },
        )
        .await;
        let _silent = soon("a connection", server.0.accept()).await.unwrap();
        soon("a retry", server.0.accept()).await.unwrap();
    }

    #[test]
    fn test_debug_hides_pushed_content() {
        let event = PusherEvent::TopicMessage {
            topic: "chat".into(),
            content: "lobby-secret".into(),
            id: 1,
            parsed: None,
        };
        let debug = format!("{event:?}");
        assert!(debug.contains("chat"), "{debug}");
        assert!(!debug.contains("lobby-secret"), "{debug}");
    }
}
