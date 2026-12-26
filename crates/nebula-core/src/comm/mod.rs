pub mod framing;
pub(crate) mod handle;
mod handlers;

use std::fmt;
use std::future::Future;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tokio::net::tcp::OwnedWriteHalf;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{broadcast, mpsc, watch, Mutex};
use tokio::task::JoinSet;
use tracing::{debug, info, warn};

use crate::auth::{AuthClient, AuthTokens};
use crate::comm::framing::{read_frame, write_frame, Frame};
pub use crate::comm::handle::CommHandle;
use crate::comm::handle::{Outbound, Registration};
use crate::comm::handlers::{dispatch_frame, ConnectionState, HandlerState};
use crate::error::NebulaError;
use crate::redacted::RedactedString;

pub const DEFAULT_COMM_ADDR: &str = "127.0.0.1:9977";
const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(50);

/// Something a connected game did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommEvent {
    ClientConnected,
    GameSessionStarted {
        game_pid: u32,
    },
    ClientAuthenticated {
        client_id: String,
        game_pid: Option<u32>,
    },
    TopicSubscribed {
        topic: String,
    },
    /// The player wants to invite friends to the game's lobby. Only after
    /// [`CommHandle::announce_overlay`].
    InviteDialogRequested {
        client_id: String,
        connection_string: RedactedString,
    },
}

pub struct CommServer {
    listener: TcpListener,
    local_addr: SocketAddr,
    state: Arc<HandlerState>,
    handle: CommHandle,
    tracked_connections: Arc<AtomicUsize>,
}

impl fmt::Debug for CommServer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CommServer")
            .field("local_addr", &self.local_addr)
            .finish()
    }
}

impl CommServer {
    pub async fn bind(
        addr: SocketAddr,
        auth_client: AuthClient,
        tokens: AuthTokens,
        auth_path: Option<PathBuf>,
    ) -> Result<Self, NebulaError> {
        let listener = TcpListener::bind(addr).await.map_err(|e| {
            if e.kind() == std::io::ErrorKind::AddrInUse {
                NebulaError::PortInUse(addr)
            } else {
                NebulaError::Io(e)
            }
        })?;
        let local_addr = listener.local_addr()?;
        let (events, _) = broadcast::channel(64);
        let handle = CommHandle::new(&tokens.user_id, events.clone());
        let state = Arc::new(HandlerState {
            auth_client,
            tokens: Arc::new(Mutex::new(tokens)),
            auth_path,
            events,
        });
        info!(%local_addr, "Galaxy communication service listening");
        Ok(Self {
            listener,
            local_addr,
            state,
            handle,
            tracked_connections: Arc::new(AtomicUsize::new(0)),
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub fn handle(&self) -> CommHandle {
        self.handle.clone()
    }

    pub fn tracked_connections(&self) -> Arc<AtomicUsize> {
        self.tracked_connections.clone()
    }

    pub async fn run_until<F: Future<Output = ()>>(self, shutdown: F) -> Result<(), NebulaError> {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let mut connections = JoinSet::new();
        tokio::pin!(shutdown);

        loop {
            tokio::select! {
                _ = &mut shutdown => {
                    debug!(local_addr = %self.local_addr, "shutting down Galaxy communication service");
                    let _ = shutdown_tx.send(true);
                    break;
                }
                Some(res) = connections.join_next(), if !connections.is_empty() => {
                    self.tracked_connections.fetch_sub(1, Ordering::Relaxed);
                    if let Err(e) = res {
                        warn!("Galaxy comm connection task failed: {e}");
                    }
                }
                accept_res = self.listener.accept() => {
                    match accept_res {
                        Ok((stream, peer)) => {
                            debug!(%peer, "accepted Galaxy comm client");
                            let _ = self.state.events.send(CommEvent::ClientConnected);
                            let state = self.state.clone();
                            let connection = self.handle.register();
                            let rx = shutdown_rx.clone();
                            self.tracked_connections.fetch_add(1, Ordering::Relaxed);
                            connections.spawn(handle_connection(stream, peer, state, connection, rx));
                        }
                        Err(e) => {
                            warn!("TCP accept error on Galaxy comm listener: {e}");
                            tokio::select! {
                                _ = &mut shutdown => {
                                    debug!(local_addr = %self.local_addr, "shutting down Galaxy communication service");
                                    let _ = shutdown_tx.send(true);
                                    break;
                                }
                                _ = tokio::time::sleep(ACCEPT_ERROR_BACKOFF) => {}
                            }
                        }
                    }
                }
            }
        }

        while connections.join_next().await.is_some() {
            self.tracked_connections.fetch_sub(1, Ordering::Relaxed);
        }
        Ok(())
    }
}

async fn handle_connection(
    stream: TcpStream,
    peer: SocketAddr,
    state: Arc<HandlerState>,
    (registration, outbound): (Registration, mpsc::Receiver<Outbound>),
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let (mut reader, writer) = stream.into_split();
    let (frame_tx, frames) = mpsc::channel(16);

    // Dedicated reader task ensures read_frame is never cancelled mid-frame by select!
    let reader_task = tokio::spawn(async move {
        loop {
            let res = read_frame(&mut reader).await;
            let done = matches!(res, Ok(None) | Err(_));
            if frame_tx.send(res).await.is_err() || done {
                break;
            }
        }
    });

    let conn = ConnectionState::new(registration);
    // Shutdown also interrupts a write that is stuck because the game stopped
    // reading.
    tokio::select! {
        _ = shutdown_rx.wait_for(|stopping| *stopping) => {
            debug!(%peer, "closing Galaxy comm client on server shutdown");
        }
        () = serve_connection(writer, peer, &state, conn, frames, outbound) => {}
    }

    reader_task.abort();
}

async fn serve_connection(
    mut writer: OwnedWriteHalf,
    peer: SocketAddr,
    state: &HandlerState,
    mut conn: ConnectionState,
    mut frames: mpsc::Receiver<Result<Option<Frame>, NebulaError>>,
    mut outbound: mpsc::Receiver<Outbound>,
) {
    loop {
        tokio::select! {
            maybe_frame = frames.recv() => {
                match maybe_frame {
                    Some(Ok(Some(frame))) => {
                        for resp in dispatch_frame(frame, state, &mut conn).await {
                            if let Err(e) = write_frame(&mut writer, &resp.header, &resp.payload).await {
                                warn!(%peer, "failed to write Galaxy comm response: {e}");
                                return;
                            }
                        }
                    }
                    Some(Ok(None)) | None => {
                        debug!(%peer, "Galaxy comm client disconnected cleanly");
                        break;
                    }
                    Some(Err(e)) => {
                        warn!(%peer, "Galaxy comm framing error: {e}");
                        break;
                    }
                }
            }
            Some(Outbound { frame, written }) = outbound.recv() => {
                if written.as_ref().is_some_and(|written| written.is_closed()) {
                    continue;
                }
                if let Err(e) = write_frame(&mut writer, &frame.header, &frame.payload).await {
                    warn!(%peer, "failed to send a message to the game: {e}");
                    break;
                }
                if let Some(written) = written {
                    let _ = written.send(());
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::current_unix_secs;
    use crate::comm::framing::{read_frame, write_frame};
    use crate::encode_galaxy_user_id;
    use crate::proto::{comm_service, overlay, pb, webbroker};
    use crate::redacted::RedactedString;
    use crate::test_support::{spawn_gated_token_server, spawn_mock_token_server, MockTokenServer};
    use prost::Message;
    use tokio::io::AsyncWriteExt;
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::{oneshot, Notify};

    fn sample_tokens() -> AuthTokens {
        AuthTokens {
            user_id: "12345678901234567".into(),
            username: "test_user".into(),
            access_token: "galaxy_acc".into(),
            refresh_token: "galaxy_ref".into(),
            expires_at: current_unix_secs() + 3600,
        }
    }

    fn req_header(sort: u32, msg_type: u32, oseq: u32, payload_len: usize) -> pb::Header {
        pb::Header {
            sort,
            r#type: msg_type,
            size: Some(payload_len as u32),
            oseq: Some(oseq),
            rseq: None,
            code: None,
            description: None,
            retry_after: None,
        }
    }

    const LONG: Duration = Duration::from_secs(5);

    async fn soon<T>(what: &str, future: impl Future<Output = T>) -> T {
        tokio::time::timeout(LONG, future)
            .await
            .unwrap_or_else(|_| panic!("timed out: {what}"))
    }

    struct RunningServer {
        comm: CommHandle,
        addr: SocketAddr,
        stop: oneshot::Sender<()>,
        task: tokio::task::JoinHandle<Result<(), NebulaError>>,
    }

    impl RunningServer {
        async fn start() -> Self {
            Self::with_auth_client(AuthClient::new().unwrap()).await
        }

        /// GOG answers a game's sign-in as `gog` does.
        async fn with_gog(gog: &MockTokenServer) -> Self {
            let url = gog.base_url.clone();
            Self::with_auth_client(AuthClient::with_base_urls(url.clone(), url).unwrap()).await
        }

        async fn with_auth_client(auth_client: AuthClient) -> Self {
            let addr = "127.0.0.1:0".parse().unwrap();
            let server = CommServer::bind(addr, auth_client, sample_tokens(), None)
                .await
                .unwrap();
            let (stop, stopped) = oneshot::channel::<()>();
            Self {
                comm: server.handle(),
                addr: server.local_addr(),
                stop,
                task: tokio::spawn(server.run_until(async {
                    let _ = stopped.await;
                })),
            }
        }

        async fn connect(&self) -> TcpStream {
            TcpStream::connect(self.addr).await.unwrap()
        }

        async fn stop(self) {
            let _ = self.stop.send(());
            soon("the server to stop", self.task)
                .await
                .unwrap()
                .unwrap();
        }
    }

    async fn subscribe(stream: &mut TcpStream, topic: &str) {
        let body = webbroker::SubscribeTopicRequest {
            topic: Some(topic.into()),
        }
        .encode_to_vec();
        write_frame(stream, &req_header(2, 3, 1, body.len()), &body)
            .await
            .unwrap();
        let response = soon("a response", read_frame(stream)).await;
        assert_eq!(response.unwrap().unwrap().header.r#type, 4);
    }

    async fn read_topic_message(stream: &mut TcpStream) -> webbroker::MessageFromTopic {
        let frame = soon("a topic message", read_frame(stream)).await;
        let frame = frame.unwrap().unwrap();
        assert_eq!((frame.header.sort, frame.header.r#type), (2, 5));
        webbroker::MessageFromTopic::decode(frame.payload.as_slice()).unwrap()
    }

    #[tokio::test]
    async fn test_topic_messages_reach_only_subscribed_clients() {
        let server = RunningServer::start().await;
        assert_eq!(server.comm.user_id(), sample_tokens().user_id);
        let mut subscribed = server.connect().await;
        subscribe(&mut subscribed, "friends").await;
        let mut other = server.connect().await;
        subscribe(&mut other, "presence").await;

        server.comm.forward_topic_message("chat", "nobody", 1);
        server.comm.forward_topic_message("friends", "hello", 2);
        let message = read_topic_message(&mut subscribed).await;
        assert_eq!(message.topic.as_deref(), Some("friends"));
        assert_eq!(message.content.as_deref(), Some("hello"));
        assert_eq!(message.id, Some(2));
        // Had the other client been sent "friends", it would come first here.
        server.comm.forward_topic_message("presence", "", 3);
        assert_eq!(read_topic_message(&mut other).await.id, Some(3));
        server.stop().await;
    }

    #[tokio::test]
    async fn test_disconnect_removes_topics() {
        let server = RunningServer::start().await;
        assert!(server.comm.subscribed_topics().is_empty());
        let mut first = server.connect().await;
        let mut second = server.connect().await;
        for client in [&mut first, &mut second] {
            subscribe(client, "friends").await;
        }
        subscribe(&mut second, "chat").await;
        let topics = || {
            let mut topics = server.comm.subscribed_topics();
            topics.sort();
            topics
        };
        assert_eq!(topics(), ["chat", "friends"], "each topic once");
        drop(second);
        soon("the topics to go", async {
            while topics() != ["friends"] {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await;
        drop(first);
        soon("the topics to go", async {
            while !topics().is_empty() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await;
        server.stop().await;
    }

    #[tokio::test]
    async fn test_slow_client_does_not_block_others() {
        let server = RunningServer::start().await;
        let mut stalled = server.connect().await;
        subscribe(&mut stalled, "chat").await;
        let mut reading = server.connect().await;
        subscribe(&mut reading, "chat").await;

        let content = "x".repeat(64 * 1024);
        let started = std::time::Instant::now();
        for id in 0..1000 {
            server.comm.forward_topic_message("chat", &content, id);
            tokio::task::yield_now().await;
        }
        let elapsed = started.elapsed();
        assert!(elapsed < Duration::from_secs(4), "{elapsed:?}");

        // The burst may overrun the other client's queue as well, but it reads,
        // so it gets later messages.
        let comm = server.comm.clone();
        soon("a later message", async {
            let repeat = async {
                loop {
                    comm.forward_topic_message("chat", "later", 5000);
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            };
            let read = async {
                let mut from_burst = 0;
                while read_topic_message(&mut reading).await.id != Some(5000) {
                    from_burst += 1;
                }
                // The queue is bounded: a game that hangs cannot use up memory.
                assert!(from_burst < 1000, "nothing was dropped");
            };
            tokio::select! {
                () = repeat => {}
                () = read => {}
            }
        })
        .await;
        server.stop().await;
    }

    const GAME_TOKEN: &str =
        r#"{"access_token":"game_acc","refresh_token":"game_ref","expires_in":3600}"#;

    async fn next_frame(stream: &mut TcpStream) -> Frame {
        let frame = soon("a frame", read_frame(stream)).await;
        frame.unwrap().unwrap()
    }

    fn kind(frame: &Frame) -> (u32, u32) {
        (frame.header.sort, frame.header.r#type)
    }

    async fn request_sign_in(stream: &mut TcpStream, client_id: &str) {
        let request = comm_service::AuthInfoRequest {
            client_id: Some(client_id.into()),
            client_secret: Some("sec".into()),
            ..Default::default()
        }
        .encode_to_vec();
        write_frame(stream, &req_header(1, 3, 1, request.len()), &request)
            .await
            .unwrap();
    }

    async fn sign_in(server: &RunningServer, client_id: &str) -> TcpStream {
        let mut game = server.connect().await;
        request_sign_in(&mut game, client_id).await;
        let answer = next_frame(&mut game).await;
        assert_eq!((kind(&answer), answer.header.code), ((1, 4), Some(200)));
        game
    }

    #[tokio::test]
    async fn test_join_request_reaches_the_right_game() {
        let gog = spawn_mock_token_server(200, GAME_TOKEN).await;
        let server = RunningServer::with_gog(&gog).await;
        let mut other = sign_in(&server, "666").await;
        let mut game = sign_in(&server, "555").await;

        let join = server.comm.send_game_join_request("555", 7, "lobby");
        assert_eq!(soon("the join", join).await, 1);
        let frame = next_frame(&mut game).await;
        assert_eq!(kind(&frame), (6, 3));
        // Byte for byte, because a game skips a field of the wrong wire type
        // without a word: Galaxy64.dll reads the inviter only as a fixed64.
        let inviter = encode_galaxy_user_id(7).to_le_bytes();
        let expected = [b"\x09", &inviter[..], b"\x12\x05lobby", b"\x1a\x03555"].concat();
        assert_eq!(frame.payload, expected);

        // Had the other game got the join, it would come first here.
        subscribe(&mut other, "friends").await;
        server.stop().await;
    }

    #[tokio::test]
    async fn test_join_request_without_a_matching_game() {
        let gog = spawn_mock_token_server(200, GAME_TOKEN).await;
        let server = RunningServer::with_gog(&gog).await;
        let comm = server.comm.clone();
        assert_eq!(comm.send_game_join_request("555", 7, "lobby").await, 0);
        // Connected, but not signed in yet.
        let mut game = server.connect().await;
        subscribe(&mut game, "friends").await;
        assert_eq!(comm.send_game_join_request("555", 7, "lobby").await, 0);
        assert!(!comm.has_signed_in_game());
        let _other = sign_in(&server, "666").await;
        assert!(comm.has_signed_in_game());
        assert_eq!(comm.send_game_join_request("555", 7, "lobby").await, 0);
        server.stop().await;
        assert_eq!(comm.send_game_join_request("666", 7, "lobby").await, 0);
    }

    #[tokio::test]
    async fn test_abandoned_join_is_not_sent_later() {
        let (started, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let gog = spawn_gated_token_server(200, GAME_TOKEN, started.clone(), release.clone()).await;
        let server = RunningServer::with_gog(&gog).await;
        let mut game = server.connect().await;
        request_sign_in(&mut game, "555").await;
        soon("the sign-in", started.notified()).await;
        release.notify_one();
        assert_eq!(kind(&next_frame(&mut game).await), (1, 4));

        // It signs in again, which holds up its connection for too long.
        request_sign_in(&mut game, "555").await;
        soon("the second sign-in", started.notified()).await;
        let join = server.comm.send_game_join_request("555", 7, "lobby");
        assert_eq!(soon("giving up", join).await, 0);
        release.notify_one();
        assert_eq!(kind(&next_frame(&mut game).await), (1, 4));
        let late = tokio::time::timeout(Duration::from_millis(200), read_frame(&mut game)).await;
        assert!(late.is_err(), "{late:?}");
        server.stop().await;
    }

    #[tokio::test]
    async fn test_invite_dialog_request_gets_no_reply() {
        let gog = spawn_mock_token_server(200, GAME_TOKEN).await;
        let server = RunningServer::with_gog(&gog).await;
        let mut game = sign_in(&server, "555").await;
        let mut events = server.comm.subscribe_events();
        let request = overlay::ShowInvitationDialog {
            connection_string: Some("lobby-secret".into()),
        }
        .encode_to_vec();
        write_frame(&mut game, &req_header(6, 2, 2, request.len()), &request)
            .await
            .unwrap();
        // The next answer is to the next request.
        subscribe(&mut game, "friends").await;
        let event = events.try_recv().unwrap();
        assert!(!format!("{event:?}").contains("lobby-secret"));
        let expected = CommEvent::InviteDialogRequested {
            client_id: "555".into(),
            connection_string: RedactedString::from("lobby-secret".to_string()),
        };
        assert_eq!(event, expected);
        server.stop().await;
    }

    #[tokio::test]
    async fn test_credentials_only_after_a_sign_in_and_never_in_debug() {
        let gog = spawn_mock_token_server(403, "{}").await;
        let server = RunningServer::with_gog(&gog).await;
        let mut game = server.connect().await;
        request_sign_in(&mut game, "555").await;
        assert_eq!(next_frame(&mut game).await.header.code, Some(401));
        assert_eq!(server.comm.game_credentials("555"), None);
        server.stop().await;

        let gog = spawn_mock_token_server(200, GAME_TOKEN).await;
        let server = RunningServer::with_gog(&gog).await;
        let game = sign_in(&server, "555").await;
        assert_eq!(server.comm.game_credentials("556"), None);
        let credentials = server.comm.game_credentials("555").unwrap();
        assert_eq!(credentials.client_id, "555");
        assert_eq!(credentials.client_secret.expose(), "sec");
        assert!(!format!("{credentials:?}").contains("sec\""));
        drop(game);
        soon("the credentials to go", async {
            while server.comm.game_credentials("555").is_some() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await;
        server.stop().await;
    }

    #[tokio::test]
    async fn test_overlay_is_announced_right_before_the_sign_in_answer() {
        let gog = spawn_mock_token_server(200, GAME_TOKEN).await;
        let server = RunningServer::with_gog(&gog).await;
        server.comm.announce_overlay();
        let mut game = server.connect().await;
        request_sign_in(&mut game, "555").await;
        let announced = next_frame(&mut game).await;
        assert_eq!(kind(&announced), (1, 58));
        assert_eq!(announced.payload, [8, 3]);
        assert_eq!(kind(&next_frame(&mut game).await), (1, 4));
        server.stop().await;

        let gog = spawn_mock_token_server(403, "{}").await;
        let server = RunningServer::with_gog(&gog).await;
        server.comm.announce_overlay();
        let mut game = server.connect().await;
        request_sign_in(&mut game, "555").await;
        assert_eq!(next_frame(&mut game).await.header.code, Some(401));
        server.stop().await;
    }

    #[tokio::test]
    async fn test_stalled_client_does_not_block_shutdown() {
        let server = RunningServer::start().await;
        let mut stalled = server.connect().await;
        subscribe(&mut stalled, "chat").await;
        // More than the sockets can buffer, so the server is stuck writing.
        let content = "x".repeat(1024 * 1024);
        for id in 0..40 {
            server.comm.forward_topic_message("chat", &content, id);
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
        server.stop().await;
        drop(stalled);
    }

    #[tokio::test]
    async fn test_comm_server_bg3_handshake_webbroker_and_unhandled_fallback() {
        let mock = spawn_mock_token_server(
            200,
            r#"{"access_token":"game_acc","refresh_token":"game_refresh_tok","expires_in":3600}"#,
        )
        .await;
        let auth_client =
            AuthClient::with_base_urls(mock.base_url.clone(), mock.base_url.clone()).unwrap();
        let server = CommServer::bind(
            "127.0.0.1:0".parse().unwrap(),
            auth_client,
            sample_tokens(),
            None,
        )
        .await
        .unwrap();
        let addr = server.local_addr();
        let mut events_rx = server.handle().subscribe_events();

        let (tx, rx) = oneshot::channel::<()>();
        let handle = tokio::spawn(async move {
            server
                .run_until(async {
                    let _ = rx.await;
                })
                .await
        });

        let mut stream = TcpStream::connect(addr).await.unwrap();

        // 1. StartGameSessionRequest
        let sgs = comm_service::StartGameSessionRequest {
            game_pid: Some(2476),
            overlay_support: Some(1),
        }
        .encode_to_vec();
        write_frame(&mut stream, &req_header(1, 49, 1, sgs.len()), &sgs)
            .await
            .unwrap();
        let resp = read_frame(&mut stream).await.unwrap().unwrap();
        assert_eq!(resp.header.sort, 1);
        assert_eq!(resp.header.r#type, 50);
        assert_eq!(resp.header.rseq, Some(1));
        assert!(resp.payload.is_empty());

        // 2. LibraryInfoRequest
        write_frame(&mut stream, &req_header(1, 1, 2, 0), &[])
            .await
            .unwrap();
        let resp = read_frame(&mut stream).await.unwrap().unwrap();
        assert_eq!(resp.header.sort, 1);
        assert_eq!(resp.header.r#type, 2);
        assert_eq!(resp.header.rseq, Some(2));
        let lib_info = comm_service::LibraryInfoResponse::decode(resp.payload.as_slice()).unwrap();
        assert_eq!(
            lib_info.update_status,
            Some(comm_service::UpdateStatus::UpdateComplete as i32)
        );

        // 3. AuthInfoRequest
        let auth_req = comm_service::AuthInfoRequest {
            client_id: Some("52906781386098560".into()),
            client_secret: Some("sec".into()),
            platform_type: Some(comm_service::PlatformType::Galaxy as i32),
            steam_ticket: None,
            game_pid: Some(2476),
            openid: Some(false),
        }
        .encode_to_vec();
        write_frame(&mut stream, &req_header(1, 3, 3, auth_req.len()), &auth_req)
            .await
            .unwrap();
        let resp = read_frame(&mut stream).await.unwrap().unwrap();
        assert_eq!(resp.header.sort, 1);
        assert_eq!(resp.header.r#type, 4);
        assert_eq!(resp.header.rseq, Some(3));
        let auth_resp = comm_service::AuthInfoResponse::decode(resp.payload.as_slice()).unwrap();
        assert_eq!(auth_resp.refresh_token.as_deref(), Some("game_refresh_tok"));
        assert_eq!(
            auth_resp.user_id,
            Some(encode_galaxy_user_id(12345678901234567))
        );
        assert_eq!(auth_resp.user_name.as_deref(), Some("test_user"));
        assert_eq!(
            auth_resp.environment_type,
            Some(comm_service::EnvironmentType::EnvironmentProduction as i32)
        );
        assert_eq!(
            auth_resp.region,
            Some(comm_service::Region::WorldWide as i32)
        );

        // 4. SubscribeTopicRequest
        let sub_req = webbroker::SubscribeTopicRequest {
            topic: Some("friends".into()),
        }
        .encode_to_vec();
        write_frame(&mut stream, &req_header(2, 3, 4, sub_req.len()), &sub_req)
            .await
            .unwrap();
        let resp = read_frame(&mut stream).await.unwrap().unwrap();
        assert_eq!(resp.header.sort, 2);
        assert_eq!(resp.header.r#type, 4);
        assert_eq!(resp.header.rseq, Some(4));
        let sub_resp = webbroker::SubscribeTopicResponse::decode(resp.payload.as_slice()).unwrap();
        assert_eq!(sub_resp.topic.as_deref(), Some("friends"));

        // 5. Unhandled GET_USER_ACHIEVEMENTS_REQUEST (type=23) -> NOT_IMPLEMENTED and connection stays alive
        write_frame(&mut stream, &req_header(1, 23, 5, 0), &[])
            .await
            .unwrap();
        let resp = read_frame(&mut stream).await.unwrap().unwrap();
        assert_eq!(resp.header.sort, 1);
        assert_eq!(resp.header.rseq, Some(5));
        assert_eq!(
            resp.header.code,
            Some(pb::ResponseStatus::NotImplemented as i32)
        );

        // Follow-up request proves connection stayed open
        write_frame(&mut stream, &req_header(1, 1, 6, 0), &[])
            .await
            .unwrap();
        let resp = read_frame(&mut stream).await.unwrap().unwrap();
        assert_eq!(resp.header.rseq, Some(6));
        assert_eq!(resp.header.r#type, 2);

        // Verify broadcast events emitted
        assert_eq!(events_rx.try_recv().unwrap(), CommEvent::ClientConnected);
        assert_eq!(
            events_rx.try_recv().unwrap(),
            CommEvent::GameSessionStarted { game_pid: 2476 }
        );
        assert_eq!(
            events_rx.try_recv().unwrap(),
            CommEvent::ClientAuthenticated {
                client_id: "52906781386098560".into(),
                game_pid: Some(2476),
            }
        );
        assert_eq!(
            events_rx.try_recv().unwrap(),
            CommEvent::TopicSubscribed {
                topic: "friends".into()
            }
        );

        drop(stream);
        let _ = tx.send(());
        handle.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn test_auth_info_request_maps_http_error_to_protocol_status() {
        let mock = spawn_mock_token_server(403, r#"{"error":"forbidden"}"#).await;
        let auth_client =
            AuthClient::with_base_urls(mock.base_url.clone(), mock.base_url.clone()).unwrap();
        let server = CommServer::bind(
            "127.0.0.1:0".parse().unwrap(),
            auth_client,
            sample_tokens(),
            None,
        )
        .await
        .unwrap();
        let addr = server.local_addr();
        let (tx, rx) = oneshot::channel::<()>();
        let handle = tokio::spawn(async move {
            server
                .run_until(async {
                    let _ = rx.await;
                })
                .await
        });

        let mut stream = TcpStream::connect(addr).await.unwrap();
        let auth_req = comm_service::AuthInfoRequest {
            client_id: Some("52906781386098560".into()),
            client_secret: Some("sec".into()),
            platform_type: Some(comm_service::PlatformType::Galaxy as i32),
            steam_ticket: None,
            game_pid: Some(100),
            openid: Some(false),
        }
        .encode_to_vec();
        write_frame(&mut stream, &req_header(1, 3, 9, auth_req.len()), &auth_req)
            .await
            .unwrap();
        let resp = read_frame(&mut stream).await.unwrap().unwrap();
        assert_eq!(resp.header.sort, 1);
        assert_eq!(resp.header.rseq, Some(9));
        assert_eq!(
            resp.header.code,
            Some(pb::ResponseStatus::Unauthorized as i32)
        );
        assert!(resp.payload.is_empty());

        drop(stream);
        let _ = tx.send(());
        handle.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn test_auth_info_request_maps_oauth_400_invalid_grant_to_unauthorized() {
        let mock = spawn_mock_token_server(
            400,
            r#"{"error":"invalid_grant","error_description":"Invalid refresh token"}"#,
        )
        .await;

        // Case 1: HTTP 400 invalid_grant during game token exchange
        let auth_client =
            AuthClient::with_base_urls(mock.base_url.clone(), mock.base_url.clone()).unwrap();
        let server = CommServer::bind(
            "127.0.0.1:0".parse().unwrap(),
            auth_client,
            sample_tokens(),
            None,
        )
        .await
        .unwrap();
        let addr = server.local_addr();
        let (tx, rx) = oneshot::channel::<()>();
        let handle = tokio::spawn(async move {
            server
                .run_until(async {
                    let _ = rx.await;
                })
                .await
        });

        let mut stream = TcpStream::connect(addr).await.unwrap();
        let auth_req = comm_service::AuthInfoRequest {
            client_id: Some("52906781386098560".into()),
            client_secret: Some("sec".into()),
            platform_type: Some(comm_service::PlatformType::Galaxy as i32),
            steam_ticket: None,
            game_pid: Some(101),
            openid: Some(false),
        }
        .encode_to_vec();
        write_frame(
            &mut stream,
            &req_header(1, 3, 10, auth_req.len()),
            &auth_req,
        )
        .await
        .unwrap();
        let resp = read_frame(&mut stream).await.unwrap().unwrap();
        assert_eq!(
            resp.header.code,
            Some(pb::ResponseStatus::Unauthorized as i32),
            "expected Unauthorized for 400 invalid_grant on game token exchange"
        );
        drop(stream);
        let _ = tx.send(());
        handle.await.unwrap().unwrap();

        // Case 2: HTTP 400 invalid_grant during lazy Galaxy token refresh
        let mut expired = sample_tokens();
        expired.expires_at = current_unix_secs().saturating_sub(10);
        let auth_client =
            AuthClient::with_base_urls(mock.base_url.clone(), mock.base_url.clone()).unwrap();
        let server = CommServer::bind("127.0.0.1:0".parse().unwrap(), auth_client, expired, None)
            .await
            .unwrap();
        let addr = server.local_addr();
        let (tx, rx) = oneshot::channel::<()>();
        let handle = tokio::spawn(async move {
            server
                .run_until(async {
                    let _ = rx.await;
                })
                .await
        });

        let mut stream = TcpStream::connect(addr).await.unwrap();
        write_frame(
            &mut stream,
            &req_header(1, 3, 11, auth_req.len()),
            &auth_req,
        )
        .await
        .unwrap();
        let resp = read_frame(&mut stream).await.unwrap().unwrap();
        assert_eq!(
            resp.header.code,
            Some(pb::ResponseStatus::Unauthorized as i32),
            "expected Unauthorized for 400 invalid_grant on Galaxy token refresh"
        );
        drop(stream);
        let _ = tx.send(());
        handle.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn test_comm_server_bind_fails_fast_when_port_in_use() {
        let occupied = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = occupied.local_addr().unwrap();
        let err = CommServer::bind(addr, AuthClient::new().unwrap(), sample_tokens(), None)
            .await
            .unwrap_err();
        assert!(matches!(err, NebulaError::PortInUse(a) if a == addr));
    }

    #[tokio::test]
    async fn test_comm_server_handles_fragmented_frame_across_concurrent_comm_events() {
        let server = CommServer::bind(
            "127.0.0.1:0".parse().unwrap(),
            AuthClient::new().unwrap(),
            sample_tokens(),
            None,
        )
        .await
        .unwrap();
        let addr = server.local_addr();
        let comm = server.handle();
        let (tx, rx) = oneshot::channel::<()>();
        let handle = tokio::spawn(async move {
            server
                .run_until(async {
                    let _ = rx.await;
                })
                .await
        });

        let mut stream = TcpStream::connect(addr).await.unwrap();
        subscribe(&mut stream, "chat").await;
        let body = comm_service::StartGameSessionRequest {
            game_pid: Some(4242),
            overlay_support: Some(1),
        }
        .encode_to_vec();
        let hdr = req_header(1, 49, 77, body.len());
        let mut raw = Vec::new();
        write_frame(&mut raw, &hdr, &body).await.unwrap();

        // Send only the first 3 bytes so read_frame yields mid-header
        stream.write_all(&raw[..3]).await.unwrap();
        stream.flush().await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;

        // Forwarded messages wake the connection's select! loop mid-frame
        for id in 0..5 {
            comm.forward_topic_message("chat", "{}", id);
        }
        for id in 0..5 {
            assert_eq!(read_topic_message(&mut stream).await.id, Some(id));
        }

        // Send remaining bytes; cancel-safe reader must reassemble the intact frame
        stream.write_all(&raw[3..]).await.unwrap();
        stream.flush().await.unwrap();

        let resp = tokio::time::timeout(std::time::Duration::from_secs(2), read_frame(&mut stream))
            .await
            .expect("timed out waiting for response")
            .unwrap()
            .expect("connection closed unexpectedly due to frame desync");
        assert_eq!(resp.header.sort, 1);
        assert_eq!(resp.header.r#type, 50);
        assert_eq!(resp.header.rseq, Some(77));

        drop(stream);
        let _ = tx.send(());
        handle.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn test_comm_server_reaps_finished_connections_before_shutdown() {
        let server = CommServer::bind(
            "127.0.0.1:0".parse().unwrap(),
            AuthClient::new().unwrap(),
            sample_tokens(),
            None,
        )
        .await
        .unwrap();
        let addr = server.local_addr();
        let tracked = server.tracked_connections();
        let (tx, rx) = oneshot::channel::<()>();
        let handle = tokio::spawn(async move {
            server
                .run_until(async {
                    let _ = rx.await;
                })
                .await
        });

        let mut stream = TcpStream::connect(addr).await.unwrap();
        write_frame(&mut stream, &req_header(1, 1, 1, 0), &[])
            .await
            .unwrap();
        let _ = read_frame(&mut stream).await.unwrap().unwrap();
        assert_eq!(tracked.load(Ordering::Relaxed), 1);

        // Disconnect client while server stays running
        drop(stream);
        for _ in 0..50 {
            if tracked.load(Ordering::Relaxed) == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            tracked.load(Ordering::Relaxed),
            0,
            "finished connection task was not reaped before shutdown"
        );

        let _ = tx.send(());
        handle.await.unwrap().unwrap();
    }
}
