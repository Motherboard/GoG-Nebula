pub mod framing;
mod handle;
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
use crate::comm::handle::Registration;
use crate::comm::handlers::{dispatch_frame, ConnectionState, HandlerState};
use crate::error::NebulaError;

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
    (registration, outbound): (Registration, mpsc::Receiver<Arc<Frame>>),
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
    mut outbound: mpsc::Receiver<Arc<Frame>>,
) {
    loop {
        tokio::select! {
            maybe_frame = frames.recv() => {
                match maybe_frame {
                    Some(Ok(Some(frame))) => {
                        let resp = dispatch_frame(frame, state, &mut conn).await;
                        if let Err(e) = write_frame(&mut writer, &resp.header, &resp.payload).await {
                            warn!(%peer, "failed to write Galaxy comm response: {e}");
                            break;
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
            Some(message) = outbound.recv() => {
                if let Err(e) = write_frame(&mut writer, &message.header, &message.payload).await {
                    warn!(%peer, "failed to forward webbroker topic message: {e}");
                    break;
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
    use crate::proto::{comm_service, pb, webbroker};
    use crate::test_support::spawn_mock_token_server;
    use prost::Message;
    use tokio::io::AsyncWriteExt;
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::oneshot;

    fn sample_tokens() -> AuthTokens {
        AuthTokens {
            user_id: "46988776515139971".into(),
            username: "cantfind".into(),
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
            let addr = "127.0.0.1:0".parse().unwrap();
            let server = CommServer::bind(addr, AuthClient::new().unwrap(), sample_tokens(), None)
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

    // Two threads, or nothing could run between the update and the event.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_registry_is_updated_before_the_event() {
        let server = RunningServer::start().await;
        let mut events = server.comm.subscribe_events();
        for i in 0..50 {
            let topic = format!("topic-{i}");
            let mut client = server.connect().await;
            let seen = async {
                loop {
                    if let CommEvent::TopicSubscribed { topic } = events.recv().await.unwrap() {
                        break (
                            topic.clone(),
                            server.comm.subscribed_topics().contains(&topic),
                        );
                    }
                }
            };
            let (seen, ()) = tokio::join!(soon("the event", seen), subscribe(&mut client, &topic));
            assert_eq!(seen, (topic, true));
        }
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
            let read = async { while read_topic_message(&mut reading).await.id != Some(5000) {} };
            tokio::select! {
                () = repeat => {}
                () = read => {}
            }
        })
        .await;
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
            Some(encode_galaxy_user_id(46988776515139971))
        );
        assert_eq!(auth_resp.user_name.as_deref(), Some("cantfind"));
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
