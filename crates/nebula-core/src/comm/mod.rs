pub mod framing;
pub mod handlers;

use std::fmt;
use std::future::Future;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use prost::Message;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{broadcast, mpsc, watch, Mutex};
use tokio::task::JoinSet;
use tracing::{debug, info, warn};

use crate::auth::{AuthClient, AuthTokens};
use crate::comm::framing::{read_frame, write_frame};
use crate::comm::handlers::{dispatch_frame, ConnectionState, HandlerState};
use crate::error::NebulaError;
use crate::proto::{pb, webbroker};

pub const DEFAULT_COMM_ADDR: &str = "127.0.0.1:9977";
const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(50);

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
    TopicMessage {
        topic: String,
        content: String,
        id: u64,
    },
}

pub struct CommServer {
    listener: TcpListener,
    local_addr: SocketAddr,
    state: Arc<HandlerState>,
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
            tracked_connections: Arc::new(AtomicUsize::new(0)),
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub fn event_sender(&self) -> broadcast::Sender<CommEvent> {
        self.state.events.clone()
    }

    pub fn tracked_connections(&self) -> Arc<AtomicUsize> {
        self.tracked_connections.clone()
    }

    pub fn tokens_handle(&self) -> Arc<Mutex<AuthTokens>> {
        self.state.tokens.clone()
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
                            let rx = shutdown_rx.clone();
                            self.tracked_connections.fetch_add(1, Ordering::Relaxed);
                            connections.spawn(handle_connection(stream, peer, state, rx));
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
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let (mut reader, mut writer) = stream.into_split();
    let (frame_tx, mut frame_rx) = mpsc::channel(16);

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

    let mut conn = ConnectionState::default();
    let mut events_rx = state.events.subscribe();

    loop {
        tokio::select! {
            changed = shutdown_rx.changed() => {
                if changed.is_err() || *shutdown_rx.borrow() {
                    debug!(%peer, "closing Galaxy comm client on server shutdown");
                    break;
                }
            }
            maybe_frame = frame_rx.recv() => {
                match maybe_frame {
                    Some(Ok(Some(frame))) => {
                        let resp = dispatch_frame(frame, &state, &mut conn).await;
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
            event_res = events_rx.recv() => {
                if let Ok(CommEvent::TopicMessage { topic, content, id }) = event_res {
                    if conn.subscribed_topics.contains(&topic) {
                        let body = webbroker::MessageFromTopic {
                            topic: Some(topic),
                            content: Some(content),
                            id: Some(id),
                        }.encode_to_vec();
                        let header = pb::Header {
                            sort: webbroker::MessageSort::MessageSort as u32,
                            r#type: webbroker::MessageType::MessageFromTopic as u32,
                            size: Some(body.len() as u32),
                            oseq: None,
                            rseq: None,
                            code: None,
                            description: None,
                            retry_after: None,
                        };
                        if let Err(e) = write_frame(&mut writer, &header, &body).await {
                            warn!(%peer, "failed to forward webbroker topic message: {e}");
                            break;
                        }
                    }
                }
            }
        }
    }

    reader_task.abort();
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::current_unix_secs;
    use crate::comm::framing::{read_frame, write_frame};
    use crate::encode_galaxy_user_id;
    use crate::proto::{comm_service, pb, webbroker};
    use prost::Message;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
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

    async fn spawn_mock_token_server(status: u16, body: String) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let mut buf = vec![0u8; 4096];
                let _ = stream.read(&mut buf).await;
                let reason = if status == 200 { "OK" } else { "Error" };
                let resp = format!(
                    "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
                let _ = stream.shutdown().await;
            }
        });
        format!("http://{addr}")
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

    #[tokio::test]
    async fn test_comm_server_bg3_handshake_webbroker_and_unhandled_fallback() {
        let mock_base = spawn_mock_token_server(
            200,
            r#"{"access_token":"game_acc","refresh_token":"game_refresh_tok","expires_in":3600}"#
                .into(),
        )
        .await;
        let auth_client = AuthClient::with_base_urls(mock_base.clone(), mock_base).unwrap();
        let server = CommServer::bind(
            "127.0.0.1:0".parse().unwrap(),
            auth_client,
            sample_tokens(),
            None,
        )
        .await
        .unwrap();
        let addr = server.local_addr();
        let mut events_rx = server.event_sender().subscribe();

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
        let mock_base = spawn_mock_token_server(403, r#"{"error":"forbidden"}"#.into()).await;
        let auth_client = AuthClient::with_base_urls(mock_base.clone(), mock_base).unwrap();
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
        let mock_base = spawn_mock_token_server(
            400,
            r#"{"error":"invalid_grant","error_description":"Invalid refresh token"}"#.into(),
        )
        .await;

        // Case 1: HTTP 400 invalid_grant during game token exchange
        let auth_client = AuthClient::with_base_urls(mock_base.clone(), mock_base.clone()).unwrap();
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
        let auth_client = AuthClient::with_base_urls(mock_base.clone(), mock_base).unwrap();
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
        let events_tx = server.event_sender();
        let (tx, rx) = oneshot::channel::<()>();
        let handle = tokio::spawn(async move {
            server
                .run_until(async {
                    let _ = rx.await;
                })
                .await
        });

        let mut stream = TcpStream::connect(addr).await.unwrap();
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

        // Fire events that wake events_rx.recv() in handle_connection's select! loop
        for i in 0..5 {
            let _ = events_tx.send(CommEvent::GameSessionStarted { game_pid: i });
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;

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
