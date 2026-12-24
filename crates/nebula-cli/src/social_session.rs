//! GOG friends services for `play` and `daemon`: live events, online status and
//! notifications.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use nebula_core::auth::AuthClient;
use nebula_core::comm::CommHandle;
use nebula_core::config::SocialConfig;
use nebula_core::error::NebulaError;
use nebula_core::notify::{notify_friend_request, DesktopNotifier, NotifySendNotifier};
use nebula_core::pusher::bridge::spawn_bridge;
use nebula_core::pusher::protocol::ParsedTopicEvent;
use nebula_core::pusher::transport::{
    spawn_pusher, PusherEvent, PusherHandle, PusherOptions, PusherTimings, PUSHER_URL,
};
use nebula_core::social::heartbeat::{HeartbeatOptions, PresenceHeartbeat, HEARTBEAT_INTERVAL};
use nebula_core::social::SocialClient;
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::{broadcast, mpsc, watch};
use tokio::task::JoinHandle;
use tracing::{info, warn};

pub struct SessionDeps {
    pub social: SocialClient,
    pub auth_client: AuthClient,
    pub auth_path: PathBuf,
    pub config_path: PathBuf,
    /// The settings, or why they cannot be read.
    pub config: Result<SocialConfig, NebulaError>,
    pub pusher_url: String,
    pub notifier: Arc<dyn DesktopNotifier>,
}

impl SessionDeps {
    pub fn new(
        auth_client: &AuthClient,
        auth_path: &Path,
        config_path: &Path,
        config: Result<SocialConfig, NebulaError>,
    ) -> Result<Self, NebulaError> {
        Ok(Self {
            social: SocialClient::new()?,
            auth_client: auth_client.clone(),
            auth_path: auth_path.into(),
            config_path: config_path.into(),
            config,
            pusher_url: PUSHER_URL.into(),
            notifier: Arc::new(NotifySendNotifier::new()),
        })
    }
}

/// The running services. None of them can fail the command that uses them.
pub struct SocialSession {
    auth_client: AuthClient,
    pusher: PusherHandle,
    heartbeat: Option<PresenceHeartbeat>,
    bridge: JoinHandle<()>,
    watcher: JoinHandle<()>,
}

impl SocialSession {
    /// Starts everything in the background, for the account of `comm`.
    pub fn start(deps: SessionDeps, comm: CommHandle) -> Self {
        let user_id = comm.user_id().to_string();
        let pusher = spawn_pusher(PusherOptions {
            url: deps.pusher_url,
            auth_client: deps.auth_client.clone(),
            auth_path: deps.auth_path.clone(),
            user_id: user_id.clone(),
            timings: PusherTimings::default(),
        });
        let commands = pusher.commands();
        let events = commands.subscribe_events();
        let bridge = spawn_bridge(comm, commands);

        let (auth_lost_tx, auth_lost) = mpsc::unbounded_channel();
        let heartbeat = match &deps.config {
            Ok(config) => {
                let opts = HeartbeatOptions {
                    auth_client: deps.auth_client.clone(),
                    auth_path: deps.auth_path,
                    user_id,
                    appear_online: watch::channel(config.appear_online).1,
                    config_path: Some(deps.config_path),
                    interval: HEARTBEAT_INTERVAL,
                };
                Some(PresenceHeartbeat::spawn(deps.social, opts, auth_lost_tx))
            }
            Err(e) => {
                // The user may have chosen not to be shown.
                warn!("cannot read the settings, so friends will not see you online: {e}");
                None
            }
        };
        let notifications = deps.config.unwrap_or_default().desktop_notifications;
        let notifier = notifications.then_some(deps.notifier);
        Self {
            auth_client: deps.auth_client,
            pusher,
            heartbeat,
            bridge,
            watcher: tokio::spawn(watch_events(events, auth_lost, notifier)),
        }
    }

    /// Disconnects and shows the user as offline, in at most 1.5 seconds. No
    /// token is refreshed any more after this.
    pub async fn shutdown(self) {
        self.auth_client.begin_shutdown();
        self.bridge.abort();
        self.watcher.abort();
        self.pusher.shutdown().await;
        if let Some(heartbeat) = self.heartbeat {
            heartbeat
                .stop_and_clear_status(Duration::from_secs(1))
                .await;
        }
    }
}

/// Tells the user what happens on GOG.
async fn watch_events(
    mut events: broadcast::Receiver<PusherEvent>,
    mut auth_lost: mpsc::UnboundedReceiver<NebulaError>,
    notifier: Option<Arc<dyn DesktopNotifier>>,
) {
    let mut told = false;
    loop {
        let lost = tokio::select! {
            event = events.recv() => match event {
                Ok(PusherEvent::Connected) => {
                    info!("connected to GOG live events");
                    None
                }
                Ok(PusherEvent::Disconnected) => {
                    info!("lost the connection to GOG live events, reconnecting");
                    None
                }
                Ok(PusherEvent::TopicMessage {
                    parsed: Some(ParsedTopicEvent::FriendRequestReceived { username, .. }),
                    ..
                }) => {
                    if let Some(notifier) = &notifier {
                        notify_friend_request(notifier.as_ref(), &username);
                    }
                    None
                }
                Ok(PusherEvent::TopicMessage { .. }) | Err(RecvError::Lagged(_)) => None,
                Ok(PusherEvent::AuthLost) => Some(NebulaError::NotLoggedIn),
                Err(RecvError::Closed) => return,
            },
            Some(error) = auth_lost.recv() => Some(error),
        };
        if let Some(error) = lost {
            // Live events and online status both notice, each in its own time.
            if !told {
                warn!("{}", lost_sign_in_message(&error));
            }
            told = true;
        }
    }
}

fn lost_sign_in_message(error: &NebulaError) -> String {
    let hint = crate::cli_error_hint(error).unwrap_or_default();
    format!("GOG friends services are off until the next start: {error}{hint}")
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Mutex;
    use std::time::Instant;

    use futures_util::{SinkExt, StreamExt};
    use nebula_core::auth::{save_tokens_atomic, AuthTokens};
    use nebula_core::comm::framing::{read_frame, write_frame};
    use nebula_core::comm::CommServer;
    use nebula_core::config::config_file_path;
    use nebula_core::gogpb::{decode_frame_exact, encode_frame, Frame};
    use nebula_core::proto::{pb, webbroker};
    use nebula_core::pusher::transport::BASE_TOPICS;
    use prost::Message as _;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio_tungstenite::tungstenite::Message;
    use tokio_tungstenite::{accept_async, WebSocketStream};

    use super::*;

    const NOBODY: &str = "127.0.0.1:1";

    async fn soon<T>(what: &str, future: impl Future<Output = T>) -> T {
        tokio::time::timeout(Duration::from_secs(5), future)
            .await
            .unwrap_or_else(|_| panic!("timed out: {what}"))
    }

    async fn wait_for(what: &str, done: impl Fn() -> bool) {
        soon(what, async {
            while !done() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await;
    }

    /// GOG's web services: accepts everything and remembers the requests.
    async fn rest_server() -> (String, Arc<Mutex<Vec<String>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let seen = requests.clone();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let mut request = vec![0; 4096];
                let read = stream.read(&mut request).await.unwrap_or(0);
                let request = String::from_utf8_lossy(&request[..read]);
                let line = request.split(" HTTP").next().unwrap_or_default();
                seen.lock().unwrap().push(line.to_string());
                let answer = b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n";
                let _ = stream.write_all(answer).await;
            }
        });
        (address, requests)
    }

    #[derive(Default)]
    struct Shown(Mutex<Vec<String>>);

    impl DesktopNotifier for Shown {
        fn notify(&self, _title: String, body: String) {
            self.0.lock().unwrap().push(body);
        }
    }

    struct Setup {
        dir: PathBuf,
        server: CommServer,
        shown: Arc<Shown>,
        deps: SessionDeps,
    }

    impl Setup {
        async fn new(rest: &str, pusher: &str, config: Result<SocialConfig, NebulaError>) -> Self {
            static COUNTER: AtomicU64 = AtomicU64::new(0);
            let dir = std::env::temp_dir().join(format!(
                "gog_nebula_session_{}_{}",
                std::process::id(),
                COUNTER.fetch_add(1, Ordering::Relaxed)
            ));
            std::fs::create_dir_all(&dir).unwrap();
            let auth_path = dir.join("auth.json");
            let tokens = AuthTokens {
                user_id: "111".into(),
                username: "me".into(),
                access_token: "a".into(),
                refresh_token: "r".into(),
                expires_at: u64::MAX,
            };
            save_tokens_atomic(&auth_path, &tokens).unwrap();
            let nobody = format!("http://{NOBODY}");
            let auth_client = AuthClient::with_base_urls(nobody.clone(), nobody).unwrap();
            let local = "127.0.0.1:0".parse().unwrap();
            let server = CommServer::bind(local, auth_client.clone(), tokens, None)
                .await
                .unwrap();
            let rest = format!("http://{rest}");
            let shown = Arc::new(Shown::default());
            let deps = SessionDeps {
                social: SocialClient::with_base_urls(&rest, &rest, &rest, &rest).unwrap(),
                auth_client,
                auth_path,
                config_path: config_file_path(&dir),
                config,
                pusher_url: format!("ws://{pusher}/"),
                notifier: shown.clone(),
            };
            Self {
                dir,
                server,
                shown,
                deps,
            }
        }
    }

    fn header(msg_type: u32, size: usize) -> pb::Header {
        pb::Header {
            sort: 2,
            r#type: msg_type,
            size: Some(size as u32),
            oseq: Some(1),
            ..Default::default()
        }
    }

    /// GOG's end of the live connection.
    struct Gog(WebSocketStream<TcpStream>);

    impl Gog {
        async fn accept(listener: &TcpListener) -> Self {
            let (stream, _) = soon("a connection", listener.accept()).await.unwrap();
            let mut gog = Self(soon("a WebSocket", accept_async(stream)).await.unwrap());
            assert_eq!(gog.request().await.header.r#type, 1);
            gog.send(2, vec![]).await;
            for topic in BASE_TOPICS {
                assert_eq!(gog.confirm_topic().await, topic);
            }
            gog
        }

        async fn request(&mut self) -> Frame {
            let message = soon("a request", self.0.next()).await;
            decode_frame_exact(&message.unwrap().unwrap().into_data()).unwrap()
        }

        async fn send(&mut self, msg_type: u32, payload: Vec<u8>) {
            let frame = encode_frame(&header(msg_type, payload.len()), &payload).unwrap();
            self.0.send(Message::Binary(frame.into())).await.unwrap();
        }

        async fn confirm_topic(&mut self) -> String {
            let frame = self.request().await;
            assert_eq!(frame.header.r#type, 3);
            let request = webbroker::SubscribeTopicRequest::decode(&frame.payload[..]).unwrap();
            // The answer has the same single field as the request.
            self.send(4, frame.payload).await;
            request.topic.unwrap()
        }

        async fn push(&mut self, topic: &str, content: &str) {
            let message = webbroker::MessageFromTopic {
                topic: Some(topic.into()),
                content: Some(content.into()),
                id: Some(7),
            };
            self.send(5, message.encode_to_vec()).await;
        }
    }

    const REQUEST: &str = r#"{"key":"new_invite","data":{"user_id":"222","status":"invited","user":{"username":"Ann"}}}"#;

    #[tokio::test]
    async fn test_session_connects_the_game_and_the_user_to_gog() {
        let (rest, requests) = rest_server().await;
        let pusher = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = pusher.local_addr().unwrap().to_string();
        let setup = Setup::new(&rest, &address, Ok(SocialConfig::default())).await;
        let game_address = setup.server.local_addr();
        let session = SocialSession::start(setup.deps, setup.server.handle());
        let server = tokio::spawn(setup.server.run_until(std::future::pending()));
        let mut gog = Gog::accept(&pusher).await;

        // Live events reach the game ...
        let mut game = TcpStream::connect(game_address).await.unwrap();
        let topic = webbroker::SubscribeTopicRequest {
            topic: Some("gameplay".into()),
        }
        .encode_to_vec();
        write_frame(&mut game, &header(3, topic.len()), &topic)
            .await
            .unwrap();
        let answer = soon("an answer", read_frame(&mut game)).await;
        assert_eq!(answer.unwrap().unwrap().header.r#type, 4);
        assert_eq!(gog.confirm_topic().await, "gameplay");
        gog.push("gameplay", "hello").await;
        let message = soon("a message", read_frame(&mut game)).await;
        let message = message.unwrap().unwrap();
        let message = webbroker::MessageFromTopic::decode(&message.payload[..]).unwrap();
        assert_eq!(message.content.as_deref(), Some("hello"));

        // ... and the user, who is shown as online until the session ends.
        gog.push("friends", REQUEST).await;
        let shown = setup.shown;
        wait_for("the notification", || !shown.0.lock().unwrap().is_empty()).await;
        let bodies = shown.0.lock().unwrap().clone();
        assert_eq!(bodies, ["Ann wants to be friends on GOG"]);
        let seen = || requests.lock().unwrap().clone();
        wait_for("the online status", || !seen().is_empty()).await;
        assert_eq!(seen(), ["POST /users/111/status"]);

        soon("the end", session.shutdown()).await;
        assert_eq!(
            seen(),
            ["POST /users/111/status", "DELETE /users/111/status"]
        );
        let closing = soon("a goodbye", gog.0.next()).await;
        assert!(matches!(closing, Some(Ok(Message::Close(_)))));
        server.abort();
        let _ = std::fs::remove_dir_all(&setup.dir);
    }

    #[tokio::test]
    async fn test_session_survives_an_unreachable_pusher() {
        let config = Ok(SocialConfig::default());
        let setup = Setup::new(NOBODY, NOBODY, config).await;
        let started = Instant::now();
        let session = SocialSession::start(setup.deps, setup.server.handle());
        assert!(started.elapsed() < Duration::from_secs(1));
        tokio::time::sleep(Duration::from_millis(100)).await;
        let stopping = Instant::now();
        session.shutdown().await;
        assert!(stopping.elapsed() < Duration::from_secs(3));
        let _ = std::fs::remove_dir_all(&setup.dir);
    }

    #[tokio::test]
    async fn test_broken_config_means_no_heartbeat() {
        let (rest, requests) = rest_server().await;
        let pusher = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = pusher.local_addr().unwrap().to_string();
        let broken = std::io::Error::other("unreadable");
        let setup = Setup::new(&rest, &address, Err(broken.into())).await;
        let session = SocialSession::start(setup.deps, setup.server.handle());
        // By now a heartbeat would have been sent.
        let mut gog = Gog::accept(&pusher).await;
        gog.push("friends", REQUEST).await;
        let shown = setup.shown;
        wait_for("the notification", || !shown.0.lock().unwrap().is_empty()).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        session.shutdown().await;
        assert!(requests.lock().unwrap().is_empty());
        let _ = std::fs::remove_dir_all(&setup.dir);
    }

    #[tokio::test]
    async fn test_settings_turn_status_and_notifications_off() {
        let (rest, requests) = rest_server().await;
        let pusher = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = pusher.local_addr().unwrap().to_string();
        let off = SocialConfig {
            appear_online: false,
            desktop_notifications: false,
        };
        let setup = Setup::new(&rest, &address, Ok(off)).await;
        // The heartbeat reads the file again each time.
        std::fs::write(
            &setup.deps.config_path,
            "[social]\nappear_online = false\ndesktop_notifications = false\n",
        )
        .unwrap();
        let session = SocialSession::start(setup.deps, setup.server.handle());
        let mut gog = Gog::accept(&pusher).await;
        gog.push("friends", REQUEST).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        session.shutdown().await;
        assert!(requests.lock().unwrap().is_empty());
        assert!(setup.shown.0.lock().unwrap().is_empty());
        let _ = std::fs::remove_dir_all(&setup.dir);
    }

    #[test]
    fn test_lost_sign_in_tells_how_to_fix_it() {
        let message = lost_sign_in_message(&NebulaError::NotLoggedIn);
        assert!(message.contains("not signed in to GOG"), "{message}");
        assert!(message.contains("gog-nebula login"), "{message}");
    }
}
