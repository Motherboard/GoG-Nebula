//! GOG friends services for `play` and `daemon`: live events, online status and
//! notifications.

use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use nebula_core::auth::AuthClient;
use nebula_core::comm::{CommHandle, CommServer};
use nebula_core::config::{AppConfig, SocialConfig};
use nebula_core::error::NebulaError;
use nebula_core::launcher::{launch_game_with_hooks, LaunchHooks, LaunchOptions};
use nebula_core::notify::{notify_friend_request, DesktopNotifier, NotifySendNotifier};
use nebula_core::pusher::bridge::spawn_bridge;
use nebula_core::pusher::protocol::ParsedTopicEvent;
use nebula_core::pusher::transport::{
    spawn_pusher, PusherEvent, PusherOptions, PusherTimings, PUSHER_URL,
};
use nebula_core::social::heartbeat::{HeartbeatOptions, PresenceHeartbeat, HEARTBEAT_INTERVAL};
use nebula_core::social::SocialClient;
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::{broadcast, mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

use crate::finish_auth_shutdown;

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

const SIGN_IN_LOST: &str = "GOG friends services are off: this sign-in has ended, or another \
    account signed in. If you are signed out, run `gog-nebula login`. Then start this command again.";

/// The running services. None of them can fail the command that uses them. They
/// stop together: on [`Self::shutdown`], or when the GOG session is lost.
pub struct SocialSession {
    auth_client: AuthClient,
    stop: oneshot::Sender<()>,
    task: JoinHandle<()>,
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
        let (stop, stopped) = oneshot::channel();
        let task = tokio::spawn(async move {
            tokio::select! {
                _ = stopped => {}
                () = watch_events(events, auth_lost, notifier) => warn!("{SIGN_IN_LOST}"),
            }
            bridge.abort();
            pusher.shutdown().await;
            if let Some(heartbeat) = heartbeat {
                heartbeat.stop_and_clear_status().await;
            }
        });
        Self {
            auth_client: deps.auth_client,
            stop,
            task,
        }
    }

    /// Disconnects and shows the user as offline, in at most 3.5 seconds. No
    /// token is refreshed any more after this.
    pub async fn shutdown(self) {
        self.auth_client.begin_shutdown();
        // It may have ended by itself already.
        let _ = self.stop.send(());
        let _ = self.task.await;
    }
}

/// The system tells only the first program of a terminal that it closes. That is
/// a shell, which tells the others, unless the terminal was opened for this one.
#[cfg(unix)]
fn pass_on_hangup() {
    // SAFETY: plain system calls. This program handles the signal, so it is not
    // ended by sending it to its own process group.
    unsafe {
        if libc::getsid(0) == libc::getpid() {
            libc::kill(0, libc::SIGHUP);
        }
    }
}

/// Runs a game until it exits, with the services in `deps` while it runs.
/// `shutdown` stops the game. `terminal_closed` only stops a launch: a running
/// game gets the signal as well, and decides for itself.
#[allow(clippy::too_many_arguments)]
pub async fn play(
    config: &AppConfig,
    game: &str,
    client: &AuthClient,
    auth_path: &Path,
    options: LaunchOptions,
    deps: Option<SessionDeps>,
    shutdown: impl Future<Output = ()>,
    terminal_closed: impl Future<Output = ()>,
) -> Result<i32, NebulaError> {
    let game_started = Arc::new(AtomicBool::new(false));
    let started = game_started.clone();
    let mut hooks = LaunchHooks {
        on_game_started: Some(Box::new(move || started.store(true, Ordering::Relaxed))),
        ..LaunchHooks::default()
    };
    let stop = async {
        let closed_before_start = async {
            terminal_closed.await;
            if game_started.load(Ordering::Relaxed) {
                #[cfg(unix)]
                pass_on_hangup();
                std::future::pending::<()>().await;
            }
        };
        tokio::select! {
            () = shutdown => {}
            () = closed_before_start => {}
        }
    };
    let (session_tx, mut session) = oneshot::channel();
    if let Some(deps) = deps {
        hooks.on_comm_ready = Some(Box::new(move |comm| {
            let _ = session_tx.send(SocialSession::start(deps, comm));
        }));
    }
    let result =
        launch_game_with_hooks(config, game, client, auth_path, options, hooks, stop).await;
    if let Ok(session) = session.try_recv() {
        session.shutdown().await;
    }
    finish_auth_shutdown(client).await;
    result
}

/// Runs the local Galaxy service until `shutdown`, with the services in `deps`.
pub async fn serve(
    server: CommServer,
    client: &AuthClient,
    deps: Option<SessionDeps>,
    shutdown: impl Future<Output = ()>,
) -> Result<(), NebulaError> {
    let session = deps.map(|deps| SocialSession::start(deps, server.handle()));
    let result = server.run_until(shutdown).await;
    if let Some(session) = session {
        session.shutdown().await;
    }
    finish_auth_shutdown(client).await;
    result
}

/// Tells the user what happens on GOG, until the GOG session is lost.
async fn watch_events(
    mut events: broadcast::Receiver<PusherEvent>,
    mut auth_lost: mpsc::UnboundedReceiver<NebulaError>,
    notifier: Option<Arc<dyn DesktopNotifier>>,
) {
    loop {
        let event = tokio::select! {
            event = events.recv() => event,
            Some(error) = auth_lost.recv() => {
                debug!("GOG refused the online status: {error}");
                return;
            }
        };
        match event {
            Ok(PusherEvent::Connected) => info!("connected to GOG live events"),
            Ok(PusherEvent::Disconnected) => {
                info!("lost the connection to GOG live events, reconnecting");
            }
            Ok(PusherEvent::TopicMessage {
                parsed: Some(ParsedTopicEvent::FriendRequestReceived { username, .. }),
                ..
            }) => {
                if let Some(notifier) = &notifier {
                    notify_friend_request(notifier.as_ref(), &username);
                }
            }
            Ok(PusherEvent::TopicMessage { .. }) | Err(RecvError::Lagged(_)) => {}
            Ok(PusherEvent::AuthLost) | Err(RecvError::Closed) => return,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::sync::atomic::AtomicU64;
    use std::sync::Mutex;
    use std::time::{Duration, Instant};

    use futures_util::{SinkExt, StreamExt};
    use nebula_core::auth::{load_tokens, save_tokens_atomic, AuthTokens};
    use nebula_core::comm::framing::{read_frame, write_frame};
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
        tokio::time::timeout(Duration::from_secs(10), future)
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
        slow_rest_server(None, Duration::ZERO).await
    }

    /// Refuses the access token of the first request, once told to go on.
    async fn rest_server_refusing(
        first: oneshot::Receiver<()>,
    ) -> (String, Arc<Mutex<Vec<String>>>) {
        slow_rest_server(Some(first), Duration::ZERO).await
    }

    /// Takes `offline_delay` to answer that the user is offline.
    async fn slow_rest_server(
        mut first: Option<oneshot::Receiver<()>>,
        offline_delay: Duration,
    ) -> (String, Arc<Mutex<Vec<String>>>) {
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
                if line == OFFLINE {
                    tokio::time::sleep(offline_delay).await;
                }
                let mut status = "204 No Content";
                if let Some(go_on) = first.take() {
                    let _ = go_on.await;
                    status = "401 Unauthorized";
                }
                let answer =
                    format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
                let _ = stream.write_all(answer.as_bytes()).await;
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

    fn tokens(user_id: &str) -> AuthTokens {
        AuthTokens {
            user_id: user_id.into(),
            username: "me".into(),
            access_token: "a".into(),
            refresh_token: "r".into(),
            expires_at: u64::MAX,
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
            let tokens = tokens("111");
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

        async fn expect_goodbye(&mut self) {
            let closing = soon("a goodbye", self.0.next()).await;
            assert!(matches!(closing, Some(Ok(Message::Close(_)))));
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
        gog.expect_goodbye().await;
        server.abort();
        let _ = std::fs::remove_dir_all(&setup.dir);
    }

    // These look at the requests at once: a session that was only dropped goes
    // offline too, but in a real run the program would have ended by then.
    const ONLINE_THEN_OFFLINE: [&str; 2] = ["POST /users/111/status", "DELETE /users/111/status"];

    #[tokio::test]
    async fn test_daemon_is_shown_offline_before_it_ends() {
        let (rest, requests) = rest_server().await;
        let seen = || requests.lock().unwrap().clone();
        let setup = Setup::new(&rest, NOBODY, Ok(SocialConfig::default())).await;
        let client = setup.deps.auth_client.clone();
        let online = wait_for("the online status", || !seen().is_empty());
        serve(setup.server, &client, Some(setup.deps), online)
            .await
            .unwrap();
        assert_eq!(seen(), ONLINE_THEN_OFFLINE);
        let _ = std::fs::remove_dir_all(&setup.dir);

        requests.lock().unwrap().clear();
        let setup = Setup::new(&rest, NOBODY, Ok(SocialConfig::default())).await;
        let a_while = tokio::time::sleep(Duration::from_millis(100));
        serve(setup.server, &client, None, a_while).await.unwrap();
        assert!(seen().is_empty());
        let _ = std::fs::remove_dir_all(&setup.dir);
    }

    /// Settings with one game, `stub`, which runs `game.sh` in `dir`.
    fn stub_game(dir: &Path) -> AppConfig {
        let config = dir.join("play.toml");
        let game = format!(
            "[runner]\numu_path = \"/bin/sh\"\nproton_path = \"p\"\ninstall_root = \"/tmp\"\n\
             [games.stub]\nname = \"Stub\"\nos = \"windows\"\nexe = \"{}\"\nprefix = \"{}\"\n",
            dir.join("game.sh").display(),
            dir.display()
        );
        std::fs::write(&config, game).unwrap();
        AppConfig::load_or_init(&config).unwrap()
    }

    #[tokio::test]
    async fn test_play_is_shown_offline_before_it_ends() {
        let (rest, requests) = rest_server().await;
        let seen = || requests.lock().unwrap().clone();
        for social in [true, false] {
            requests.lock().unwrap().clear();
            let setup = Setup::new(&rest, NOBODY, Ok(SocialConfig::default())).await;
            let (script, end) = (setup.dir.join("game.sh"), setup.dir.join("end"));
            let wait = format!("until [ -e '{}' ]; do sleep 0.02; done\n", end.display());
            std::fs::write(&script, wait).unwrap();
            let config = stub_game(&setup.dir);
            let client = setup.deps.auth_client.clone();
            let auth_path = setup.deps.auth_path.clone();
            let options = LaunchOptions {
                comm_addr: "127.0.0.1:0".parse().unwrap(),
                ..LaunchOptions::default()
            };
            let deps = social.then_some(setup.deps);
            let (never, closed) = (std::future::pending(), std::future::pending());
            let game = play(
                &config, "stub", &client, &auth_path, options, deps, never, closed,
            );
            let ending = async {
                if social {
                    wait_for("the online status", || !seen().is_empty()).await;
                } else {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                std::fs::write(&end, "").unwrap();
            };
            let (code, ()) = tokio::join!(game, ending);
            assert_eq!(code.unwrap(), 0);
            let expected = if social {
                &ONLINE_THEN_OFFLINE[..]
            } else {
                &[]
            };
            assert_eq!(seen(), expected);
            let _ = std::fs::remove_dir_all(&setup.dir);
        }
    }

    /// The game gets the signal too, and may live on; then it needs the services.
    #[tokio::test]
    async fn test_closing_the_terminal_does_not_stop_a_running_game() {
        for offline in [false, true] {
            let config = Ok(SocialConfig::default());
            let setup = Setup::new(NOBODY, NOBODY, config).await;
            let file = |name: &str| setup.dir.join(name).display().to_string();
            let script = format!(
                "echo > '{}'\nuntil [ -e '{}' ]; do sleep 0.02; done\nexit 7\n",
                file("started"),
                file("end")
            );
            std::fs::write(file("game.sh"), script).unwrap();
            let config = stub_game(&setup.dir);
            let client = setup.deps.auth_client.clone();
            let auth_path = setup.deps.auth_path.clone();
            let options = LaunchOptions {
                comm_addr: "127.0.0.1:0".parse().unwrap(),
                offline,
                ..LaunchOptions::default()
            };
            let (close, closed) = oneshot::channel();
            let closed = async { closed.await.unwrap() };
            let never = std::future::pending();
            let game = play(
                &config, "stub", &client, &auth_path, options, None, never, closed,
            );
            let closing = async {
                let started = file("started");
                wait_for("the game", || Path::new(&started).exists()).await;
                close.send(()).unwrap();
                tokio::time::sleep(Duration::from_millis(200)).await;
                std::fs::write(file("end"), "").unwrap();
            };
            let (code, ()) = soon("the end", async { tokio::join!(game, closing) }).await;
            assert_eq!(code.unwrap(), 7, "offline: {offline}");
            let _ = std::fs::remove_dir_all(&setup.dir);
        }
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
        let config = SocialConfig {
            appear_online: true,
            desktop_notifications: false,
        };
        let setup = Setup::new(&rest, &address, Ok(config)).await;
        // Turned off since the start: the file is read again each time.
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

    const OFFLINE: &str = "DELETE /users/111/status";

    #[tokio::test]
    async fn test_shutdown_waits_for_a_slow_offline_answer_but_not_forever() {
        for (delay, longest) in [(2000, 2900), (60_000, 4000)] {
            let (rest, requests) = slow_rest_server(None, Duration::from_millis(delay)).await;
            let setup = Setup::new(&rest, NOBODY, Ok(SocialConfig::default())).await;
            let session = SocialSession::start(setup.deps, setup.server.handle());
            wait_for("the online status", || !requests.lock().unwrap().is_empty()).await;
            let stopping = Instant::now();
            session.shutdown().await;
            let took = stopping.elapsed();
            assert!(
                took >= Duration::from_millis(2000),
                "gave up after {took:?}"
            );
            assert!(took < Duration::from_millis(longest), "{took:?}");
            assert_eq!(requests.lock().unwrap().last().unwrap(), OFFLINE);
            let _ = std::fs::remove_dir_all(&setup.dir);
        }
    }

    #[tokio::test]
    async fn test_session_ends_when_the_online_status_is_refused() {
        let (go_on, first) = oneshot::channel();
        let (rest, requests) = rest_server_refusing(first).await;
        let pusher = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = pusher.local_addr().unwrap().to_string();
        let setup = Setup::new(&rest, &address, Ok(SocialConfig::default())).await;
        let auth_path = setup.deps.auth_path.clone();
        let session = SocialSession::start(setup.deps, setup.server.handle());
        let mut gog = Gog::accept(&pusher).await;
        wait_for("the online status", || !requests.lock().unwrap().is_empty()).await;

        // Another account signs in while the live connection is fine.
        save_tokens_atomic(&auth_path, &tokens("222")).unwrap();
        go_on.send(()).unwrap();
        gog.expect_goodbye().await;
        let offline = || requests.lock().unwrap().iter().any(|r| r == OFFLINE);
        wait_for("the offline status", offline).await;
        soon("the end", session.shutdown()).await;
        assert_eq!(load_tokens(&auth_path).unwrap().user_id, "222");
        let _ = std::fs::remove_dir_all(&setup.dir);
    }

    #[tokio::test]
    async fn test_session_ends_when_the_live_connection_loses_the_sign_in() {
        let (rest, requests) = rest_server().await;
        let pusher = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = pusher.local_addr().unwrap().to_string();
        let setup = Setup::new(&rest, &address, Ok(SocialConfig::default())).await;
        let auth_path = setup.deps.auth_path.clone();
        let session = SocialSession::start(setup.deps, setup.server.handle());
        let gog = Gog::accept(&pusher).await;
        wait_for("the online status", || !requests.lock().unwrap().is_empty()).await;

        // The sign-in is checked again on the retry, about two seconds later.
        save_tokens_atomic(&auth_path, &tokens("222")).unwrap();
        drop(gog);
        let offline = || requests.lock().unwrap().iter().any(|r| r == OFFLINE);
        wait_for("the offline status", offline).await;
        soon("the end", session.shutdown()).await;
        let _ = std::fs::remove_dir_all(&setup.dir);
    }
}
