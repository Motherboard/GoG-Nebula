//! Keeps the signed-in user shown as online while Nebula runs.

use std::future::pending;
use std::path::PathBuf;
use std::time::Duration;

use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tracing::{debug, warn};

use super::{SocialAuth, SocialClient};
use crate::auth::{is_terminal_auth_error, AuthClient, AuthTokens};
use crate::config::load_social_config;
use crate::error::NebulaError;

pub const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(240);

pub struct HeartbeatOptions {
    pub auth_client: AuthClient,
    pub auth_path: PathBuf,
    pub user_id: String,
    /// The user's setting. With `config_path`, only its first value is used.
    pub appear_online: watch::Receiver<bool>,
    /// Read the setting from this file before every heartbeat, for a process
    /// that does not own the settings.
    pub config_path: Option<PathBuf>,
    pub interval: Duration,
}

/// Background task that repeats "online" to GOG. Dropping it stops the task but
/// leaves the last status standing until GOG forgets it.
pub struct PresenceHeartbeat {
    stop: oneshot::Sender<()>,
    task: JoinHandle<()>,
}

impl PresenceHeartbeat {
    /// Starts the heartbeat. If the GOG session ends, the error is sent to
    /// `auth_lost` once and no more heartbeats follow.
    pub fn spawn(
        client: SocialClient,
        opts: HeartbeatOptions,
        auth_lost: mpsc::UnboundedSender<NebulaError>,
    ) -> Self {
        let (stop, stop_rx) = oneshot::channel();
        let online = *opts.appear_online.borrow();
        let state = Heartbeat {
            client,
            auth_client: opts.auth_client,
            auth_path: opts.auth_path,
            user_id: opts.user_id,
            config_path: opts.config_path,
            online,
            shown_with: None,
        };
        let task = tokio::spawn(state.run(opts.appear_online, opts.interval, stop_rx, auth_lost));
        Self { stop, task }
    }

    /// Stops the heartbeat and shows the user as offline, in at most `timeout`.
    /// Never refreshes the token.
    pub async fn stop_and_clear_status(self, timeout: Duration) {
        let Self { stop, mut task } = self;
        let _ = stop.send(());
        if tokio::time::timeout(timeout, &mut task).await.is_err() {
            task.abort();
        }
    }

    /// [`Self::stop_and_clear_status`] in the background.
    pub fn stop_and_detach_clear(self, timeout: Duration) {
        tokio::spawn(self.stop_and_clear_status(timeout));
    }
}

struct Heartbeat {
    client: SocialClient,
    auth_client: AuthClient,
    auth_path: PathBuf,
    user_id: String,
    config_path: Option<PathBuf>,
    /// The latest known value of the user's setting.
    online: bool,
    /// Set from the first "online" we send until it is cleared: the tokens to
    /// clear it with. While it is `None` there is nothing of ours to clear, and
    /// clearing could hide another Nebula process.
    shown_with: Option<AuthTokens>,
}

impl Heartbeat {
    async fn run(
        mut self,
        mut setting: watch::Receiver<bool>,
        interval: Duration,
        mut stop: oneshot::Receiver<()>,
        auth_lost: mpsc::UnboundedSender<NebulaError>,
    ) {
        // Every request is dropped as soon as the setting changes or we are
        // stopped, so a clear and an "online" are never under way together.
        let stopped = 'session: loop {
            if self.config_path.is_none() {
                self.online = *setting.borrow_and_update();
            }
            tokio::select! {
                biased;
                stopped = &mut stop => break 'session stopped,
                () = changed(&mut setting), if self.config_path.is_none() => continue,
                result = self.beat() => match result {
                    Ok(()) => {}
                    // Clearing never refreshes the token, so its 401 only means
                    // the token is old, not that the session is over.
                    Err(e) if !self.is_clearing() && is_terminal_auth_error(&e) => {
                        let _ = auth_lost.send(e);
                        break 'session stop.await;
                    }
                    Err(e) => warn!("failed to update GOG online status: {e}"),
                },
            }
            tokio::select! {
                stopped = &mut stop => break 'session stopped,
                () = changed(&mut setting), if self.config_path.is_none() => {}
                () = tokio::time::sleep(interval) => {}
            }
        };
        // An error means our handle was dropped rather than stopped.
        if stopped.is_ok() {
            if let Err(e) = self.clear().await {
                debug!("failed to clear GOG online status: {e}");
            }
        }
    }

    /// Whether a beat takes back the "online" now, instead of sending one.
    fn is_clearing(&self) -> bool {
        !self.online && self.config_path.is_none()
    }

    async fn beat(&mut self) -> Result<(), NebulaError> {
        if let Some(path) = self.config_path.clone() {
            // An unreadable file keeps the last known setting.
            if let Ok(Ok(config)) =
                tokio::task::spawn_blocking(move || load_social_config(&path)).await
            {
                self.online = config.appear_online;
            }
        }
        if self.is_clearing() {
            return self.clear().await;
        }
        let fresh = self
            .auth_client
            .ensure_fresh_tokens_for_user(&self.auth_path, &self.user_id)
            .await?;
        if !self.online {
            // Only checked that the user is still signed in.
            return Ok(());
        }
        let tokens = self.shown_with.insert(fresh);
        let mut auth = SocialAuth {
            auth_client: &self.auth_client,
            auth_path: Some(&self.auth_path),
            tokens,
        };
        self.client.post_online(&mut auth).await
    }

    async fn clear(&mut self) -> Result<(), NebulaError> {
        if let Some(tokens) = &self.shown_with {
            self.client
                .clear_status_with_token(&tokens.user_id, &tokens.access_token)
                .await?;
            self.shown_with = None;
        }
        Ok(())
    }
}

/// Waits for the next change; forever if the sender is gone.
async fn changed(setting: &mut watch::Receiver<bool>) {
    if setting.changed().await.is_err() {
        pending().await
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::sync::atomic::Ordering;
    use std::sync::{Arc, Mutex};

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;
    use crate::auth::{load_tokens, save_tokens_atomic};
    use crate::fs_util::write_file_atomic;
    use crate::social::test_util::Harness;

    const STATUS: &str = "/users/111/status";
    const POST: &str = "POST /users/111/status";
    const DELETE: &str = "DELETE /users/111/status";
    const NEVER: Duration = Duration::from_secs(3600);
    const FAST: Duration = Duration::from_millis(20);

    async fn harness() -> Harness {
        Harness::new(vec![("POST", STATUS, 204, ""), ("DELETE", STATUS, 204, "")]).await
    }

    struct Started {
        heartbeat: PresenceHeartbeat,
        online: watch::Sender<bool>,
        auth_lost: mpsc::UnboundedReceiver<NebulaError>,
    }

    fn start(h: &Harness, online: bool, config: Option<&Path>, interval: Duration) -> Started {
        let (online, appear_online) = watch::channel(online);
        let (lost_tx, auth_lost) = mpsc::unbounded_channel();
        let opts = HeartbeatOptions {
            auth_client: h.auth_client.clone(),
            auth_path: h.auth_path.clone(),
            user_id: "111".into(),
            appear_online,
            config_path: config.map(Path::to_path_buf),
            interval,
        };
        Started {
            heartbeat: PresenceHeartbeat::spawn(h.social.clone(), opts, lost_tx),
            online,
            auth_lost,
        }
    }

    async fn wait_for(what: &str, done: impl Fn() -> bool) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while !done() {
            assert!(tokio::time::Instant::now() < deadline, "timed out: {what}");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    #[tokio::test]
    async fn test_heartbeat_posts_json() {
        let h = harness().await;
        let s = start(&h, true, None, FAST);
        wait_for("two posts", || h.server.recorded().len() >= 2).await;
        let first = &h.server.recorded()[0];
        assert_eq!(format!("{} {}", first.method, first.path), POST);
        assert_eq!(first.bearer, "a");
        let body: serde_json::Value = serde_json::from_str(&first.body).unwrap();
        assert_eq!(
            body,
            serde_json::json!({
                "application_type": "GoG-Nebula",
                "force_update": false,
                "presence": "online",
                "version": env!("CARGO_PKG_VERSION"),
            })
        );
        drop(s);
    }

    #[tokio::test]
    async fn test_toggle_off_deletes_and_toggle_on_posts_again() {
        let h = harness().await;
        let s = start(&h, true, None, NEVER);
        wait_for("first post", || h.server.lines() == [POST]).await;
        s.online.send(false).unwrap();
        wait_for("delete", || h.server.lines() == [POST, DELETE]).await;
        s.online.send(true).unwrap();
        wait_for("post again", || h.server.lines() == [POST, DELETE, POST]).await;
        drop(s);
    }

    #[tokio::test]
    async fn test_stop_clears_without_refreshing() {
        let h = harness().await;
        let s = start(&h, true, None, NEVER);
        wait_for("first post", || h.server.lines() == [POST]).await;
        // From here on, asking for a fresh token would refresh it.
        let mut expired = load_tokens(&h.auth_path).unwrap();
        expired.expires_at = 0;
        save_tokens_atomic(&h.auth_path, &expired).unwrap();

        s.heartbeat
            .stop_and_clear_status(Duration::from_secs(5))
            .await;
        assert_eq!(h.server.lines(), [POST, DELETE]);
        assert_eq!(h.token_server.hits.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn test_going_offline_uses_the_token_gog_accepted() {
        let h = Harness::new(vec![
            ("POST", STATUS, 401, ""),
            ("POST", STATUS, 204, ""),
            ("DELETE", STATUS, 204, ""),
        ])
        .await;
        let s = start(&h, true, None, NEVER);
        wait_for("both posts", || h.server.lines() == [POST, POST]).await;
        // Until the answer to the second one arrived, stopping would drop it.
        tokio::time::sleep(FAST * 5).await;
        s.heartbeat
            .stop_and_clear_status(Duration::from_secs(5))
            .await;
        let bearers: Vec<_> = h.server.recorded().into_iter().map(|r| r.bearer).collect();
        assert_eq!(bearers, ["a", "acc2", "acc2"]);
    }

    #[tokio::test]
    async fn test_detached_stop_clears_in_the_background() {
        let h = harness().await;
        let s = start(&h, true, None, NEVER);
        wait_for("first post", || h.server.lines() == [POST]).await;
        s.heartbeat.stop_and_detach_clear(Duration::from_secs(5));
        wait_for("delete", || h.server.lines() == [POST, DELETE]).await;
    }

    #[tokio::test]
    async fn test_never_online_is_never_cleared() {
        // Another Nebula process may be showing this user online.
        let h = harness().await;
        let s = start(&h, false, None, FAST);
        tokio::time::sleep(FAST * 4).await;
        s.heartbeat
            .stop_and_clear_status(Duration::from_secs(5))
            .await;
        assert!(h.server.recorded().is_empty());
    }

    #[tokio::test]
    async fn test_dropped_toggle_keeps_the_interval() {
        let h = harness().await;
        let Started {
            heartbeat, online, ..
        } = start(&h, true, None, NEVER);
        drop(online);
        wait_for("first post", || !h.server.recorded().is_empty()).await;
        tokio::time::sleep(FAST * 5).await;
        assert_eq!(h.server.lines(), [POST]);
        drop(heartbeat);
    }

    #[tokio::test]
    async fn test_hidden_cli_user_still_notices_a_lost_sign_in() {
        for sign_out in [true, false] {
            let h = harness().await;
            let config = h.auth_path.with_file_name("config.toml");
            write_file_atomic(&config, b"[social]\nappear_online = false\n").unwrap();
            let mut s = start(&h, false, Some(&config), FAST);
            tokio::time::sleep(FAST * 5).await;
            assert!(s.auth_lost.try_recv().is_err());

            if sign_out {
                std::fs::remove_file(&h.auth_path).unwrap();
            } else {
                let mut other = h.tokens.clone();
                other.user_id = "222".into();
                save_tokens_atomic(&h.auth_path, &other).unwrap();
            }
            let lost = tokio::time::timeout(Duration::from_secs(5), s.auth_lost.recv()).await;
            assert!(matches!(lost, Ok(Some(NebulaError::NotLoggedIn))));
            s.heartbeat
                .stop_and_clear_status(Duration::from_secs(5))
                .await;
            // Another Nebula process may be showing this user online.
            assert!(h.server.recorded().is_empty());
        }
    }

    #[tokio::test]
    async fn test_config_file_turns_cli_heartbeat_off() {
        let h = harness().await;
        let config = h.auth_path.with_file_name("config.toml");
        let write = |text: &str| write_file_atomic(&config, text.as_bytes()).unwrap();
        let s = start(&h, true, Some(&config), FAST);
        wait_for("posts without a file", || h.server.recorded().len() >= 2).await;

        for text in ["[social]\nappear_online = false\n", "not toml ["] {
            write(text);
            tokio::time::sleep(FAST * 5).await; // let a running post finish
            let before = h.server.recorded().len();
            tokio::time::sleep(FAST * 10).await;
            assert_eq!(h.server.recorded().len(), before, "config: {text}");
        }

        write("[social]\nappear_online = true\n");
        let before = h.server.recorded().len();
        wait_for("posts again", || h.server.recorded().len() > before).await;

        write("not toml [");
        tokio::time::sleep(FAST * 5).await; // let a running post finish
        let before = h.server.recorded().len();
        wait_for("posts go on", || h.server.recorded().len() > before + 1).await;
        drop(s);
    }

    #[tokio::test]
    async fn test_terminal_auth_error_is_reported_once_and_stops() {
        let h = harness().await;
        let mut s = start(&h, true, None, FAST);
        wait_for("first post", || !h.server.recorded().is_empty()).await;
        // Someone signs in as another user.
        let mut other = load_tokens(&h.auth_path).unwrap();
        other.user_id = "222".into();
        save_tokens_atomic(&h.auth_path, &other).unwrap();

        let err = s.auth_lost.recv().await.unwrap();
        assert!(matches!(err, NebulaError::NotLoggedIn), "{err}");
        let posts = h.server.recorded().len();
        tokio::time::sleep(FAST * 5).await;
        assert_eq!(h.server.recorded().len(), posts);
        assert!(s.auth_lost.try_recv().is_err());

        // The old user can still be shown offline with their last token.
        s.heartbeat
            .stop_and_clear_status(Duration::from_secs(5))
            .await;
        assert_eq!(h.server.lines().last().unwrap(), DELETE);
    }

    #[tokio::test]
    async fn test_toggle_off_with_a_stale_token_is_not_a_lost_session() {
        // The clear never refreshes, so a 401 only says the cached token is old,
        // for example after the laptop slept past its expiry.
        let h = Harness::new(vec![("POST", STATUS, 204, ""), ("DELETE", STATUS, 401, "")]).await;
        let mut s = start(&h, true, None, NEVER);
        wait_for("first post", || h.server.lines() == [POST]).await;
        s.online.send(false).unwrap();
        wait_for("delete", || h.server.lines() == [POST, DELETE]).await;
        // Still running: it goes back online when asked to.
        s.online.send(true).unwrap();
        wait_for("post again", || h.server.lines() == [POST, DELETE, POST]).await;
        assert!(s.auth_lost.try_recv().is_err());
    }

    #[tokio::test]
    async fn test_stop_does_not_wait_for_a_hanging_post() {
        let mut h = harness().await;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let methods = Arc::new(Mutex::new(Vec::new()));
        let seen = methods.clone();
        let server = tokio::spawn(async move {
            let mut hanging = Vec::new();
            while let Ok((mut stream, _)) = listener.accept().await {
                let mut buf = vec![0; 4096];
                let n = stream.read(&mut buf).await.unwrap_or(0);
                let request = String::from_utf8_lossy(&buf[..n]).into_owned();
                let method = request.split(' ').next().unwrap().to_string();
                seen.lock().unwrap().push(method.clone());
                if method == "DELETE" {
                    let reply = b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n";
                    let _ = stream.write_all(reply).await;
                } else {
                    hanging.push(stream);
                }
            }
        });
        h.social = SocialClient::with_base_urls(&url, &url, &url, &url).unwrap();
        let s = start(&h, true, None, NEVER);
        wait_for("the hanging post", || !methods.lock().unwrap().is_empty()).await;

        let started = tokio::time::Instant::now();
        s.heartbeat
            .stop_and_clear_status(Duration::from_secs(5))
            .await;
        assert!(started.elapsed() < Duration::from_secs(1));
        assert_eq!(*methods.lock().unwrap(), ["POST", "DELETE"]);
        server.abort();
    }
}
