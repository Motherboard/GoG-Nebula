pub mod auth;
pub mod comm;
pub mod config;
pub mod downloader;
pub mod error;
pub mod fs_util;
pub mod game_lock;
pub mod gogpb;
pub mod http;
mod ip_order;
pub mod launcher;
pub mod library;
pub mod manifest;
pub mod notify;
mod path_case;
mod power;
pub mod proton;
pub mod pusher;
pub mod redacted;
pub mod social;
mod umu;
pub mod update_marker;

pub mod proto {
    pub mod pb {
        include!(concat!(env!("OUT_DIR"), "/gog.protocols.pb.rs"));
    }

    pub mod comm_service {
        include!(concat!(
            env!("OUT_DIR"),
            "/galaxy.protocols.communication_service.rs"
        ));
    }

    pub mod overlay {
        include!(concat!(
            env!("OUT_DIR"),
            "/galaxy.protocols.overlay_for_peer.rs"
        ));
    }

    pub mod webbroker {
        include!(concat!(
            env!("OUT_DIR"),
            "/galaxy.protocols.webbroker_service.rs"
        ));
    }
}

pub fn encode_galaxy_user_id(raw_user_id: u64) -> u64 {
    (2u64 << 56) | (raw_user_id & 0x00FF_FFFF_FFFF_FFFF)
}

#[cfg(test)]
pub(crate) mod test_support {
    use std::net::SocketAddr;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::Notify;
    use tokio::task::JoinHandle;

    /// What was logged since [`capture_log`].
    #[derive(Clone, Default)]
    pub struct Log(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for Log {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            std::io::Write::write(&mut *self.0.lock().unwrap(), bytes)
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl Log {
        pub fn text(&self) -> String {
            String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
        }

        pub fn clear(&self) {
            self.0.lock().unwrap().clear();
        }
    }

    /// Captures what this thread logs, as long as the second value is kept.
    pub fn capture_log(level: tracing::Level) -> (Log, impl Sized) {
        let log = Log::default();
        let writer = log.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(level)
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish();
        let capture = tracing::subscriber::set_default(subscriber);
        // With a single subscriber, tracing turns off a log line for good if a
        // test without one, on another thread, happens to reach it first.
        let second = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
        (log, (capture, second))
    }

    static COUNTER: AtomicU64 = AtomicU64::new(0);

    pub(crate) fn unique_test_dir(prefix: &str) -> PathBuf {
        let id = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "gog_nebula_test_{prefix}_{}_{id}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// A port to bind a moment later. It is below the range the system takes
    /// ports for outgoing connections from, or one of those could get it first.
    pub(crate) async fn free_local_addr() -> SocketAddr {
        loop {
            let nth = COUNTER.fetch_add(1, Ordering::Relaxed);
            let port = 10_000 + (u64::from(std::process::id()) * 101 + nth) % 20_000;
            if let Ok(listener) = TcpListener::bind(("127.0.0.1", port as u16)).await {
                return listener.local_addr().unwrap();
            }
        }
    }

    /// Running mock OAuth/token HTTP server. Dropping this handle aborts the
    /// background accept loop, so bind it to a local variable for the duration
    /// of the test rather than extracting `base_url` inline.
    #[must_use = "keep the MockTokenServer handle alive for the duration of the test"]
    pub(crate) struct MockTokenServer {
        pub(crate) base_url: String,
        pub(crate) hits: Arc<AtomicUsize>,
        handle: JoinHandle<()>,
    }

    impl Drop for MockTokenServer {
        fn drop(&mut self) {
            self.handle.abort();
        }
    }

    async fn spawn_mock_token_server_inner(
        status: u16,
        body: String,
        gate: Option<(Arc<Notify>, Arc<Notify>)>,
    ) -> MockTokenServer {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_task = hits.clone();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                hits_task.fetch_add(1, Ordering::SeqCst);
                let mut buf = vec![0u8; 4096];
                let _ = stream.read(&mut buf).await;
                if let Some((ref started, ref release)) = gate {
                    started.notify_one();
                    release.notified().await;
                }
                let reason = match status {
                    200 => "OK",
                    400 => "Bad Request",
                    403 => "Forbidden",
                    500 => "Internal Server Error",
                    _ => "Error",
                };
                let resp = format!(
                    "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
                let _ = stream.shutdown().await;
            }
        });
        MockTokenServer {
            base_url: format!("http://{addr}"),
            hits,
            handle,
        }
    }

    pub(crate) async fn spawn_mock_token_server(
        status: u16,
        body: impl Into<String>,
    ) -> MockTokenServer {
        spawn_mock_token_server_inner(status, body.into(), None).await
    }

    pub(crate) async fn spawn_gated_token_server(
        status: u16,
        body: impl Into<String>,
        started: Arc<Notify>,
        release: Arc<Notify>,
    ) -> MockTokenServer {
        spawn_mock_token_server_inner(status, body.into(), Some((started, release))).await
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub(crate) struct RecordedRequest {
        pub(crate) method: String,
        /// Path with its query string.
        pub(crate) path: String,
        pub(crate) bearer: String,
        pub(crate) body: String,
    }

    /// Mock HTTP server that answers by method and path. Dropping it stops it.
    #[must_use = "keep the RouteServer handle alive for the duration of the test"]
    pub(crate) struct RouteServer {
        pub(crate) base_url: String,
        pub(crate) requests: Arc<Mutex<Vec<RecordedRequest>>>,
        handle: JoinHandle<()>,
    }

    impl RouteServer {
        pub(crate) fn recorded(&self) -> Vec<RecordedRequest> {
            self.requests.lock().unwrap().clone()
        }

        /// `METHOD path` of every request so far.
        pub(crate) fn lines(&self) -> Vec<String> {
            let line = |r: &RecordedRequest| format!("{} {}", r.method, r.path);
            self.requests.lock().unwrap().iter().map(line).collect()
        }
    }

    impl Drop for RouteServer {
        fn drop(&mut self) {
            self.handle.abort();
        }
    }

    /// Routes are `(method, path, status, body)`. A path without `?` matches any
    /// query. Several routes for one path answer in order and the last one
    /// repeats; anything else is a 404 without a body.
    pub(crate) async fn spawn_route_server(routes: Vec<(&str, &str, u16, &str)>) -> RouteServer {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let mut routes: Vec<(String, String, u16, String)> = routes
            .into_iter()
            .map(|(m, p, status, b)| (m.into(), p.into(), status, b.into()))
            .collect();
        let recorded = requests.clone();
        let handle = tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let Some(req) = read_request(&mut stream).await else {
                    continue;
                };
                let bare = req.path.split('?').next().unwrap_or_default();
                let matching: Vec<usize> = (0..routes.len())
                    .filter(|&i| {
                        let (method, path, ..) = &routes[i];
                        *method == req.method && (*path == req.path || path == bare)
                    })
                    .collect();
                let (status, body) = match matching[..] {
                    [] => (404, String::new()),
                    [only] => (routes[only].2, routes[only].3.clone()),
                    [first, ..] => {
                        let (_, _, status, body) = routes.remove(first);
                        (status, body)
                    }
                };
                recorded.lock().unwrap().push(req);
                let resp = format!(
                    "HTTP/1.1 {status} Status\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
                let _ = stream.shutdown().await;
            }
        });
        RouteServer {
            base_url: format!("http://{addr}"),
            requests,
            handle,
        }
    }

    async fn read_request(stream: &mut TcpStream) -> Option<RecordedRequest> {
        let mut raw = Vec::new();
        let (head, body_start) = loop {
            if let Some(i) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                break (String::from_utf8_lossy(&raw[..i]).into_owned(), i + 4);
            }
            if stream.read_buf(&mut raw).await.ok()? == 0 {
                return None;
            }
        };
        let header = |name: &str| {
            head.lines().find_map(|l| {
                let (k, v) = l.split_once(':')?;
                k.eq_ignore_ascii_case(name).then(|| v.trim().to_string())
            })
        };
        let body_len: usize = header("content-length").map_or(0, |v| v.parse().unwrap());
        while raw.len() < body_start + body_len {
            if stream.read_buf(&mut raw).await.ok()? == 0 {
                return None;
            }
        }
        let mut request_line = head.lines().next()?.split(' ');
        Some(RecordedRequest {
            method: request_line.next()?.into(),
            path: request_line.next()?.into(),
            bearer: header("authorization")
                .and_then(|v| v.strip_prefix("Bearer ").map(str::to_string))
                .unwrap_or_default(),
            body: String::from_utf8_lossy(&raw[body_start..]).into_owned(),
        })
    }

    /// A Windows game that is not installed.
    pub(crate) fn sample_game() -> crate::config::GameConfig {
        toml::from_str("name = 'Sample'\nexe = '/nowhere/sample.exe'").unwrap()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_encode_galaxy_user_id_sets_user_type_high_byte() {
        assert_eq!(
            encode_galaxy_user_id(12345678901234567),
            (2u64 << 56) | 12345678901234567
        );
        assert_eq!(encode_galaxy_user_id(12345), 0x0200_0000_0000_3039);
    }
}
