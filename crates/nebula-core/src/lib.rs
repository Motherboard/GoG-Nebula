pub mod auth;
pub mod comm;
pub mod config;
pub mod downloader;
pub mod error;
pub mod fs_util;
pub mod gogpb;
pub mod http;
pub mod launcher;
pub mod library;
pub mod manifest;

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
    use std::sync::Arc;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::sync::Notify;
    use tokio::task::JoinHandle;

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

    pub(crate) async fn free_local_addr() -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        listener.local_addr().unwrap()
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
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_encode_galaxy_user_id_sets_user_type_high_byte() {
        assert_eq!(
            encode_galaxy_user_id(46988776515139971),
            (2u64 << 56) | 46988776515139971
        );
        assert_eq!(encode_galaxy_user_id(12345), 0x0200_0000_0000_3039);
    }
}
