use std::collections::HashMap;
use std::io::Write;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use flate2::write::ZlibEncoder;
use flate2::Compression;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use crate::auth::AuthTokens;
use crate::config::{AppConfig, GameOs};
use crate::error::NebulaError;
use crate::library::{LibraryCache, LibraryClient};
use crate::manifest::{md5_hex, DepotChunk, DepotManifestEnvelope};

use super::delta::{execute_delta_plan, plan_delta, DeltaPlan};
use super::ops::install_game;
use super::{ConcurrencyMode, DownloadOptions, InstallSummary, SecureLinkCache};

pub(super) use crate::test_support::unique_test_dir;

pub(super) fn zlib_compress(raw: &[u8]) -> Vec<u8> {
    let mut enc = ZlibEncoder::new(Vec::new(), Compression::default());
    enc.write_all(raw).unwrap();
    enc.finish().unwrap()
}

pub(super) fn make_chunk(raw: &[u8]) -> (DepotChunk, Vec<u8>) {
    let comp = zlib_compress(raw);
    let chunk = DepotChunk {
        md5: md5_hex(raw),
        size: raw.len() as u64,
        compressed_md5: md5_hex(&comp),
        compressed_size: comp.len() as u64,
    };
    (chunk, comp)
}

pub(super) async fn spawn_mock_cdn(
    chunks: HashMap<String, Vec<u8>>,
    fail_first_token: bool,
) -> (String, Arc<AtomicUsize>, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base = format!("http://{addr}");
    let base_for_task = base.clone();
    let secure_link_calls = Arc::new(AtomicUsize::new(0));
    let chunk_calls = Arc::new(AtomicUsize::new(0));
    let sl_clone = secure_link_calls.clone();
    let cc_clone = chunk_calls.clone();
    let chunks = Arc::new(Mutex::new(chunks));

    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let mut buf = vec![0u8; 8192];
            let n = stream.read(&mut buf).await.unwrap_or(0);
            let req = String::from_utf8_lossy(&buf[..n]);
            let req_path = req
                .lines()
                .next()
                .and_then(|l| l.split_whitespace().nth(1))
                .unwrap_or("");

            if req_path.contains("/secure_link") {
                let call_num = sl_clone.fetch_add(1, Ordering::SeqCst);
                let token = if fail_first_token && call_num == 0 {
                    "expired_tok"
                } else {
                    "fresh_tok"
                };
                let body = format!(
                    r#"{{
                        "product_id": 100,
                        "urls": [{{
                            "endpoint_name": "mock",
                            "url_format": "{{base_url}}/{{path}}?wsSecret={{token}}",
                            "parameters": {{
                                "base_url": "{base_for_task}",
                                "path": "store/100",
                                "token": "{token}"
                            }},
                            "priority": 10,
                            "max_fails": 10,
                            "supports_generation": [2],
                            "fallback_only": false
                        }}]
                    }}"#
                );
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
                let _ = stream.shutdown().await;
            } else if req_path.starts_with("/store/100/") {
                cc_clone.fetch_add(1, Ordering::SeqCst);
                if req_path.contains("wsSecret=expired_tok") {
                    let resp =
                        "HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                    let _ = stream.write_all(resp.as_bytes()).await;
                    let _ = stream.shutdown().await;
                    continue;
                }
                let path_only = req_path.split('?').next().unwrap_or("");
                let hash = path_only.rsplit('/').next().unwrap_or("");
                let maybe_bytes = chunks.lock().unwrap().get(hash).cloned();
                match maybe_bytes {
                    Some(bytes) => {
                        let hdr = format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            bytes.len()
                        );
                        let _ = stream.write_all(hdr.as_bytes()).await;
                        let _ = stream.write_all(&bytes).await;
                        let _ = stream.shutdown().await;
                    }
                    None => {
                        let resp = "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                        let _ = stream.write_all(resp.as_bytes()).await;
                        let _ = stream.shutdown().await;
                    }
                }
            }
        }
    });

    (base, secure_link_calls, chunk_calls)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RouteAction {
    Serve,
    Stall,
    /// Answer with this status and an empty body.
    Status(&'static str),
}

/// Starts a mock HTTP route server. `routes_fn` receives the bound base URL
/// (`http://127.0.0.1:<port>`) and returns a path -> body map (matched by exact
/// path, path without query, or `"/secure_link"` fallback for `.../secure_link`).
/// `on_request` runs synchronously on the request line before responding: return
/// `RouteAction::Serve` to send the matched route (or 404), `RouteAction::Status`
/// to answer with another status in any case, or `RouteAction::Stall` to hold the connection open
/// without answering.
pub(super) async fn spawn_route_server<R, H>(routes_fn: R, on_request: H) -> String
where
    R: FnOnce(&str) -> HashMap<String, Vec<u8>>,
    H: Fn(&str) -> RouteAction + Send + Sync + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let routes = Arc::new(routes_fn(&base));
    let on_request = Arc::new(on_request);

    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let routes = routes.clone();
            let on_request = on_request.clone();
            tokio::spawn(async move {
                let mut buf = vec![0u8; 8192];
                let n = stream.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]).into_owned();
                let line = req.lines().next().unwrap_or("");
                match on_request(line) {
                    RouteAction::Serve => {}
                    RouteAction::Stall => {
                        tokio::time::sleep(Duration::from_secs(120)).await;
                        return;
                    }
                    RouteAction::Status(status) => {
                        write_http(&mut stream, status, b"").await;
                        return;
                    }
                }
                let req_path = line.split_whitespace().nth(1).unwrap_or("");
                let path_no_query = req_path.split('?').next().unwrap_or("");
                let maybe = routes
                    .get(req_path)
                    .or_else(|| routes.get(path_no_query))
                    .or_else(|| {
                        path_no_query
                            .ends_with("/secure_link")
                            .then(|| routes.get("/secure_link"))
                            .flatten()
                    });
                match maybe {
                    Some(bytes) => write_http(&mut stream, "200 OK", bytes).await,
                    None => write_http(&mut stream, "404 Not Found", b"").await,
                }
                let _ = stream.shutdown().await;
            });
        }
    });

    base
}

pub(super) async fn spawn_full_mock_gog_server(
    mut routes: HashMap<String, Vec<u8>>,
    product_id: &str,
) -> String {
    let pid = product_id.to_string();
    spawn_route_server(
        move |base| {
            let secure_link_body = format!(
                r#"{{
                    "product_id": {pid},
                    "urls": [{{
                        "endpoint_name": "mock",
                        "url_format": "{{base_url}}/{{path}}?wsSecret={{token}}",
                        "parameters": {{
                            "base_url": "{base}",
                            "path": "store/{pid}",
                            "token": "tok123"
                        }},
                        "priority": 10,
                        "supports_generation": [2],
                        "fallback_only": false
                    }}]
                }}"#
            );
            routes.insert("/secure_link".into(), secure_link_body.into_bytes());
            routes
        },
        |_| RouteAction::Serve,
    )
    .await
}

pub(super) fn mock_tokens() -> AuthTokens {
    AuthTokens {
        user_id: "12345678901234567".into(),
        username: "test_user".into(),
        access_token: "acc".into(),
        refresh_token: "ref".into(),
        expires_at: u64::MAX,
    }
}

pub(super) fn build_fake_mojosetup_sh(entries: &[(&str, &[u8], u32)]) -> Vec<u8> {
    let mut buf = b"#!/bin/sh\n# Makeself 2.1.5 preamble header\nexit 0\n".to_vec();
    buf.extend_from_slice(&[0xde, 0xad, 0xbe, 0xef, 0x00, 0x11, 0x22, 0x33]);
    let mut cursor = std::io::Cursor::new(Vec::new());
    {
        let mut writer = zip::ZipWriter::new(&mut cursor);
        for (name, data, unix_mode) in entries {
            let opts = zip::write::SimpleFileOptions::default()
                .compression_method(zip::CompressionMethod::Deflated)
                .unix_permissions(*unix_mode & 0o777);
            if (*unix_mode & 0o170000) == 0o120000 {
                let target = std::str::from_utf8(data).unwrap();
                writer.add_symlink(*name, target, opts).unwrap();
            } else {
                writer.start_file(*name, opts).unwrap();
                writer.write_all(data).unwrap();
            }
        }
        writer.finish().unwrap();
    }
    buf.extend_from_slice(&cursor.into_inner());
    buf
}

/// How the mock CDN fails an installer (`/cdn/game.sh`) request.
#[derive(Clone, Copy)]
pub(super) enum MockInstallerFault {
    /// Answer with this HTTP status code and an empty body.
    Status(u16),
    /// Read the request, then close the connection without sending a response.
    HangUp,
    /// Send this many bytes of what was asked for, then close the connection.
    BreakOff(usize),
    /// The same, but ignore the Range header and begin with the first byte. Every
    /// second time, send only half as many.
    BreakOffFromStart(usize),
}

/// Promises all of `body`, which begins at byte `start` of the file, but hangs up
/// after `len` bytes.
async fn break_off(stream: &mut tokio::net::TcpStream, start: usize, body: &[u8], len: usize) {
    let status = if start > 0 {
        "206 Partial Content"
    } else {
        "200 OK"
    };
    let header = format!(
        "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let _ = stream.write_all(header.as_bytes()).await;
    let _ = stream.write_all(&body[..len.min(body.len())]).await;
    let _ = stream.shutdown().await;
}

/// What the mock GOG server currently offers for a Gen 1 (MojoSetup) Linux product.
pub(super) struct MockMojoOffer {
    pub(super) version: String,
    pub(super) file_id: String,
    pub(super) sh: Arc<Vec<u8>>,
    /// Serve the checksum XML (md5 + total_size) for the installer.
    pub(super) with_checksum: bool,
    /// Close the connection after this many body bytes of the next full (non-Range)
    /// installer download, then serve normally.
    pub(super) truncate_next_full_download_at: Option<usize>,
    /// Report the installer size as 0 (unknown) in the products API.
    pub(super) hide_size: bool,
    /// Fail the next N `/cdn/game.sh` requests this way, but not those for a range
    /// past the end.
    pub(super) fail_next_n_with: Option<(MockInstallerFault, usize)>,
}

impl MockMojoOffer {
    pub(super) fn new(version: &str, sh: Vec<u8>) -> Self {
        Self {
            version: version.into(),
            file_id: "en3installer0".into(),
            sh: Arc::new(sh),
            with_checksum: true,
            truncate_next_full_download_at: None,
            hide_size: false,
            fail_next_n_with: None,
        }
    }
}

pub(super) struct MockMojoServer {
    pub(super) base_url: String,
    pub(super) offer: Arc<Mutex<MockMojoOffer>>,
    pub(super) range_requests: Arc<Mutex<Vec<usize>>>,
    pub(super) installer_requests: Arc<AtomicUsize>,
}

impl MockMojoServer {
    pub(super) fn lib_client(&self) -> LibraryClient {
        LibraryClient::with_base_urls(
            self.base_url.clone(),
            self.base_url.clone(),
            self.base_url.clone(),
        )
        .unwrap()
        .with_api_base_url(self.base_url.clone())
    }
}

pub(super) async fn write_http(stream: &mut tokio::net::TcpStream, status: &str, body: &[u8]) {
    let hdr = format!(
        "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let _ = stream.write_all(hdr.as_bytes()).await;
    let _ = stream.write_all(body).await;
}

/// Mock api.gog.com + content-system + CDN for a Gen 1-only Linux product `product_id`.
pub(super) async fn spawn_mock_mojosetup_server(
    product_id: &str,
    offer: MockMojoOffer,
) -> MockMojoServer {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let offer = Arc::new(Mutex::new(offer));
    let range_requests = Arc::new(Mutex::new(Vec::new()));
    let installer_requests = Arc::new(AtomicUsize::new(0));
    let server = MockMojoServer {
        base_url: base_url.clone(),
        offer: offer.clone(),
        range_requests: range_requests.clone(),
        installer_requests: installer_requests.clone(),
    };
    let pid = product_id.to_string();
    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let base_url = base_url.clone();
            let offer = offer.clone();
            let range_requests = range_requests.clone();
            let installer_requests = installer_requests.clone();
            let pid = pid.clone();
            tokio::spawn(async move {
                let mut req_buf = vec![0u8; 8192];
                let n = stream.read(&mut req_buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&req_buf[..n]).into_owned();
                let line = req.lines().next().unwrap_or("").to_string();
                let (version, file_id, sh, with_checksum, truncate_at, hide_size) = {
                    let o = offer.lock().unwrap();
                    (
                        o.version.clone(),
                        o.file_id.clone(),
                        o.sh.clone(),
                        o.with_checksum,
                        o.truncate_next_full_download_at,
                        o.hide_size,
                    )
                };
                let reported_size = if hide_size { 0 } else { sh.len() };
                if line.contains(&format!("/products/{pid}/os/linux/builds")) {
                    write_http(&mut stream, "200 OK", br#"{"items":[]}"#).await;
                } else if line.contains(&format!("/products/{pid}?expand=downloads")) {
                    let body = serde_json::json!({
                        "downloads": {"installers": [{
                            "id": "installer_linux_en",
                            "name": "Mock",
                            "os": "linux",
                            "language": "en",
                            "version": version,
                            "total_size": reported_size,
                            "files": [{
                                "id": file_id,
                                "size": reported_size,
                                "downlink": format!("{base_url}/downlink/{pid}")
                            }]
                        }]},
                        "dlcs": []
                    })
                    .to_string();
                    write_http(&mut stream, "200 OK", body.as_bytes()).await;
                } else if line.contains(&format!("/downlink/{pid}")) {
                    let body = if with_checksum {
                        format!(
                            r#"{{"downlink":"{base_url}/cdn/game.sh","checksum":"{base_url}/cdn/game.xml"}}"#
                        )
                    } else {
                        format!(r#"{{"downlink":"{base_url}/cdn/game.sh"}}"#)
                    };
                    write_http(&mut stream, "200 OK", body.as_bytes()).await;
                } else if line.contains("/cdn/game.xml") {
                    let body = format!(
                        r#"<file name="game.sh" available="1" md5="{}" total_size="{}"></file>"#,
                        md5_hex(&sh),
                        sh.len()
                    );
                    write_http(&mut stream, "200 OK", body.as_bytes()).await;
                } else if line.contains("/cdn/game.sh") {
                    let earlier = installer_requests.fetch_add(1, Ordering::SeqCst);
                    let range_start = req.lines().find_map(|l| {
                        l.to_ascii_lowercase()
                            .strip_prefix("range: bytes=")
                            .and_then(|r| r.split('-').next())
                            .and_then(|s| s.trim().parse::<usize>().ok())
                    });
                    let past_the_end = range_start.is_some_and(|start| start >= sh.len());
                    let forced_fault = {
                        let mut o = offer.lock().unwrap();
                        if let Some((fault, rem)) = o.fail_next_n_with.as_mut() {
                            if *rem > 0 && !past_the_end {
                                *rem -= 1;
                                Some(*fault)
                            } else {
                                None
                            }
                        } else {
                            None
                        }
                    };
                    if let Some(fault) = forced_fault {
                        match fault {
                            MockInstallerFault::Status(code) => {
                                write_http(&mut stream, &format!("{code} Error"), b"").await;
                            }
                            MockInstallerFault::HangUp => drop(stream),
                            MockInstallerFault::BreakOff(len) => {
                                let start = range_start.unwrap_or(0);
                                break_off(&mut stream, start, &sh[start..], len).await;
                            }
                            MockInstallerFault::BreakOffFromStart(len) => {
                                let len = if earlier.is_multiple_of(2) {
                                    len
                                } else {
                                    len / 2
                                };
                                break_off(&mut stream, 0, &sh, len).await;
                            }
                        }
                    } else if let Some(start) = range_start {
                        range_requests.lock().unwrap().push(start);
                        if past_the_end {
                            write_http(&mut stream, "416 Range Not Satisfiable", b"").await;
                        } else {
                            write_http(&mut stream, "206 Partial Content", &sh[start..]).await;
                        }
                    } else if let Some(cut) = truncate_at {
                        offer.lock().unwrap().truncate_next_full_download_at = None;
                        break_off(&mut stream, 0, &sh, cut).await;
                    } else {
                        write_http(&mut stream, "200 OK", &sh).await;
                    }
                } else {
                    write_http(&mut stream, "404 Not Found", b"").await;
                }
            });
        }
    });
    server
}

pub(super) fn mock_owned_cache(
    product_id: u64,
    title: &str,
    slug: &str,
    os: GameOs,
) -> LibraryCache {
    LibraryCache {
        synced_at: 1,
        user_id: None,
        games: vec![crate::library::OwnedGame {
            id: product_id,
            title: title.into(),
            slug: slug.into(),
            image: None,
            works_on: crate::library::WorksOn {
                windows: os == GameOs::Windows,
                mac: false,
                linux: os == GameOs::Linux,
            },
            dlc_count: 0,
        }],
        owned_ids: vec![product_id],
    }
}

pub(super) fn mojo_v(version_tag: &str) -> Vec<u8> {
    let start = format!("#!/bin/sh\necho {version_tag}\n");
    let bin = format!("ELF-{version_tag}");
    build_fake_mojosetup_sh(&[
        ("data/noarch/start.sh", start.as_bytes(), 0o100755),
        ("data/noarch/game.bin", bin.as_bytes(), 0o100644),
    ])
}

pub(super) fn linux_install_opts() -> DownloadOptions {
    DownloadOptions {
        os: GameOs::Linux,
        lang: "en-US".into(),
        include_dlcs: false,
        concurrency: ConcurrencyMode::Fixed(1),
        in_place: false,
    }
}

pub(super) async fn install_mock_linux_game(
    srv: &MockMojoServer,
    product_id: u64,
    install_dir: &Path,
) -> Result<InstallSummary, NebulaError> {
    let mut cfg = AppConfig::default_for_host();
    cfg.games.clear();
    let cache = mock_owned_cache(product_id, "Mock Linux Game", "mock_game", GameOs::Linux);
    install_game(
        &mut cfg,
        &install_dir.parent().unwrap().join("config.toml"),
        &srv.lib_client(),
        &cache,
        &mock_tokens(),
        None,
        &product_id.to_string(),
        Some(install_dir),
        linux_install_opts(),
        None,
        std::future::pending(),
    )
    .await
}

pub(super) async fn run_offline_plan(
    dir: &Path,
    depot_json: serde_json::Value,
) -> Result<DeltaPlan, NebulaError> {
    let depot: DepotManifestEnvelope = serde_json::from_value(depot_json).unwrap();
    let plan = plan_delta(dir, &[("100".into(), depot)])?;
    let http = reqwest::Client::new();
    let sl = SecureLinkCache::new(http.clone(), "http://127.0.0.1:1".into(), "tok".into());
    execute_delta_plan(
        dir,
        &plan,
        &sl,
        &http,
        ConcurrencyMode::Fixed(1),
        None,
        std::future::pending(),
    )
    .await?;
    Ok(plan)
}
