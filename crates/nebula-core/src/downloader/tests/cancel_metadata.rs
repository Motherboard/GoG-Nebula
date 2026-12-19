//! Cancel must take effect promptly while install/update/verify are still fetching metadata
//! (builds list, build/depot manifests, product downloads, installer downlinks), not only once
//! the download phase starts. Each test points one request at a server that accepts the
//! connection and never answers, fires `cancel` only once the server has received that request,
//! and expects `Cancelled` long before the HTTP read timeout (30 s) would have ended it. Tying
//! cancel to the stalled request (not to a timer) means a slow earlier request cannot make a
//! test pass by being cancelled first, and a stall that is never reached fails the test.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::future::Future;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Notify;

use crate::config::{AppConfig, GameConfig, GameOs};
use crate::downloader::test_support::{
    make_chunk, mock_tokens, unique_test_dir, write_http, zlib_compress,
};
use crate::downloader::{
    install_game, update_game, verify_game, ConcurrencyMode, DownloadOptions, InstallSummary,
    UpdateOptions,
};
use crate::error::NebulaError;
use crate::library::{LibraryCache, LibraryClient, OwnedGame, WorksOn};
use crate::manifest::{md5_hex, save_install_record_atomic, InstallRecord, InstallSource};

const PID: &str = "7301";
const DEPOT_HASH: &str = "ab120000000000000000000000000001";
/// How long cancel waits after the stalled request reaches the server, so the client is
/// well inside its wait for the response when cancel fires.
const CANCEL_AFTER_STALL: Duration = Duration::from_millis(100);
const PROMPT_LIMIT: Duration = Duration::from_secs(5);

struct StallingServer {
    base: String,
    stalled: Arc<Notify>,
}

impl StallingServer {
    /// Completes `CANCEL_AFTER_STALL` after the stalled request reaches the server, and never
    /// if it does not.
    fn cancel_on_stall(&self) -> impl Future<Output = ()> {
        let stalled = self.stalled.clone();
        async move {
            stalled.notified().await;
            tokio::time::sleep(CANCEL_AFTER_STALL).await;
        }
    }
}

/// Serves `routes` (matched by full path or path without query); a request whose request line
/// contains `stall` is read, signalled on `stalled`, and then left hanging with no response.
async fn spawn_stalling_server(
    routes: impl FnOnce(&str) -> HashMap<String, Vec<u8>>,
    stall: &'static str,
) -> StallingServer {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let routes = Arc::new(routes(&base));
    let stalled = Arc::new(Notify::new());
    let stalled_tx = stalled.clone();
    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let routes = routes.clone();
            let stalled_tx = stalled_tx.clone();
            tokio::spawn(async move {
                let mut buf = vec![0u8; 8192];
                let n = stream.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]).into_owned();
                let line = req.lines().next().unwrap_or("");
                if line.contains(stall) {
                    // `notify_one` keeps a permit if cancel is not waiting yet.
                    stalled_tx.notify_one();
                    tokio::time::sleep(Duration::from_secs(120)).await;
                    return;
                }
                let path = line.split_whitespace().nth(1).unwrap_or("");
                let no_query = path.split('?').next().unwrap_or("");
                match routes.get(path).or_else(|| routes.get(no_query)) {
                    Some(body) => write_http(&mut stream, "200 OK", body).await,
                    None => write_http(&mut stream, "404 Not Found", b"").await,
                }
                let _ = stream.shutdown().await;
            });
        }
    });
    StallingServer { base, stalled }
}

fn lib_client(base: &str) -> LibraryClient {
    LibraryClient::with_base_urls(base.into(), base.into(), base.into())
        .unwrap()
        .with_api_base_url(base.into())
}

fn owned_cache(os: GameOs) -> LibraryCache {
    LibraryCache {
        synced_at: 1,
        user_id: None,
        games: vec![OwnedGame {
            id: PID.parse().unwrap(),
            title: "Cancel Game".into(),
            slug: "cancel_game".into(),
            image: None,
            works_on: WorksOn {
                windows: os == GameOs::Windows,
                mac: false,
                linux: os == GameOs::Linux,
            },
            dlc_count: 0,
        }],
        owned_ids: vec![PID.parse().unwrap()],
    }
}

fn owned_ids() -> HashSet<u64> {
    HashSet::from([PID.parse().unwrap()])
}

/// Gen 2 Windows product: one public build `1` whose manifest has one depot with `game.bin`.
fn gen2_routes(base: &str) -> HashMap<String, Vec<u8>> {
    let raw = b"gen2-cancel-bytes";
    let (chunk, comp) = make_chunk(raw);
    let depot = serde_json::json!({
        "version": 2,
        "depot": {"items": [{
            "type": "DepotFile",
            "path": "game.bin",
            "flags": [],
            "md5": md5_hex(raw),
            "chunks": [chunk]
        }]}
    });
    let manifest = serde_json::json!({
        "version": 2,
        "baseProductId": PID,
        "buildId": "1",
        "installDirectory": "CancelGame",
        "products": [{"name": "CancelGame", "productId": PID}],
        "depots": [{
            "manifest": DEPOT_HASH,
            "size": raw.len(),
            "compressedSize": comp.len(),
            "productId": PID,
            "languages": ["en-US"],
            "osBitness": ["64"]
        }]
    });
    let builds = serde_json::json!({"items": [{
        "build_id": "1",
        "product_id": PID,
        "os": "windows",
        "branch": null,
        "version_name": "1.0",
        "public": true,
        "date_published": "2026-12-01",
        "generation": 2,
        "link": format!("{base}/meta/b1")
    }]});
    HashMap::from([
        (
            format!("/products/{PID}/os/windows/builds?generation=2"),
            builds.to_string().into_bytes(),
        ),
        (
            "/meta/b1".into(),
            zlib_compress(manifest.to_string().as_bytes()),
        ),
        (
            format!("/content-system/v2/meta/ab/12/{DEPOT_HASH}"),
            zlib_compress(depot.to_string().as_bytes()),
        ),
    ])
}

/// Gen 1-only Linux product: no Gen 2 builds, one MojoSetup installer behind a downlink.
fn mojo_routes(base: &str) -> HashMap<String, Vec<u8>> {
    let downloads = serde_json::json!({
        "downloads": {"installers": [{
            "id": "installer_linux_en",
            "name": "Mock",
            "os": "linux",
            "language": "en",
            "version": "1.0",
            "total_size": 10,
            "files": [{
                "id": "en3installer0",
                "size": 10,
                "downlink": format!("{base}/downlink/{PID}")
            }]
        }]},
        "dlcs": []
    });
    HashMap::from([
        (
            format!("/products/{PID}/os/linux/builds?generation=2"),
            br#"{"items":[]}"#.to_vec(),
        ),
        (
            format!("/products/{PID}?expand=downloads"),
            downloads.to_string().into_bytes(),
        ),
        (
            format!("/downlink/{PID}"),
            format!(r#"{{"downlink":"{base}/cdn/game.sh"}}"#).into_bytes(),
        ),
    ])
}

async fn assert_cancels_promptly(
    what: &str,
    op: impl Future<Output = Result<InstallSummary, NebulaError>>,
) {
    let start = Instant::now();
    let res = tokio::time::timeout(PROMPT_LIMIT, op).await;
    let elapsed = start.elapsed();
    match res {
        Ok(Err(NebulaError::Cancelled)) => {}
        Ok(other) => panic!(
            "{what}: expected Cancelled, got {other:?} (cancel fires only once the stalled request reaches the server)"
        ),
        Err(_) => panic!("{what}: cancel was ignored, still running after {elapsed:?}"),
    }
}

async fn install_with_cancel(
    server: &StallingServer,
    dir: &Path,
    os: GameOs,
) -> Result<InstallSummary, NebulaError> {
    let mut cfg = AppConfig::default_for_host();
    cfg.games.clear();
    install_game(
        &mut cfg,
        &dir.join("config.toml"),
        &lib_client(&server.base),
        &owned_cache(os),
        &mock_tokens(),
        None,
        PID,
        Some(&dir.join("game")),
        DownloadOptions {
            os,
            lang: "en-US".into(),
            include_dlcs: false,
            concurrency: ConcurrencyMode::Fixed(1),
        },
        None,
        server.cancel_on_stall(),
    )
    .await
}

/// A config with game `cg` installed in `dir/game` with an install record for `source`, whose
/// tracked file is missing so a verify must go back to the network to repair it.
fn installed_config(dir: &Path, os: GameOs, source: InstallSource) -> AppConfig {
    let game_dir = dir.join("game");
    fs::create_dir_all(&game_dir).unwrap();
    let (build_id, file_md5s) = match source {
        InstallSource::Gen2 => ("1", BTreeMap::new()),
        InstallSource::MojoSetup => (
            "1.0",
            BTreeMap::from([("game.bin".to_string(), md5_hex(b"x"))]),
        ),
    };
    save_install_record_atomic(
        &game_dir,
        &InstallRecord {
            product_id: PID.into(),
            build_id: build_id.into(),
            version_name: "1.0".into(),
            os,
            language: "en-US".into(),
            source,
            installer_id: None,
            include_dlcs: false,
            installed_dlcs: vec![],
            files: vec!["game.bin".into()],
            file_md5s,
        },
    )
    .unwrap();
    let mut cfg = AppConfig::default_for_host();
    cfg.games.clear();
    cfg.add_game(
        "cg".into(),
        GameConfig {
            name: "Cancel Game".into(),
            gog_id: Some(PID.into()),
            os,
            exe: game_dir.join("game.bin"),
            prefix: game_dir.clone(),
            install_dir: Some(game_dir),
            working_dir: None,
            args: vec![],
            env: BTreeMap::new(),
        },
    );
    cfg
}

async fn verify_with_cancel(
    server: &StallingServer,
    cfg: &AppConfig,
) -> Result<InstallSummary, NebulaError> {
    verify_game(
        cfg,
        "cg",
        &lib_client(&server.base),
        &owned_ids(),
        &mock_tokens(),
        None,
        ConcurrencyMode::Fixed(1),
        None,
        server.cancel_on_stall(),
    )
    .await
}

async fn update_with_cancel(
    server: &StallingServer,
    cfg: &AppConfig,
) -> Result<InstallSummary, NebulaError> {
    update_game(
        cfg,
        "cg",
        &lib_client(&server.base),
        &owned_ids(),
        &mock_tokens(),
        None,
        UpdateOptions {
            lang: None,
            include_dlcs: None,
            concurrency: ConcurrencyMode::Fixed(1),
        },
        None,
        server.cancel_on_stall(),
    )
    .await
}

#[tokio::test]
async fn test_cancel_interrupts_stalled_gen2_build_manifest_on_install() {
    let server = spawn_stalling_server(gen2_routes, "/meta/b1").await;
    let dir = unique_test_dir("cancel_gen2_build_manifest");
    assert_cancels_promptly(
        "gen2 install, build manifest",
        install_with_cancel(&server, &dir, GameOs::Windows),
    )
    .await;
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_cancel_interrupts_stalled_gen2_depot_manifest_on_install() {
    let server = spawn_stalling_server(gen2_routes, "/content-system/v2/meta/").await;
    let dir = unique_test_dir("cancel_gen2_depot_manifest");
    assert_cancels_promptly(
        "gen2 install, depot manifest",
        install_with_cancel(&server, &dir, GameOs::Windows),
    )
    .await;
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_cancel_interrupts_stalled_gen2_build_manifest_on_update() {
    let server = spawn_stalling_server(gen2_routes, "/meta/b1").await;
    let dir = unique_test_dir("cancel_gen2_update");
    let cfg = installed_config(&dir, GameOs::Windows, InstallSource::Gen2);
    assert_cancels_promptly(
        "gen2 update, build manifest",
        update_with_cancel(&server, &cfg),
    )
    .await;
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_cancel_interrupts_stalled_gen2_builds_list_on_verify() {
    let server = spawn_stalling_server(gen2_routes, "/os/windows/builds").await;
    let dir = unique_test_dir("cancel_gen2_verify_builds");
    let cfg = installed_config(&dir, GameOs::Windows, InstallSource::Gen2);
    assert_cancels_promptly(
        "gen2 verify, builds list",
        verify_with_cancel(&server, &cfg),
    )
    .await;
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_cancel_interrupts_stalled_gen2_build_manifest_on_verify() {
    let server = spawn_stalling_server(gen2_routes, "/meta/b1").await;
    let dir = unique_test_dir("cancel_gen2_verify_manifest");
    let cfg = installed_config(&dir, GameOs::Windows, InstallSource::Gen2);
    assert_cancels_promptly(
        "gen2 verify, build manifest",
        verify_with_cancel(&server, &cfg),
    )
    .await;
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_cancel_interrupts_stalled_mojosetup_product_downloads_on_install() {
    let server = spawn_stalling_server(mojo_routes, "?expand=downloads").await;
    let dir = unique_test_dir("cancel_mojo_products");
    assert_cancels_promptly(
        "mojosetup install, product downloads",
        install_with_cancel(&server, &dir, GameOs::Linux),
    )
    .await;
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_cancel_interrupts_stalled_mojosetup_downlink_on_install() {
    let server = spawn_stalling_server(mojo_routes, "/downlink/").await;
    let dir = unique_test_dir("cancel_mojo_downlink");
    assert_cancels_promptly(
        "mojosetup install, installer downlink",
        install_with_cancel(&server, &dir, GameOs::Linux),
    )
    .await;
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_cancel_interrupts_stalled_mojosetup_product_downloads_on_update() {
    let server = spawn_stalling_server(mojo_routes, "?expand=downloads").await;
    let dir = unique_test_dir("cancel_mojo_update");
    let cfg = installed_config(&dir, GameOs::Linux, InstallSource::MojoSetup);
    assert_cancels_promptly(
        "mojosetup update, product downloads",
        update_with_cancel(&server, &cfg),
    )
    .await;
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_cancel_interrupts_stalled_mojosetup_product_downloads_on_verify() {
    let server = spawn_stalling_server(mojo_routes, "?expand=downloads").await;
    let dir = unique_test_dir("cancel_mojo_verify");
    let cfg = installed_config(&dir, GameOs::Linux, InstallSource::MojoSetup);
    assert_cancels_promptly(
        "mojosetup verify, product downloads",
        verify_with_cancel(&server, &cfg),
    )
    .await;
    let _ = fs::remove_dir_all(&dir);
}

// On Linux a failed builds-list fetch falls back to MojoSetup ("no Gen 2 builds"); a cancel
// during that fetch must stop the job instead of falling through to the fallback.
#[tokio::test]
async fn test_cancel_interrupts_stalled_linux_builds_list_on_install() {
    let server = spawn_stalling_server(mojo_routes, "/os/linux/builds").await;
    let dir = unique_test_dir("cancel_linux_builds_install");
    assert_cancels_promptly(
        "linux install, builds list",
        install_with_cancel(&server, &dir, GameOs::Linux),
    )
    .await;
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_cancel_interrupts_stalled_linux_builds_list_on_update() {
    let server = spawn_stalling_server(mojo_routes, "/os/linux/builds").await;
    let dir = unique_test_dir("cancel_linux_builds_update");
    let cfg = installed_config(&dir, GameOs::Linux, InstallSource::MojoSetup);
    assert_cancels_promptly(
        "linux update, builds list",
        update_with_cancel(&server, &cfg),
    )
    .await;
    let _ = fs::remove_dir_all(&dir);
}
