//! Small files as GOG lists them: each depot has its own container, and the only
//! checksum of a small file is that of its single chunk.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::sync::{Arc, Mutex};

use serde_json::{json, Value};

use crate::config::{AppConfig, GameOs};
use crate::downloader::test_support::{
    make_chunk, mock_owned_cache, mock_tokens, spawn_route_server, unique_test_dir, zlib_compress,
    RouteAction,
};
use crate::downloader::{
    execute_delta_plan, install_game, plan_delta, update_game, verify_game, ConcurrencyMode,
    DownloadOptions, SecureLinkCache, UpdateOptions,
};
use crate::error::NebulaError;
use crate::library::LibraryClient;
use crate::manifest::{md5_hex, DepotManifestEnvelope};

pub(super) const GAME: &str = "6001";
pub(super) const DLC: &str = "6002";
const INFO: &str = "goggame-6001.info";

pub(super) type Routes = HashMap<String, Vec<u8>>;

/// Adds a depot and returns its entry for the build. `container` is split into
/// two chunks. Files are `(path, offset, content)`.
pub(super) fn add_depot(
    routes: &mut Routes,
    product: &str,
    container: &str,
    files: &[(&str, usize, &str)],
) -> Value {
    let (first, second) = container.as_bytes().split_at(container.len() / 2);
    let chunks: Vec<_> = [first, second]
        .into_iter()
        .map(|raw| {
            let (chunk, packed) = make_chunk(raw);
            let md5 = &chunk.compressed_md5;
            routes.insert(
                format!("/store/{}/{}/{md5}", &md5[0..2], &md5[2..4]),
                packed,
            );
            chunk
        })
        .collect();
    let items: Vec<_> = files
        .iter()
        .map(|(path, offset, content)| {
            assert_eq!(&container[*offset..offset + content.len()], *content);
            let (chunk, _) = make_chunk(content.as_bytes());
            json!({
                "type": "DepotFile", "path": path, "chunks": [chunk],
                "sfcRef": {"offset": offset, "size": content.len()},
            })
        })
        .collect();
    let depot = json!({"items": items, "smallFilesContainer": {"chunks": chunks}});
    add_depot_list(routes, product, depot)
}

fn add_depot_list(routes: &mut Routes, product: &str, depot: Value) -> Value {
    let depot = json!({"version": 2, "depot": depot}).to_string();
    let hash = md5_hex(depot.as_bytes());
    routes.insert(
        format!(
            "/content-system/v2/meta/{}/{}/{hash}",
            &hash[0..2],
            &hash[2..4]
        ),
        zlib_compress(depot.as_bytes()),
    );
    json!({"manifest": hash, "productId": product, "languages": ["*"]})
}

pub(super) fn add_build(routes: &mut Routes, id: &str, depots: Vec<Value>) {
    // GOG lists the publisher's project file here, but does not serve it.
    let (project, _) = make_chunk(b"{}");
    let item = json!({"type": "DepotFile", "path": "project.json", "chunks": [project]});
    let offline = add_depot_list(routes, GAME, json!({"items": [item]}));
    let build = json!({
        "version": 2, "baseProductId": GAME, "installDirectory": "Stub", "depots": depots,
        "offlineDepot": offline,
    });
    routes.insert(
        format!("/meta/{id}"),
        zlib_compress(build.to_string().as_bytes()),
    );
}

/// A GOG that offers these builds, the newest first, and the requested lines.
pub(super) async fn fake_gog(
    mut routes: Routes,
    builds: &'static [&str],
) -> (LibraryClient, Arc<Mutex<Vec<String>>>) {
    let requests = Arc::new(Mutex::new(Vec::new()));
    let seen = requests.clone();
    let base = spawn_route_server(
        move |base| {
            let items: Vec<_> = builds
                .iter()
                .map(|id| {
                    json!({
                        "build_id": id, "product_id": GAME, "os": "windows", "generation": 2,
                        "version_name": id, "link": format!("{base}/meta/{id}"),
                    })
                })
                .collect();
            routes.insert(
                format!("/products/{GAME}/os/windows/builds"),
                json!({ "items": items }).to_string().into_bytes(),
            );
            let link = json!({"urls": [{
                "url_format": format!("{base}/{{path}}"), "parameters": {"path": "store"},
            }]});
            routes.insert("/secure_link".into(), link.to_string().into_bytes());
            routes
        },
        move |line| {
            seen.lock().unwrap().push(line.to_string());
            RouteAction::Serve
        },
    )
    .await;
    let client = LibraryClient::with_base_urls(base.clone(), base.clone(), base).unwrap();
    (client, requests)
}

#[tokio::test]
async fn test_small_files_are_installed_updated_and_repaired() {
    let mut routes = Routes::new();
    // Files with the same content share their place in the container.
    let old = add_depot(
        &mut routes,
        GAME,
        "alphabeta!",
        &[
            ("a.txt", 0, "alpha"),
            ("docs/copy.txt", 0, "alpha"),
            ("b.txt", 5, "beta!"),
        ],
    );
    let new = add_depot(
        &mut routes,
        GAME,
        "BETA!alpha",
        &[
            ("a.txt", 5, "alpha"),
            ("docs/copy.txt", 5, "alpha"),
            ("b.txt", 0, "BETA!"),
        ],
    );
    let dlc = add_depot(&mut routes, DLC, "gamma", &[("dlc.txt", 0, "gamma")]);
    let info = add_depot(&mut routes, GAME, "{\"a\":1}", &[(INFO, 0, "{\"a\":1}")]);
    add_build(&mut routes, "1", vec![old, dlc.clone(), info.clone()]);
    add_build(&mut routes, "2", vec![new, dlc, info]);

    let dir = unique_test_dir("small_files");
    let config_path = dir.join("config.toml");
    let mut config = AppConfig::default_for_host();
    config.games.clear();
    config.save_atomic(&config_path).unwrap();
    let mut cache = mock_owned_cache(6001, "Stub", "stub", GameOs::Windows);
    cache.owned_ids.push(6002);
    let owned = HashSet::from([6001, 6002]);
    let game_dir = dir.join("prefix/drive_c/Games/Stub");
    let assert_files = |b: &str| {
        for (path, content) in [
            ("a.txt", "alpha"),
            ("docs/copy.txt", "alpha"),
            ("b.txt", b),
            ("dlc.txt", "gamma"),
        ] {
            let found = fs::read_to_string(game_dir.join(path)).unwrap();
            assert_eq!(found, content, "{path}");
        }
    };

    let (client, requests) = fake_gog(routes.clone(), &["1"]).await;
    install_game(
        &mut config,
        &config_path,
        &client,
        &cache,
        &mock_tokens(),
        None,
        GAME,
        Some(&dir.join("prefix")),
        DownloadOptions {
            os: GameOs::Windows,
            lang: "en-US".into(),
            include_dlcs: true,
            concurrency: ConcurrencyMode::Fixed(1),
            in_place: false,
        },
        None,
        std::future::pending(),
    )
    .await
    .unwrap();
    assert_files("beta!");
    // Each container is stored with the product of its depot.
    for product in [GAME, DLC] {
        let link = format!("/products/{product}/secure_link");
        let requests = requests.lock().unwrap();
        assert!(requests.iter().any(|line| line.contains(&link)), "{link}");
    }

    // The player changed how the game starts.
    fs::write(game_dir.join(INFO), "{\"a\":2}").unwrap();
    // The changed file is as long as before.
    let (client, _) = fake_gog(routes, &["2", "1"]).await;
    let updated = update_game(
        &config,
        "stub",
        &client,
        &owned,
        &mock_tokens(),
        None,
        UpdateOptions::default(),
        None,
        std::future::pending(),
    )
    .await
    .unwrap();
    assert_files("BETA!");
    assert_eq!(updated.bytes_reused, 15, "the other three files");

    fs::write(game_dir.join("dlc.txt"), "gAmma").unwrap();
    let verify = async |owned: &HashSet<u64>| {
        verify_game(
            &config,
            "stub",
            &client,
            owned,
            &mock_tokens(),
            None,
            ConcurrencyMode::Fixed(1),
            None,
            std::future::pending(),
        )
        .await
    };
    let not_owned = verify(&HashSet::new()).await.unwrap_err();
    assert!(matches!(not_owned, NebulaError::Config(_)), "{not_owned}");
    verify(&owned).await.unwrap();
    assert_files("BETA!");
    let info = fs::read_to_string(game_dir.join(INFO)).unwrap();
    assert!(info.contains("\"a\": 2"), "it is the player's: {info}");
    let _ = fs::remove_dir_all(&dir);
}

/// Brings `dir` to what one depot says.
async fn repair(
    dir: &std::path::Path,
    container: &str,
    files: &[(&str, usize, &str)],
    change: impl FnOnce(&mut DepotManifestEnvelope),
) -> Result<(), NebulaError> {
    let mut routes = Routes::new();
    let hash = add_depot(&mut routes, GAME, container, files)["manifest"]
        .as_str()
        .unwrap()
        .to_string();
    let (client, _) = fake_gog(routes, &[]).await;
    let mut depot = client.fetch_depot_manifest(&hash).await.unwrap();
    change(&mut depot);
    let plan = plan_delta(dir, &[(GAME.into(), depot)]).unwrap();
    let http = reqwest::Client::new();
    let base = client.content_base_url().to_string();
    let links = SecureLinkCache::new(http.clone(), base, "token".into());
    let mode = ConcurrencyMode::Fixed(1);
    let done = execute_delta_plan(
        dir,
        &plan,
        &links,
        &http,
        mode,
        None,
        std::future::pending(),
    );
    let done = done.await?;
    assert_eq!(done.bytes_downloaded, done.bytes_to_download);
    Ok(())
}

#[tokio::test]
async fn test_wrong_content_for_a_small_file_is_an_error_until_repaired() {
    let dir = unique_test_dir("small_wrong");
    let wrong_place = |depot: &mut DepotManifestEnvelope| {
        let mut text = serde_json::to_value(&*depot).unwrap();
        text["depot"]["items"][0]["sfcRef"]["offset"] = 1.into();
        *depot = serde_json::from_value(text).unwrap();
    };
    let result = repair(&dir, "alphabeta!", &[("a.txt", 0, "alpha")], wrong_place).await;
    let error = result.unwrap_err();
    assert!(
        matches!(error, NebulaError::ChecksumMismatch { .. }),
        "{error}"
    );
    repair(&dir, "alphabeta!", &[("a.txt", 0, "alpha")], |_| {})
        .await
        .unwrap();
    assert_eq!(fs::read_to_string(dir.join("a.txt")).unwrap(), "alpha");
    let _ = fs::remove_dir_all(&dir);
}
