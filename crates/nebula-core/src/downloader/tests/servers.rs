//! GOG offers several download servers for a product, and marks some as fallback only.
//! The lists of a game's files are on all of them, too. Another server gives the link to them.

use std::fs;
use std::future::{pending, Future};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::json;

use super::small_files::Routes;
use crate::downloader::test_support::{
    make_chunk, spawn_route_server, unique_test_dir, zlib_compress, RouteAction,
};
use crate::downloader::{execute_delta_plan, plan_delta, ConcurrencyMode, SecureLinkCache};
use crate::error::NebulaError;
use crate::library::LibraryClient;

/// How a server fails.
#[derive(Clone, Copy, PartialEq)]
enum Fault {
    Answers(&'static str),
    /// It drops its first request after two minutes, answers 503 to three more, and then
    /// works.
    Recovers,
    Unreachable,
}
use Fault::{Answers, Recovers, Unreachable};

const DOWN: Option<Fault> = Some(Answers("503 Service Unavailable"));

/// Downloads a file of three chunks while the servers have these faults. Returns
/// whether that worked, and the requests that reached the main and fallback server.
async fn download(name: &str, main: Option<Fault>, spare: Option<Fault>) -> (bool, usize, usize) {
    let (done, [main, spare, _]) = download_with(name, [main, spare, None], 1, pending()).await;
    (done.is_ok(), main, spare)
}

/// Like `download`, with up to `workers` chunks at once, and with a fault of the server
/// that gives the link as the third. Its requests are the third number.
async fn download_with(
    name: &str,
    [main, spare, link]: [Option<Fault>; 3],
    workers: usize,
    cancel: impl Future<Output = ()>,
) -> (Result<(), NebulaError>, [usize; 3]) {
    let mut routes = Routes::new();
    let mut chunks = Vec::new();
    for raw in ["one,", "two,", "three"] {
        let (chunk, packed) = make_chunk(raw.as_bytes());
        let md5 = &chunk.compressed_md5;
        for server in ["main", "spare"] {
            let path = format!("/{server}/{}/{}/{md5}", &md5[0..2], &md5[2..4]);
            routes.insert(path, packed.clone());
        }
        chunks.push(chunk);
    }
    let requests = Arc::new(Mutex::new(Vec::new()));
    let seen = requests.clone();
    let base = spawn_route_server(
        move |base| {
            let server = |name, priority, fallback_only, fault| {
                // Nothing listens on port 1.
                let unreachable = fault == Some(Unreachable);
                let base = if unreachable {
                    "http://127.0.0.1:1"
                } else {
                    base
                };
                json!({
                    "url_format": format!("{base}/{{path}}"), "parameters": {"path": name},
                    "priority": priority, "fallback_only": fallback_only,
                })
            };
            let link = json!({"urls": [
                server("spare", 20, true, spare), server("main", 10, false, main),
            ]});
            routes.insert("/secure_link".into(), link.to_string().into_bytes());
            routes
        },
        move |line| {
            let mut seen = seen.lock().unwrap();
            seen.push(line.to_string());
            let asked = [("/main/", main), ("/spare/", spare), ("/secure_link", link)];
            let asked = asked.into_iter().find(|(path, _)| line.contains(path));
            let count = |server| seen.iter().filter(|r| r.contains(server)).count();
            match asked {
                Some((_, Some(Answers(status)))) => RouteAction::Status(status),
                Some((server, Some(Recovers))) if count(server) == 1 => RouteAction::Stall,
                Some((server, Some(Recovers))) if count(server) <= 4 => {
                    RouteAction::Status("503 Service Unavailable")
                }
                _ => RouteAction::Serve,
            }
        },
    )
    .await;
    let item = json!({"type": "DepotFile", "path": "game.exe", "chunks": chunks});
    let depot = serde_json::from_value(json!({"depot": {"items": [item]}})).unwrap();
    let dir = unique_test_dir(name);
    let plan = plan_delta(&dir, &[("100".into(), depot)]).unwrap();
    let http = reqwest::Client::new();
    let links = SecureLinkCache::new(http.clone(), base, "token".into());
    let workers = ConcurrencyMode::Fixed(workers);

    let done = execute_delta_plan(&dir, &plan, &links, &http, workers, None, cancel).await;

    if done.is_ok() {
        assert_eq!(fs::read(dir.join("game.exe")).unwrap(), b"one,two,three");
    }
    let _ = fs::remove_dir_all(&dir);
    let requests = requests.lock().unwrap();
    let asked = ["/main/", "/spare/", "/secure_link"]
        .map(|server| requests.iter().filter(|r| r.contains(server)).count());
    (done.map(drop), asked)
}

#[tokio::test]
async fn test_fallback_server_is_not_used_while_the_main_one_works() {
    assert_eq!(download("servers_ok", None, None).await, (true, 3, 0));
}

#[tokio::test]
async fn test_download_moves_to_the_fallback_server_and_stays_there() {
    for (name, main, tries) in [
        ("servers_down", DOWN, 1),
        ("servers_refused", Some(Answers("403 Forbidden")), 2),
        ("servers_missing", Some(Answers("404 Not Found")), 1),
        ("servers_unreachable", Some(Unreachable), 0),
    ] {
        // Only the first chunk tries the server that fails.
        let result = download(name, main, None).await;
        assert_eq!(result, (true, tries, 3), "{name}");
    }
}

#[tokio::test(start_paused = true)]
async fn test_download_goes_back_to_a_server_that_recovers() {
    for (name, spare, asked) in [
        ("servers_recover", Unreachable, 0),
        ("servers_recover_alone", Answers("404 Not Found"), 4),
    ] {
        let result = download(name, Some(Recovers), Some(spare)).await;
        assert_eq!(result, (true, 4 + 3, asked), "{name}");
    }
}

#[tokio::test(start_paused = true)]
async fn test_download_keeps_trying_every_server_for_two_minutes() {
    // The waits grow, also if a server says to come back at once.
    let busy = Some(Answers("429 Too Many Requests\r\nRetry-After: 0"));
    for (name, fault, asked) in [
        ("servers_all_down", DOWN, (false, 16, 16)),
        ("servers_all_busy", busy, (false, 15, 14)),
    ] {
        let started = tokio::time::Instant::now();
        assert_eq!(download(name, fault, fault).await, asked, "{name}");
        let secs = started.elapsed().as_secs();
        assert!((120..150).contains(&secs), "{name}: {secs}");
    }
}

#[tokio::test(start_paused = true)]
async fn test_download_tries_three_times_even_if_that_takes_longer() {
    // Both servers drop their first request after two minutes, and then main answers 503.
    let result = download("servers_slow", Some(Recovers), Some(Recovers)).await;
    assert_eq!(result, (false, 2, 1));
}

#[tokio::test]
async fn test_download_asks_each_server_once_for_a_missing_file() {
    let missing = Some(Answers("404 Not Found"));
    let result = download("servers_all_missing", missing, missing).await;
    assert_eq!(result, (false, 1, 1));
}

#[tokio::test(start_paused = true)]
async fn test_download_waits_for_a_link_that_fails_for_a_while() {
    let faults = [None, None, Some(Recovers)];
    let (done, asked) = download_with("link_recovers", faults, 1, pending()).await;
    done.unwrap();
    assert_eq!(asked, [3, 0, 4 + 1]);
}

#[tokio::test(start_paused = true)]
async fn test_download_asks_for_the_link_for_two_minutes() {
    // All workers together, not one after another.
    for (name, workers) in [("link_down", 1), ("link_down_for_all", 3)] {
        let started = tokio::time::Instant::now();
        let (done, asked) = download_with(name, [None, None, DOWN], workers, pending()).await;
        let secs = started.elapsed().as_secs();
        let error = done.unwrap_err();
        assert!(
            matches!(error, NebulaError::AuthHttp { status: 503, .. }),
            "{name}: {error}"
        );
        assert!((120..150).contains(&secs), "{name}: {secs}");
        // The waits grow.
        assert!((10..40).contains(&asked[2]), "{name}: {asked:?}");
    }
}

#[tokio::test]
async fn test_download_asks_once_for_a_link_that_is_refused() {
    let refused = Some(Answers("403 Forbidden"));
    let (done, asked) = download_with("link_refused", [None, None, refused], 1, pending()).await;
    let error = done.unwrap_err();
    assert!(
        matches!(error, NebulaError::AuthHttp { status: 403, .. }),
        "{error}"
    );
    assert_eq!(asked, [0, 0, 1]);
}

#[tokio::test(start_paused = true)]
async fn test_cancel_does_not_wait_for_the_link() {
    let started = tokio::time::Instant::now();
    let cancel = tokio::time::sleep(Duration::from_secs(60));
    let (done, _) = download_with("link_cancel", [None, None, DOWN], 3, cancel).await;
    assert!(matches!(done, Err(NebulaError::Cancelled)), "{done:?}");
    assert_eq!(started.elapsed().as_secs(), 60);
}

/// Reads the list of a build and two of its depots. If `servers_fail`, the main server
/// fails for the first two lists, and the fallback server for the last. Returns the
/// requests to the main and fallback server.
async fn read_lists(servers_fail: bool) -> (usize, usize) {
    const LISTS: [&str; 3] = ["aabb01", "ccdd02", "ccdd03"];
    let path = |hash: &str| {
        format!(
            "/content-system/v2/meta/{}/{}/{hash}",
            &hash[..2],
            &hash[2..4]
        )
    };
    let list = json!({"version": 2, "baseProductId": "100", "depot": {"items": []}});
    let list = zlib_compress(list.to_string().as_bytes());
    let on = |server| LISTS.map(|hash| (format!("/{server}{}", path(hash)), list.clone()));
    let routes = Routes::from_iter(on("main").into_iter().chain(on("spare")));
    let requests = Arc::new(Mutex::new(Vec::new()));
    let seen = requests.clone();
    let base = spawn_route_server(
        |_| routes,
        move |line| {
            seen.lock().unwrap().push(line.to_string());
            let last = line.contains(LISTS[2]);
            let failing = if last { "/spare/" } else { "/main/" };
            if servers_fail && line.contains(failing) {
                return RouteAction::Status("503 Service Unavailable");
            }
            RouteAction::Serve
        },
    )
    .await;
    let (main, spare) = (format!("{base}/main"), format!("{base}/spare"));
    let client = LibraryClient::with_base_urls(base.clone(), base, main.clone());
    let client = client.unwrap().with_fallback_cdn(spare);

    let build = format!("{main}{}", path(LISTS[0]));
    let build = client.fetch_build_manifest(&build).await.unwrap();
    assert_eq!(build.base_product_id, "100");
    for depot in &LISTS[1..] {
        client.fetch_depot_manifest(depot).await.unwrap();
    }

    let requests = requests.lock().unwrap();
    let count = |server| requests.iter().filter(|r| r.contains(server)).count();
    (count("/main/"), count("/spare/"))
}

#[tokio::test]
async fn test_file_lists_come_from_the_fallback_server_when_the_main_one_fails() {
    assert_eq!(read_lists(false).await, (3, 0));
    // The build names its server, so that one is tried before the servers we know.
    // After that, the server that worked is asked first, until it fails too.
    assert_eq!(read_lists(true).await, (3, 3));
}
