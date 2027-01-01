//! An update downloads everything first and only then changes the game.

use std::fs;
use std::path::Path;
use std::sync::{Arc, Mutex};

use tokio::sync::watch;

use super::fake_gog::*;
use crate::auth::AuthClient;
use crate::config::GameOs;
use crate::downloader::fs_safety::set_free_space;
use crate::downloader::staging::Staging;
use crate::downloader::test_support::{make_chunk, unique_test_dir, RouteAction};
use crate::downloader::{DownloadPhase, DownloadProgress, InstallSummary, UpdateSize};
use crate::error::NebulaError;
use crate::launcher::{launch_game_with_hooks, LaunchHooks, LaunchOptions};
use crate::manifest::load_install_record;
use crate::update_marker::{mark_update_unfinished, update_is_unfinished};

const STAGED: &str = ".nebula-update";

/// Cancels the update once its progress is as described.
async fn update_cancelled_when(
    gog: &FakeGog,
    dir: &Path,
    reached: impl FnMut(&DownloadProgress) -> bool,
) -> Result<InstallSummary, NebulaError> {
    let (tx, mut rx) = watch::channel(DownloadProgress::default());
    update_with(gog, dir, false, Some(tx), async move {
        if rx.wait_for(reached).await.is_err() {
            std::future::pending::<()>().await;
        }
    })
    .await
}

const OLD_GAME: &[u8] = b"exit 7\n";

/// The game's first chunk stays the same. The new build changes the second one, a
/// small file and where a link leads, and adds a file.
fn old_and_new() -> (Build, Build) {
    let old = build(
        "100",
        vec![
            Item::File("game.bin", vec![OLD_GAME.to_vec(), b"# old\n".to_vec()]),
            Item::Small("small.txt", b"old small"),
            Item::File("lib.1", vec![b"lib one".to_vec()]),
            Item::File("lib.2", vec![b"lib two".to_vec()]),
            Item::Link("lib", "lib.1"),
            Item::Link("soon_a_file", "lib.1"),
            Item::File("dropped.bin", vec![b"dropped".to_vec()]),
        ],
    );
    let new = build(
        "200",
        vec![
            Item::File("added.bin", vec![b"added".to_vec()]),
            Item::File(
                "game.bin",
                vec![OLD_GAME.to_vec(), b"# new game\n".to_vec()],
            ),
            Item::Small("small.txt", b"new small file"),
            Item::File("lib.1", vec![b"lib one".to_vec()]),
            Item::File("lib.2", vec![b"lib two".to_vec()]),
            Item::Link("lib", "lib.2"),
            Item::File("soon_a_file", vec![b"a file now".to_vec()]),
        ],
    );
    (old, new)
}

fn assert_installed(dir: &Path, build: &Build) {
    for item in build.depots.iter().flat_map(|(_, items)| items) {
        match item {
            Item::File(path, chunks) => {
                assert!(!dir.join(path).is_symlink(), "{path}");
                assert_eq!(fs::read(dir.join(path)).unwrap(), chunks.concat(), "{path}");
            }
            Item::Small(path, data) => assert_eq!(fs::read(dir.join(path)).unwrap(), *data),
            Item::Link(path, to) => {
                assert_eq!(fs::read_link(dir.join(path)).unwrap(), Path::new(to));
            }
        }
    }
    let record = load_install_record(dir).unwrap().unwrap();
    assert_eq!(record.build_id, build.id);
}

#[tokio::test]
async fn test_cancelled_update_leaves_the_game_as_it_was() {
    let (old, new) = old_and_new();
    let gog = FakeGog::start(&[old.clone(), new]).await;
    let dir = unique_test_dir("staging_cancel");
    install_on_disk(&dir, &old);

    let result = update_cancelled_when(&gog, &dir, |p| p.chunks_completed == 1).await;

    assert!(matches!(result, Err(NebulaError::Cancelled)), "{result:?}");
    assert_installed(&dir, &old);
    assert!(!dir.join("added.bin").exists());
    assert!(!update_is_unfinished(&dir));

    let mut config = config_with_game(&dir, GameOs::Windows);
    config.runner.umu_path = "/bin/sh".into();
    config.runner.performance_mode = false;
    let exit_code = launch_game_with_hooks(
        &config,
        SLUG,
        &AuthClient::new().unwrap(),
        &dir,
        LaunchOptions {
            offline: true,
            ..LaunchOptions::default()
        },
        LaunchHooks::default(),
        std::future::pending(),
    )
    .await;
    assert_eq!(exit_code.unwrap(), 7);
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_lost_connection_leaves_the_game_as_it_was() {
    let (old, new) = old_and_new();
    let gog = FakeGog::start(&[old.clone(), new]).await;
    let dir = unique_test_dir("staging_offline");
    install_on_disk(&dir, &old);
    gog.answer_chunk(b"# new game\n", RouteAction::Status("404 Not Found"));

    assert!(update(&gog, &dir).await.is_err());

    assert_installed(&dir, &old);
    assert!(!update_is_unfinished(&dir));
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_next_update_downloads_only_what_is_missing() {
    let (old, new) = old_and_new();
    let gog = FakeGog::start(&[old.clone(), new.clone()]).await;
    let dir = unique_test_dir("staging_resume");
    install_on_disk(&dir, &old);
    gog.answer_chunk(b"a file now", RouteAction::Stall);

    let result = update_cancelled_when(&gog, &dir, |p| p.chunks_completed == 2).await;
    assert!(matches!(result, Err(NebulaError::Cancelled)), "{result:?}");
    gog.answer_chunk(b"a file now", RouteAction::Serve);
    let summary = update(&gog, &dir).await.unwrap();

    assert_eq!(summary.build_id, "200");
    assert_installed(&dir, &new);
    assert!(!dir.join("dropped.bin").exists());
    assert!(!dir.join(STAGED).exists());
    assert!(!update_is_unfinished(&dir));
    for raw in [&b"added"[..], b"# new game\n", b"new small file"] {
        assert_eq!(gog.requests_for_chunk(raw), 1);
    }
    let _ = fs::remove_dir_all(&dir);
}

/// The same content at two places is one download.
#[tokio::test]
async fn test_equal_chunks_are_downloaded_once() {
    let old = build("100", vec![Item::File("a.bin", vec![b"old".to_vec()])]);
    let twice = vec![b"same".to_vec(), b"same".to_vec()];
    let new = build(
        "200",
        vec![
            Item::File("a.bin", twice.clone()),
            Item::File("b.bin", twice),
        ],
    );
    let gog = FakeGog::start(&[old.clone(), new.clone()]).await;
    let dir = unique_test_dir("staging_equal");
    install_on_disk(&dir, &old);

    let summary = update(&gog, &dir).await.unwrap();

    assert_installed(&dir, &new);
    assert_eq!(gog.requests_for_chunk(b"same"), 1);
    let packed_size = make_chunk(b"same").0.compressed_size;
    assert_eq!(summary.bytes_downloaded, packed_size);
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_chunks_of_another_build_are_deleted() {
    let (old, new) = old_and_new();
    let dir = unique_test_dir("staging_other_build");
    install_on_disk(&dir, &old);
    let gog = FakeGog::start(&[old.clone(), new]).await;
    let _ = update_cancelled_when(&gog, &dir, |p| p.chunks_completed == 1).await;
    let staged = dir.join(STAGED).join(make_chunk(b"added").0.compressed_md5);
    assert!(staged.exists());

    let newer = build("300", vec![Item::File("game.bin", vec![b"newer".to_vec()])]);
    let gog = FakeGog::start(&[old, newer]).await;
    gog.answer_chunk(b"newer", RouteAction::Status("404 Not Found"));
    assert!(update(&gog, &dir).await.is_err());

    assert!(!staged.exists());
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_damaged_staged_chunk_is_downloaded_again() {
    let (old, new) = old_and_new();
    let gog = FakeGog::start(&[old.clone(), new.clone()]).await;
    let dir = unique_test_dir("staging_damage");
    install_on_disk(&dir, &old);
    let _ = update_cancelled_when(&gog, &dir, |p| p.chunks_completed == 1).await;
    let staged = dir.join(STAGED).join(make_chunk(b"added").0.compressed_md5);
    fs::write(&staged, b"damaged").unwrap();

    update(&gog, &dir).await.unwrap();

    assert_installed(&dir, &new);
    assert_eq!(gog.requests_for_chunk(b"added"), 2);
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_installing_ignores_cancel_and_reports_progress() {
    let (old, new) = old_and_new();
    let gog = FakeGog::start(&[old.clone(), new.clone()]).await;
    let dir = unique_test_dir("staging_installing");
    install_on_disk(&dir, &old);
    let (tx, rx) = watch::channel(DownloadProgress::default());
    let mut cancel_rx = rx.clone();

    // The number stays, so a cancel is pending from the first moment of
    // installing until the end.
    let result = update_with(&gog, &dir, false, Some(tx), async move {
        let _ = cancel_rx.wait_for(|p| p.bytes_to_install > 0).await;
    })
    .await;

    assert_eq!(result.unwrap().build_id, "200");
    assert_installed(&dir, &new);
    let last = rx.borrow().clone();
    let written = [
        &b"added"[..],
        b"# new game\n",
        b"a file now",
        b"new small file",
    ];
    let written: usize = written.iter().map(|raw| raw.len()).sum();
    assert_eq!(last.bytes_to_install, written as u64);
    assert_eq!(last.bytes_installed, last.bytes_to_install);
    let _ = fs::remove_dir_all(&dir);
}

type ItemOf = fn(&'static str, &'static [u8]) -> Item;

/// The new files are as long as the old ones.
#[tokio::test]
async fn test_files_of_a_game_and_its_dlc_are_updated() {
    let normal = |path, data: &'static [u8]| Item::File(path, vec![data.to_vec()]);
    let kinds: [(&str, ItemOf); 2] = [("small", Item::Small), ("normal", normal)];
    for (kind, file) in kinds {
        let both = |id, game, dlc| Build {
            id,
            depots: vec![
                (GAME, vec![file("game.txt", game)]),
                (DLC, vec![file("dlc.txt", dlc)]),
            ],
        };
        let old = both("100", b"old game", b"old dlc");
        let new = both("200", b"new game", b"new dlc");
        for in_place in [false, true] {
            let what = format!("{kind} files, in place: {in_place}");
            let gog = FakeGog::start(&[old.clone(), new.clone()]).await;
            let dir = unique_test_dir("staging_dlc");
            install_on_disk(&dir, &old);
            if in_place {
                set_free_space(&dir, 0);
            }

            let result = update_with(&gog, &dir, in_place, None, std::future::pending()).await;

            assert!(result.is_ok(), "{what}: {result:?}");
            assert_installed(&dir, &new);
            for product in [GAME, DLC] {
                assert!(gog.asked_for_link(product), "{what}: {product}");
            }
            let _ = fs::remove_dir_all(&dir);
        }
    }
}

#[tokio::test]
async fn test_update_reports_how_much_it_has_checked() {
    let (old, new) = old_and_new();
    let gog = FakeGog::start(&[old.clone(), new]).await;
    let dir = unique_test_dir("staging_checked");
    install_on_disk(&dir, &old);
    let (tx, rx) = watch::channel(DownloadProgress::default());

    update_with(&gog, &dir, false, Some(tx), std::future::pending())
        .await
        .unwrap();

    let last = rx.borrow().clone();
    assert!(last.bytes_to_check > 0);
    assert_eq!(last.bytes_checked, last.bytes_to_check);
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_failure_while_installing_is_unfinished_and_keeps_the_download() {
    let (old, new) = old_and_new();
    let gog = FakeGog::start(&[old.clone(), new.clone()]).await;
    let dir = unique_test_dir("staging_blocked");
    install_on_disk(&dir, &old);
    fs::remove_file(dir.join("game.bin")).unwrap();
    fs::create_dir_all(dir.join("game.bin/in_the_way")).unwrap();

    assert!(update(&gog, &dir).await.is_err());
    assert!(update_is_unfinished(&dir));
    let staged = dir.join(STAGED);
    assert!(staged.join(make_chunk(b"added").0.compressed_md5).exists());

    fs::remove_dir_all(dir.join("game.bin")).unwrap();
    update(&gog, &dir).await.unwrap();
    assert_installed(&dir, &new);
    assert!(!update_is_unfinished(&dir));
    assert!(!staged.exists());
    assert_eq!(gog.requests_for_chunk(b"added"), 1);
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_verify_deletes_a_partly_downloaded_update() {
    let (old, new) = old_and_new();
    let gog = FakeGog::start(&[old.clone(), new]).await;
    let dir = unique_test_dir("staging_verify");
    install_on_disk(&dir, &old);
    let _ = update_cancelled_when(&gog, &dir, |p| p.chunks_completed == 1).await;
    assert!(dir.join(STAGED).exists());

    verify(&gog, &dir).await.unwrap();

    assert!(!dir.join(STAGED).exists());
    let _ = fs::remove_dir_all(&dir);
}

async fn estimated(gog: &FakeGog, dir: &Path) -> UpdateSize {
    estimate(gog, dir).await.unwrap().unwrap()
}

async fn update_in_place(gog: &FakeGog, dir: &Path) -> Result<InstallSummary, NebulaError> {
    update_with(gog, dir, true, None, std::future::pending()).await
}

/// What the game's folder and the progress looked like at each chunk request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Seen {
    staged: bool,
    marked: bool,
    critical: bool,
}

fn watch_chunks(
    gog: &FakeGog,
    dir: &Path,
    progress: watch::Receiver<DownloadProgress>,
) -> Arc<Mutex<Vec<Seen>>> {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let (list, dir) = (seen.clone(), dir.to_path_buf());
    gog.on_chunk(move || {
        list.lock().unwrap().push(Seen {
            staged: dir.join(STAGED).exists(),
            marked: update_is_unfinished(&dir),
            critical: progress.borrow().in_critical_phase,
        });
    });
    seen
}

#[tokio::test]
async fn test_update_asks_before_it_reads_or_changes_anything() {
    let (old, new) = old_and_new();
    let gog = FakeGog::start(&[old.clone(), new]).await;
    let dir = unique_test_dir("staging_no_room");
    install_on_disk(&dir, &old);
    let size = estimated(&gog, &dir).await;
    let free = size.download + size.growth - 1;
    set_free_space(&dir, free);

    let (tx, rx) = watch::channel(DownloadProgress::default());
    let result = update_with(&gog, &dir, false, Some(tx), std::future::pending()).await;

    let Err(NebulaError::NoRoomToDownloadFirst {
        slug,
        download,
        available,
    }) = result
    else {
        panic!("{result:?}");
    };
    assert_eq!(
        (slug.as_str(), download, available),
        (SLUG, size.download, free)
    );
    assert_eq!(rx.borrow().phase, DownloadPhase::FetchingManifest);
    assert_eq!(gog.chunk_requests(), Vec::<String>::new());
    assert_installed(&dir, &old);
    assert!(!update_is_unfinished(&dir));

    set_free_space(&dir, size.growth - 1);
    let result = update_in_place(&gog, &dir).await;
    let Err(NebulaError::InsufficientSpace {
        required,
        available,
    }) = result
    else {
        panic!("{result:?}");
    };
    assert_eq!(required, size.download + size.growth);
    assert_eq!(available, size.growth - 1);
    assert_installed(&dir, &old);
    let _ = fs::remove_dir_all(&dir);
}

/// They take up room until the next update deletes them, but are no part of it.
#[tokio::test]
async fn test_pieces_of_another_build_do_not_hide_the_question() {
    // Text that zlib can't make smaller.
    let noise = |seed: u32| -> Vec<u8> {
        (0..40u32)
            .flat_map(|i| make_chunk(&(seed + i).to_le_bytes()).0.md5.into_bytes())
            .collect()
    };
    let (old, _) = old_and_new();
    let second = build(
        "200",
        vec![
            Item::File("game.bin", vec![noise(0), noise(100)]),
            Item::File("last.bin", vec![b"last".to_vec()]),
        ],
    );
    let third = build("300", vec![Item::File("game.bin", vec![noise(200)])]);
    let dir = unique_test_dir("staging_other_pieces");
    install_on_disk(&dir, &old);
    let gog = FakeGog::start(&[old.clone(), second]).await;
    update_cancelled_when(&gog, &dir, |p| p.chunks_completed == 2)
        .await
        .unwrap_err();
    let staged = Staging::new(&dir).size();

    let gog = FakeGog::start(&[old.clone(), third.clone()]).await;
    let size = estimated(&gog, &dir).await;
    assert!(staged > size.download);
    // Too little for both the download and the larger game, once they are deleted.
    let free = (size.download + size.growth - 1).saturating_sub(staged);
    set_free_space(&dir, free);
    let result = update(&gog, &dir).await;
    assert!(
        matches!(result, Err(NebulaError::NoRoomToDownloadFirst { .. })),
        "{result:?}"
    );
    assert_installed(&dir, &old);

    set_free_space(&dir, size.growth);
    update_in_place(&gog, &dir).await.unwrap();
    assert_installed(&dir, &third);
    let _ = fs::remove_dir_all(&dir);
}

/// Without the installed build in GOG's list there is no estimate.
#[tokio::test]
async fn test_exact_numbers_are_checked_too() {
    let (old, new) = old_and_new();
    let dir = unique_test_dir("staging_no_room_exact");
    install_on_disk(&dir, &old);
    let size = estimated(&FakeGog::start(&[old.clone(), new.clone()]).await, &dir).await;
    let gog = FakeGog::start(std::slice::from_ref(&new)).await;
    set_free_space(&dir, size.growth);

    let (tx, rx) = watch::channel(DownloadProgress::default());
    let result = update_with(&gog, &dir, false, Some(tx), std::future::pending()).await;
    let Err(NebulaError::NoRoomToDownloadFirst { download, .. }) = result else {
        panic!("{result:?}");
    };
    assert_eq!(download, size.download);
    assert_eq!(rx.borrow().phase, DownloadPhase::PlanningDelta);
    assert_eq!(gog.chunk_requests(), Vec::<String>::new());
    assert_installed(&dir, &old);

    set_free_space(&dir, size.growth - 1);
    let result = update_in_place(&gog, &dir).await;
    assert!(
        matches!(result, Err(NebulaError::InsufficientSpace { .. })),
        "{result:?}"
    );
    assert_installed(&dir, &old);

    set_free_space(&dir, size.growth);
    update_in_place(&gog, &dir).await.unwrap();
    assert_installed(&dir, &new);
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_update_in_place() {
    let (old, new) = old_and_new();
    let gog = FakeGog::start(&[old.clone(), new.clone()]).await;
    let dir = unique_test_dir("staging_in_place");
    install_on_disk(&dir, &old);
    let size = estimated(&gog, &dir).await;
    update_cancelled_when(&gog, &dir, |p| p.chunks_completed == 1)
        .await
        .unwrap_err();
    assert!(dir.join(STAGED).exists());
    set_free_space(&dir, size.growth);

    let (tx, rx) = watch::channel(DownloadProgress::default());
    let seen = watch_chunks(&gog, &dir, rx.clone());
    let mut cancel_rx = rx.clone();
    let cancel = async move {
        let _ = cancel_rx.wait_for(|p| p.in_critical_phase).await;
    };
    let result = update_with(&gog, &dir, true, Some(tx), cancel).await;

    assert_eq!(result.unwrap().build_id, "200");
    assert_installed(&dir, &new);
    assert!(!dir.join("dropped.bin").exists());
    assert!(!update_is_unfinished(&dir));
    assert!(!rx.borrow().in_critical_phase);
    let changing = Seen {
        staged: false,
        marked: true,
        critical: true,
    };
    // Three chunks and the small files.
    assert_eq!(*seen.lock().unwrap(), [changing; 4]);
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_failed_update_in_place_is_marked() {
    let (old, new) = old_and_new();
    let gog = FakeGog::start(&[old.clone(), new.clone()]).await;
    let dir = unique_test_dir("staging_in_place_fails");
    install_on_disk(&dir, &old);
    let size = estimated(&gog, &dir).await;
    set_free_space(&dir, size.growth);
    gog.answer_chunk(b"# new game\n", RouteAction::Status("404 Not Found"));

    let result = update_in_place(&gog, &dir).await;
    assert!(result.is_err(), "{result:?}");
    assert!(update_is_unfinished(&dir));
    assert_eq!(fs::read(dir.join("added.bin")).unwrap(), b"added");

    // `added.bin` is there, and there is room to download the rest first.
    let added = make_chunk(b"added").0.compressed_size;
    set_free_space(&dir, size.download - added + size.growth - 5);
    gog.answer_chunk(b"# new game\n", RouteAction::Serve);
    update(&gog, &dir).await.unwrap();
    assert_installed(&dir, &new);
    assert!(!update_is_unfinished(&dir));
    let _ = fs::remove_dir_all(&dir);
}

/// The connection can be lost while the installed files are read.
#[tokio::test]
async fn test_update_in_place_without_a_link_leaves_the_game_as_it_was() {
    let build = |id, game: &[u8], dlc| Build {
        id,
        depots: vec![
            (GAME, vec![Item::File("game.bin", vec![game.to_vec()])]),
            (DLC, vec![Item::Small("dlc.txt", dlc)]),
        ],
    };
    let old = build("100", b"old game", b"old dlc");
    let new = build("200", b"new game", b"new dlc");
    let gog = FakeGog::start(&[old.clone(), new.clone()]).await;
    let dir = unique_test_dir("staging_in_place_no_link");
    install_on_disk(&dir, &old);
    update_cancelled_when(&gog, &dir, |p| p.chunks_completed == 1)
        .await
        .unwrap_err();
    set_free_space(&dir, 0);
    let link = format!("/products/{DLC}/secure_link");
    gog.answer_path(&link, RouteAction::Status("503 Service Unavailable"));

    let result = update_in_place(&gog, &dir).await;

    assert!(result.is_err(), "{result:?}");
    assert_installed(&dir, &old);
    assert!(!update_is_unfinished(&dir));
    assert!(dir.join(STAGED).exists());

    gog.answer_path(&link, RouteAction::Serve);
    update_in_place(&gog, &dir).await.unwrap();
    assert_installed(&dir, &new);
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_in_place_is_not_used_when_there_is_room() {
    let (old, new) = old_and_new();
    let gog = FakeGog::start(&[old.clone(), new.clone()]).await;
    let dir = unique_test_dir("staging_in_place_room");
    install_on_disk(&dir, &old);
    let size = estimated(&gog, &dir).await;
    set_free_space(&dir, size.download + size.growth);

    let (tx, rx) = watch::channel(DownloadProgress::default());
    let seen = watch_chunks(&gog, &dir, rx);
    update_with(&gog, &dir, true, Some(tx), std::future::pending())
        .await
        .unwrap();

    assert_installed(&dir, &new);
    let seen = seen.lock().unwrap();
    assert!(!seen.is_empty());
    assert!(seen.iter().all(|s| !s.marked && !s.critical), "{seen:?}");
    let _ = fs::remove_dir_all(&dir);
}

/// Something else fills the disk during the download.
#[tokio::test]
async fn test_room_is_checked_again_before_the_game_is_changed() {
    let (old, new) = old_and_new();
    let gog = FakeGog::start(&[old.clone(), new.clone()]).await;
    let dir = unique_test_dir("staging_disk_filled");
    install_on_disk(&dir, &old);
    let size = estimated(&gog, &dir).await;
    set_free_space(&dir, size.download + size.growth);
    let filled = dir.clone();
    gog.on_chunk(move || set_free_space(&filled, size.growth - 1));

    let result = update(&gog, &dir).await;

    assert!(
        matches!(result, Err(NebulaError::InsufficientSpace { required, .. }) if required == size.growth),
        "{result:?}"
    );
    assert_installed(&dir, &old);
    assert!(!update_is_unfinished(&dir));
    // Updating in place would delete the pieces and download them all again.
    let requests = gog.chunk_requests().len();
    let result = update(&gog, &dir).await;
    assert!(
        matches!(result, Err(NebulaError::InsufficientSpace { required, .. }) if required == size.growth),
        "{result:?}"
    );
    // Without an estimate, as after an interrupted installation.
    mark_update_unfinished(&dir).unwrap();
    let result = update(&gog, &dir).await;
    assert!(
        matches!(result, Err(NebulaError::InsufficientSpace { required, .. }) if required == size.growth),
        "{result:?}"
    );

    set_free_space(&dir, size.growth);
    update(&gog, &dir).await.unwrap();
    assert_installed(&dir, &new);
    assert_eq!(gog.chunk_requests().len(), requests, "the pieces were kept");
    let _ = fs::remove_dir_all(&dir);
}

/// An older Nebula wrote updates directly, and left no mark when it was cancelled.
#[tokio::test]
async fn test_files_that_already_grew_need_no_more_room() {
    let (old, new) = old_and_new();
    let gog = FakeGog::start(&[old.clone(), new.clone()]).await;
    let dir = unique_test_dir("staging_half_updated");
    install_on_disk(&dir, &old);
    let size = estimated(&gog, &dir).await;
    fs::write(dir.join("added.bin"), b"added").unwrap();
    assert_eq!(estimated(&gog, &dir).await.growth, size.growth - 5);

    set_free_space(&dir, size.growth - 5);
    update_in_place(&gog, &dir).await.unwrap();
    assert_installed(&dir, &new);
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_pieces_that_are_already_there_need_no_more_room() {
    let (old, new) = old_and_new();
    let gog = FakeGog::start(&[old.clone(), new.clone()]).await;
    let dir = unique_test_dir("staging_resumed_room");
    install_on_disk(&dir, &old);
    let size = estimated(&gog, &dir).await;
    update_cancelled_when(&gog, &dir, |p| p.chunks_completed == 1)
        .await
        .unwrap_err();
    let staged = fs::read_dir(dir.join(STAGED)).unwrap();
    let staged: u64 = staged.map(|e| e.unwrap().metadata().unwrap().len()).sum();
    assert!(staged > 0);

    set_free_space(&dir, size.download + size.growth - staged);
    update(&gog, &dir).await.unwrap();
    assert_installed(&dir, &new);
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_read_only_files_are_updated() {
    use std::os::unix::fs::PermissionsExt;
    let (old, new) = old_and_new();
    let gog = FakeGog::start(&[old.clone(), new.clone()]).await;
    let dir = unique_test_dir("staging_read_only");
    install_on_disk(&dir, &old);
    let read_only = fs::Permissions::from_mode(0o444);
    for file in ["game.bin", "small.txt", "lib.1"] {
        fs::set_permissions(dir.join(file), read_only.clone()).unwrap();
    }

    update(&gog, &dir).await.unwrap();

    assert_installed(&dir, &new);
    let untouched = fs::metadata(dir.join("lib.1")).unwrap();
    assert_eq!(untouched.permissions().mode() & 0o777, 0o444);
    let _ = fs::remove_dir_all(&dir);
}
