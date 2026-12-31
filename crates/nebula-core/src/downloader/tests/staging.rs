//! An update downloads everything first and only then changes the game.

use std::fs;
use std::future::Future;
use std::path::Path;

use tokio::sync::watch;

use super::fake_gog::*;
use crate::auth::AuthClient;
use crate::config::GameOs;
use crate::downloader::test_support::{make_chunk, mock_tokens, unique_test_dir, RouteAction};
use crate::downloader::{
    update_game, verify_game, ConcurrencyMode, DownloadProgress, InstallSummary, UpdateOptions,
};
use crate::error::NebulaError;
use crate::launcher::{launch_game_with_hooks, LaunchHooks, LaunchOptions};
use crate::manifest::{load_install_record, update_is_unfinished};

const STAGED: &str = ".nebula-update";

async fn update_until(
    gog: &FakeGog,
    dir: &Path,
    progress: Option<watch::Sender<DownloadProgress>>,
    cancel: impl Future<Output = ()>,
) -> Result<InstallSummary, NebulaError> {
    update_game(
        &config_with_game(dir, GameOs::Windows),
        SLUG,
        &gog.client(),
        &owned(),
        &mock_tokens(),
        None,
        UpdateOptions {
            concurrency: ConcurrencyMode::Fixed(1),
            ..UpdateOptions::default()
        },
        progress,
        cancel,
    )
    .await
}

async fn update(gog: &FakeGog, dir: &Path) -> Result<InstallSummary, NebulaError> {
    update_until(gog, dir, None, std::future::pending()).await
}

/// Cancels the update once its progress is as described.
async fn update_cancelled_when(
    gog: &FakeGog,
    dir: &Path,
    reached: impl FnMut(&DownloadProgress) -> bool,
) -> Result<InstallSummary, NebulaError> {
    let (tx, mut rx) = watch::channel(DownloadProgress::default());
    update_until(gog, dir, Some(tx), async move {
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
    gog.answer_chunk(b"# new game\n", RouteAction::NotFound);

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
    gog.answer_chunk(b"newer", RouteAction::NotFound);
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
    let result = update_until(&gog, &dir, Some(tx), async move {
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

#[tokio::test]
async fn test_update_reports_how_much_it_has_checked() {
    let (old, new) = old_and_new();
    let gog = FakeGog::start(&[old.clone(), new]).await;
    let dir = unique_test_dir("staging_checked");
    install_on_disk(&dir, &old);
    let (tx, rx) = watch::channel(DownloadProgress::default());

    update_until(&gog, &dir, Some(tx), std::future::pending())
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

    verify_game(
        &config_with_game(&dir, GameOs::Windows),
        SLUG,
        &gog.client(),
        &owned(),
        &mock_tokens(),
        None,
        ConcurrencyMode::Fixed(1),
        None,
        std::future::pending(),
    )
    .await
    .unwrap();

    assert!(!dir.join(STAGED).exists());
    let _ = fs::remove_dir_all(&dir);
}
