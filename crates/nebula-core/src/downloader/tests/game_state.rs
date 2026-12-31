//! What an update or a repair does to a game that is in use or half updated.

use std::path::Path;

use super::fake_gog::*;
use crate::config::GameOs;
use crate::downloader::test_support::{mock_owned_cache, mock_tokens, unique_test_dir};
use crate::downloader::{
    install_game, update_game, verify_game, ConcurrencyMode, DownloadOptions, InstallSummary,
    UpdateOptions,
};
use crate::error::NebulaError;
use crate::game_lock::GameLock;

async fn update(gog: &FakeGog, dir: &Path) -> Result<InstallSummary, NebulaError> {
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
        None,
        std::future::pending(),
    )
    .await
}

async fn verify(gog: &FakeGog, dir: &Path) -> Result<InstallSummary, NebulaError> {
    verify_game(
        &config_with_game(dir, GameOs::Windows),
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
}

fn is_busy<T: std::fmt::Debug>(result: &Result<T, NebulaError>) -> bool {
    matches!(result, Err(NebulaError::GameBusy { name }) if name == TITLE)
}

#[tokio::test]
async fn test_update_and_verify_are_refused_while_the_game_is_locked() {
    let old = build("100", vec![Item::File("game.bin", vec![b"old".to_vec()])]);
    let new = build("200", vec![Item::File("game.bin", vec![b"new".to_vec()])]);
    let gog = FakeGog::start(&[old.clone(), new]).await;
    let dir = unique_test_dir("locked_game");
    install_on_disk(&dir, &old);

    let running = GameLock::acquire(&dir, TITLE).unwrap();
    for result in [update(&gog, &dir).await, verify(&gog, &dir).await] {
        assert!(is_busy(&result), "{result:?}");
    }
    assert_eq!(std::fs::read(dir.join("game.bin")).unwrap(), b"old");

    drop(running);
    assert_eq!(update(&gog, &dir).await.unwrap().build_id, "200");
    assert_eq!(std::fs::read(dir.join("game.bin")).unwrap(), b"new");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_installing_over_a_running_game_is_refused() {
    let new = build("200", vec![Item::File("game.bin", vec![b"new".to_vec()])]);
    let gog = FakeGog::start(&[new]).await;
    let container = unique_test_dir("install_locked");
    let dir = container.join("drive_c/Games/Stub");
    std::fs::create_dir_all(&dir).unwrap();
    let mut config = config_with_game(&dir, GameOs::Windows);
    let cache = mock_owned_cache(7788, TITLE, SLUG, GameOs::Windows);

    let _running = GameLock::acquire(&dir, TITLE).unwrap();
    let result = install_game(
        &mut config,
        &container.join("config.toml"),
        &gog.client(),
        &cache,
        &mock_tokens(),
        None,
        SLUG,
        Some(&container),
        DownloadOptions::default(),
        None,
        std::future::pending(),
    )
    .await;

    assert!(is_busy(&result), "{result:?}");
    assert!(!dir.join("game.bin").exists());
    assert!(gog.chunk_requests().is_empty());
    let _ = std::fs::remove_dir_all(&container);
}
