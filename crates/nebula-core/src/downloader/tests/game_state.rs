//! What an update or a repair does to a game that is in use or half updated.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use super::fake_gog::*;
use crate::config::GameOs;
use crate::downloader::test_support::{
    build_fake_mojosetup_sh, mock_owned_cache, mock_tokens, spawn_mock_mojosetup_server,
    unique_test_dir, MockMojoOffer, RouteAction,
};
use crate::downloader::{
    install_game, update_game, verify_game, ConcurrencyMode, DownloadOptions, InstallSummary,
    UpdateOptions,
};
use crate::error::NebulaError;
use crate::game_lock::GameLock;
use crate::manifest::{
    mark_update_unfinished, save_install_record_atomic, update_is_unfinished, InstallRecord,
    InstallSource,
};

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

/// Two files that change with the update.
fn two_changed_files() -> (Build, Build) {
    let files = |a: &str, b: &str| {
        vec![
            Item::File("a.bin", vec![a.into()]),
            Item::File("b.bin", vec![b.into()]),
        ]
    };
    (
        build("100", files("old a", "old b")),
        build("200", files("new a", "new b")),
    )
}

#[tokio::test]
async fn test_failed_update_stays_unfinished_until_it_is_done() {
    let (old, new) = two_changed_files();
    let gog = FakeGog::start(&[old.clone(), new]).await;
    let dir = unique_test_dir("unfinished_update");
    install_on_disk(&dir, &old);
    gog.answer_chunk(b"new b", RouteAction::NotFound);

    assert!(update(&gog, &dir).await.is_err());
    assert!(update_is_unfinished(&dir));

    gog.answer_chunk(b"new b", RouteAction::Serve);
    assert_eq!(update(&gog, &dir).await.unwrap().build_id, "200");
    assert!(!update_is_unfinished(&dir));
    assert_eq!(std::fs::read(dir.join("b.bin")).unwrap(), b"new b");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_update_cancelled_before_writing_is_not_unfinished() {
    let (old, new) = two_changed_files();
    let gog = FakeGog::start(&[old.clone(), new]).await;
    let dir = unique_test_dir("cancelled_early");
    install_on_disk(&dir, &old);
    gog.answer_path("/meta/200", RouteAction::Stall);

    let result = update_game(
        &config_with_game(&dir, GameOs::Windows),
        SLUG,
        &gog.client(),
        &owned(),
        &mock_tokens(),
        None,
        UpdateOptions::default(),
        None,
        tokio::time::sleep(std::time::Duration::from_millis(100)),
    )
    .await;

    assert!(matches!(result, Err(NebulaError::Cancelled)), "{result:?}");
    assert!(!update_is_unfinished(&dir));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_only_a_completed_verify_finishes_an_unfinished_update() {
    let (old, _) = two_changed_files();
    let gog = FakeGog::start(&[old.clone()]).await;
    let dir = unique_test_dir("unfinished_verify");
    install_on_disk(&dir, &old);
    mark_update_unfinished(&dir).unwrap();

    let cancelled = verify_game(
        &config_with_game(&dir, GameOs::Windows),
        SLUG,
        &gog.client(),
        &owned(),
        &mock_tokens(),
        None,
        ConcurrencyMode::Fixed(1),
        None,
        std::future::ready(()),
    )
    .await;
    assert!(matches!(cancelled, Err(NebulaError::Cancelled)));
    assert!(update_is_unfinished(&dir));

    verify(&gog, &dir).await.unwrap();
    assert!(!update_is_unfinished(&dir));
    let _ = std::fs::remove_dir_all(&dir);
}

/// The `gameinfo` in the folder may already come from the new version.
#[tokio::test]
async fn test_unfinished_linux_update_is_not_taken_for_up_to_date() {
    let gameinfo = b"Stub Game\n2.0.0\n2000\nen-US\n7788\n";
    let server = spawn_mock_mojosetup_server(
        GAME,
        MockMojoOffer {
            version: "2.0.0".into(),
            file_id: "en3installer0".into(),
            sh: Arc::new(build_fake_mojosetup_sh(&[
                ("data/noarch/start.sh", b"#!/bin/sh\n", 0o100755),
                ("data/noarch/gameinfo", gameinfo, 0o100644),
                ("data/noarch/game.bin", b"new", 0o100644),
            ])),
            with_checksum: true,
            truncate_next_full_download_at: None,
            hide_size: false,
            fail_next_n_with: None,
        },
    )
    .await;
    let dir = unique_test_dir("unfinished_linux");
    std::fs::write(dir.join("gameinfo"), gameinfo).unwrap();
    std::fs::write(dir.join("game.bin"), b"old").unwrap();
    // The settings of the installed game match the offer, so only the marker counts.
    save_install_record_atomic(
        &dir,
        &InstallRecord {
            product_id: GAME.into(),
            build_id: "2.0.0".into(),
            version_name: "2.0.0".into(),
            os: GameOs::Linux,
            language: "en-US".into(),
            source: InstallSource::MojoSetup,
            installer_id: Some("installer_linux_en".into()),
            include_dlcs: true,
            installed_dlcs: vec![],
            files: vec!["game.bin".into()],
            file_md5s: BTreeMap::new(),
        },
    )
    .unwrap();
    let update = || async {
        update_game(
            &config_with_game(&dir, GameOs::Linux),
            SLUG,
            &server.lib_client(),
            &owned(),
            &mock_tokens(),
            None,
            UpdateOptions::default(),
            None,
            std::future::pending(),
        )
        .await
        .unwrap()
    };

    update().await;
    assert_eq!(std::fs::read(dir.join("game.bin")).unwrap(), b"old");

    mark_update_unfinished(&dir).unwrap();
    update().await;
    assert_eq!(std::fs::read(dir.join("game.bin")).unwrap(), b"new");
    assert!(!update_is_unfinished(&dir));
    let _ = std::fs::remove_dir_all(&dir);
}

/// The installer unpacks one file, then finds a folder where the next one goes.
#[tokio::test]
async fn test_linux_update_that_fails_while_unpacking_is_unfinished() {
    let server = spawn_mock_mojosetup_server(
        GAME,
        MockMojoOffer {
            version: "2.0.0".into(),
            file_id: "en3installer0".into(),
            sh: Arc::new(build_fake_mojosetup_sh(&[
                ("data/noarch/start.sh", b"#!/bin/sh\n", 0o100755),
                ("data/noarch/game.bin", b"new", 0o100644),
            ])),
            with_checksum: true,
            truncate_next_full_download_at: None,
            hide_size: false,
            fail_next_n_with: None,
        },
    )
    .await;
    let dir = unique_test_dir("failed_linux");
    std::fs::write(
        dir.join("gameinfo"),
        "Stub Game\n1.0.0\n1000\nen-US\n7788\n",
    )
    .unwrap();
    std::fs::create_dir_all(dir.join("game.bin/in_the_way")).unwrap();

    let result = update_game(
        &config_with_game(&dir, GameOs::Linux),
        SLUG,
        &server.lib_client(),
        &owned(),
        &mock_tokens(),
        None,
        UpdateOptions::default(),
        None,
        std::future::pending(),
    )
    .await;

    assert!(result.is_err(), "{result:?}");
    assert!(update_is_unfinished(&dir));
    let _ = std::fs::remove_dir_all(&dir);
}
