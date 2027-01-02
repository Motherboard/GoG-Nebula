//! What an update or a repair does to a game that is in use or half updated.

use std::collections::BTreeMap;
use std::path::Path;

use super::fake_gog::*;
use crate::config::GameOs;
use crate::downloader::fs_safety::set_free_space;
use crate::downloader::mojosetup::installer_part_name;
use crate::downloader::test_support::{
    build_fake_mojosetup_sh, mock_owned_cache, mock_tokens, spawn_mock_mojosetup_server,
    unique_test_dir, MockMojoOffer, MockMojoServer, RouteAction,
};
use crate::downloader::{
    install_game, room_for_update, update_game, verify_game, ConcurrencyMode, DownloadOptions,
    InstallSummary, Room, UpdateOptions, UpdateSize,
};
use crate::error::NebulaError;
use crate::game_lock::GameLock;
use crate::library::LibraryClient;
use crate::manifest::{
    load_install_record, save_install_record_atomic, InstallRecord, InstallSource,
    INSTALL_RECORD_FILE,
};
use crate::update_marker::{mark_update_unfinished, update_is_unfinished};

async fn install_from(
    client: LibraryClient,
    container: &Path,
    os: GameOs,
    lang: &str,
) -> Result<InstallSummary, NebulaError> {
    let options = DownloadOptions {
        os,
        lang: lang.into(),
        ..DownloadOptions::default()
    };
    install_with(client, container, options).await
}

async fn install_with(
    client: LibraryClient,
    container: &Path,
    options: DownloadOptions,
) -> Result<InstallSummary, NebulaError> {
    let os = options.os;
    let mut cache = mock_owned_cache(7788, TITLE, SLUG, os);
    cache.owned_ids.push(DLC.parse().unwrap());
    install_game(
        &mut config_with_game(container, os),
        &container.join("config.toml"),
        &client,
        &cache,
        &mock_tokens(),
        None,
        SLUG,
        Some(container),
        options,
        None,
        std::future::pending(),
    )
    .await
}

async fn install(gog: &FakeGog, container: &Path) -> Result<InstallSummary, NebulaError> {
    install_from(gog.client(), container, GameOs::Windows, "en-US").await
}

async fn update_linux(server: &MockMojoServer, dir: &Path) -> Result<InstallSummary, NebulaError> {
    update_game(
        &config_with_game(dir, GameOs::Linux),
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
}

async fn verify_linux(server: &MockMojoServer, dir: &Path) -> Result<InstallSummary, NebulaError> {
    verify_game(
        &config_with_game(dir, GameOs::Linux),
        SLUG,
        &server.lib_client(),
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

    // Refused before the installed files are read, which can take minutes: the room
    // is checked after that.
    set_free_space(&dir, 0);
    let _running = GameLock::acquire(&dir, TITLE).unwrap();
    let result = install(&gog, &container).await;

    assert!(is_busy(&result), "{result:?}");
    assert!(!dir.join("game.bin").exists());
    assert!(gog.chunk_requests().is_empty());
    let _ = std::fs::remove_dir_all(&container);
}

#[tokio::test]
async fn test_a_refused_installation_leaves_no_folder() {
    let new = build("200", vec![Item::File("game.bin", vec![b"new".to_vec()])]);
    let gog = FakeGog::start(&[new]).await;
    let container = unique_test_dir("install_no_room").join("game");
    set_free_space(&container.join("drive_c/Games/Stub"), 2);

    let result = install(&gog, &container).await;

    assert!(
        matches!(result, Err(NebulaError::InsufficientSpace { .. })),
        "{result:?}"
    );
    assert!(!container.exists());
    let _ = std::fs::remove_dir_all(container.parent().unwrap());
}

#[tokio::test]
async fn test_installing_again_finishes_an_unfinished_update() {
    let (old, new) = two_changed_files();
    let gog = FakeGog::start(&[old.clone(), new]).await;
    let container = unique_test_dir("install_unfinished");
    let dir = container.join("drive_c/Games/Stub");
    std::fs::create_dir_all(dir.join(".nebula-update")).unwrap();
    std::fs::write(dir.join(".nebula-update/piece"), b"piece").unwrap();
    install_on_disk(&dir, &old);
    mark_update_unfinished(&dir).unwrap();

    install(&gog, &container).await.unwrap();

    assert_eq!(std::fs::read(dir.join("a.bin")).unwrap(), b"new a");
    assert!(!update_is_unfinished(&dir));
    assert!(!dir.join(".nebula-update").exists());
    let _ = std::fs::remove_dir_all(&container);
}

/// Installs in `lang` over `installed`, which is in en-US, until the second file
/// fails. The game must be as before. Returns whether files were written directly,
/// without downloading everything first.
async fn fail_to_install_over(gog: &FakeGog, installed: &Build, lang: &str) -> bool {
    let container = unique_test_dir("install_over");
    let dir = container.join("drive_c/Games/Stub");
    install_on_disk(&dir, installed);
    std::fs::write(dir.join("b.bin"), b"damaged").unwrap();
    std::fs::remove_file(dir.join("empty.bin")).unwrap();
    let before = std::fs::read(dir.join("a.bin")).unwrap();
    let requests = gog.requests_for_chunk(b"new b");

    let result = install_from(gog.client(), &container, GameOs::Windows, lang).await;
    assert!(result.is_err(), "{result:?}");
    assert!(gog.requests_for_chunk(b"new b") > requests);

    assert!(!update_is_unfinished(&dir));
    assert_eq!(std::fs::read(dir.join("a.bin")).unwrap(), before);
    let record = load_install_record(&dir).unwrap().unwrap();
    assert_eq!(record.build_id, installed.id);
    let is_written_directly = dir.join("empty.bin").exists();
    let _ = std::fs::remove_dir_all(&container);
    is_written_directly
}

#[tokio::test]
async fn test_failing_to_install_over_a_game_leaves_it_as_it_was() {
    let (mut old, mut new) = two_changed_files();
    for build in [&mut old, &mut new] {
        // Created before the first download, if the files are written directly.
        build.depots[0].1.push(Item::File("empty.bin", vec![]));
    }
    let without_dlc = new.clone();
    for build in [&mut old, &mut new] {
        let dlc = vec![Item::File("dlc.bin", vec![b"dlc".to_vec()])];
        build.depots.push((DLC, dlc));
    }
    let gog = FakeGog::start(&[old.clone(), new.clone()]).await;
    gog.answer_chunk(b"new b", RouteAction::Status("404 Not Found"));

    assert!(!fail_to_install_over(&gog, &old, "en-US").await);
    assert!(!fail_to_install_over(&gog, &new, "de-DE").await);
    assert!(!fail_to_install_over(&gog, &without_dlc, "en-US").await);
    // Installing the same again only repairs, so it needs no room to download first.
    assert!(fail_to_install_over(&gog, &new, "en-US").await);
    assert!(fail_to_install_over(&gog, &new, "en").await);
}

/// The old build has a file that the new one lacks.
fn old_with_dropped_file() -> (Build, Build) {
    let (mut old, new) = two_changed_files();
    let dropped = Item::File("dropped.bin", vec![b"dropped".to_vec()]);
    old.depots[0].1.push(dropped);
    (old, new)
}

#[tokio::test]
async fn test_installing_over_another_version_deletes_only_its_old_files() {
    let (old, new) = old_with_dropped_file();
    let gog = FakeGog::start(&[old.clone(), new]).await;
    let container = unique_test_dir("install_over_obsolete");
    let dir = container.join("drive_c/Games/Stub");
    install_on_disk(&dir, &old);
    std::fs::write(dir.join("save.dat"), b"save").unwrap();

    let summary = install(&gog, &container).await.unwrap();

    assert_eq!(summary.files_removed, 1);
    assert!(!dir.join("dropped.bin").exists());
    assert_eq!(std::fs::read(dir.join("save.dat")).unwrap(), b"save");
    assert_eq!(std::fs::read(dir.join("b.bin")).unwrap(), b"new b");
    assert!(!update_is_unfinished(&dir));
    assert!(!dir.join(".nebula-update").exists());
    let _ = std::fs::remove_dir_all(&container);
}

/// Two Linux games can be installed into one folder. The record is of the last one.
#[tokio::test]
async fn test_files_of_another_game_in_the_folder_are_kept() {
    let (old, new) = old_with_dropped_file();
    let gog = FakeGog::start(&[old.clone(), new]).await;
    for installs in [true, false] {
        let container = unique_test_dir("other_game_in_folder");
        let dir = container.join("drive_c/Games/Stub");
        install_on_disk(&dir, &old);
        let mut record = load_install_record(&dir).unwrap().unwrap();
        record.product_id = "1".into();
        save_install_record_atomic(&dir, &record).unwrap();

        let summary = match installs {
            true => install(&gog, &container).await,
            false => update(&gog, &dir).await,
        };

        assert_eq!(summary.unwrap().files_removed, 0, "installs: {installs}");
        assert!(dir.join("dropped.bin").exists());
        let _ = std::fs::remove_dir_all(&container);
    }
}

#[tokio::test]
async fn test_installing_over_a_broken_record_deletes_nothing() {
    let (old, new) = old_with_dropped_file();
    let gog = FakeGog::start(&[old.clone(), new]).await;
    let container = unique_test_dir("install_over_broken_record");
    let dir = container.join("drive_c/Games/Stub");
    install_on_disk(&dir, &old);
    std::fs::write(dir.join(INSTALL_RECORD_FILE), "broken").unwrap();

    let summary = install(&gog, &container).await.unwrap();

    assert_eq!(summary.files_removed, 0);
    assert!(dir.join("dropped.bin").exists());
    let record = load_install_record(&dir).unwrap().unwrap();
    assert_eq!(record.build_id, "200");
    let _ = std::fs::remove_dir_all(&container);
}

/// The installed language has a file that the new one lacks, in the same version.
#[tokio::test]
async fn test_installing_another_language_deletes_the_files_of_the_one_before() {
    let (old, new) = old_with_dropped_file();
    let gog = FakeGog::start(std::slice::from_ref(&new)).await;
    let container = unique_test_dir("install_over_language");
    let dir = container.join("drive_c/Games/Stub");
    install_on_disk(&dir, &Build { id: new.id, ..old });

    let summary = install_from(gog.client(), &container, GameOs::Windows, "de-DE")
        .await
        .unwrap();

    assert_eq!(summary.files_removed, 1);
    assert!(!dir.join("dropped.bin").exists());
    assert_eq!(std::fs::read(dir.join("a.bin")).unwrap(), b"new a");
    let record = load_install_record(&dir).unwrap().unwrap();
    assert_eq!(record.language, "de-DE");
    let _ = std::fs::remove_dir_all(&container);
}

#[tokio::test]
async fn test_installing_over_a_game_in_place_needs_a_yes() {
    let (old, new) = two_changed_files();
    let gog = FakeGog::start(&[old.clone(), new]).await;
    let container = unique_test_dir("install_over_no_room");
    let dir = container.join("drive_c/Games/Stub");
    install_on_disk(&dir, &old);
    let size = estimate(&gog, &dir).await.unwrap().unwrap();
    set_free_space(&dir, size.download + size.growth - 1);

    let result = install(&gog, &container).await;

    let Err(NebulaError::NoRoomToDownloadFirst {
        download,
        available,
    }) = result
    else {
        panic!("{result:?}");
    };
    assert_eq!(download, size.download);
    assert_eq!(available, size.download + size.growth - 1);
    assert!(gog.chunk_requests().is_empty());
    assert_eq!(std::fs::read(dir.join("a.bin")).unwrap(), b"old a");
    assert!(!update_is_unfinished(&dir));

    let in_place = DownloadOptions {
        in_place: true,
        ..DownloadOptions::default()
    };
    install_with(gog.client(), &container, in_place)
        .await
        .unwrap();
    assert_eq!(std::fs::read(dir.join("a.bin")).unwrap(), b"new a");
    assert!(!update_is_unfinished(&dir));
    let _ = std::fs::remove_dir_all(&container);
}

/// Its files are there in part, and there was never a game to keep playable.
#[tokio::test]
async fn test_a_first_installation_that_was_cut_off_goes_on_directly() {
    let (_, mut new) = two_changed_files();
    // Created before the first download, if the files are written directly.
    new.depots[0].1.push(Item::File("empty.bin", vec![]));
    let gog = FakeGog::start(&[new]).await;
    let container = unique_test_dir("install_goes_on");
    let dir = container.join("drive_c/Games/Stub");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("goggame-7788.info"), r#"{"buildId": "200"}"#).unwrap();
    std::fs::write(dir.join("a.bin"), b"new a").unwrap();
    mark_update_unfinished(&dir).unwrap();

    // Also with room to download first.
    gog.answer_chunk(b"new b", RouteAction::Status("404 Not Found"));
    assert!(install(&gog, &container).await.is_err());
    assert!(dir.join("empty.bin").exists(), "not written directly");

    gog.answer_chunk(b"new b", RouteAction::Serve);
    set_free_space(&dir, b"new b".len() as u64);
    install(&gog, &container).await.unwrap();

    assert_eq!(std::fs::read(dir.join("b.bin")).unwrap(), b"new b");
    assert!(!update_is_unfinished(&dir));
    let _ = std::fs::remove_dir_all(&container);
}

/// The record is broken or gone. Without any sign of a game, its files are written
/// directly, as for a new installation.
#[tokio::test]
async fn test_failing_to_install_over_an_unknown_version() {
    let (old, new) = two_changed_files();
    let gog = FakeGog::start(&[old.clone(), new]).await;
    gog.answer_chunk(b"new b", RouteAction::Status("404 Not Found"));
    let newest = r#"{"buildId": "200"}"#;
    for (record, info, unfinished) in [
        (Some("broken"), None, false),
        (None, Some(newest), false),
        (None, None, true),
    ] {
        let container = unique_test_dir("install_over_unknown");
        let dir = container.join("drive_c/Games/Stub");
        install_on_disk(&dir, &old);
        let path = dir.join(INSTALL_RECORD_FILE);
        match record {
            Some(text) => std::fs::write(path, text).unwrap(),
            None => std::fs::remove_file(path).unwrap(),
        }
        if let Some(text) = info {
            std::fs::write(dir.join("goggame-7788.info"), text).unwrap();
        }

        assert!(install(&gog, &container).await.is_err());

        assert_eq!(
            update_is_unfinished(&dir),
            unfinished,
            "{record:?} {info:?}"
        );
        if !unfinished {
            assert_eq!(std::fs::read(dir.join("a.bin")).unwrap(), b"old a");
        }
        let _ = std::fs::remove_dir_all(&container);
    }
}

/// The game can still be in the list, if the player only deleted its folder.
#[tokio::test]
async fn test_a_new_installation_is_unfinished_until_it_succeeds() {
    let (_, new) = two_changed_files();
    let gog = FakeGog::start(&[new]).await;
    gog.answer_chunk(b"new b", RouteAction::Status("404 Not Found"));
    let container = unique_test_dir("install_new");
    let dir = container.join("drive_c/Games/Stub");

    assert!(install(&gog, &container).await.is_err());
    assert!(update_is_unfinished(&dir));

    gog.answer_chunk(b"new b", RouteAction::Serve);
    install(&gog, &container).await.unwrap();
    assert!(!update_is_unfinished(&dir));
    assert_eq!(std::fs::read(dir.join("b.bin")).unwrap(), b"new b");
    let _ = std::fs::remove_dir_all(&container);
}

#[tokio::test]
async fn test_installing_over_another_version_without_a_link_changes_nothing() {
    let (old, new) = two_changed_files();
    let gog = FakeGog::start(&[old.clone(), new]).await;
    let link = format!("/products/{GAME}/secure_link");
    gog.answer_path(&link, RouteAction::Status("403 Forbidden"));
    let container = unique_test_dir("install_over_no_link");
    let dir = container.join("drive_c/Games/Stub");
    install_on_disk(&dir, &old);
    let before = std::fs::read(dir.join("a.bin")).unwrap();

    assert!(install(&gog, &container).await.is_err());

    assert!(!update_is_unfinished(&dir));
    assert_eq!(std::fs::read(dir.join("a.bin")).unwrap(), before);
    let _ = std::fs::remove_dir_all(&container);
}

#[tokio::test]
async fn test_failing_to_install_over_a_linux_game_is_unfinished() {
    let sh = build_fake_mojosetup_sh(&[
        ("data/noarch/start.sh", b"#!/bin/sh\n", 0o100755),
        ("data/noarch/game.bin", b"new", 0o100644),
    ]);
    let server = spawn_mock_mojosetup_server(GAME, MockMojoOffer::new("2.0.0", sh)).await;
    // Unlike a Gen 2 build, an installer rewrites the intact files too.
    for installed in ["1.0.0\n1000", "2.0.0\n2000"] {
        let dir = unique_test_dir("install_over_linux");
        let gameinfo = format!("Stub Game\n{installed}\nen-US\n7788\n");
        std::fs::write(dir.join("gameinfo"), gameinfo).unwrap();
        std::fs::create_dir_all(dir.join("game.bin/in_the_way")).unwrap();

        let result = install_from(server.lib_client(), &dir, GameOs::Linux, "en-US").await;

        assert!(result.is_err(), "{result:?}");
        assert!(update_is_unfinished(&dir), "{installed}");
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[tokio::test]
async fn test_installing_over_a_linux_game_deletes_only_its_old_files() {
    let installer = |file: &str| {
        build_fake_mojosetup_sh(&[
            ("data/noarch/start.sh", b"#!/bin/sh\n", 0o100755),
            (&format!("data/noarch/{file}"), b"data", 0o100644),
        ])
    };
    let offer = |version, file| MockMojoOffer::new(version, installer(file));
    for (record_of, removed) in [("this game", 1), ("another game", 0), ("broken", 0)] {
        let server = spawn_mock_mojosetup_server(GAME, offer("1.0.0", "old.bin")).await;
        let dir = unique_test_dir("install_over_linux_obsolete");
        let install = || install_from(server.lib_client(), &dir, GameOs::Linux, "en-US");
        install().await.unwrap();
        std::fs::write(dir.join("save.dat"), b"save").unwrap();
        if record_of == "another game" {
            let mut record = load_install_record(&dir).unwrap().unwrap();
            record.product_id = "1".into();
            save_install_record_atomic(&dir, &record).unwrap();
        } else if record_of == "broken" {
            std::fs::write(dir.join(INSTALL_RECORD_FILE), "broken").unwrap();
        }
        *server.offer.lock().unwrap() = offer("2.0.0", "new.bin");

        let summary = install().await.unwrap();

        assert_eq!(summary.files_removed, removed, "{record_of}");
        assert_eq!(dir.join("old.bin").exists(), removed == 0, "{record_of}");
        assert!(dir.join("new.bin").exists());
        assert!(dir.join("save.dat").exists());
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// The player edited `goggame-<id>.info`, and it is not valid JSON any more.
#[tokio::test]
async fn test_a_broken_info_file_does_not_keep_an_update_unfinished() {
    let (old, new) = two_changed_files();
    let gog = FakeGog::start(&[old.clone(), new]).await;
    let dir = unique_test_dir("broken_info");
    install_on_disk(&dir, &old);
    let (info, broken) = (dir.join("goggame-7788.info"), r#"{"buildId": "100",}"#);
    std::fs::write(&info, broken).unwrap();

    assert_eq!(update(&gog, &dir).await.unwrap().build_id, "200");

    assert!(!update_is_unfinished(&dir));
    assert_eq!(std::fs::read_to_string(&info).unwrap(), broken);
    let _ = std::fs::remove_dir_all(&dir);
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
async fn test_update_cancelled_before_writing_is_not_unfinished() {
    let (old, new) = two_changed_files();
    let gog = FakeGog::start(&[old.clone(), new]).await;
    let dir = unique_test_dir("cancelled_early");
    install_on_disk(&dir, &old);
    gog.answer_path("/meta/200", RouteAction::Stall);

    let soon = tokio::time::sleep(std::time::Duration::from_millis(100));
    let result = update_with(&gog, &dir, false, None, soon).await;

    assert!(matches!(result, Err(NebulaError::Cancelled)), "{result:?}");
    assert!(!update_is_unfinished(&dir));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_only_a_completed_verify_finishes_an_unfinished_update() {
    let (old, _) = two_changed_files();
    let gog = FakeGog::start(std::slice::from_ref(&old)).await;
    let dir = unique_test_dir("unfinished_verify");
    install_on_disk(&dir, &old);
    mark_update_unfinished(&dir).unwrap();

    let cancelled = verify_until(&gog, &dir, std::future::ready(())).await;
    assert!(matches!(cancelled, Err(NebulaError::Cancelled)));
    assert!(update_is_unfinished(&dir));

    verify(&gog, &dir).await.unwrap();
    assert!(!update_is_unfinished(&dir));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_a_failed_repair_does_not_make_the_game_unplayable() {
    let (old, _) = two_changed_files();
    let gog = FakeGog::start(std::slice::from_ref(&old)).await;
    gog.answer_chunk(b"old b", RouteAction::Status("404 Not Found"));
    let dir = unique_test_dir("failed_repair");
    install_on_disk(&dir, &old);
    std::fs::write(dir.join("b.bin"), b"damaged").unwrap();

    assert!(verify(&gog, &dir).await.is_err());

    assert!(gog.requests_for_chunk(b"old b") > 0);
    assert!(!update_is_unfinished(&dir));
    let _ = std::fs::remove_dir_all(&dir);
}

/// The `gameinfo` in the folder may already come from the new version.
#[tokio::test]
async fn test_unfinished_linux_update_is_not_taken_for_up_to_date() {
    let gameinfo = b"Stub Game\n2.0.0\n2000\nen-US\n7788\n";
    let server = spawn_mock_mojosetup_server(
        GAME,
        MockMojoOffer::new(
            "2.0.0",
            build_fake_mojosetup_sh(&[
                ("data/noarch/start.sh", b"#!/bin/sh\n", 0o100755),
                ("data/noarch/gameinfo", gameinfo, 0o100644),
                ("data/noarch/game.bin", b"new", 0o100644),
            ]),
        ),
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

    update_linux(&server, &dir).await.unwrap();
    assert_eq!(std::fs::read(dir.join("game.bin")).unwrap(), b"old");

    mark_update_unfinished(&dir).unwrap();
    update_linux(&server, &dir).await.unwrap();
    assert_eq!(std::fs::read(dir.join("game.bin")).unwrap(), b"new");
    assert!(!update_is_unfinished(&dir));
    let _ = std::fs::remove_dir_all(&dir);
}

/// The installer unpacks one file, then finds a folder where the next one goes.
#[tokio::test]
async fn test_linux_update_that_fails_while_unpacking_is_unfinished() {
    let server = spawn_mock_mojosetup_server(
        GAME,
        MockMojoOffer::new(
            "2.0.0",
            build_fake_mojosetup_sh(&[
                ("data/noarch/start.sh", b"#!/bin/sh\n", 0o100755),
                ("data/noarch/game.bin", b"new", 0o100644),
            ]),
        ),
    )
    .await;
    let dir = unique_test_dir("failed_linux");
    std::fs::write(
        dir.join("gameinfo"),
        "Stub Game\n1.0.0\n1000\nen-US\n7788\n",
    )
    .unwrap();
    std::fs::create_dir_all(dir.join("game.bin/in_the_way")).unwrap();

    let result = update_linux(&server, &dir).await;

    assert!(result.is_err(), "{result:?}");
    assert!(update_is_unfinished(&dir));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_linux_update_without_room_to_unpack_changes_nothing() {
    // Unpacks to far more than the download itself.
    let sh = build_fake_mojosetup_sh(&[("data/noarch/game.bin", &[0; 1 << 20], 0o100644)]);
    let room_to_download = 2 * sh.len() as u64;
    let server = spawn_mock_mojosetup_server(GAME, MockMojoOffer::new("2.0.0", sh)).await;
    let dir = unique_test_dir("linux_no_room");
    let gameinfo = "Stub Game\n1.0.0\n1000\nen-US\n7788\n";
    std::fs::write(dir.join("gameinfo"), gameinfo).unwrap();
    std::fs::write(dir.join("game.bin"), b"old").unwrap();
    set_free_space(&dir, room_to_download);

    let result = update_linux(&server, &dir).await;

    assert!(
        matches!(result, Err(NebulaError::InsufficientSpace { required, .. }) if required == 1 << 20),
        "{result:?}"
    );
    assert_eq!(std::fs::read(dir.join("game.bin")).unwrap(), b"old");
    assert!(!update_is_unfinished(&dir));
    let _ = std::fs::remove_dir_all(&dir);
}

/// As after a power cut while the installer was unpacked.
#[tokio::test]
async fn test_downloaded_linux_installer_needs_room_only_to_unpack() {
    let sh = build_fake_mojosetup_sh(&[("data/noarch/game.bin", b"new", 0o100644)]);
    let len = sh.len() as u64;
    let size = UpdateSize {
        download: len,
        growth: len,
        patching: 0,
        can_update_in_place: false,
        is_downloaded: false,
    };
    let server = spawn_mock_mojosetup_server(GAME, MockMojoOffer::new("2.0.0", sh.clone())).await;
    let dir = unique_test_dir("linux_downloaded");
    let gameinfo = "Stub Game\n1.0.0\n1000\nen-US\n7788\n";
    std::fs::write(dir.join("gameinfo"), gameinfo).unwrap();
    std::fs::write(dir.join("game.bin"), b"old").unwrap();
    std::fs::write(dir.join(installer_part_name("en3installer0", "2.0.0")), sh).unwrap();
    mark_update_unfinished(&dir).unwrap();

    let (required, available) = (len, len - 1);
    set_free_space(&dir, available);
    let too_little = Room::TooLittle {
        required,
        available,
    };
    assert_eq!(room_for_update(&dir, &size).unwrap(), too_little);
    let result = update_linux(&server, &dir).await;
    assert!(
        matches!(result, Err(NebulaError::InsufficientSpace { required, .. }) if required == len),
        "{result:?}"
    );

    set_free_space(&dir, len);
    assert_eq!(room_for_update(&dir, &size).unwrap(), Room::Enough);
    update_linux(&server, &dir).await.unwrap();
    assert_eq!(std::fs::read(dir.join("game.bin")).unwrap(), b"new");
    let _ = std::fs::remove_dir_all(&dir);
}

/// Without a record Nebula cannot tell which files are intact, so Verify unpacks the
/// installer over a game that may well be.
#[tokio::test]
async fn test_linux_verify_that_fails_while_unpacking_is_unfinished() {
    let game = vec![1; 1 << 20];
    let sh = build_fake_mojosetup_sh(&[
        ("data/noarch/start.sh", b"#!/bin/sh\n", 0o100755),
        ("data/noarch/game.bin", &game, 0o100644),
    ]);
    let room_to_download = 2 * sh.len() as u64;
    let server = spawn_mock_mojosetup_server(GAME, MockMojoOffer::new("2.0.0", sh)).await;
    let dir = unique_test_dir("failed_linux_verify");
    let gameinfo = "Stub Game\n2.0.0\n2000\nen-US\n7788\n";
    std::fs::write(dir.join("gameinfo"), gameinfo).unwrap();
    std::fs::write(dir.join("start.sh"), b"intact").unwrap();
    std::fs::create_dir_all(dir.join("game.bin/in_the_way")).unwrap();

    set_free_space(&dir, room_to_download);
    let result = verify_linux(&server, &dir).await;
    assert!(
        matches!(result, Err(NebulaError::InsufficientSpace { .. })),
        "{result:?}"
    );
    assert_eq!(std::fs::read(dir.join("start.sh")).unwrap(), b"intact");
    assert!(!update_is_unfinished(&dir));

    set_free_space(&dir, 1 << 30);
    assert!(verify_linux(&server, &dir).await.is_err());
    assert!(update_is_unfinished(&dir));

    std::fs::remove_dir_all(dir.join("game.bin")).unwrap();
    verify_linux(&server, &dir).await.unwrap();
    assert_eq!(std::fs::read(dir.join("game.bin")).unwrap(), game);
    assert!(!update_is_unfinished(&dir));
    // Without it, the next Verify would download the installer again.
    let record = load_install_record(&dir).unwrap().unwrap();
    assert!(record.file_md5s.contains_key("game.bin"));
    let _ = std::fs::remove_dir_all(&dir);
}
