//! The estimated size of an update, compared with what the update then does.

use std::path::Path;
use std::sync::Arc;

use super::fake_gog::*;
use crate::config::GameOs;
use crate::downloader::fs_safety::set_free_space;
use crate::downloader::size::growth_of;
use crate::downloader::test_support::{
    make_chunk, mock_tokens, mojo_v, spawn_mock_mojosetup_server, unique_test_dir, MockMojoOffer,
    RouteAction,
};
use crate::downloader::{
    estimate_update_size, room_for, room_for_update, update_game, Room, UpdateOptions, UpdateSize,
};
use crate::error::NebulaError;

async fn estimate(gog: &FakeGog, dir: &Path) -> Result<Option<UpdateSize>, NebulaError> {
    estimate_update_size(
        &config_with_game(dir, GameOs::Windows),
        SLUG,
        &gog.client(),
        &owned(),
        None,
        None,
    )
    .await
}

fn packed_size(chunks: &[&[u8]]) -> u64 {
    chunks.iter().map(|c| make_chunk(c).0.compressed_size).sum()
}

/// Estimates the update from `old` to `new`, runs it, and expects both to come to
/// these chunks.
async fn assert_size(what: &str, old: &Build, new: &Build, chunks: &[&[u8]], growth: u64) {
    let gog = FakeGog::start(&[old.clone(), new.clone()]).await;
    let dir = unique_test_dir("update_size");
    install_on_disk(&dir, old);

    let size = estimate(&gog, &dir).await.unwrap();
    let download = packed_size(chunks);
    assert_eq!(size, Some(UpdateSize { download, growth }), "{what}");

    let updated = update_game(
        &config_with_game(&dir, GameOs::Windows),
        SLUG,
        &gog.client(),
        &owned(),
        &mock_tokens(),
        None,
        UpdateOptions::default(),
        None,
        std::future::pending(),
    )
    .await
    .unwrap();
    assert_eq!(updated.bytes_downloaded, download, "updater: {what}");
    let _ = std::fs::remove_dir_all(&dir);
}

fn file(path: &'static str, chunks: &[&[u8]]) -> Item {
    Item::File(path, chunks.iter().map(|c| c.to_vec()).collect())
}

/// What it is, the old and the new files, the downloaded chunks, and the growth.
type Case = (
    &'static str,
    Vec<Item>,
    Vec<Item>,
    &'static [&'static [u8]],
    u64,
);

#[tokio::test]
async fn test_update_size_matches_the_updater() {
    let cases: [Case; 8] = [
        (
            "unchanged file",
            vec![file("a", &[b"one", b"two"])],
            vec![file("a", &[b"one", b"two"])],
            &[],
            0,
        ),
        (
            "one changed chunk",
            vec![file("a", &[b"one", b"two"])],
            vec![file("a", &[b"one", b"TWO"])],
            &[b"TWO"],
            0,
        ),
        (
            "new file",
            vec![file("a", &[b"one"])],
            vec![file("a", &[b"one"]), file("b", &[b"new", b"er"])],
            &[b"new", b"er"],
            5,
        ),
        (
            "installed content at another place",
            vec![file("a", &[b"one", b"two"])],
            vec![file("a", &[b"two", b"one"]), file("b", &[b"one"])],
            &[b"two", b"one"],
            3,
        ),
        (
            "one of two small files changed",
            vec![Item::Small("s", b"small"), Item::Small("t", b"same")],
            vec![Item::Small("s", b"SMALL"), Item::Small("t", b"same")],
            &[b"SMALLsame"],
            0,
        ),
        (
            "unchanged small file in another container",
            vec![Item::Small("s", b"small"), Item::Small("gone", b"gone")],
            vec![Item::Small("s", b"small")],
            &[],
            0,
        ),
        (
            "one file grows and one shrinks",
            vec![file("a", &[b"12345"]), file("b", &[b"1234567890"])],
            vec![file("a", &[b"123456789012345"]), file("b", &[b"54321"])],
            &[b"123456789012345", b"54321"],
            10,
        ),
        (
            "a link becomes a file",
            vec![file("a", &[b"one"]), Item::Link("b", "a")],
            vec![file("a", &[b"one"]), file("b", &[b"two"])],
            &[b"two"],
            3,
        ),
    ];
    for (what, old, new, chunks, growth) in cases {
        assert_size(what, &build("100", old), &build("200", new), chunks, growth).await;
    }
}

#[tokio::test]
async fn test_update_size_counts_the_later_of_two_depots() {
    let two_depots = |id, first: &[u8], second: &[u8]| Build {
        id,
        depots: vec![
            (GAME, vec![file("a", &[first])]),
            (GAME, vec![file("a", &[second])]),
        ],
    };
    let old = two_depots("100", b"hidden", b"seen");
    let new = two_depots("200", b"HIDDEN", b"SEEN!");
    assert_size("two depots", &old, &new, &[b"SEEN!"], 1).await;
}

#[tokio::test]
async fn test_update_size_leaves_out_dlcs_that_are_not_owned() {
    let with_dlc = |id, game: &[u8], dlc: &[u8]| Build {
        id,
        depots: vec![
            (GAME, vec![file("a", &[game])]),
            ("999", vec![file("dlc", &[dlc])]),
        ],
    };
    let builds = [
        with_dlc("100", b"old", b"dlc"),
        with_dlc("200", b"new", b"DLC"),
    ];
    let gog = FakeGog::start(&builds).await;
    let dir = unique_test_dir("update_size_dlc");
    // The DLC was not installed.
    install_on_disk(&dir, &build("100", vec![file("a", &[b"old"])]));

    let size = estimate(&gog, &dir).await.unwrap().unwrap();
    assert_eq!(size.download, packed_size(&[b"new"]));

    // Bought since the installation, so the update brings it.
    let mut owned = owned();
    owned.insert(999);
    let size = estimate_update_size(
        &config_with_game(&dir, GameOs::Windows),
        SLUG,
        &gog.client(),
        &owned,
        None,
        None,
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(size.download, packed_size(&[b"new", b"DLC"]));
    assert_eq!(size.growth, 3);
    let _ = std::fs::remove_dir_all(&dir);
}

/// The updater keeps the one that is there.
#[tokio::test]
async fn test_update_size_leaves_out_the_info_file() {
    let info = "goggame-7788.info";
    let old = build("100", vec![file(info, &[br#"{"buildId":"100"}"#])]);
    let new = build(
        "200",
        vec![file(info, &[br#"{"buildId":"200", "more": 1}"#])],
    );
    assert_size("info file", &old, &new, &[], 0).await;
}

#[tokio::test]
async fn test_no_update_size_when_gog_does_not_say() {
    let old = build("100", vec![file("a", &[b"old"])]);
    let new = build("200", vec![file("a", &[b"new"])]);
    let dir = unique_test_dir("update_size_unknown");
    install_on_disk(&dir, &old);

    let without_installed = FakeGog::start(std::slice::from_ref(&new)).await;
    assert_eq!(estimate(&without_installed, &dir).await.unwrap(), None);

    let gog = FakeGog::start(&[old, new]).await;
    assert!(estimate(&gog, &dir).await.unwrap().is_some());
    gog.answer_path("/meta/100", RouteAction::NotFound);
    assert!(estimate(&gog, &dir).await.is_err());

    let not_owned = estimate_update_size(
        &config_with_game(&dir, GameOs::Windows),
        SLUG,
        &gog.client(),
        &Default::default(),
        None,
        None,
    )
    .await;
    assert_eq!(not_owned.unwrap(), None);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_update_size_of_a_linux_installer() {
    let installer = mojo_v("v2");
    let expected = installer.len() as u64;
    let server = spawn_mock_mojosetup_server(
        GAME,
        MockMojoOffer {
            version: "2.0.0".into(),
            file_id: "en3installer0".into(),
            sh: Arc::new(installer),
            with_checksum: true,
            truncate_next_full_download_at: None,
            hide_size: false,
            fail_next_n_with: None,
        },
    )
    .await;
    let dir = unique_test_dir("update_size_linux");
    std::fs::write(
        dir.join("gameinfo"),
        "Stub Game\n1.0.0\n1000\nen-US\n7788\n",
    )
    .unwrap();
    let tokens = mock_tokens();
    let estimate = async |tokens| {
        estimate_update_size(
            &config_with_game(&dir, GameOs::Linux),
            SLUG,
            &server.lib_client(),
            &owned(),
            tokens,
            None,
        )
        .await
        .unwrap()
    };

    let size = estimate(Some(&tokens)).await;
    assert_eq!(
        size,
        Some(UpdateSize {
            download: expected,
            growth: 0
        })
    );
    assert_eq!(estimate(None).await, None);
    server.offer.lock().unwrap().hide_size = true;
    assert_eq!(estimate(Some(&tokens)).await, None);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_growth_ignores_files_that_shrink() {
    let dir = unique_test_dir("update_growth");
    let file = dir.join("file");
    assert_eq!(growth_of(&file, 30), 30);
    std::fs::write(&file, [0; 100]).unwrap();
    assert_eq!(growth_of(&file, 150), 50);
    // Its space is free only after everything else was written.
    assert_eq!(growth_of(&file, 10), 0);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_room_for_an_update() {
    let size = UpdateSize {
        download: 12,
        growth: 2,
    };
    let in_place = |available| Room::OnlyInPlace { available };
    let too_little = |required, available| Room::TooLittle {
        required,
        available,
    };
    let cases = [
        (0, 14, Room::Enough),
        (0, 13, in_place(13)),
        (0, 2, in_place(2)),
        (0, 1, too_little(14, 1)),
        (5, 9, Room::Enough),
        (5, 8, in_place(8)),
        // Deleting what is already downloaded makes room.
        (5, 1, in_place(1)),
        (1, 0, too_little(13, 0)),
    ];
    for (staged, available, expected) in cases {
        let room = room_for(&size, staged, available);
        assert_eq!(room, expected, "{staged} staged, {available} free");
    }
}

#[test]
fn test_room_for_an_update_on_disk() {
    let dir = unique_test_dir("update_room");
    let size = UpdateSize {
        download: 12,
        growth: 2,
    };
    set_free_space(&dir, 9);
    let room = |in_place| room_for_update(&dir, &size, in_place).unwrap();
    assert_eq!(room(true), Room::OnlyInPlace { available: 9 });
    let too_little = Room::TooLittle {
        required: 14,
        available: 9,
    };
    assert_eq!(room(false), too_little);

    let staged = dir.join(".nebula-update");
    std::fs::create_dir(&staged).unwrap();
    std::fs::write(staged.join("piece"), b"12345").unwrap();
    assert_eq!(room(true), Room::Enough);
    let _ = std::fs::remove_dir_all(&dir);
}
