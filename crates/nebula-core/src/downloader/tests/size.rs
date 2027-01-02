//! The estimated size of an update, compared with what the update then does.

use super::fake_gog::*;
use crate::config::GameOs;
use crate::downloader::fs_safety::growth_of;
use crate::downloader::fs_safety::set_free_space;
use crate::downloader::test_support::{
    make_chunk, mock_tokens, mojo_v, spawn_mock_mojosetup_server, unique_test_dir, MockMojoOffer,
    RouteAction,
};
use crate::downloader::{estimate_update_size, room_for, room_for_update, Room, UpdateSize};
use crate::update_marker::mark_update_unfinished;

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
    assert_eq!(
        size,
        Some(UpdateSize {
            download,
            growth,
            patching: 0,
            can_update_in_place: true,
            is_downloaded: chunks.is_empty(),
        }),
        "{what}"
    );

    // Just enough, so the updater must not expect more.
    set_free_space(&dir, download + growth);
    let updated = update(&gog, &dir).await.unwrap();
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

/// GOG may spell a path differently in each build, and in each part of a build.
#[tokio::test]
async fn test_update_size_ignores_case_in_paths() {
    let two_parts = |id, game: Item, dlc: Item| Build {
        id,
        depots: vec![(GAME, vec![game]), (DLC, vec![dlc])],
    };
    let old = two_parts(
        "100",
        file("Bin/Game.exe", &[b"exe"]),
        file("Bin/a", &[b"one"]),
    );
    let new = two_parts(
        "200",
        file("bin/game.exe", &[b"exe"]),
        file("BIN/a", &[b"two!"]),
    );
    assert_size("respelled", &old, &new, &[b"two!"], 1).await;

    let new = two_parts(
        "200",
        file("Bin/b", &[b"hidden"]),
        file("bin/B", &[b"seen"]),
    );
    assert_size("twice in one build", &old, &new, &[b"seen"], 4).await;

    // As older versions of Nebula installed it. The updater looks in one folder only.
    let old = two_parts("100", file("Data/a", &[b"one"]), file("data/b", &[b"more"]));
    let new = Build {
        id: "200",
        ..old.clone()
    };
    assert_size("both on disk", &old, &new, &[b"more"], 4).await;
}

#[tokio::test]
async fn test_update_size_counts_files_that_are_gone() {
    let items = || {
        vec![
            file("a", &[b"one", b"two"]),
            file("b", &[b"b"]),
            Item::Small("s", b"small"),
            Item::Small("t", b"same"),
        ]
    };
    let (old, new) = (build("100", items()), build("200", items()));
    let gog = FakeGog::start(&[old.clone(), new]).await;
    let dir = unique_test_dir("update_size_gone");
    install_on_disk(&dir, &old);
    for gone in ["a", "s"] {
        std::fs::remove_file(dir.join(gone)).unwrap();
    }

    let size = estimate(&gog, &dir).await.unwrap().unwrap();

    assert_eq!(size.download, packed_size(&[b"one", b"two", b"smallsame"]));
    let updated = update(&gog, &dir).await.unwrap();
    assert_eq!(updated.bytes_downloaded, size.download);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Each depot has its own container, which is downloaded as a whole.
#[tokio::test]
async fn test_update_size_counts_the_containers_of_changed_small_files() {
    let depots = |id, game: &'static [u8], dlc: &'static [u8]| Build {
        id,
        depots: vec![
            (
                GAME,
                vec![Item::Small("s", game), Item::Small("t", b"same")],
            ),
            (DLC, vec![Item::Small("u", dlc), Item::Small("v", b"too")]),
        ],
    };
    let old = depots("100", b"game", b"dlc");
    let game_changed = depots("200", b"GAME", b"dlc");
    assert_size("one", &old, &game_changed, &[b"GAMEsame"], 0).await;
    let both_changed = depots("200", b"GAME", b"DLC");
    assert_size("two", &old, &both_changed, &[b"GAMEsame", b"DLCtoo"], 0).await;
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
    let size = estimate_for(&gog, &dir, &owned).await.unwrap().unwrap();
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
    gog.answer_path("/meta/100", RouteAction::Status("404 Not Found"));
    assert!(estimate(&gog, &dir).await.is_err());

    let not_owned = estimate_for(&gog, &dir, &Default::default()).await;
    assert_eq!(not_owned.unwrap(), None);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_update_size_of_a_linux_installer() {
    let installer = mojo_v("v2");
    let expected = installer.len() as u64;
    let server = spawn_mock_mojosetup_server(GAME, MockMojoOffer::new("2.0.0", installer)).await;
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
            // Room for the unpacked files, which are at least as large.
            growth: expected,
            patching: 0,
            can_update_in_place: false,
            is_downloaded: false,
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
        patching: 0,
        can_update_in_place: true,
        is_downloaded: false,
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
        // As much as the update, but from another one.
        (12, 1, in_place(1)),
        (13, 0, in_place(0)),
    ];
    for (staged, available, expected) in cases {
        let room = room_for(&size, staged, available);
        assert_eq!(room, expected, "{staged} staged, {available} free");
    }

    // Updating in place would download it all again.
    let downloaded = UpdateSize {
        is_downloaded: true,
        ..size
    };
    assert_eq!(room_for(&downloaded, 12, 1), too_little(2, 1));
}

#[test]
fn test_room_for_an_update_on_disk() {
    let dir = unique_test_dir("update_room");
    let size = UpdateSize {
        download: 12,
        growth: 2,
        patching: 0,
        can_update_in_place: true,
        is_downloaded: false,
    };
    set_free_space(&dir, 9);
    let room = |can_update_in_place| {
        let size = UpdateSize {
            can_update_in_place,
            ..size
        };
        room_for_update(&dir, &size).unwrap()
    };
    assert_eq!(room(true), Room::OnlyInPlace { available: 9 });
    let too_little = Room::TooLittle {
        required: 14,
        available: 9,
    };
    assert_eq!(room(false), too_little);

    // Each way continues only its own downloads.
    std::fs::write(dir.join(".installer-x.v2.sh.part"), b"12345").unwrap();
    assert_eq!(room(false), Room::Enough);
    assert_eq!(room(true), Room::OnlyInPlace { available: 9 });

    let staged = dir.join(".nebula-update");
    std::fs::create_dir(&staged).unwrap();
    std::fs::write(staged.join("piece"), b"12345").unwrap();
    assert_eq!(room(true), Room::Enough);
    let _ = std::fs::remove_dir_all(&dir);
}

/// An installation of the newest build in another language was cut off. The record
/// still describes the language before, so it does not say what is missing.
#[tokio::test]
async fn test_size_of_an_unfinished_game_at_the_newest_build_is_unknown() {
    let newest = build("100", vec![file("a", &[b"english"])]);
    let gog = FakeGog::start(std::slice::from_ref(&newest)).await;
    let dir = unique_test_dir("size_unfinished");
    install_on_disk(&dir, &newest);
    let size = estimate(&gog, &dir).await.unwrap();
    assert_eq!(size.unwrap().download, 0);

    std::fs::write(dir.join("a"), b"deutsch").unwrap();
    mark_update_unfinished(&dir).unwrap();

    assert_eq!(estimate(&gog, &dir).await.unwrap(), None);

    let updated = update(&gog, &dir).await.unwrap();
    assert_eq!(updated.bytes_downloaded, packed_size(&[b"english"]));
    let _ = std::fs::remove_dir_all(&dir);
}
