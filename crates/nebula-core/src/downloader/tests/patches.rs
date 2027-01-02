//! Updates that use GOG's patches.

use std::collections::HashMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;

use tokio::sync::watch;

use super::fake_gog::*;
use crate::downloader::fs_safety::set_free_space;
use crate::downloader::patch::fetch_patches;
use crate::downloader::staging::Staging;
use crate::downloader::test_support::{make_chunk, unique_test_dir, RouteAction};
use crate::downloader::DownloadProgress;
use crate::error::NebulaError;
use crate::manifest::{load_install_record, md5_hex};
use crate::update_marker::{mark_update_unfinished, update_is_unfinished};

/// Text that zlib can't make much smaller.
fn noise(seed: u32, len: usize) -> Vec<u8> {
    let blocks = (0..).flat_map(|i| md5_hex(format!("{seed} {i}").as_bytes()).into_bytes());
    blocks.take(len).collect()
}

fn random_bytes(seed: u32, len: usize) -> Vec<u8> {
    let hex = noise(seed, 2 * len);
    let byte = |pair: &[u8]| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap();
    hex.chunks(2).map(byte).collect()
}

#[tokio::test]
async fn test_patches_are_found_by_checksum() {
    let (old, new) = (noise(1, 5000), [&noise(1, 4000)[..], b"new"].concat());
    let gog = FakeGog::start_with_patches(&[], &[patch("100", "200", &old, &new)]).await;
    let client = gog.client();
    let fetch =
        async |from, to, lang| fetch_patches(&client, GAME, from, to, &owned(), lang, true).await;
    let (from, to) = (md5_hex(&old), md5_hex(&new));

    let patches = fetch("100", "200", "en-US").await;
    let found = patches.find(&from.to_uppercase(), &to.to_uppercase());
    assert_eq!(found.unwrap().chunks.len(), 2);
    assert_eq!(found.unwrap().product_id, GAME);
    assert!(patches.make(&to) && !patches.make(&from));
    assert!(patches.find(&to, &to).is_none());

    let lookups = || gog.requests_for_path(&patches_path());
    assert_eq!(lookups(), 1);
    assert!(!fetch("100", "300", "en-US").await.make(&to), "no patch");
    assert_eq!(lookups(), 2, "404 is an answer");
    assert!(!fetch("100", "200", "de-DE").await.make(&to), "language");
    gog.answer_path(&patches_path(), RouteAction::Status("500 Oops"));
    let before = lookups();
    assert!(!fetch("100", "200", "en-US").await.make(&to), "error");
    assert_eq!(lookups(), before + 3, "tried again");
}

/// A file of several chunks, in two versions that differ in a few bytes of each chunk.
struct Changed {
    path: &'static str,
    old: Vec<Vec<u8>>,
    new: Vec<Vec<u8>>,
}

fn changed(path: &'static str, seed: u32, len: usize) -> Changed {
    let old: Vec<_> = (0..3).map(|i| noise(seed + i, len)).collect();
    let mut new = old.clone();
    for chunk in &mut new {
        chunk[len / 2..][..5].copy_from_slice(b"patch");
    }
    Changed { path, old, new }
}

impl Changed {
    fn patch(&self) -> Patch {
        patch("100", "200", &self.old.concat(), &self.new.concat())
    }

    fn size(&self) -> u64 {
        self.new.concat().len() as u64
    }
}

fn old_build(files: &[&Changed]) -> Build {
    let files = files.iter().map(|f| Item::File(f.path, f.old.clone()));
    build("100", files.collect())
}

fn new_build(files: &[&Changed]) -> Build {
    let files = files.iter().map(|f| Item::File(f.path, f.new.clone()));
    build("200", files.collect())
}

fn packed_size(chunks: &[Vec<u8>]) -> u64 {
    chunks.iter().map(|c| make_chunk(c).0.compressed_size).sum()
}

fn assert_updated(dir: &Path, files: &[&Changed]) {
    for file in files {
        let content = fs::read(dir.join(file.path)).unwrap();
        assert!(content == file.new.concat(), "{}", file.path);
    }
    let record = load_install_record(dir).unwrap().unwrap();
    assert_eq!(record.build_id, "200");
    assert!(!update_is_unfinished(dir));
    assert!(!dir.join(".nebula-update").exists());
}

fn assert_still_old(dir: &Path, files: &[&Changed]) {
    for file in files {
        let content = fs::read(dir.join(file.path)).unwrap();
        assert!(content == file.old.concat(), "{}", file.path);
    }
    assert!(!update_is_unfinished(dir));
}

#[tokio::test]
async fn test_update_downloads_the_patch_instead_of_the_chunks() {
    let (a, b) = (changed("a", 0, 20_000), changed("b", 10, 10_000));
    let patch = a.patch();
    let gog = FakeGog::start_with_patches(
        &[old_build(&[&a, &b]), new_build(&[&a, &b])],
        std::slice::from_ref(&patch),
    )
    .await;
    let dir = unique_test_dir("patches_used");
    install_on_disk(&dir, &old_build(&[&a, &b]));
    fs::set_permissions(dir.join("a"), fs::Permissions::from_mode(0o750)).unwrap();
    let size = estimate(&gog, &dir).await.unwrap().unwrap();
    let (tx, rx) = watch::channel(DownloadProgress::default());

    let summary = update_with(&gog, &dir, false, Some(tx), std::future::pending())
        .await
        .unwrap();

    assert_updated(&dir, &[&a, &b]);
    let expected = patch.packed_size() + packed_size(&b.new);
    assert_eq!(summary.bytes_downloaded, expected);
    assert_eq!(size.download, expected);
    for chunk in &a.new {
        assert_eq!(gog.requests_for_chunk(chunk), 0);
    }
    let mode = fs::metadata(dir.join("a")).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o750);
    let last = rx.borrow().clone();
    assert_eq!(last.bytes_to_install, a.size() + b.size());
    assert_eq!(last.bytes_installed, last.bytes_to_install);
    let _ = fs::remove_dir_all(&dir);
}

/// Turns the old content of `changed("a", 0, 2000)` into the new one. Made by xdelta3 3.3.0:
/// `xdelta3 -e -S none -s old new delta`. The other patches here are made by the library
/// that also reads them, so they would not show that it can't read those of GOG.
const PATCH_BY_XDELTA3: &[u8] =
    b"\xd6\xc3\xc4\x00\x04\x09new//old/\x05\xaep\x00)\xaep\x00\x05\x0f\x0bLBiupatc\
    h\x13\x87h\x06\x13\x8fK%C\x8fK%c\x87c\x00\x87m\x8fP\x8fP\x8fP\x8fP";

#[tokio::test]
async fn test_patch_by_xdelta3_is_applied() {
    let a = changed("a", 0, 2000);
    let patch = Patch {
        delta: vec![PATCH_BY_XDELTA3.to_vec()],
        ..a.patch()
    };
    let builds = [old_build(&[&a]), new_build(&[&a])];
    let gog = FakeGog::start_with_patches(&builds, &[patch]).await;
    let dir = unique_test_dir("patches_xdelta3");
    install_on_disk(&dir, &builds[0]);

    update(&gog, &dir).await.unwrap();

    assert_updated(&dir, &[&a]);
    assert_eq!(gog.patch_requests(), 1);
    assert!(gog.chunk_requests().is_empty(), "the patch failed");
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_file_changed_by_the_player_is_updated_without_its_patch() {
    let (a, b) = (changed("a", 0, 20_000), changed("b", 10, 10_000));
    let gog = FakeGog::start_with_patches(
        &[old_build(&[&a, &b]), new_build(&[&a, &b])],
        &[a.patch(), b.patch()],
    )
    .await;
    let dir = unique_test_dir("patches_modded");
    install_on_disk(&dir, &old_build(&[&a, &b]));
    // A longer file begins with what the patch is for.
    let longer = [&a.old.concat()[..], b"mod"].concat();
    fs::write(dir.join("a"), longer).unwrap();

    update(&gog, &dir).await.unwrap();

    assert_updated(&dir, &[&a, &b]);
    assert_eq!(gog.patch_requests(), b.patch().delta.len());
    assert_eq!(gog.chunk_requests().len(), a.new.len());
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_patch_larger_than_the_chunks_is_not_used() {
    let mut a = changed("a", 0, 20_000);
    a.new[1..].clone_from_slice(&a.old[1..]);
    let mut patch = a.patch();
    patch.delta = vec![noise(50, 30_000)];
    let builds = [old_build(&[&a]), new_build(&[&a])];
    let gog = FakeGog::start_with_patches(&builds, &[patch]).await;
    let dir = unique_test_dir("patches_large");
    install_on_disk(&dir, &builds[0]);
    let size = estimate(&gog, &dir).await.unwrap().unwrap();

    let summary = update(&gog, &dir).await.unwrap();

    assert_updated(&dir, &[&a]);
    assert_eq!(summary.bytes_downloaded, packed_size(&a.new[..1]));
    assert_eq!(size.download, summary.bytes_downloaded);
    assert_eq!(gog.patch_requests(), 0);
    let _ = fs::remove_dir_all(&dir);
}

/// Its chunks are downloaded then, also if the patch can't be read at all.
#[tokio::test]
async fn test_patch_that_makes_a_wrong_file_is_replaced_by_the_chunks() {
    let (mut a, b) = (changed("a", 0, 20_000), changed("b", 10, 10_000));
    // Not downloaded, so the failed patch must not change it.
    a.new[0] = a.old[0].clone();
    let wrong = patch("100", "200", &a.old.concat(), &noise(99, 1000)).delta;
    let too_long = patch("100", "200", &a.old.concat(), &a.old.concat().repeat(2)).delta;
    for delta in [wrong, too_long, vec![b"nonsense".to_vec()]] {
        let bad = Patch { delta, ..a.patch() };
        let builds = [old_build(&[&a, &b]), new_build(&[&a, &b])];
        let gog = FakeGog::start_with_patches(&builds, &[bad.clone(), b.patch()]).await;
        let dir = unique_test_dir("patches_wrong");
        install_on_disk(&dir, &builds[0]);

        let (tx, rx) = watch::channel(DownloadProgress::default());
        let never = std::future::pending();
        let result = update_with(&gog, &dir, false, Some(tx), never).await;
        let summary = result.unwrap();

        assert_updated(&dir, &[&a, &b]);
        let downloaded = bad.packed_size() + b.patch().packed_size() + packed_size(&a.new[1..]);
        assert_eq!(summary.bytes_downloaded, downloaded);
        // The chunks that replace the patch are part of the total.
        let shown = rx.borrow();
        assert_eq!(shown.bytes_to_download, downloaded);
        assert_eq!(shown.bytes_downloaded, downloaded);
        assert_eq!(shown.chunks_completed, shown.chunks_total);
        let _ = fs::remove_dir_all(&dir);
    }
}

#[tokio::test]
async fn test_chunks_are_downloaded_if_gog_refuses_the_patch() {
    let a = changed("a", 0, 20_000);
    let builds = [old_build(&[&a]), new_build(&[&a])];
    let gog = FakeGog::start_with_patches(&builds, &[a.patch()]).await;
    gog.answer_patch(&a.patch(), RouteAction::Status("404 Not Found"));
    let dir = unique_test_dir("patches_refused");
    install_on_disk(&dir, &builds[0]);

    // What an interrupted update downloaded is not lost, although it looks for the
    // patch each time.
    gog.answer_chunk(&a.new[2], RouteAction::Stall);
    let (tx, mut rx) = watch::channel(DownloadProgress::default());
    let result = update_with(&gog, &dir, false, Some(tx), async move {
        let two = |p: &DownloadProgress| p.chunks_total == 3 && p.chunks_completed == 2;
        let _ = rx.wait_for(two).await;
    })
    .await;
    assert!(matches!(result, Err(NebulaError::Cancelled)), "{result:?}");
    assert_still_old(&dir, &[&a]);

    gog.answer_chunk(&a.new[2], RouteAction::Serve);
    update(&gog, &dir).await.unwrap();

    assert_updated(&dir, &[&a]);
    assert_eq!(gog.requests_for_chunk(&a.new[0]), 1);
    assert_eq!(gog.requests_for_chunk(&a.new[1]), 1);
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_cancelled_patch_leaves_the_game_as_it_was() {
    let a = changed("a", 0, 20_000);
    let patch = a.patch();
    let builds = [old_build(&[&a]), new_build(&[&a])];
    let gog = FakeGog::start_with_patches(&builds, std::slice::from_ref(&patch)).await;
    let dir = unique_test_dir("patches_cancel");
    install_on_disk(&dir, &builds[0]);
    let (tx, mut rx) = watch::channel(DownloadProgress::default());

    let result = update_with(&gog, &dir, false, Some(tx), async move {
        let _ = rx.wait_for(|p| p.chunks_completed == 1).await;
    })
    .await;

    assert!(matches!(result, Err(NebulaError::Cancelled)), "{result:?}");
    assert_still_old(&dir, &[&a]);

    // Goes on from there.
    update(&gog, &dir).await.unwrap();
    assert_updated(&dir, &[&a]);
    assert_eq!(gog.patch_requests(), patch.delta.len());
    assert_eq!(gog.chunk_requests().len(), 0);
    let _ = fs::remove_dir_all(&dir);
}

/// A patched file needs room beside the old one.
#[tokio::test]
async fn test_files_without_room_for_a_copy_are_updated_without_patch() {
    let (large, small) = (changed("large", 0, 40_000), changed("small", 10, 10_000));
    let both = [&large, &small];
    let builds = [old_build(&both), new_build(&both)];
    let (large_patch, small_patch) = (large.patch().packed_size(), small.patch().packed_size());
    let all_patched = large_patch + small_patch;
    let small_patched = packed_size(&large.new) + small_patch;
    let chunks = packed_size(&large.new) + packed_size(&small.new);
    let enough = all_patched + large.size();
    // Packed chunks take about 60% of the room of the file.
    let enough_for_small = small_patched + small.size();
    assert!(enough_for_small < enough);
    let cases = [
        (enough, all_patched),
        (enough - 1, small_patched),
        (enough_for_small, small_patched),
    ];
    for (free, expected) in cases {
        let gog = FakeGog::start_with_patches(&builds, &[large.patch(), small.patch()]).await;
        let dir = unique_test_dir("patches_room");
        install_on_disk(&dir, &builds[0]);
        set_free_space(&dir, free);
        let size = estimate(&gog, &dir).await.unwrap().unwrap();
        assert_eq!(size.download, expected, "{free} free");

        let summary = update(&gog, &dir).await.unwrap();

        assert_updated(&dir, &both);
        assert_eq!(summary.bytes_downloaded, expected, "{free} free");
        let _ = fs::remove_dir_all(&dir);
    }

    // Without any room, in place. That downloads the chunks.
    let gog = FakeGog::start_with_patches(&builds, &[large.patch(), small.patch()]).await;
    let dir = unique_test_dir("patches_in_place");
    install_on_disk(&dir, &builds[0]);
    set_free_space(&dir, 10);
    let result = update(&gog, &dir).await;
    let Err(NebulaError::NoRoomToDownloadFirst { download, .. }) = result else {
        panic!("{result:?}");
    };
    assert_eq!(download, chunks);
    update_with(&gog, &dir, true, None, std::future::pending())
        .await
        .unwrap();
    assert_updated(&dir, &both);
    assert_eq!(gog.patch_requests(), 0);
    let _ = fs::remove_dir_all(&dir);
}

/// As after a power cut while the update was installed.
#[tokio::test]
async fn test_interrupted_update_goes_on_with_the_patches_that_are_left() {
    let (a, b) = (changed("a", 0, 20_000), changed("b", 10, 10_000));
    let both = [&a, &b];
    let builds = [old_build(&both), new_build(&both)];
    let gog = FakeGog::start_with_patches(&builds, &[a.patch(), b.patch()]).await;
    let dir = unique_test_dir("patches_interrupted");
    install_on_disk(&dir, &builds[0]);
    fs::write(dir.join("a"), a.new.concat()).unwrap();
    fs::create_dir(dir.join(".nebula-update")).unwrap();
    fs::write(dir.join(".nebula-update/patched"), b"half of b").unwrap();
    mark_update_unfinished(&dir).unwrap();

    let summary = update(&gog, &dir).await.unwrap();

    assert_updated(&dir, &both);
    assert_eq!(summary.bytes_downloaded, b.patch().packed_size());
    let _ = fs::remove_dir_all(&dir);
}

/// GOG gives a file of one chunk no checksum of its own.
#[tokio::test]
async fn test_file_of_one_chunk_is_patched() {
    let mut a = changed("a", 0, 20_000);
    a.old.truncate(1);
    a.new.truncate(1);
    let builds = [old_build(&[&a]), new_build(&[&a])];
    let gog = FakeGog::start_with_patches(&builds, &[a.patch()]).await;
    let dir = unique_test_dir("patches_one_chunk");
    install_on_disk(&dir, &builds[0]);
    let size = estimate(&gog, &dir).await.unwrap().unwrap();

    let summary = update(&gog, &dir).await.unwrap();

    assert_updated(&dir, &[&a]);
    assert_eq!(size.download, a.patch().packed_size());
    assert_eq!(summary.bytes_downloaded, size.download);
    assert_eq!(gog.chunk_requests().len(), 0);
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_failed_patch_without_its_chunks_is_an_unfinished_update() {
    let a = changed("a", 0, 20_000);
    let bad = Patch {
        delta: vec![b"nonsense".to_vec()],
        ..a.patch()
    };
    let builds = [old_build(&[&a]), new_build(&[&a])];
    let gog = FakeGog::start_with_patches(&builds, &[bad]).await;
    let dir = unique_test_dir("patches_wrong_offline");
    install_on_disk(&dir, &builds[0]);
    gog.answer_chunk(&a.new[1], RouteAction::Status("404 Not Found"));

    assert!(update(&gog, &dir).await.is_err());
    assert!(update_is_unfinished(&dir));
    let record = load_install_record(&dir).unwrap().unwrap();
    assert_eq!(record.build_id, "100");

    gog.answer_chunk(&a.new[1], RouteAction::Serve);
    update(&gog, &dir).await.unwrap();
    assert_updated(&dir, &[&a]);
    let _ = fs::remove_dir_all(&dir);
}

/// The chunks can need much more room than the patches that GOG did not give.
#[tokio::test]
async fn test_room_is_checked_again_if_gog_refuses_the_patch() {
    // Random bytes, so that the chunks are larger than the file.
    let mut a = changed("a", 0, 20_000);
    a.new = (0..3).map(|i| random_bytes(i, 20_000)).collect();
    let mut patch = a.patch();
    patch.delta = vec![b"small".to_vec()];
    let builds = [old_build(&[&a]), new_build(&[&a])];
    let gog = FakeGog::start_with_patches(&builds, std::slice::from_ref(&patch)).await;
    gog.answer_patch(&patch, RouteAction::Status("404 Not Found"));
    let dir = unique_test_dir("patches_refused_room");
    install_on_disk(&dir, &builds[0]);
    let free = patch.packed_size() + a.size();
    assert!(free < packed_size(&a.new));
    set_free_space(&dir, free);

    let result = update(&gog, &dir).await;
    assert!(
        matches!(result, Err(NebulaError::NoRoomToDownloadFirst { .. })),
        "{result:?}"
    );
    assert_still_old(&dir, &[&a]);
    assert_eq!(gog.chunk_requests().len(), 0);

    update_with(&gog, &dir, true, None, std::future::pending())
        .await
        .unwrap();
    assert_updated(&dir, &[&a]);
    let _ = fs::remove_dir_all(&dir);
}

/// Patching an empty file takes no room beside it, so there is always room for that.
#[tokio::test]
async fn test_update_in_place_uses_no_patches() {
    let a = changed("a", 0, 20_000);
    let builds = [old_build(&[&a]), new_build(&[&a])];
    let for_empty_file = Patch {
        old: Vec::new(),
        delta: vec![b"small".to_vec()],
        ..a.patch()
    };
    let gog = FakeGog::start_with_patches(&builds, &[for_empty_file]).await;
    let dir = unique_test_dir("patches_empty_file");
    install_on_disk(&dir, &builds[0]);
    fs::write(dir.join("a"), b"").unwrap();
    set_free_space(&dir, a.size());

    update_with(&gog, &dir, true, None, std::future::pending())
        .await
        .unwrap();

    assert_updated(&dir, &[&a]);
    let _ = fs::remove_dir_all(&dir);
}

/// Something else can fill the disk during the download.
#[tokio::test]
async fn test_downloaded_patches_wait_for_room_to_install_them() {
    let (a, b) = (changed("a", 0, 20_000), changed("b", 10, 10_000));
    let both = [&a, &b];
    let builds = [old_build(&both), new_build(&both)];
    let gog = FakeGog::start_with_patches(&builds, &[a.patch()]).await;
    let dir = unique_test_dir("patches_wait");
    install_on_disk(&dir, &builds[0]);
    let needed = a.size();
    let filled = dir.clone();
    gog.on_chunk(move || set_free_space(&filled, needed - 1));
    update(&gog, &dir).await.unwrap_err();
    assert_still_old(&dir, &both);
    let requests = || (gog.chunk_requests().len(), gog.patch_requests());
    let downloaded = requests();

    let size = estimate(&gog, &dir).await.unwrap().unwrap();
    assert!(size.is_downloaded);
    assert_eq!(size.download, a.patch().packed_size() + packed_size(&b.new));
    for in_place in [false, true] {
        let result = update_with(&gog, &dir, in_place, None, std::future::pending()).await;
        let Err(NebulaError::InsufficientSpace { required, .. }) = result else {
            panic!("in place: {in_place}: {result:?}");
        };
        assert_eq!(required, needed);
    }

    set_free_space(&dir, needed);
    update(&gog, &dir).await.unwrap();
    assert_updated(&dir, &both);
    assert_eq!(requests(), downloaded);
    let _ = fs::remove_dir_all(&dir);
}

/// A full disk is not a reason to download the chunks, which are larger.
#[tokio::test]
async fn test_patch_that_cannot_be_stored_stops_the_update() {
    let a = changed("a", 0, 20_000);
    let builds = [old_build(&[&a]), new_build(&[&a])];
    let gog = FakeGog::start_with_patches(&builds, &[a.patch()]).await;
    let dir = unique_test_dir("patches_not_stored");
    install_on_disk(&dir, &builds[0]);
    let staging = dir.join(".nebula-update");
    fs::create_dir(&staging).unwrap();
    fs::set_permissions(&staging, fs::Permissions::from_mode(0o555)).unwrap();

    let result = update(&gog, &dir).await;

    fs::set_permissions(&staging, fs::Permissions::from_mode(0o755)).unwrap();
    assert!(matches!(result, Err(NebulaError::Io(_))), "{result:?}");
    assert_eq!(gog.chunk_requests().len(), 0);
    assert_still_old(&dir, &[&a]);
    update(&gog, &dir).await.unwrap();
    assert_updated(&dir, &[&a]);
    let _ = fs::remove_dir_all(&dir);
}

/// Chunks of an update without patches are kept in case GOG refuses the patches
/// again, but not if the patches need their room.
#[tokio::test]
async fn test_chunks_make_room_for_the_patches() {
    let files = [
        changed("a", 0, 20_000),
        changed("b", 10, 20_000),
        changed("c", 20, 20_000),
    ];
    let files: Vec<_> = files.iter().collect();
    let builds = [old_build(&files), new_build(&files)];
    let patches: Vec<_> = files.iter().map(|file| file.patch()).collect();
    // The patches have a chunk in common.
    let deltas = patches.iter().flat_map(|patch| &patch.delta);
    let different: HashMap<_, _> = deltas
        .map(|raw| make_chunk(raw).0)
        .map(|chunk| (chunk.compressed_md5, chunk.compressed_size))
        .collect();
    let size_of_patches: u64 = different.values().sum();
    for (free, are_kept) in [(size_of_patches, true), (size_of_patches - 1, false)] {
        let gog = FakeGog::start_with_patches(&builds, &patches).await;
        let dir = unique_test_dir("patches_need_room");
        install_on_disk(&dir, &builds[0]);
        gog.answer_patch(&patches[0], RouteAction::Status("404 Not Found"));
        gog.answer_chunk(&files[2].new[2], RouteAction::Stall);
        let (tx, mut rx) = watch::channel(DownloadProgress::default());
        let result = update_with(&gog, &dir, false, Some(tx), async move {
            let _ = rx.wait_for(|p| p.chunks_completed == 8).await;
        })
        .await;
        assert!(matches!(result, Err(NebulaError::Cancelled)), "{result:?}");
        let staging = Staging::new(&dir);
        let chunk = make_chunk(&files[0].new[0]).0;
        assert!(staging.has(&chunk));

        gog.answer_patch(&patches[0], RouteAction::Serve);
        set_free_space(&dir, free);
        let (tx, mut rx) = watch::channel(DownloadProgress::default());
        let result = update_with(&gog, &dir, false, Some(tx), async move {
            let _ = rx.wait_for(|p| p.chunks_completed == 1).await;
        })
        .await;
        assert!(matches!(result, Err(NebulaError::Cancelled)), "{result:?}");
        assert_eq!(staging.has(&chunk), are_kept, "{free} free");

        set_free_space(&dir, 1_000_000);
        update(&gog, &dir).await.unwrap();
        assert_updated(&dir, &files);
        let _ = fs::remove_dir_all(&dir);
    }
}

#[tokio::test]
async fn test_room_to_patch_a_file_that_changes_its_size() {
    let (mut grown, mut shrunk) = (changed("grown", 0, 20_000), changed("shrunk", 10, 20_000));
    grown.new.push(noise(20, 20_000));
    shrunk.new.pop();
    for file in [&grown, &shrunk] {
        let builds = [old_build(&[file]), new_build(&[file])];
        let patch = file.patch().packed_size();
        let enough = patch + file.size();
        for (free, expected) in [(enough, patch), (enough - 1, packed_size(&file.new))] {
            let gog = FakeGog::start_with_patches(&builds, &[file.patch()]).await;
            let dir = unique_test_dir("patches_resized");
            install_on_disk(&dir, &builds[0]);
            set_free_space(&dir, free);
            let size = estimate(&gog, &dir).await.unwrap().unwrap();
            assert_eq!(size.download, expected, "{}: {free} free", file.path);

            let summary = update(&gog, &dir).await.unwrap();

            assert_updated(&dir, &[file]);
            assert_eq!(summary.bytes_downloaded, expected, "{}", file.path);
            let _ = fs::remove_dir_all(&dir);
        }
    }
}

#[tokio::test]
async fn test_chunks_are_downloaded_if_gog_refuses_the_link_to_the_patch() {
    let a = changed("a", 0, 20_000);
    let builds = [old_build(&[&a]), new_build(&[&a])];
    let gog = FakeGog::start_with_patches(&builds, &[a.patch()]).await;
    gog.answer_path(&patch_link_path(), RouteAction::Status("403 Forbidden"));
    let dir = unique_test_dir("patches_link_refused");
    install_on_disk(&dir, &builds[0]);

    update(&gog, &dir).await.unwrap();

    assert_updated(&dir, &[&a]);
    assert_eq!(gog.patch_requests(), 0);
    assert_eq!(gog.chunk_requests().len(), a.new.len());
    let _ = fs::remove_dir_all(&dir);
}
