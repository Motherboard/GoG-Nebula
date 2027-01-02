//! Windows ignores upper and lower case in paths, so for a Windows game two
//! spellings of a path are the same file or folder.

use std::collections::HashSet;
use std::fs;
use std::path::Path;

use super::small_files::{add_build, add_depot, fake_gog, Routes, DLC, GAME};
use crate::config::{AppConfig, GameOs};
use crate::downloader::delta::plan_delta_async;
use crate::downloader::fs_safety::remove_obsolete_files;
use crate::downloader::patch::Patches;
use crate::downloader::test_support::{mock_owned_cache, mock_tokens, unique_test_dir};
use crate::downloader::{
    install_game, update_game, verify_game, ConcurrencyMode, DownloadOptions, InstallSummary,
    ProgressReporter, UpdateOptions,
};
use crate::library::LibraryClient;

async fn install(client: &LibraryClient, config: &mut AppConfig, dir: &Path) -> InstallSummary {
    let mut cache = mock_owned_cache(GAME.parse().unwrap(), "Stub", "stub", GameOs::Windows);
    cache.owned_ids.push(DLC.parse().unwrap());
    let options = DownloadOptions {
        os: GameOs::Windows,
        lang: "en-US".into(),
        include_dlcs: true,
        concurrency: ConcurrencyMode::Fixed(1),
        in_place: false,
    };
    let config_path = dir.join("config.toml");
    let (tokens, container) = (mock_tokens(), dir.join("game"));
    let never = std::future::pending();
    let done = install_game(
        config,
        &config_path,
        client,
        &cache,
        &tokens,
        None,
        GAME,
        Some(&container),
        options,
        None,
        never,
    );
    done.await.unwrap()
}

/// Every file below `dir`, except Nebula's own.
fn names(dir: &Path) -> Vec<String> {
    let mut names = Vec::new();
    for entry in fs::read_dir(dir).unwrap().map(Result::unwrap) {
        let name = entry.file_name().into_string().unwrap();
        if entry.path().is_dir() {
            names.extend(
                self::names(&entry.path())
                    .iter()
                    .map(|n| format!("{name}/{n}")),
            );
        } else if !["nebula-install.json", ".nebula.lock"].contains(&&*name) {
            names.push(name);
        }
    }
    names.sort();
    names
}

#[tokio::test]
async fn test_folders_that_differ_only_in_case_become_one() {
    let dir = unique_test_dir("case_folders");
    let mut routes = Routes::new();
    let game = [
        ("Localization\\English.pak", 0, "base"),
        ("Game.exe", 4, "exe"),
    ];
    let game = add_depot(&mut routes, GAME, "baseexe", &game);
    let dlc = [("localization\\English_DLC2.pak", 0, "more")];
    let dlc = add_depot(&mut routes, DLC, "more", &dlc);
    add_build(&mut routes, "b1", vec![game, dlc]);
    let (client, _) = fake_gog(routes, &["b1"]).await;

    let game = install(&client, &mut AppConfig::default_for_host(), &dir).await;

    let expected = [
        "Game.exe",
        "Localization/English.pak",
        "Localization/English_DLC2.pak",
    ];
    assert_eq!(names(&game.install_dir), expected);
}

#[tokio::test]
async fn test_update_keeps_the_spelling_that_is_installed() {
    let dir = unique_test_dir("case_update");
    let mut routes = Routes::new();
    let old = [("Bin\\Game.exe", 0, "old"), ("Bin\\same.dll", 3, "same")];
    let old = add_depot(&mut routes, GAME, "oldsame", &old);
    let new = [("bin\\game.exe", 0, "new"), ("bin\\Same.dll", 3, "same")];
    let new = add_depot(&mut routes, GAME, "newsame", &new);
    add_build(&mut routes, "b1", vec![old]);
    add_build(&mut routes, "b2", vec![new]);
    let (before, _) = fake_gog(routes.clone(), &["b1"]).await;
    let (after, _) = fake_gog(routes, &["b2", "b1"]).await;
    let mut config = AppConfig::default_for_host();
    let game = install(&before, &mut config, &dir).await;
    fs::write(game.install_dir.join("Bin/player.sav"), "mine").unwrap();

    let owned = HashSet::from([GAME.parse().unwrap()]);
    let (tokens, options) = (mock_tokens(), UpdateOptions::default());
    let never = std::future::pending();
    let done = update_game(
        &config, "stub", &after, &owned, &tokens, None, options, None, never,
    );
    let done = done.await.unwrap();

    let expected = ["Bin/Game.exe", "Bin/player.sav", "Bin/same.dll"];
    assert_eq!(names(&game.install_dir), expected);
    // The saved launch path still works, and starts the new version.
    assert_eq!(fs::read(&game.exe).unwrap(), b"new");
    assert_eq!((done.files_removed, done.bytes_reused), (0, 4));

    // Verify knows these files too, and downloads no second copy.
    let (never, mode) = (std::future::pending(), ConcurrencyMode::Fixed(1));
    let checked = verify_game(
        &config, "stub", &after, &owned, &tokens, None, mode, None, never,
    );
    assert_eq!(checked.await.unwrap().bytes_downloaded, 0);
    assert_eq!(names(&game.install_dir), expected);
}

#[tokio::test]
async fn test_program_is_found_whatever_the_case_in_the_info_file() {
    let dir = unique_test_dir("case_program");
    let mut routes = Routes::new();
    let info = r#"{"playTasks":[{"type":"FileTask","isPrimary":true,"path":"BIN\\game.EXE","workingDir":"BIN"}]}"#;
    let text = format!("{info}exe");
    let files = [
        ("goggame-6001.info", 0, info),
        ("Bin\\Game.exe", info.len(), "exe"),
    ];
    let game = add_depot(&mut routes, GAME, &text, &files);
    add_build(&mut routes, "b1", vec![game]);
    let (client, _) = fake_gog(routes, &["b1"]).await;
    let mut config = AppConfig::default_for_host();

    let game = install(&client, &mut config, &dir).await;

    assert_eq!(game.exe, game.install_dir.join("Bin/Game.exe"));
    let saved = config.get_game("stub").unwrap();
    assert_eq!(saved.working_dir, Some(game.install_dir.join("Bin")));
}

/// What an install looked like when both spellings became folders, after an update.
fn clean_up_both_spellings(dir: &Path) -> usize {
    let old = ["Data/a", "data/b"].map(String::from);
    let new = ["Data/a", "Data/b"].map(String::from);
    remove_obsolete_files(dir, &old, &new)
}

#[test]
fn test_files_of_the_other_spelling_go_with_their_empty_folder() {
    let dir = unique_test_dir("case_leftover");
    for path in ["Data/a", "Data/b", "data/b"] {
        fs::create_dir_all(dir.join(path).parent().unwrap()).unwrap();
        fs::write(dir.join(path), path).unwrap();
    }
    assert_eq!(clean_up_both_spellings(&dir), 1);
    assert_eq!(names(&dir), ["Data/a", "Data/b"]);
    assert!(!dir.join("data").exists());

    // A folder that holds something of the player stays.
    fs::create_dir(dir.join("data")).unwrap();
    fs::write(dir.join("data/b"), "old").unwrap();
    fs::write(dir.join("data/mine.sav"), "mine").unwrap();
    assert_eq!(clean_up_both_spellings(&dir), 1);
    assert_eq!(names(&dir), ["Data/a", "Data/b", "data/mine.sav"]);
}

#[test]
fn test_other_spelling_of_the_same_file_is_not_removed() {
    let dir = unique_test_dir("case_link");
    fs::create_dir(dir.join("Data")).unwrap();
    fs::write(dir.join("Data/a"), "a").unwrap();
    fs::write(dir.join("Data/b"), "b").unwrap();
    std::os::unix::fs::symlink("Data", dir.join("data")).unwrap();

    assert_eq!(clean_up_both_spellings(&dir), 0);

    assert!(dir.join("Data/b").is_file());
}

#[tokio::test]
async fn test_linux_games_keep_names_that_differ_only_in_case() {
    let dir = unique_test_dir("case_linux");
    let item = |path| serde_json::json!({"type": "DepotFile", "path": path});
    let depot = serde_json::json!({"depot": {"items": [item("data/a"), item("Data/a")]}});
    let depots = vec![(GAME.to_string(), serde_json::from_value(depot).unwrap())];
    let mut never = std::future::pending();
    let progress = ProgressReporter::default();

    let plan = plan_delta_async(
        &dir,
        depots,
        GameOs::Linux,
        Patches::default(),
        &progress,
        &mut never,
    )
    .await;

    assert_eq!(plan.unwrap().tracked_relative_paths, ["Data/a", "data/a"]);
}

#[tokio::test]
async fn test_folders_and_links_follow_the_spelling_of_the_files() {
    let dir = unique_test_dir("case_items");
    let items = serde_json::json!([
        {"type": "DepotFile", "path": "Data/a"},
        {"type": "DepotDirectory", "path": "data/Sub"},
        {"type": "DepotLink", "path": "data/l", "target": "a"},
    ]);
    let depot = serde_json::from_value(serde_json::json!({"depot": {"items": items}}));
    let depots = vec![(GAME.to_string(), depot.unwrap())];
    let mut never = std::future::pending();
    let progress = ProgressReporter::default();

    let plan = plan_delta_async(
        &dir,
        depots,
        GameOs::Windows,
        Patches::default(),
        &progress,
        &mut never,
    )
    .await;

    let plan = plan.unwrap();
    assert_eq!(plan.directories, [Path::new("Data/Sub")]);
    assert_eq!(plan.tracked_relative_paths, ["Data/a", "Data/l"]);
}
