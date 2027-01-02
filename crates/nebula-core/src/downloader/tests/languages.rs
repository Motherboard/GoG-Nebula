//! GOG labels the same language `en` in some builds and `en-US` in others.

use std::collections::HashSet;
use std::path::Path;

use serde_json::{json, Value};

use super::small_files::{add_build, add_depot, fake_gog, Routes, DLC, GAME};
use crate::config::{AppConfig, GameOs};
use crate::downloader::test_support::{mock_owned_cache, mock_tokens, unique_test_dir};
use crate::downloader::{
    install_game, update_game, verify_game, ConcurrencyMode, DownloadOptions, InstallSummary,
    UpdateOptions,
};
use crate::error::NebulaError;
use crate::library::LibraryClient;

/// A build with a part for every language, and the game itself for `language`.
fn add_labelled_build(routes: &mut Routes, id: &str, language: &str) {
    let common = add_depot(routes, GAME, "readme", &[("readme.txt", 0, "readme")]);
    let mut game: Value = add_depot(routes, GAME, "program", &[("game.exe", 0, "program")]);
    game["languages"] = json!([language]);
    add_build(routes, id, vec![common, game]);
}

async fn install(
    client: &LibraryClient,
    config: &mut AppConfig,
    dir: &Path,
    lang: &str,
) -> Result<InstallSummary, NebulaError> {
    let options = DownloadOptions {
        os: GameOs::Windows,
        lang: lang.into(),
        include_dlcs: true,
        concurrency: ConcurrencyMode::Fixed(1),
        in_place: false,
    };
    let mut cache = mock_owned_cache(GAME.parse().unwrap(), "Stub", "stub", GameOs::Windows);
    cache.owned_ids.push(DLC.parse().unwrap());
    install_game(
        config,
        &dir.join("config.toml"),
        client,
        &cache,
        &mock_tokens(),
        None,
        GAME,
        Some(&dir.join("game")),
        options,
        None,
        std::future::pending(),
    )
    .await
}

async fn update(client: &LibraryClient, config: &AppConfig) -> Result<InstallSummary, NebulaError> {
    update_game(
        config,
        "stub",
        client,
        &HashSet::from([GAME.parse().unwrap()]),
        &mock_tokens(),
        None,
        UpdateOptions::default(),
        None,
        std::future::pending(),
    )
    .await
}

#[tokio::test]
async fn test_game_labelled_with_a_short_code_is_installed_completely() {
    let dir = unique_test_dir("language_install");
    let mut routes = Routes::new();
    add_labelled_build(&mut routes, "b1", "en");
    let (client, _) = fake_gog(routes, &["b1"]).await;

    let done = install(&client, &mut AppConfig::default_for_host(), &dir, "en-US").await;

    let game = done.unwrap().install_dir;
    assert!(game.join("readme.txt").is_file());
    assert!(game.join("game.exe").is_file());
}

#[tokio::test]
async fn test_repair_finds_the_files_of_a_short_code() {
    let dir = unique_test_dir("language_repair");
    let mut config = AppConfig::default_for_host();
    let mut routes = Routes::new();
    add_labelled_build(&mut routes, "b1", "en");
    let (client, _) = fake_gog(routes, &["b1"]).await;
    let game = install(&client, &mut config, &dir, "en-US").await.unwrap();
    let exe = game.install_dir.join("game.exe");
    std::fs::remove_file(&exe).unwrap();

    let owned = HashSet::from([GAME.parse().unwrap()]);
    let mode = ConcurrencyMode::Fixed(1);
    let never = std::future::pending();
    let tokens = mock_tokens();
    let done = verify_game(
        &config, "stub", &client, &owned, &tokens, None, mode, None, never,
    );
    done.await.unwrap();

    assert_eq!(std::fs::read(exe).unwrap(), b"program");
}

#[tokio::test]
async fn test_dlc_in_another_language_does_not_block_the_game() {
    let dir = unique_test_dir("language_dlc");
    let mut routes = Routes::new();
    let game = add_depot(&mut routes, GAME, "program", &[("game.exe", 0, "program")]);
    let mut dlc = add_depot(&mut routes, DLC, "voices", &[("voices.pak", 0, "voices")]);
    dlc["languages"] = json!(["fr-FR"]);
    add_build(&mut routes, "b1", vec![game, dlc]);
    let (client, _) = fake_gog(routes, &["b1"]).await;
    let mut config = AppConfig::default_for_host();

    let game = install(&client, &mut config, &dir, "en-US").await.unwrap();

    assert!(game.install_dir.join("game.exe").is_file());
    assert!(!game.install_dir.join("voices.pak").exists());
}

#[tokio::test]
async fn test_update_keeps_the_game_when_its_label_changes() {
    let dir = unique_test_dir("language_update");
    let mut config = AppConfig::default_for_host();
    let mut routes = Routes::new();
    add_labelled_build(&mut routes, "b1", "en-US");
    add_labelled_build(&mut routes, "b2", "en");
    let (old, _) = fake_gog(routes.clone(), &["b1"]).await;
    let (new, _) = fake_gog(routes, &["b2", "b1"]).await;
    let game = install(&old, &mut config, &dir, "en-US").await.unwrap();

    let done = update(&new, &config).await.unwrap();

    assert_eq!(done.version_name, "b2");
    assert_eq!(done.files_removed, 0);
    assert!(game.install_dir.join("game.exe").is_file());
}

#[tokio::test]
async fn test_language_the_game_does_not_have_is_an_error_and_changes_nothing() {
    let dir = unique_test_dir("language_missing");
    let mut config = AppConfig::default_for_host();
    let mut routes = Routes::new();
    add_labelled_build(&mut routes, "b1", "en-US");
    add_labelled_build(&mut routes, "b2", "fr-FR");
    let (old, _) = fake_gog(routes.clone(), &["b1"]).await;
    let (new, _) = fake_gog(routes, &["b2", "b1"]).await;

    let err = install(&old, &mut config, &dir, "de-DE").await.unwrap_err();
    assert!(err.to_string().contains("de-DE"), "{err}");
    assert!(err.to_string().contains("en-US"), "{err}");
    assert!(!dir.join("game").exists());

    let game = install(&old, &mut config, &dir, "en-US").await.unwrap();
    let err = update(&new, &config).await.unwrap_err();
    assert!(err.to_string().contains("fr-FR"), "{err}");
    assert!(game.install_dir.join("game.exe").is_file());
}
