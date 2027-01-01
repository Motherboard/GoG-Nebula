use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn unique_test_dir(prefix: &str) -> PathBuf {
    let id = COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "gog_nebula_cli_{prefix}_{}_{id}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// Makes `dir` a GOG game folder: `add` accepts only games with GOG metadata.
fn write_gog_info(dir: &Path, gog_id: &str, name: &str) {
    std::fs::write(
        dir.join(format!("goggame-{gog_id}.info")),
        format!(r#"{{"gameId":"{gog_id}","rootGameId":"{gog_id}","name":"{name}"}}"#),
    )
    .unwrap();
}

/// Signs `dir`'s config in (offline: expired tokens) with a library cache of the
/// same account owning `owned`: `add` accepts only games the account owns.
fn sign_in_owning(dir: &Path, owned: &[u64]) {
    std::fs::write(
        dir.join("auth.json"),
        r#"{"user_id":"111","username":"u","access_token":"a","refresh_token":"r","expires_at":0}"#,
    )
    .unwrap();
    let cache = nebula_core::library::LibraryCache {
        synced_at: 1,
        user_id: Some("111".into()),
        games: Vec::new(),
        owned_ids: owned.to_vec(),
    };
    nebula_core::library::save_library_cache_atomic(&dir.join("library_cache.json"), &cache)
        .unwrap();
}

fn cli() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_gog-nebula"));
    // The tests must not change the power profile of this computer.
    command.env("DBUS_SYSTEM_BUS_ADDRESS", "unix:path=/nonexistent");
    command
}

#[test]
fn test_cli_games_add_status_and_offline_play() {
    let dir = unique_test_dir("smoke");
    let script = dir.join("stub.sh");
    std::fs::write(&script, "exit 0\n").unwrap();
    write_gog_info(&dir, "1000000001", "Stub");

    // 1. `games` creates config.toml, without any game
    let out = cli()
        .args(["--config-dir", dir.to_str().unwrap(), "games"])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("No games configured"), "stdout: {stdout}");
    assert!(dir.join("config.toml").is_file());

    // 2. `status` prints Not logged in cleanly
    let out = cli()
        .args(["--config-dir", dir.to_str().unwrap(), "status"])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("Not logged in"), "stdout: {stdout}");

    // 3. `add` adds a game the signed-in account owns
    sign_in_owning(&dir, &[1000000001]);
    let out = cli()
        .args([
            "--config-dir",
            dir.to_str().unwrap(),
            "add",
            "--slug",
            "stub",
            "--name",
            "Stub",
            "--exe",
            script.to_str().unwrap(),
            "--prefix",
            dir.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    // 4. `games` lists it
    let out = cli()
        .args(["--config-dir", dir.to_str().unwrap(), "games"])
        .output()
        .unwrap();
    assert!(out.status.success());
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.starts_with("stub\tStub"), "stdout: {stdout}");

    // 5. Switch runner.umu_path to /bin/sh and run `play stub --offline`
    let cfg_path = dir.join("config.toml");
    let raw = std::fs::read_to_string(&cfg_path).unwrap();
    let updated = raw
        .lines()
        .map(|line| {
            if line.starts_with("umu_path =") {
                "umu_path = \"/bin/sh\"".to_string()
            } else {
                line.to_string()
            }
        })
        .collect::<Vec<_>>()
        .join("\n");
    std::fs::write(&cfg_path, updated).unwrap();

    let out = cli()
        .args([
            "--config-dir",
            dir.to_str().unwrap(),
            "play",
            "stub",
            "--offline",
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    // 6. `play unknown_slug` fails with error mentioning unknown_slug
    let out = cli()
        .args([
            "--config-dir",
            dir.to_str().unwrap(),
            "play",
            "unknown_slug",
        ])
        .output()
        .unwrap();
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("unknown_slug"), "stderr: {stderr}");

    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(unix)]
#[test]
fn test_cli_plays_with_the_installed_umu_or_says_that_it_is_missing() {
    use std::os::unix::fs::PermissionsExt;

    let dir = unique_test_dir("installed_umu");
    let exe = dir.join("game.exe");
    std::fs::write(&exe, "").unwrap();
    let bin = dir.join("bin");
    std::fs::create_dir_all(&bin).unwrap();
    let run = |args: &[&str]| {
        cli()
            .env("PATH", &bin)
            .env("HOME", &dir)
            .args(["--config-dir", dir.to_str().unwrap()])
            .args(args)
            .output()
            .unwrap()
    };
    // The first start writes new settings.
    assert!(run(&["games"]).status.success());
    let cfg_path = dir.join("config.toml");
    let mut settings = std::fs::read_to_string(&cfg_path).unwrap();
    settings.push_str(&format!(
        "\n[games.stub]\nname = 'Stub'\nos = 'windows'\nexe = '{}'\nprefix = '{}'\n",
        exe.display(),
        dir.display()
    ));
    std::fs::write(&cfg_path, settings).unwrap();

    let out = run(&["play", "stub", "--offline"]);
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("umu-run was not found. It starts Windows games: install umu-launcher 1.4 or newer, or set its path in the settings"),
        "stderr: {stderr}"
    );

    let umu = bin.join("umu-run");
    std::fs::write(&umu, "#!/bin/sh\necho \"umu got $1\"\n").unwrap();
    std::fs::set_permissions(&umu, std::fs::Permissions::from_mode(0o755)).unwrap();
    let out = run(&["play", "stub", "--offline"]);
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        stdout.contains(&format!("umu got {}", exe.display())),
        "stdout: {stdout}, stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_cli_add_rejects_missing_exe_and_prefix_without_mutating_config() {
    let dir = unique_test_dir("add_validate");
    nebula_core::config::AppConfig::load_or_init(&dir.join("config.toml")).unwrap();
    let valid_exe = dir.join("valid.exe");
    std::fs::write(&valid_exe, b"stub").unwrap();
    write_gog_info(&dir, "1000000002", "Valid");
    sign_in_owning(&dir, &[1000000002]);
    let missing_exe = dir.join("does_not_exist.exe");
    let missing_prefix = dir.join("does_not_exist_prefix");

    // Missing exe must fail and not write bad_exe to config.toml
    let out = cli()
        .args([
            "--config-dir",
            dir.to_str().unwrap(),
            "add",
            "--slug",
            "bad_exe",
            "--name",
            "Bad Exe",
            "--exe",
            missing_exe.to_str().unwrap(),
            "--prefix",
            dir.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(!out.status.success(), "expected failure for missing exe");
    let raw = std::fs::read_to_string(dir.join("config.toml")).unwrap();
    assert!(!raw.contains("bad_exe"), "config.toml was mutated: {raw}");

    // Missing prefix must fail and not write bad_prefix to config.toml
    let out = cli()
        .args([
            "--config-dir",
            dir.to_str().unwrap(),
            "add",
            "--slug",
            "bad_prefix",
            "--name",
            "Bad Prefix",
            "--exe",
            valid_exe.to_str().unwrap(),
            "--prefix",
            missing_prefix.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(!out.status.success(), "expected failure for missing prefix");
    let raw = std::fs::read_to_string(dir.join("config.toml")).unwrap();
    assert!(
        !raw.contains("bad_prefix"),
        "config.toml was mutated: {raw}"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_cli_library_reads_cache_filters_search_and_installed() {
    let dir = unique_test_dir("library_cli");
    let cache_json = r#"{
        "synced_at": 1700000000,
        "games": [
            {
                "id": 1456460669,
                "title": "Baldur's Gate 3",
                "slug": "baldurs_gate_3",
                "image": null,
                "works_on": {"Windows": true, "Mac": true, "Linux": false},
                "dlc_count": 2
            },
            {
                "id": 1207658924,
                "title": "Hollow Knight",
                "slug": "hollow_knight",
                "image": null,
                "works_on": {"Windows": true, "Mac": true, "Linux": true},
                "dlc_count": 0
            }
        ],
        "owned_ids": [1456460669, 1207658924]
    }"#;
    std::fs::write(dir.join("library_cache.json"), cache_json).unwrap();
    std::fs::write(
        dir.join("config.toml"),
        "[runner]\numu_path = 'u'\nproton_path = 'p'\ninstall_root = '/tmp'\n\
         [games.bg3]\nname = 'BG3'\ngog_id = '1456460669'\nexe = 'bg3.exe'\n",
    )
    .unwrap();

    // 1. `library` prints both games and marks BG3 as installed (from config.toml)
    let out = cli()
        .args(["--config-dir", dir.to_str().unwrap(), "library"])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        stdout.contains("Baldur's Gate 3") && stdout.contains("[installed]"),
        "stdout: {stdout}"
    );
    assert!(stdout.contains("Hollow Knight"), "stdout: {stdout}");

    // 2. `library --search hollow` prints only Hollow Knight
    let out = cli()
        .args([
            "--config-dir",
            dir.to_str().unwrap(),
            "library",
            "--search",
            "hollow",
        ])
        .output()
        .unwrap();
    assert!(out.status.success());
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        stdout.contains("Hollow Knight") && !stdout.contains("Baldur's Gate 3"),
        "stdout: {stdout}"
    );

    // 3. `library --installed` prints only BG3
    let out = cli()
        .args([
            "--config-dir",
            dir.to_str().unwrap(),
            "library",
            "--installed",
        ])
        .output()
        .unwrap();
    assert!(out.status.success());
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        stdout.contains("Baldur's Gate 3") && !stdout.contains("Hollow Knight"),
        "stdout: {stdout}"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_cli_add_preserves_existing_env_and_metadata_on_update() {
    let dir = unique_test_dir("add_preserve");
    let exe1 = dir.join("game1.exe");
    let exe2 = dir.join("game2.exe");
    std::fs::write(&exe1, b"stub1").unwrap();
    std::fs::write(&exe2, b"stub2").unwrap();
    write_gog_info(&dir, "12345", "Stub");
    sign_in_owning(&dir, &[12345]);

    let out = cli()
        .args([
            "--config-dir",
            dir.to_str().unwrap(),
            "add",
            "--slug",
            "stub",
            "--name",
            "Stub One",
            "--exe",
            exe1.to_str().unwrap(),
            "--prefix",
            dir.to_str().unwrap(),
            "--working-dir",
            dir.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    // Customize env, os, and install_dir directly in config.toml
    let cfg_path = dir.join("config.toml");
    let mut cfg = nebula_core::config::AppConfig::load_or_init(&cfg_path).unwrap();
    let g = cfg.games.get_mut("stub").unwrap();
    g.env.insert("MANGOHUD".into(), "1".into());
    g.os = nebula_core::config::GameOs::Linux;
    g.install_dir = Some(dir.clone());
    cfg.save_atomic(&cfg_path).unwrap();

    // Update existing slug via `gog-nebula add` without passing --working-dir
    let out = cli()
        .args([
            "--config-dir",
            dir.to_str().unwrap(),
            "add",
            "--slug",
            "stub",
            "--name",
            "Stub Two",
            "--exe",
            exe2.to_str().unwrap(),
            "--prefix",
            dir.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    let reloaded = nebula_core::config::AppConfig::load_or_init(&cfg_path).unwrap();
    let updated = reloaded.get_game("stub").unwrap();
    assert_eq!(updated.name, "Stub Two");
    assert_eq!(updated.exe, exe2);
    assert_eq!(updated.env.get("MANGOHUD").map(String::as_str), Some("1"));
    assert_eq!(updated.gog_id.as_deref(), Some("12345"));
    assert_eq!(updated.os, nebula_core::config::GameOs::Linux);
    assert_eq!(updated.install_dir.as_deref(), Some(dir.as_path()));
    assert_eq!(updated.working_dir.as_deref(), Some(dir.as_path()));

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_cli_signed_out_error_names_the_login_command() {
    // Core says "not signed in to GOG"; the CLI adds how to sign in.
    let dir = unique_test_dir("signed_out_hint");
    let out = cli()
        .args([
            "--config-dir",
            dir.to_str().unwrap(),
            "library",
            "--refresh",
        ])
        .output()
        .unwrap();
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("not signed in to GOG"), "stderr: {stderr}");
    assert!(stderr.contains("gog-nebula login"), "stderr: {stderr}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_cli_updates_returns_nonzero_when_update_check_fails() {
    let dir = unique_test_dir("updates_fail");
    let exe = dir.join("game.exe");
    std::fs::write(&exe, b"stub").unwrap();
    let cfg_path = dir.join("config.toml");
    let mut cfg = nebula_core::config::AppConfig::default_for_host();
    cfg.games.clear();
    cfg.add_game(
        "nogog".into(),
        nebula_core::config::GameConfig {
            name: "No GOG ID".into(),
            gog_id: None,
            os: nebula_core::config::GameOs::Windows,
            exe,
            prefix: dir.clone(),
            install_dir: Some(dir.clone()),
            working_dir: None,
            use_wayland: None,
            args: vec![],
            env: std::collections::BTreeMap::new(),
        },
    );
    cfg.save_atomic(&cfg_path).unwrap();

    // Explicit `updates nogog` fails because game has no gog_id -> must exit non-zero
    let out = cli()
        .args(["--config-dir", dir.to_str().unwrap(), "updates", "nogog"])
        .output()
        .unwrap();
    assert!(
        !out.status.success(),
        "expected non-zero exit when update check fails"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_cli_add_autodetects_from_exe_and_from_dir() {
    let dir = unique_test_dir("add_autodetect");
    let prefix = dir.join("prefix-bg3");
    let install_dir = prefix.join("drive_c/GOG Games/Baldurs Gate 3");
    let bin_dir = install_dir.join("bin");
    std::fs::create_dir_all(&bin_dir).unwrap();
    let exe = bin_dir.join("bg3_dx11.exe");
    std::fs::write(&exe, b"stub").unwrap();
    std::fs::write(
        install_dir.join("goggame-1456460669.info"),
        r#"{
            "gameId": "1456460669",
            "rootGameId": "1456460669",
            "name": "Baldur's Gate 3",
            "playTasks": [
                {"category": "game", "isPrimary": true, "path": "bin/bg3_dx11.exe", "workingDir": "bin", "type": "FileTask"}
            ]
        }"#,
    )
    .unwrap();

    sign_in_owning(&dir, &[1456460669]);

    // 1. Auto-detect everything from ONLY --exe
    let out = cli()
        .args([
            "--config-dir",
            dir.to_str().unwrap(),
            "add",
            "--exe",
            exe.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "add --exe failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let cfg = nebula_core::config::AppConfig::load_or_init(&dir.join("config.toml")).unwrap();
    let game = cfg
        .get_game("baldurs-gate-3")
        .expect("auto-derived slug missing");
    assert_eq!(game.name, "Baldur's Gate 3");
    assert_eq!(game.gog_id.as_deref(), Some("1456460669"));
    assert_eq!(game.os, nebula_core::config::GameOs::Windows);
    assert_eq!(game.prefix, prefix);
    assert_eq!(game.install_dir.as_deref(), Some(install_dir.as_path()));
    assert_eq!(game.exe, exe);

    // 2. Auto-detect everything (including exe & working_dir) from --dir + custom --slug
    let out = cli()
        .args([
            "--config-dir",
            dir.to_str().unwrap(),
            "add",
            "--dir",
            install_dir.to_str().unwrap(),
            "--slug",
            "bg3_auto",
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "add --dir failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let cfg = nebula_core::config::AppConfig::load_or_init(&dir.join("config.toml")).unwrap();
    assert!(cfg.get_game("baldurs-gate-3").is_ok(), "first game lost");
    let game = cfg.get_game("bg3_auto").expect("custom slug missing");
    assert_eq!(game.name, "Baldur's Gate 3");
    assert_eq!(game.gog_id.as_deref(), Some("1456460669"));
    assert_eq!(game.exe, exe);
    assert_eq!(game.working_dir.as_deref(), Some(bin_dir.as_path()));
    assert_eq!(game.prefix, prefix);
    assert_eq!(game.install_dir.as_deref(), Some(install_dir.as_path()));

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_cli_add_stores_relative_paths_as_absolute() {
    let dir = unique_test_dir("add_relative");
    let game = dir.join("game");
    std::fs::create_dir_all(game.join("bin")).unwrap();
    std::fs::create_dir_all(game.join("pfx")).unwrap();
    std::fs::write(game.join("bin/game.exe"), b"stub").unwrap();
    write_gog_info(&game, "1000000003", "Relative");
    sign_in_owning(&dir, &[1000000003]);

    // Run from inside the game folder with relative paths
    let out = cli()
        .current_dir(&game)
        .args([
            "--config-dir",
            dir.to_str().unwrap(),
            "add",
            "--slug",
            "rel",
            "--name",
            "Relative",
            "--exe",
            "bin/game.exe",
            "--prefix",
            "pfx",
            "--working-dir",
            "bin",
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    let cfg = nebula_core::config::AppConfig::load_or_init(&dir.join("config.toml")).unwrap();
    let g = cfg.get_game("rel").unwrap();
    assert_eq!(g.exe, game.join("bin/game.exe"));
    assert_eq!(g.prefix, game.join("pfx"));
    assert_eq!(g.working_dir.as_deref(), Some(game.join("bin").as_path()));

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_cli_add_keeps_existing_args_when_no_arg_flag_is_given() {
    let dir = unique_test_dir("add_args");
    let exe = dir.join("game.exe");
    std::fs::write(&exe, b"stub").unwrap();
    write_gog_info(&dir, "1000000004", "Args");
    sign_in_owning(&dir, &[1000000004]);
    let base_args = [
        "--config-dir",
        dir.to_str().unwrap(),
        "add",
        "--slug",
        "argy",
        "--name",
        "Args",
        "--exe",
        exe.to_str().unwrap(),
        "--prefix",
        dir.to_str().unwrap(),
    ];

    let out = cli()
        .args(base_args)
        .args(["--arg=--skip-launcher", "--arg=-dx11"])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    // Re-run `add` for the same slug without --arg
    let out = cli().args(base_args).output().unwrap();
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    let cfg = nebula_core::config::AppConfig::load_or_init(&dir.join("config.toml")).unwrap();
    assert_eq!(
        cfg.get_game("argy").unwrap().args,
        vec!["--skip-launcher".to_string(), "-dx11".to_string()]
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_cli_add_failure_on_fresh_config_dir_does_not_create_config_toml() {
    let dir = unique_test_dir("add_fail_no_cfg");
    let cfg_dir = dir.join("fresh_cfg");
    let empty_game_dir = dir.join("empty_game");
    std::fs::create_dir_all(&empty_game_dir).unwrap();

    let out = cli()
        .args([
            "--config-dir",
            cfg_dir.to_str().unwrap(),
            "add",
            "--dir",
            empty_game_dir.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        !out.status.success(),
        "add on an empty --dir must fail (no GOG metadata, no executable)"
    );
    assert!(
        !cfg_dir.join("config.toml").exists(),
        "failed add must not create config.toml on disk"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_cli_offline_play_works_without_system_ca_certificates() {
    // With no CA certificates on the system, the HTTP clients must still build:
    // `play --offline` never goes online and must not fail at startup.
    let dir = unique_test_dir("no_system_certs");
    let script = dir.join("stub.sh");
    std::fs::write(&script, "exit 0\n").unwrap();
    let empty_ca_file = dir.join("empty-ca.pem");
    std::fs::write(&empty_ca_file, "").unwrap();
    write_gog_info(&dir, "1000000005", "Stub");
    sign_in_owning(&dir, &[1000000005]);

    let out = cli()
        .args([
            "--config-dir",
            dir.to_str().unwrap(),
            "add",
            "--slug",
            "stub",
            "--name",
            "Stub",
            "--exe",
            script.to_str().unwrap(),
            "--prefix",
            dir.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    let cfg_path = dir.join("config.toml");
    let raw = std::fs::read_to_string(&cfg_path).unwrap();
    let updated = raw
        .lines()
        .map(|line| {
            if line.starts_with("umu_path =") {
                "umu_path = \"/bin/sh\"".to_string()
            } else {
                line.to_string()
            }
        })
        .collect::<Vec<_>>()
        .join("\n");
    std::fs::write(&cfg_path, updated).unwrap();

    // SSL_CERT_FILE replaces the system certificate locations, so an empty
    // file leaves the platform certificate store empty for this process only.
    let out = cli()
        .env("SSL_CERT_FILE", &empty_ca_file)
        .env_remove("SSL_CERT_DIR")
        .args([
            "--config-dir",
            dir.to_str().unwrap(),
            "play",
            "stub",
            "--offline",
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_cli_add_refuses_non_gog_game() {
    let dir = unique_test_dir("add_not_gog");
    let cfg_path = dir.join("config.toml");
    nebula_core::config::AppConfig::load_or_init(&cfg_path).unwrap();
    let before = std::fs::read_to_string(&cfg_path).unwrap();
    let game_dir = dir.join("indie");
    std::fs::create_dir_all(&game_dir).unwrap();
    let exe = game_dir.join("run.sh");
    std::fs::write(&exe, "exit 0\n").unwrap();

    sign_in_owning(&dir, &[1207658924]);
    let runs: [Vec<&str>; 2] = [
        vec![
            "add",
            "--dir",
            game_dir.to_str().unwrap(),
            "--name",
            "Indie",
        ],
        vec!["add", "--exe", exe.to_str().unwrap(), "--name", "Indie"],
    ];
    for args in runs {
        let out = cli()
            .args(["--config-dir", dir.to_str().unwrap()])
            .args(&args)
            .output()
            .unwrap();
        assert!(!out.status.success(), "{args:?} must fail");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("This isn't a GOG game: no GOG metadata found"),
            "{args:?} stderr: {stderr}"
        );
        assert_eq!(
            std::fs::read_to_string(&cfg_path).unwrap(),
            before,
            "{args:?} must not touch config.toml"
        );
    }

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_cli_add_refuses_unless_signed_in_account_owns_the_game() {
    let dir = unique_test_dir("add_not_owned");
    let cfg_path = dir.join("config.toml");
    nebula_core::config::AppConfig::load_or_init(&cfg_path).unwrap();
    let before = std::fs::read_to_string(&cfg_path).unwrap();
    let game_dir = dir.join("unreal");
    std::fs::create_dir_all(&game_dir).unwrap();
    write_gog_info(&game_dir, "1207658924", "Unreal Gold");
    let exe = game_dir.join("start.sh");
    std::fs::write(&exe, "exit 0\n").unwrap();
    let add = || {
        cli()
            .args(["--config-dir", dir.to_str().unwrap(), "add"])
            .args(["--dir", game_dir.to_str().unwrap()])
            .args(["--exe", exe.to_str().unwrap()])
            .output()
            .unwrap()
    };

    // Not signed in.
    let out = add();
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("Sign in and sync your GOG library first")
            && stderr.contains("gog-nebula library --refresh"),
        "stderr: {stderr}"
    );
    // Signed in, game not in the library.
    sign_in_owning(&dir, &[1456460669]);
    let out = add();
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("Unreal Gold isn't in your GOG library")
            && stderr.contains("gog-nebula library --refresh"),
        "stderr: {stderr}"
    );
    assert_eq!(std::fs::read_to_string(&cfg_path).unwrap(), before);

    // Owned: added, with the gog_id from the metadata.
    sign_in_owning(&dir, &[1207658924]);
    let out = add();
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let cfg = nebula_core::config::AppConfig::load_or_init(&cfg_path).unwrap();
    assert_eq!(
        cfg.get_game("unreal-gold").unwrap().gog_id.as_deref(),
        Some("1207658924")
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_cli_add_has_no_gog_id_argument() {
    let dir = unique_test_dir("add_no_gog_id");
    let out = cli()
        .args(["--config-dir", dir.to_str().unwrap(), "add"])
        .args(["--dir", dir.to_str().unwrap(), "--gog-id", "1207658924"])
        .output()
        .unwrap();
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("unexpected argument '--gog-id'"),
        "stderr: {stderr}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_cli_add_refuses_another_game_under_an_existing_slug() {
    let dir = unique_test_dir("add_other_game_slug");
    let cfg_path = dir.join("config.toml");
    nebula_core::config::AppConfig::load_or_init(&cfg_path).unwrap();
    let game_a = dir.join("a");
    let game_b = dir.join("b");
    std::fs::create_dir_all(&game_a).unwrap();
    std::fs::create_dir_all(&game_b).unwrap();
    write_gog_info(&game_a, "1207658924", "Unreal Gold");
    write_gog_info(&game_b, "1456460669", "Baldur's Gate 3");
    let exe_a = game_a.join("ug.sh");
    std::fs::write(&exe_a, "exit 0\n").unwrap();
    let exe_b = game_b.join("bg3.sh");
    std::fs::write(&exe_b, "exit 0\n").unwrap();
    sign_in_owning(&dir, &[1207658924, 1456460669]);
    let ok = cli()
        .args(["--config-dir", dir.to_str().unwrap(), "add"])
        .args(["--slug", "foo", "--exe", exe_a.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(
        ok.status.success(),
        "{}",
        String::from_utf8_lossy(&ok.stderr)
    );
    let before = std::fs::read_to_string(&cfg_path).unwrap();

    let out = cli()
        .args(["--config-dir", dir.to_str().unwrap(), "add"])
        .args(["--slug", "foo", "--exe", exe_b.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("`foo` is another game"), "stderr: {stderr}");
    assert_eq!(std::fs::read_to_string(&cfg_path).unwrap(), before);

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_cli_add_refuses_another_games_executable_for_a_folder() {
    let dir = unique_test_dir("add_other_exe");
    let cfg_path = dir.join("config.toml");
    nebula_core::config::AppConfig::load_or_init(&cfg_path).unwrap();
    let before = std::fs::read_to_string(&cfg_path).unwrap();
    let game_a = dir.join("a");
    let game_b = dir.join("b");
    std::fs::create_dir_all(&game_a).unwrap();
    std::fs::create_dir_all(&game_b).unwrap();
    write_gog_info(&game_a, "1207658924", "Unreal Gold");
    write_gog_info(&game_b, "1456460669", "Baldur's Gate 3");
    let exe_b = game_b.join("bg3.sh");
    std::fs::write(&exe_b, "exit 0\n").unwrap();
    sign_in_owning(&dir, &[1207658924, 1456460669]);

    let out = cli()
        .args(["--config-dir", dir.to_str().unwrap(), "add"])
        .args(["--dir", game_a.to_str().unwrap()])
        .args(["--exe", exe_b.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("belongs to a different game than"),
        "stderr: {stderr}"
    );
    assert_eq!(std::fs::read_to_string(&cfg_path).unwrap(), before);

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_friends_commands_need_sign_in() {
    let dir = unique_test_dir("friends_signed_out");
    let dir_arg = dir.to_str().unwrap();
    for args in [&["list"][..], &["requests"], &["add", "bob"]] {
        let out = cli()
            .args(["--config-dir", dir_arg, "friends"])
            .args(args)
            .output()
            .unwrap();
        assert!(!out.status.success(), "{args:?}");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(stderr.contains("not signed in to GOG"), "stderr: {stderr}");
        assert!(stderr.contains("gog-nebula login"), "stderr: {stderr}");
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// Stands in for the way to GOG: refuses every connection but the one that
/// renews the sign-in, which it hands over unanswered.
#[cfg(unix)]
fn proxy_holding_token_requests() -> (String, std::sync::mpsc::Receiver<std::net::TcpStream>) {
    use std::io::Read;

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let (held_tx, held) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            let mut request = [0; 1024];
            let read = stream.read(&mut request).unwrap_or(0);
            if request[..read].starts_with(b"CONNECT auth.gog.com:443")
                && held_tx.send(stream).is_err()
            {
                return;
            }
        }
    });
    (url, held)
}

/// A new terminal: the side of its window, and the side of its programs.
#[cfg(unix)]
fn open_terminal() -> (std::os::fd::OwnedFd, std::os::fd::OwnedFd) {
    use std::os::fd::{FromRawFd, OwnedFd};

    let null = std::ptr::null_mut();
    let (mut window, mut programs) = (-1, -1);
    // SAFETY: openpty fills in both, and the other arguments are optional.
    let opened =
        unsafe { libc::openpty(&mut window, &mut programs, null, null.cast(), null.cast()) };
    assert_eq!(opened, 0);
    for fd in [window, programs] {
        // SAFETY: open and ours. Other children must not keep the window open.
        unsafe { libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) };
    }
    // SAFETY: open, and owned by nothing else.
    unsafe { (OwnedFd::from_raw_fd(window), OwnedFd::from_raw_fd(programs)) }
}

/// Settings with one Linux game, `stub`: a shell with `args` (a TOML list).
#[cfg(unix)]
fn write_stub_game(dir: &Path, args: &str) {
    let config = format!(
        r#"
        [runner]
        umu_path = "umu-run"
        proton_path = "GE-Proton"
        [games.stub]
        name = "Stub"
        gog_id = "1"
        os = "linux"
        exe = "/bin/sh"
        args = {args}
    "#
    );
    std::fs::write(dir.join("config.toml"), config).unwrap();
}

/// Undoes `nohup`, in case the tests run under it.
#[cfg(unix)]
fn accept_hangup(command: &mut Command) {
    use std::os::unix::process::CommandExt;

    // SAFETY: `signal` may be called between fork and exec.
    unsafe {
        command.pre_exec(|| {
            libc::signal(libc::SIGHUP, libc::SIG_DFL);
            Ok(())
        });
    }
}

/// The exit code, or a panic if `child` does not end soon.
#[cfg(unix)]
fn ends_soon(mut child: std::process::Child) -> Option<i32> {
    for _ in 0..500 {
        if let Some(status) = child.try_wait().unwrap() {
            return status.code();
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    let _ = child.kill();
    panic!("still running");
}

/// Starts `line` with an expired sign-in, and sends `signal` once it is being
/// renewed. Returns the exit code and the error output. With `in_terminal`, the
/// output goes to a terminal instead, which is gone by the time of the signal.
#[cfg(unix)]
fn signal_during_renewal(
    program: &[&str],
    line: &str,
    signal: &str,
    in_terminal: bool,
) -> (Option<i32>, String) {
    use std::process::Stdio;
    use std::time::{Duration, Instant};

    let dir = unique_test_dir("signal");
    sign_in_owning(&dir, &[1]);
    write_stub_game(&dir, "[]");
    let (proxy, held) = proxy_holding_token_requests();
    let (terminal, output) = open_terminal();
    let mut command = Command::new(program[0]);
    accept_hangup(&mut command);
    if in_terminal {
        command
            .stdout(output.try_clone().unwrap())
            .stderr(output.try_clone().unwrap());
    } else {
        command.stdout(Stdio::null()).stderr(Stdio::piped());
    }
    let mut child = command
        .args(&program[1..])
        .args(["--config-dir", dir.to_str().unwrap()])
        .args(line.split(' '))
        .env("HTTPS_PROXY", proxy)
        .env("DBUS_SYSTEM_BUS_ADDRESS", "unix:path=/nonexistent")
        .env_remove("NO_PROXY")
        .env_remove("no_proxy")
        .stdin(Stdio::null())
        .spawn()
        .unwrap();
    let request = held.recv_timeout(Duration::from_secs(20));
    let request = request.unwrap_or_else(|_| panic!("{line}: did not renew the sign-in"));

    drop(terminal);
    let pid = child.id().to_string();
    let sent = Command::new("kill").args([signal, &pid]).status();
    assert!(sent.unwrap().success());
    std::thread::sleep(Duration::from_millis(500));
    let ended = child.try_wait().unwrap();
    assert_eq!(ended, None, "{line} {signal}: ended before GOG answered");

    drop(request);
    let answered = Instant::now();
    let out = child.wait_with_output().unwrap();
    assert!(answered.elapsed() < Duration::from_secs(10), "{line}");
    let _ = std::fs::remove_dir_all(&dir);
    let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
    (out.status.code(), stderr)
}

/// GOG may have sent a new sign-in already, and the saved one is then of no use.
#[cfg(unix)]
#[test]
fn test_stopping_waits_for_a_sign_in_being_renewed() {
    let program = [env!("CARGO_BIN_EXE_gog-nebula")];
    std::thread::scope(|scope| {
        // Ctrl+C, and closing the terminal window.
        for (signal, in_terminal) in [("-INT", false), ("-HUP", false), ("-HUP", true)] {
            for line in [
                "library --refresh",
                "friends list",
                "updates",
                "install stub",
                "update stub",
                "verify stub",
                "daemon --port 0",
            ] {
                scope.spawn(move || {
                    let (code, stderr) = signal_during_renewal(&program, line, signal, in_terminal);
                    assert_eq!(code, Some(1), "{line} {signal}: {stderr}");
                    let cancelled = in_terminal || stderr.contains("operation cancelled");
                    assert!(cancelled, "{line} {signal}: {stderr}");
                });
            }
            scope.spawn(move || {
                let (code, stderr) =
                    signal_during_renewal(&program, "play stub", signal, in_terminal);
                assert_eq!(code, Some(130), "play {signal}: {stderr}");
            });
        }
    });
}

#[cfg(unix)]
#[test]
fn test_nohup_keeps_a_command_running_when_the_terminal_closes() {
    let program = ["nohup", env!("CARGO_BIN_EXE_gog-nebula")];
    for line in ["friends list", "play stub"] {
        let (code, stderr) = signal_during_renewal(&program, line, "-HUP", false);
        // It went on, and noticed that the proxy hung up.
        assert_eq!(code, Some(1), "{line}: {stderr}");
        assert!(!stderr.contains("cancelled"), "{line}: {stderr}");
    }
}

/// The first program of a terminal is the only one told that it closes.
#[cfg(unix)]
#[test]
fn test_closing_a_terminal_that_only_runs_play_reaches_the_game() {
    use std::os::unix::process::CommandExt;

    let dir = unique_test_dir("play_in_terminal");
    let started = dir.join("started");
    let script = format!("echo > '{}'; exec sleep 30", started.display());
    write_stub_game(&dir, &format!(r#"["-c", "{script}"]"#));
    let (terminal, programs) = open_terminal();
    let mut command = cli();
    accept_hangup(&mut command);
    command
        .args(["--config-dir", dir.to_str().unwrap()])
        .args(["play", "stub", "--offline"])
        .stdin(programs.try_clone().unwrap())
        .stdout(programs.try_clone().unwrap())
        .stderr(programs);
    // SAFETY: both may be called between fork and exec.
    unsafe {
        command.pre_exec(|| {
            if libc::setsid() == -1 || libc::ioctl(0, libc::TIOCSCTTY, 0) == -1 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let child = command.spawn().unwrap();
    for _ in 0..500 {
        if started.exists() {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    assert!(started.exists(), "the game did not start");
    drop(terminal);
    // 1: the game was ended by a signal. 130 would mean that Nebula stopped it.
    assert_eq!(ends_soon(child), Some(1));
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(unix)]
#[test]
fn test_closing_the_terminal_stops_a_running_daemon() {
    use std::io::BufRead;
    use std::process::Stdio;

    let dir = unique_test_dir("daemon_hangup");
    std::fs::write(
        dir.join("auth.json"),
        r#"{"user_id":"111","username":"u","access_token":"a","refresh_token":"r","expires_at":99999999999}"#,
    )
    .unwrap();
    let mut command = cli();
    accept_hangup(&mut command);
    let mut child = command
        .args(["--config-dir", dir.to_str().unwrap()])
        .args(["daemon", "--port", "0", "--no-social"])
        .env_remove("RUST_LOG")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut lines = std::io::BufReader::new(child.stderr.take().unwrap()).lines();
    let ready = lines.any(|line| line.unwrap().contains("daemon ready"));
    assert!(ready, "the daemon did not start");
    let pid = child.id().to_string();
    let sent = Command::new("kill").args(["-HUP", &pid]).status();
    assert!(sent.unwrap().success());
    assert_eq!(ends_soon(child), Some(0));
    let _ = std::fs::remove_dir_all(&dir);
}

/// A game is asked to use Wayland only when Nebula runs on a Wayland desktop.
#[cfg(unix)]
#[test]
fn test_play_asks_proton_for_wayland_only_on_a_wayland_desktop() {
    let dir = unique_test_dir("play_wayland");
    let seen = dir.join("seen");
    let script = dir.join("stub.sh");
    let write_what_it_got = format!(
        "echo \"${{PROTON_ENABLE_WAYLAND-unset}}\" > '{}'\n",
        seen.display()
    );
    std::fs::write(&script, write_what_it_got).unwrap();
    let config = format!(
        r#"
        [runner]
        umu_path = "/bin/sh"
        proton_path = "GE-Proton"
        use_wayland = true
        [games.stub]
        name = "Stub"
        gog_id = "1"
        os = "windows"
        exe = "{}"
        prefix = "{}"
    "#,
        script.display(),
        dir.display()
    );
    std::fs::write(dir.join("config.toml"), config).unwrap();

    for (display, expected) in [
        (Some("wayland-0"), "1"),
        (Some(""), "unset"),
        (None, "unset"),
    ] {
        let mut command = cli();
        command
            .env_remove("PROTON_ENABLE_WAYLAND")
            .env_remove("WAYLAND_DISPLAY");
        if let Some(display) = display {
            command.env("WAYLAND_DISPLAY", display);
        }
        let out = command
            .args(["--config-dir", dir.to_str().unwrap()])
            .args(["play", "stub", "--offline"])
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(out.status.success(), "{display:?}: {stderr}");
        let got = std::fs::read_to_string(&seen).unwrap();
        assert_eq!(got.trim(), expected, "{display:?}");
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// The system bus of this test accepts connections and never answers, which
/// must not hold up the game either.
#[cfg(unix)]
#[test]
fn test_play_asks_for_the_performance_profile_unless_told_not_to() {
    let dir = unique_test_dir("play_power");
    let bus = std::os::unix::net::UnixListener::bind(dir.join("bus")).unwrap();
    bus.set_nonblocking(true).unwrap();
    let asked = dir.join("asked");
    let play = || {
        let bus_address = format!("unix:path={}", dir.join("bus").display());
        cli()
            .args(["--config-dir", dir.to_str().unwrap()])
            .args(["play", "stub", "--offline"])
            .env("DBUS_SYSTEM_BUS_ADDRESS", bus_address)
            .spawn()
            .unwrap()
    };

    let script = format!("until [ -e '{}' ]; do sleep 0.05; done", asked.display());
    write_stub_game(&dir, &format!(r#"["-c", "{script}"]"#));
    let game = play();
    let connected = (0..500).find_map(|_| {
        std::thread::sleep(std::time::Duration::from_millis(20));
        bus.accept().ok()
    });
    std::fs::write(&asked, "").unwrap();
    assert_eq!(ends_soon(game), Some(0));
    assert!(connected.is_some(), "did not ask while the game ran");

    let path = dir.join("config.toml");
    let config = std::fs::read_to_string(&path).unwrap();
    let off = config.replace("[runner]", "[runner]\nperformance_mode = false");
    std::fs::write(&path, off).unwrap();
    assert_eq!(ends_soon(play()), Some(0));
    assert!(bus.accept().is_err(), "asked although it is turned off");
    let _ = std::fs::remove_dir_all(&dir);
}
