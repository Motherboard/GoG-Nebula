use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::watch;

use crate::config::{AppConfig, GameConfig, GameOs};
use crate::downloader::test_support::{
    make_chunk, mock_tokens, spawn_full_mock_gog_server, unique_test_dir, write_http, zlib_compress,
};
use crate::downloader::{
    install_game, update_game, verify_game, ConcurrencyMode, DownloadOptions, DownloadPhase,
    DownloadProgress, UpdateOptions,
};
use crate::error::NebulaError;
use crate::library::{LibraryCache, LibraryClient};
use crate::manifest::{
    load_install_record, md5_hex, save_install_record_atomic, InstallRecord, InstallSource,
};

#[tokio::test]
async fn test_install_game_registers_windows_and_linux_games_in_config() {
    let exe_raw = b"MZ-demo-exe-bytes";
    let (exe_chunk, exe_comp) = make_chunk(exe_raw);
    let linux_raw = b"#!/bin/sh\nexit 0\n";
    let (lin_chunk, lin_comp) = make_chunk(linux_raw);

    let win_depot_hash = "aa110000000000000000000000000001";
    let lin_depot_hash = "bb220000000000000000000000000002";

    let win_depot = serde_json::json!({
        "version": 2,
        "depot": {
            "items": [{
                "type": "DepotFile",
                "path": "bin\\demo.exe",
                "flags": ["executable"],
                "md5": md5_hex(exe_raw),
                "chunks": [exe_chunk]
            }]
        }
    });
    let lin_depot = serde_json::json!({
        "version": 2,
        "depot": {
            "items": [{
                "type": "DepotFile",
                "path": "start.sh",
                "flags": ["executable"],
                "md5": md5_hex(linux_raw),
                "chunks": [lin_chunk]
            }]
        }
    });

    let win_manifest = serde_json::json!({
        "version": 2,
        "baseProductId": "5001",
        "buildId": "1001",
        "installDirectory": "DemoGame",
        "products": [{"name": "Demo Game", "productId": "5001"}],
        "depots": [{
            "manifest": win_depot_hash,
            "size": exe_raw.len(),
            "compressedSize": exe_comp.len(),
            "productId": "5001",
            "languages": ["en-US"],
            "osBitness": ["64"]
        }]
    });
    let lin_manifest = serde_json::json!({
        "version": 2,
        "baseProductId": "5001",
        "buildId": "1002",
        "installDirectory": "DemoGame",
        "products": [{"name": "Demo Game", "productId": "5001"}],
        "depots": [{
            "manifest": lin_depot_hash,
            "size": linux_raw.len(),
            "compressedSize": lin_comp.len(),
            "productId": "5001",
            "languages": ["*"],
            "osBitness": ["64"]
        }]
    });

    let mut routes: HashMap<String, Vec<u8>> = HashMap::new();
    routes.insert(
        "/meta/win_build".into(),
        zlib_compress(win_manifest.to_string().as_bytes()),
    );
    routes.insert(
        "/meta/lin_build".into(),
        zlib_compress(lin_manifest.to_string().as_bytes()),
    );
    routes.insert(
        format!("/content-system/v2/meta/aa/11/{win_depot_hash}"),
        zlib_compress(win_depot.to_string().as_bytes()),
    );
    routes.insert(
        format!("/content-system/v2/meta/bb/22/{lin_depot_hash}"),
        zlib_compress(lin_depot.to_string().as_bytes()),
    );
    routes.insert(
        format!(
            "/store/5001/{}/{}/{}",
            &exe_chunk.compressed_md5[0..2],
            &exe_chunk.compressed_md5[2..4],
            exe_chunk.compressed_md5
        ),
        exe_comp,
    );
    routes.insert(
        format!(
            "/store/5001/{}/{}/{}",
            &lin_chunk.compressed_md5[0..2],
            &lin_chunk.compressed_md5[2..4],
            lin_chunk.compressed_md5
        ),
        lin_comp,
    );

    // Two-step server so builds JSON can include the exact local base URL
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base = format!("http://{addr}");
    drop(listener);

    routes.insert(
        "/products/5001/os/windows/builds?generation=2".into(),
        serde_json::json!({
            "items": [{
                "build_id": "1001",
                "product_id": "5001",
                "os": "windows",
                "branch": null,
                "version_name": "1.0-win",
                "public": true,
                "date_published": "2026-12-01",
                "generation": 2,
                "link": format!("{base}/meta/win_build")
            }]
        })
        .to_string()
        .into_bytes(),
    );
    routes.insert(
        "/products/5001/os/linux/builds?generation=2".into(),
        serde_json::json!({
            "items": [{
                "build_id": "1002",
                "product_id": "5001",
                "os": "linux",
                "branch": null,
                "version_name": "1.0-lin",
                "public": true,
                "date_published": "2026-12-01",
                "generation": 2,
                "link": format!("{base}/meta/lin_build")
            }]
        })
        .to_string()
        .into_bytes(),
    );

    let actual_base = spawn_full_mock_gog_server(routes.clone(), "5001").await;
    // Re-spawn with actual_base embedded in builds link:
    let mut final_routes = routes;
    final_routes.insert(
        "/products/5001/os/windows/builds?generation=2".into(),
        serde_json::json!({
            "items": [{
                "build_id": "1001",
                "product_id": "5001",
                "os": "windows",
                "branch": null,
                "version_name": "1.0-win",
                "public": true,
                "date_published": "2026-12-01",
                "generation": 2,
                "link": format!("{actual_base}/meta/win_build")
            }]
        })
        .to_string()
        .into_bytes(),
    );
    final_routes.insert(
        "/products/5001/os/linux/builds?generation=2".into(),
        serde_json::json!({
            "items": [{
                "build_id": "1002",
                "product_id": "5001",
                "os": "linux",
                "branch": null,
                "version_name": "1.0-lin",
                "public": true,
                "date_published": "2026-12-01",
                "generation": 2,
                "link": format!("{actual_base}/meta/lin_build")
            }]
        })
        .to_string()
        .into_bytes(),
    );
    let server_base = spawn_full_mock_gog_server(final_routes, "5001").await;

    let dir = unique_test_dir("install_orch");
    let cfg_path = dir.join("config.toml");
    let mut cfg = AppConfig::default_for_host();
    cfg.runner.install_root = dir.join("root");
    let lib_client =
        LibraryClient::with_base_urls(server_base.clone(), server_base.clone(), server_base)
            .unwrap();
    let cache = LibraryCache {
        synced_at: 1,
        user_id: None,
        games: vec![crate::library::OwnedGame {
            id: 5001,
            title: "Demo Game".into(),
            slug: "demo_game".into(),
            image: None,
            works_on: crate::library::WorksOn {
                windows: true,
                mac: false,
                linux: true,
            },
            dlc_count: 0,
        }],
        owned_ids: vec![5001],
    };

    // 1. Windows install with --dir override (per-game container root)
    let win_container = dir.join("my_win_game");
    let summary = install_game(
        &mut cfg,
        &cfg_path,
        &lib_client,
        &cache,
        &mock_tokens(),
        None,
        "demo_game",
        Some(&win_container),
        DownloadOptions {
            os: GameOs::Windows,
            ..DownloadOptions::default()
        },
        None,
        std::future::pending(),
    )
    .await
    .unwrap();
    assert_eq!(
        summary.install_dir,
        win_container.join("drive_c/Games/DemoGame")
    );
    assert!(summary.install_dir.join("bin/demo.exe").is_file());
    assert!(summary.install_dir.join("nebula-install.json").is_file());
    let saved = cfg.get_game("demo_game").unwrap();
    assert_eq!(saved.prefix, win_container);
    assert_eq!(saved.os, GameOs::Windows);
    assert_eq!(saved.exe, summary.install_dir.join("bin/demo.exe"));

    // 2. Linux install with --dir override
    let lin_container = dir.join("my_lin_game");
    let summary_lin = install_game(
        &mut cfg,
        &cfg_path,
        &lib_client,
        &cache,
        &mock_tokens(),
        None,
        "5001",
        Some(&lin_container),
        DownloadOptions {
            os: GameOs::Linux,
            ..DownloadOptions::default()
        },
        None,
        std::future::pending(),
    )
    .await
    .unwrap();
    assert_eq!(summary_lin.install_dir, lin_container);
    assert!(lin_container.join("start.sh").is_file());
    assert_eq!(cfg.get_game("demo_game").unwrap().os, GameOs::Linux);

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_update_preserves_custom_exe_playtasks_and_untracked_files_while_cleaning_obsolete() {
    let new_exe_raw = b"MZ-bg3-patch9";
    let new_dat_raw = b"new-content-file";
    let offline_info_raw = br#"{"buildId":"200","gameId":"1456460669","playTasks":[{"type":"FileTask","isPrimary":true,"path":"Launcher/LariLauncher.exe"}]}"#;
    let (c_exe, c_exe_comp) = make_chunk(new_exe_raw);
    let (c_dat, c_dat_comp) = make_chunk(new_dat_raw);
    let (c_off, c_off_comp) = make_chunk(offline_info_raw);
    let depot_hash = "cc330000000000000000000000000003";
    let offline_depot_hash = "ee550000000000000000000000000005";

    let depot = serde_json::json!({
        "version": 2,
        "depot": {
            "items": [
                {
                    "type": "DepotFile",
                    "path": "bin\\bg3_dx11.exe",
                    "flags": ["executable"],
                    "md5": md5_hex(new_exe_raw),
                    "chunks": [c_exe]
                },
                {
                    "type": "DepotFile",
                    "path": "new_file.dat",
                    "flags": [],
                    "md5": md5_hex(new_dat_raw),
                    "chunks": [c_dat]
                }
            ]
        }
    });
    let offline_depot = serde_json::json!({
        "version": 2,
        "depot": {
            "items": [
                {
                    "type": "DepotFile",
                    "path": "goggame-1456460669.info",
                    "flags": [],
                    "md5": md5_hex(offline_info_raw),
                    "chunks": [c_off]
                }
            ]
        }
    });
    let manifest = serde_json::json!({
        "version": 2,
        "baseProductId": "1456460669",
        "buildId": "200",
        "installDirectory": "Baldurs Gate 3",
        "products": [{"name": "BG3", "productId": "1456460669"}],
        "offlineDepot": {
            "manifest": offline_depot_hash,
            "productId": "1456460669"
        },
        "depots": [{
            "manifest": depot_hash,
            "size": new_exe_raw.len() + new_dat_raw.len(),
            "compressedSize": c_exe_comp.len() + c_dat_comp.len(),
            "productId": "1456460669",
            "languages": ["en-US"],
            "osBitness": ["64"]
        }]
    });

    let mut base_routes = HashMap::new();
    base_routes.insert(
        "/meta/b200".into(),
        zlib_compress(manifest.to_string().as_bytes()),
    );
    base_routes.insert(
        format!("/content-system/v2/meta/cc/33/{depot_hash}"),
        zlib_compress(depot.to_string().as_bytes()),
    );
    base_routes.insert(
        format!("/content-system/v2/meta/ee/55/{offline_depot_hash}"),
        zlib_compress(offline_depot.to_string().as_bytes()),
    );
    base_routes.insert(
        format!(
            "/store/1456460669/{}/{}/{}",
            &c_off.compressed_md5[0..2],
            &c_off.compressed_md5[2..4],
            c_off.compressed_md5
        ),
        c_off_comp,
    );
    base_routes.insert(
        format!(
            "/store/1456460669/{}/{}/{}",
            &c_exe.compressed_md5[0..2],
            &c_exe.compressed_md5[2..4],
            c_exe.compressed_md5
        ),
        c_exe_comp,
    );
    base_routes.insert(
        format!(
            "/store/1456460669/{}/{}/{}",
            &c_dat.compressed_md5[0..2],
            &c_dat.compressed_md5[2..4],
            c_dat.compressed_md5
        ),
        c_dat_comp,
    );

    let content_srv = spawn_full_mock_gog_server(base_routes.clone(), "1456460669").await;
    let mut builds_routes = base_routes;
    builds_routes.insert(
        "/products/1456460669/os/windows/builds?generation=2".into(),
        serde_json::json!({
            "items": [{
                "build_id": "200",
                "product_id": "1456460669",
                "os": "windows",
                "branch": null,
                "version_name": "Patch9",
                "public": true,
                "date_published": "2026-12-16",
                "generation": 2,
                "link": format!("{content_srv}/meta/b200")
            }]
        })
        .to_string()
        .into_bytes(),
    );
    let server_base = spawn_full_mock_gog_server(builds_routes, "1456460669").await;

    let dir = unique_test_dir("update_preserve");
    fs::create_dir_all(dir.join("bin")).unwrap();
    fs::create_dir_all(dir.join("Data/Mods")).unwrap();
    let exe_path = dir.join("bin/bg3_dx11.exe");
    fs::write(&exe_path, b"old-exe").unwrap();
    fs::write(dir.join("old_obsolete.dat"), b"obsolete").unwrap();
    fs::write(dir.join("Data/Mods/my_mod.pak"), b"user-mod-keep").unwrap();
    fs::write(
        dir.join("goggame-1456460669.info"),
        r#"{"buildId":"100","gameId":"1456460669","playTasks":[{"type":"FileTask","isPrimary":true,"path":"bin/bg3_dx11.exe"}]}"#,
    )
    .unwrap();
    save_install_record_atomic(
        &dir,
        &InstallRecord {
            product_id: "1456460669".into(),
            build_id: "100".into(),
            version_name: "Patch8".into(),
            os: GameOs::Windows,
            language: "en-US".into(),
            source: InstallSource::Gen2,
            installer_id: None,
            include_dlcs: true,
            installed_dlcs: vec![],
            files: vec!["bin/bg3_dx11.exe".into(), "old_obsolete.dat".into()],
            file_md5s: BTreeMap::new(),
        },
    )
    .unwrap();

    let mut cfg = AppConfig::default_for_host();
    let mut custom_env = BTreeMap::new();
    custom_env.insert("FOO".into(), "1".into());
    cfg.add_game(
        "bg3".into(),
        GameConfig {
            name: "Baldur's Gate 3".into(),
            gog_id: Some("1456460669".into()),
            os: GameOs::Windows,
            exe: exe_path.clone(),
            prefix: dir.clone(),
            install_dir: Some(dir.clone()),
            working_dir: Some(dir.join("bin")),
            args: vec!["--custom".into()],
            env: custom_env,
        },
    );

    let lib_client =
        LibraryClient::with_base_urls(server_base.clone(), server_base.clone(), server_base)
            .unwrap();
    let mut owned = HashSet::new();
    owned.insert(1456460669);

    let summary = update_game(
        &cfg,
        "bg3",
        &lib_client,
        &owned,
        &mock_tokens(),
        None,
        UpdateOptions::default(),
        None,
        std::future::pending(),
    )
    .await
    .unwrap();

    assert_eq!(summary.build_id, "200");
    assert_eq!(summary.files_removed, 1);
    assert!(!dir.join("old_obsolete.dat").exists());
    assert_eq!(
        fs::read(dir.join("Data/Mods/my_mod.pak")).unwrap(),
        b"user-mod-keep"
    );
    assert_eq!(fs::read(&exe_path).unwrap(), new_exe_raw);
    assert_eq!(fs::read(dir.join("new_file.dat")).unwrap(), new_dat_raw);

    let info: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(dir.join("goggame-1456460669.info")).unwrap())
            .unwrap();
    assert_eq!(info["buildId"], "200");
    assert_eq!(info["playTasks"][0]["path"], "bin/bg3_dx11.exe");

    // Config overrides remain untouched
    let g = cfg.get_game("bg3").unwrap();
    assert_eq!(g.exe, exe_path);
    assert_eq!(g.args, vec!["--custom"]);
    assert_eq!(g.env.get("FOO").map(String::as_str), Some("1"));

    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_verify_checks_installed_build_and_fails_cleanly_when_build_removed() {
    let b100_raw = b"build-100-exact-bytes";
    let (c100, c100_comp) = make_chunk(b100_raw);
    let d100_hash = "dd440000000000000000000000000004";

    let depot100 = serde_json::json!({
        "version": 2,
        "depot": {
            "items": [{
                "type": "DepotFile",
                "path": "game.bin",
                "flags": [],
                "md5": md5_hex(b100_raw),
                "chunks": [c100]
            }]
        }
    });
    let manifest100 = serde_json::json!({
        "version": 2,
        "baseProductId": "7001",
        "buildId": "100",
        "installDirectory": "VerifyGame",
        "products": [{"name": "VerifyGame", "productId": "7001"}],
        "depots": [{
            "manifest": d100_hash,
            "size": b100_raw.len(),
            "compressedSize": c100_comp.len(),
            "productId": "7001",
            "languages": ["en-US"],
            "osBitness": ["64"]
        }]
    });

    let mut base_routes = HashMap::new();
    base_routes.insert(
        "/meta/b100".into(),
        zlib_compress(manifest100.to_string().as_bytes()),
    );
    base_routes.insert(
        format!("/content-system/v2/meta/dd/44/{d100_hash}"),
        zlib_compress(depot100.to_string().as_bytes()),
    );
    base_routes.insert(
        format!(
            "/store/7001/{}/{}/{}",
            &c100.compressed_md5[0..2],
            &c100.compressed_md5[2..4],
            c100.compressed_md5
        ),
        c100_comp,
    );
    let content_srv = spawn_full_mock_gog_server(base_routes.clone(), "7001").await;

    let mut builds_routes = base_routes;
    builds_routes.insert(
        "/products/7001/os/windows/builds?generation=2".into(),
        serde_json::json!({
            "items": [
                {
                    "build_id": "200",
                    "product_id": "7001",
                    "os": "windows",
                    "branch": null,
                    "version_name": "2.0",
                    "public": true,
                    "date_published": "2026-12-16",
                    "generation": 2,
                    "link": format!("{content_srv}/meta/b200_unused")
                },
                {
                    "build_id": "100",
                    "product_id": "7001",
                    "os": "windows",
                    "branch": null,
                    "version_name": "1.0",
                    "public": true,
                    "date_published": "2026-11-01",
                    "generation": 2,
                    "link": format!("{content_srv}/meta/b100")
                }
            ]
        })
        .to_string()
        .into_bytes(),
    );
    let server_base = spawn_full_mock_gog_server(builds_routes, "7001").await;

    let dir = unique_test_dir("verify_build");
    let file_path = dir.join("game.bin");
    fs::write(&file_path, b"CORRUPTED-BYTES!!!!!!").unwrap();
    save_install_record_atomic(
        &dir,
        &InstallRecord {
            product_id: "7001".into(),
            build_id: "100".into(),
            version_name: "1.0".into(),
            os: GameOs::Windows,
            language: "en-US".into(),
            source: InstallSource::Gen2,
            installer_id: None,
            include_dlcs: true,
            installed_dlcs: vec![],
            files: vec!["game.bin".into()],
            file_md5s: BTreeMap::new(),
        },
    )
    .unwrap();

    let mut cfg = AppConfig::default_for_host();
    cfg.add_game(
        "vgame".into(),
        GameConfig {
            name: "VerifyGame".into(),
            gog_id: Some("7001".into()),
            os: GameOs::Windows,
            exe: file_path.clone(),
            prefix: dir.clone(),
            install_dir: Some(dir.clone()),
            working_dir: None,
            args: vec![],
            env: BTreeMap::new(),
        },
    );
    let lib_client =
        LibraryClient::with_base_urls(server_base.clone(), server_base.clone(), server_base)
            .unwrap();
    let mut owned = HashSet::new();
    owned.insert(7001);

    // 1. Repairs against installed build 100 without upgrading to build 200
    let summary = verify_game(
        &cfg,
        "vgame",
        &lib_client,
        &owned,
        &mock_tokens(),
        None,
        ConcurrencyMode::Fixed(2),
        None,
        std::future::pending(),
    )
    .await
    .unwrap();
    assert_eq!(summary.build_id, "100");
    assert_eq!(fs::read(&file_path).unwrap(), b100_raw);

    // 2. Installed build 999 not in /builds -> fails cleanly with BuildNotFound pointing to update
    save_install_record_atomic(
        &dir,
        &InstallRecord {
            product_id: "7001".into(),
            build_id: "999".into(),
            version_name: "0.1".into(),
            os: GameOs::Windows,
            language: "en-US".into(),
            source: InstallSource::Gen2,
            installer_id: None,
            include_dlcs: true,
            installed_dlcs: vec![],
            files: vec!["game.bin".into()],
            file_md5s: BTreeMap::new(),
        },
    )
    .unwrap();
    let err = verify_game(
        &cfg,
        "vgame",
        &lib_client,
        &owned,
        &mock_tokens(),
        None,
        ConcurrencyMode::Fixed(2),
        None,
        std::future::pending(),
    )
    .await
    .unwrap_err();
    assert!(matches!(err, NebulaError::BuildNotFound(_)));
    assert!(err.to_string().contains("update"));

    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_update_preserves_prior_language_and_no_dlcs_and_rejects_missing_dir() {
    let fr_raw = b"french-pack-v2";
    let en_raw = b"english-pack-v2";
    let dlc_raw = b"dlc-pack-v2";
    let (c_fr, c_fr_comp) = make_chunk(fr_raw);
    let (c_en, c_en_comp) = make_chunk(en_raw);
    let (c_dlc, c_dlc_comp) = make_chunk(dlc_raw);

    let d_fr = "f1110000000000000000000000000001";
    let d_en = "e2220000000000000000000000000002";
    let d_dlc = "d3330000000000000000000000000003";

    let depot_fr = serde_json::json!({"version":2,"depot":{"items":[{"type":"DepotFile","path":"fr.dat","flags":[],"md5":md5_hex(fr_raw),"chunks":[c_fr]}]}});
    let depot_en = serde_json::json!({"version":2,"depot":{"items":[{"type":"DepotFile","path":"en.dat","flags":[],"md5":md5_hex(en_raw),"chunks":[c_en]}]}});
    let depot_dlc = serde_json::json!({"version":2,"depot":{"items":[{"type":"DepotFile","path":"dlc.dat","flags":[],"md5":md5_hex(dlc_raw),"chunks":[c_dlc]}]}});
    let manifest = serde_json::json!({
        "version": 2,
        "baseProductId": "8001",
        "buildId": "200",
        "installDirectory": "LangGame",
        "products": [
            {"name": "LangGame", "productId": "8001"},
            {"name": "DLC1", "productId": "8002"}
        ],
        "depots": [
            {"manifest": d_fr, "size": fr_raw.len(), "compressedSize": c_fr_comp.len(), "productId": "8001", "languages": ["fr-FR"], "osBitness": ["64"]},
            {"manifest": d_en, "size": en_raw.len(), "compressedSize": c_en_comp.len(), "productId": "8001", "languages": ["en-US"], "osBitness": ["64"]},
            {"manifest": d_dlc, "size": dlc_raw.len(), "compressedSize": c_dlc_comp.len(), "productId": "8002", "languages": ["*"], "osBitness": ["64"]}
        ]
    });

    let mut routes = HashMap::new();
    routes.insert(
        "/meta/b200".into(),
        zlib_compress(manifest.to_string().as_bytes()),
    );
    routes.insert(
        format!("/content-system/v2/meta/f1/11/{d_fr}"),
        zlib_compress(depot_fr.to_string().as_bytes()),
    );
    routes.insert(
        format!("/content-system/v2/meta/e2/22/{d_en}"),
        zlib_compress(depot_en.to_string().as_bytes()),
    );
    routes.insert(
        format!("/content-system/v2/meta/d3/33/{d_dlc}"),
        zlib_compress(depot_dlc.to_string().as_bytes()),
    );
    routes.insert(
        format!(
            "/store/8001/{}/{}/{}",
            &c_fr.compressed_md5[0..2],
            &c_fr.compressed_md5[2..4],
            c_fr.compressed_md5
        ),
        c_fr_comp,
    );
    routes.insert(
        format!(
            "/store/8001/{}/{}/{}",
            &c_en.compressed_md5[0..2],
            &c_en.compressed_md5[2..4],
            c_en.compressed_md5
        ),
        c_en_comp,
    );
    routes.insert(
        format!(
            "/store/8001/{}/{}/{}",
            &c_dlc.compressed_md5[0..2],
            &c_dlc.compressed_md5[2..4],
            c_dlc.compressed_md5
        ),
        c_dlc_comp,
    );

    let content_srv = spawn_full_mock_gog_server(routes.clone(), "8001").await;
    routes.insert(
        "/products/8001/os/windows/builds?generation=2".into(),
        serde_json::json!({"items":[{"build_id":"200","product_id":"8001","os":"windows","branch":null,"version_name":"2.0","public":true,"date_published":"2026-12-16","generation":2,"link":format!("{content_srv}/meta/b200")}]}).to_string().into_bytes(),
    );
    let server_base = spawn_full_mock_gog_server(routes, "8001").await;

    let dir = unique_test_dir("lang_preserve");
    fs::write(dir.join("fr.dat"), b"old-french").unwrap();
    save_install_record_atomic(
        &dir,
        &InstallRecord {
            product_id: "8001".into(),
            build_id: "100".into(),
            version_name: "1.0".into(),
            os: GameOs::Windows,
            language: "fr-FR".into(),
            source: InstallSource::Gen2,
            installer_id: None,
            include_dlcs: false,
            installed_dlcs: vec![],
            files: vec!["fr.dat".into()],
            file_md5s: BTreeMap::new(),
        },
    )
    .unwrap();

    let mut cfg = AppConfig::default_for_host();
    cfg.add_game(
        "lang".into(),
        GameConfig {
            name: "LangGame".into(),
            gog_id: Some("8001".into()),
            os: GameOs::Windows,
            exe: dir.join("fr.dat"),
            prefix: dir.clone(),
            install_dir: Some(dir.clone()),
            working_dir: None,
            args: vec![],
            env: BTreeMap::new(),
        },
    );
    cfg.add_game(
        "missing_install".into(),
        GameConfig {
            name: "Missing".into(),
            gog_id: Some("8001".into()),
            os: GameOs::Windows,
            exe: dir.join("does_not_exist/bin/game.exe"),
            prefix: dir.join("does_not_exist"),
            install_dir: Some(dir.join("does_not_exist")),
            working_dir: None,
            args: vec![],
            env: BTreeMap::new(),
        },
    );

    let lib_client =
        LibraryClient::with_base_urls(server_base.clone(), server_base.clone(), server_base)
            .unwrap();
    let mut owned = HashSet::new();
    owned.insert(8001);
    owned.insert(8002);

    // Missing install_dir is rejected cleanly
    let err = update_game(
        &cfg,
        "missing_install",
        &lib_client,
        &owned,
        &mock_tokens(),
        None,
        UpdateOptions::default(),
        None,
        std::future::pending(),
    )
    .await
    .unwrap_err();
    assert!(matches!(
        err,
        NebulaError::InvalidPath {
            field: "install_dir",
            ..
        }
    ));

    // Track progress phases to verify Completed is NEVER emitted before Finalizing
    let (tx, mut rx) = watch::channel(DownloadProgress::default());
    let phase_log = Arc::new(Mutex::new(Vec::new()));
    let phase_log_clone = phase_log.clone();
    let watcher = tokio::spawn(async move {
        while rx.changed().await.is_ok() {
            let p = rx.borrow().phase;
            phase_log_clone.lock().unwrap().push(p);
        }
    });

    update_game(
        &cfg,
        "lang",
        &lib_client,
        &owned,
        &mock_tokens(),
        None,
        UpdateOptions::default(),
        Some(tx),
        std::future::pending(),
    )
    .await
    .unwrap();
    let _ = watcher.await;

    assert_eq!(fs::read(dir.join("fr.dat")).unwrap(), fr_raw);
    assert!(!dir.join("en.dat").exists(), "should NOT switch to en-US");
    assert!(
        !dir.join("dlc.dat").exists(),
        "should NOT install DLCs when prior include_dlcs=false"
    );
    let rec = load_install_record(&dir).unwrap().unwrap();
    assert_eq!(rec.language, "fr-FR");
    assert!(!rec.include_dlcs);

    // Verify no Finalizing emitted after Completed
    let phases = phase_log.lock().unwrap().clone();
    if let Some(first_done) = phases.iter().position(|p| *p == DownloadPhase::Completed) {
        assert!(
            !phases[first_done + 1..].contains(&DownloadPhase::Finalizing),
            "saw Finalizing after Completed: {phases:?}"
        );
    }

    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_ownership_check_blocks_unowned_update_and_repair_while_allowing_intact_verify() {
    let raw = b"intact-payload-bytes".to_vec();
    let raw_md5 = md5_hex(&raw);
    let raw_comp = zlib_compress(&raw);
    let raw_comp_md5 = md5_hex(&raw_comp);

    let depot_json = format!(
        r#"{{"depot":{{"items":[{{"type":"DepotFile","path":"game.bin","flags":[],"chunks":[{{"md5":"{raw_md5}","size":{},"compressedMd5":"{raw_comp_md5}","compressedSize":{}}}]}}]}}}}"#,
        raw.len(),
        raw_comp.len()
    );
    let depot_hash = "d100aabbccddeeff0011223344556677";
    let bm_json = format!(
        r#"{{"version":2,"baseProductId":"7777","installDirectory":"UnownedGame","depots":[{{"productId":"7777","languages":["*"],"manifest":"{depot_hash}","size":{}}}]}}"#,
        raw.len()
    );

    let secure_link_hits = Arc::new(AtomicUsize::new(0));
    let sl_clone = secure_link_hits.clone();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server_base = format!("http://{addr}");
    let server_base_clone = server_base.clone();
    let depot_zlib = zlib_compress(depot_json.as_bytes());
    let bm_zlib = zlib_compress(bm_json.as_bytes());

    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let sb = server_base_clone.clone();
            let dz = depot_zlib.clone();
            let bz = bm_zlib.clone();
            let sl_hits = sl_clone.clone();
            tokio::spawn(async move {
                let mut buf = vec![0u8; 4096];
                let n = stream.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]);
                let line = req.lines().next().unwrap_or("");
                let (status, body): (u16, Vec<u8>) = if line
                    .contains("/products/7777/os/windows/builds")
                {
                    (
                        200,
                        format!(
                            r#"{{"items":[{{"build_id":"100","product_id":"7777","os":"windows","version_name":"1.0","generation":2,"link":"{sb}/bm100"}}]}}"#
                        )
                        .into_bytes(),
                    )
                } else if line.contains("/bm100") {
                    (200, bz)
                } else if line.contains(depot_hash) {
                    (200, dz)
                } else if line.contains("/secure_link") {
                    sl_hits.fetch_add(1, Ordering::SeqCst);
                    (403, b"Forbidden".to_vec())
                } else {
                    (404, Vec::new())
                };
                let hdr = format!(
                    "HTTP/1.1 {status} OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = stream.write_all(hdr.as_bytes()).await;
                let _ = stream.write_all(&body).await;
            });
        }
    });

    let dir = unique_test_dir("unowned_checks");
    let file_path = dir.join("game.bin");
    fs::write(&file_path, &raw).unwrap();
    save_install_record_atomic(
        &dir,
        &InstallRecord {
            product_id: "7777".into(),
            build_id: "100".into(),
            version_name: "1.0".into(),
            os: GameOs::Windows,
            language: "en-US".into(),
            source: InstallSource::Gen2,
            installer_id: None,
            include_dlcs: true,
            installed_dlcs: vec![],
            files: vec!["game.bin".into()],
            file_md5s: BTreeMap::new(),
        },
    )
    .unwrap();

    let mut cfg = AppConfig::default_for_host();
    cfg.add_game(
        "unowned".into(),
        GameConfig {
            name: "UnownedGame".into(),
            gog_id: Some("7777".into()),
            os: GameOs::Windows,
            exe: file_path.clone(),
            prefix: dir.clone(),
            install_dir: Some(dir.clone()),
            working_dir: None,
            args: vec![],
            env: BTreeMap::new(),
        },
    );
    let lib_client =
        LibraryClient::with_base_urls(server_base.clone(), server_base.clone(), server_base)
            .unwrap();
    let empty_owned = HashSet::new();

    // 1. update_game fails immediately with clear ownership error
    let err = update_game(
        &cfg,
        "unowned",
        &lib_client,
        &empty_owned,
        &mock_tokens(),
        None,
        UpdateOptions::default(),
        None,
        std::future::pending(),
    )
    .await
    .unwrap_err();
    assert!(
        err.to_string()
            .contains("not owned by the current GOG account"),
        "unexpected error: {err}"
    );

    // 2. verify_game on intact unowned install succeeds via local hashing (0 bytes downloaded)
    let ok = verify_game(
        &cfg,
        "unowned",
        &lib_client,
        &empty_owned,
        &mock_tokens(),
        None,
        ConcurrencyMode::Fixed(2),
        None,
        std::future::pending(),
    )
    .await
    .unwrap();
    assert_eq!(ok.bytes_downloaded, 0);
    assert_eq!(ok.bytes_reused, raw.len() as u64);

    // 3. Corrupt file -> verify_game fails before hitting secure_link with clear ownership error
    fs::write(&file_path, b"corrupted-local-file").unwrap();
    let err = verify_game(
        &cfg,
        "unowned",
        &lib_client,
        &empty_owned,
        &mock_tokens(),
        None,
        ConcurrencyMode::Fixed(2),
        None,
        std::future::pending(),
    )
    .await
    .unwrap_err();
    assert!(
        err.to_string()
            .contains("not owned by the current GOG account"),
        "unexpected error: {err}"
    );
    assert_eq!(
        secure_link_hits.load(Ordering::SeqCst),
        0,
        "must not hit secure_link for unowned repair"
    );

    // 4. MojoSetup corrupted unowned install also fails with clear ownership error
    let mut md5s = BTreeMap::new();
    md5s.insert("game.bin".into(), raw_md5);
    save_install_record_atomic(
        &dir,
        &InstallRecord {
            product_id: "7777".into(),
            build_id: "1.0".into(),
            version_name: "1.0".into(),
            os: GameOs::Linux,
            language: "en-US".into(),
            source: InstallSource::MojoSetup,
            installer_id: Some("inst".into()),
            include_dlcs: true,
            installed_dlcs: vec![],
            files: vec!["game.bin".into()],
            file_md5s: md5s,
        },
    )
    .unwrap();
    let err = verify_game(
        &cfg,
        "unowned",
        &lib_client,
        &empty_owned,
        &mock_tokens(),
        None,
        ConcurrencyMode::Fixed(2),
        None,
        std::future::pending(),
    )
    .await
    .unwrap_err();
    assert!(
        err.to_string()
            .contains("not owned by the current GOG account"),
        "unexpected error: {err}"
    );

    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_gen2_update_cleans_obsolete_dangling_symlink_and_replaces_symlink_with_file() {
    let dir = unique_test_dir("gen2_link_edge");
    let lib_dir = dir.join("lib");
    fs::create_dir_all(&lib_dir).unwrap();

    // Previous install had:
    // - lib/a_target.so (removed in v2)
    // - lib/z_dangling.so -> a_target.so (removed in v2; sorted after a_target.so so it becomes dangling!)
    // - lib/keep.bin (kept in v2)
    // - lib/alias.bin -> keep.bin (replaced by a regular DepotFile in v2!)
    fs::write(lib_dir.join("a_target.so"), b"OLD-SO").unwrap();
    std::os::unix::fs::symlink("a_target.so", lib_dir.join("z_dangling.so")).unwrap();
    fs::write(lib_dir.join("keep.bin"), b"KEEP-ORIGINAL").unwrap();
    std::os::unix::fs::symlink("keep.bin", lib_dir.join("alias.bin")).unwrap();

    save_install_record_atomic(
        &dir,
        &InstallRecord {
            product_id: "8888".into(),
            build_id: "B1".into(),
            version_name: "1.0".into(),
            os: GameOs::Linux,
            language: "en-US".into(),
            source: InstallSource::Gen2,
            installer_id: None,
            include_dlcs: true,
            installed_dlcs: vec![],
            files: vec![
                "lib/a_target.so".into(),
                "lib/alias.bin".into(),
                "lib/keep.bin".into(),
                "lib/z_dangling.so".into(),
            ],
            file_md5s: BTreeMap::new(),
        },
    )
    .unwrap();

    let keep_bytes = b"KEEP-ORIGINAL";
    let keep_comp = zlib_compress(keep_bytes);
    let alias_new_bytes = b"ALIAS-IS-NOW-A-REAL-FILE";
    let alias_comp = zlib_compress(alias_new_bytes);
    let alias_comp_md5 = md5_hex(&alias_comp);

    let depot_json = serde_json::json!({
        "version": 2,
        "depot": {
            "items": [
                {
                    "type": "DepotFile",
                    "path": "lib/keep.bin",
                    "md5": md5_hex(keep_bytes),
                    "chunks": [{
                        "md5": md5_hex(keep_bytes),
                        "size": keep_bytes.len(),
                        "compressedMd5": md5_hex(&keep_comp),
                        "compressedSize": keep_comp.len()
                    }]
                },
                {
                    "type": "DepotFile",
                    "path": "lib/alias.bin",
                    "md5": md5_hex(alias_new_bytes),
                    "chunks": [{
                        "md5": md5_hex(alias_new_bytes),
                        "size": alias_new_bytes.len(),
                        "compressedMd5": alias_comp_md5,
                        "compressedSize": alias_comp.len()
                    }]
                }
            ]
        }
    });
    let depot_zlib = zlib_compress(depot_json.to_string().as_bytes());
    let depot_hash = "d1d2d3d4d5d6d7d8d9d0d1d2d3d4d5d6";

    let build_manifest_json = serde_json::json!({
        "version": 2,
        "baseProductId": "8888",
        "installDirectory": "LinkGame",
        "depots": [{
            "manifest": depot_hash,
            "productId": "8888",
            "languages": ["*"],
            "osBitness": ["64"]
        }]
    });
    let build_zlib = zlib_compress(build_manifest_json.to_string().as_bytes());

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let base_clone = base_url.clone();
    let depot_zlib_arc = Arc::new(depot_zlib);
    let build_zlib_arc = Arc::new(build_zlib);
    let alias_comp_arc = Arc::new(alias_comp);
    let alias_comp_md5_clone = alias_comp_md5.clone();

    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let base_clone = base_clone.clone();
            let depot_zlib_arc = depot_zlib_arc.clone();
            let build_zlib_arc = build_zlib_arc.clone();
            let alias_comp_arc = alias_comp_arc.clone();
            let alias_comp_md5_clone = alias_comp_md5_clone.clone();
            tokio::spawn(async move {
                let mut buf = vec![0u8; 4096];
                let n = stream.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]);
                let line = req.lines().next().unwrap_or("");
                if line.contains("/products/8888/os/linux/builds") {
                    let body = serde_json::json!({
                        "items": [{
                            "build_id": "B2",
                            "product_id": "8888",
                            "os": "linux",
                            "version_name": "2.0",
                            "public": true,
                            "generation": 2,
                            "link": format!("{base_clone}/build/B2")
                        }]
                    })
                    .to_string();
                    write_http(&mut stream, "200 OK", body.as_bytes()).await;
                } else if line.contains("/build/B2") {
                    write_http(&mut stream, "200 OK", &build_zlib_arc).await;
                } else if line.contains(depot_hash) {
                    write_http(&mut stream, "200 OK", &depot_zlib_arc).await;
                } else if line.contains("/products/8888/secure_link") {
                    let body = serde_json::json!({
                        "urls": [{
                            "url_format": "{base_url}/{path}",
                            "parameters": {"base_url": format!("{base_clone}/cdn"), "path": ""},
                            "priority": 1,
                            "supports_generation": [2]
                        }]
                    })
                    .to_string();
                    write_http(&mut stream, "200 OK", body.as_bytes()).await;
                } else if line.contains(&alias_comp_md5_clone) {
                    write_http(&mut stream, "200 OK", &alias_comp_arc).await;
                } else {
                    write_http(&mut stream, "404 Not Found", b"not found").await;
                }
            });
        }
    });

    let mut cfg = AppConfig::default_for_host();
    cfg.games.clear();
    cfg.add_game(
        "linkgame".into(),
        GameConfig {
            name: "LinkGame".into(),
            gog_id: Some("8888".into()),
            os: GameOs::Linux,
            exe: lib_dir.join("keep.bin"),
            prefix: PathBuf::new(),
            install_dir: Some(dir.clone()),
            working_dir: None,
            args: vec![],
            env: BTreeMap::new(),
        },
    );
    let lib_client =
        LibraryClient::with_base_urls(base_url.clone(), base_url.clone(), base_url).unwrap();
    let owned: HashSet<u64> = [8888].into_iter().collect();

    let summary = update_game(
        &cfg,
        "linkgame",
        &lib_client,
        &owned,
        &mock_tokens(),
        None,
        UpdateOptions {
            lang: None,
            include_dlcs: None,
            concurrency: ConcurrencyMode::Fixed(1),
        },
        None,
        std::future::pending(),
    )
    .await
    .unwrap();

    // 1. Both obsolete file AND obsolete dangling symlink must be removed
    assert!(
        fs::symlink_metadata(lib_dir.join("a_target.so")).is_err(),
        "obsolete regular file should be removed"
    );
    assert!(
        fs::symlink_metadata(lib_dir.join("z_dangling.so")).is_err(),
        "obsolete dangling DepotLink symlink should be removed"
    );
    assert_eq!(summary.files_removed, 2);

    // 2. Replaced symlink must now be a regular file, and its old target must be untouched
    let alias_meta = fs::symlink_metadata(lib_dir.join("alias.bin")).unwrap();
    assert!(
        !alias_meta.file_type().is_symlink() && alias_meta.is_file(),
        "alias.bin should be a regular file, not a symlink"
    );
    assert_eq!(
        fs::read(lib_dir.join("alias.bin")).unwrap(),
        alias_new_bytes
    );
    assert_eq!(
        fs::read(lib_dir.join("keep.bin")).unwrap(),
        keep_bytes,
        "updating alias.bin must not overwrite old symlink target keep.bin"
    );

    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_install_game_preserves_concurrent_config_edits() {
    let exe_raw = b"MZ-concurrent-config-exe";
    let (exe_chunk, exe_comp) = make_chunk(exe_raw);
    let depot_hash = "cc330000000000000000000000000003";

    let depot = serde_json::json!({
        "version": 2,
        "depot": {
            "items": [{
                "type": "DepotFile",
                "path": "bin\\demo.exe",
                "flags": ["executable"],
                "md5": md5_hex(exe_raw),
                "chunks": [exe_chunk]
            }]
        }
    });
    let manifest = serde_json::json!({
        "version": 2,
        "baseProductId": "6001",
        "buildId": "2001",
        "installDirectory": "ConcurrentGame",
        "products": [{"name": "Concurrent Game", "productId": "6001"}],
        "depots": [{
            "manifest": depot_hash,
            "size": exe_raw.len(),
            "compressedSize": exe_comp.len(),
            "productId": "6001",
            "languages": ["en-US"],
            "osBitness": ["64"]
        }]
    });

    let dir = unique_test_dir("install_concurrent_cfg");
    let cfg_path = dir.join("config.toml");
    let mut cfg = AppConfig::default_for_host();
    cfg.games.clear();
    cfg.save_atomic(&cfg_path).unwrap();

    let cfg_path_for_server = cfg_path.clone();
    let other_exe = dir.join("other.exe");
    fs::write(&other_exe, b"other").unwrap();
    let other_exe_for_server = other_exe.clone();
    let dir_for_server = dir.clone();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base = format!("http://{addr}");
    let base_c = base.clone();
    let manifest_zlib = zlib_compress(manifest.to_string().as_bytes());
    let depot_zlib = zlib_compress(depot.to_string().as_bytes());
    let chunk_path = format!(
        "/store/6001/{}/{}/{}",
        &exe_chunk.compressed_md5[0..2],
        &exe_chunk.compressed_md5[2..4],
        exe_chunk.compressed_md5
    );
    let chunk_path_c = chunk_path.clone();
    let mutated = Arc::new(AtomicUsize::new(0));
    let mutated_c = mutated.clone();

    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let base = base_c.clone();
            let mz = manifest_zlib.clone();
            let dz = depot_zlib.clone();
            let ec = exe_comp.clone();
            let cp = chunk_path_c.clone();
            let cfg_p = cfg_path_for_server.clone();
            let o_exe = other_exe_for_server.clone();
            let d_srv = dir_for_server.clone();
            let mut_flag = mutated_c.clone();
            tokio::spawn(async move {
                let mut buf = vec![0u8; 4096];
                let n = stream.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]);
                let line = req.lines().next().unwrap_or("");
                if line.contains("/products/6001/os/windows/builds") {
                    let body = format!(
                        r#"{{"items":[{{"build_id":"2001","product_id":"6001","os":"windows","version_name":"1.0","generation":2,"link":"{base}/meta/m"}}]}}"#
                    );
                    write_http(&mut stream, "200 OK", body.as_bytes()).await;
                } else if line.contains("/meta/m") {
                    write_http(&mut stream, "200 OK", &mz).await;
                } else if line.contains(depot_hash) {
                    write_http(&mut stream, "200 OK", &dz).await;
                } else if line.contains("/secure_link") {
                    let body = format!(
                        r#"{{"urls":[{{"url_format":"{base}/store/6001/{{path}}","parameters":{{"path":""}},"priority":1,"supports_generation":[2],"fallback_only":false}}]}}"#
                    );
                    write_http(&mut stream, "200 OK", body.as_bytes()).await;
                } else if line.contains(&cp) {
                    if mut_flag.fetch_add(1, Ordering::SeqCst) == 0 {
                        let mut live = AppConfig::load_or_init(&cfg_p).unwrap();
                        live.runner.proton_path = "GE-Proton-Custom".into();
                        live.add_game(
                            "other".into(),
                            GameConfig {
                                name: "Other Game".into(),
                                gog_id: Some("9999".into()),
                                os: GameOs::Windows,
                                exe: o_exe,
                                prefix: d_srv.clone(),
                                install_dir: Some(d_srv.clone()),
                                working_dir: None,
                                args: vec![],
                                env: BTreeMap::new(),
                            },
                        );
                        let mut env = BTreeMap::new();
                        env.insert("MANGOHUD".into(), "1".into());
                        live.add_game(
                            "concurrent_game".into(),
                            GameConfig {
                                name: "Concurrent Game".into(),
                                gog_id: Some("6001".into()),
                                os: GameOs::Windows,
                                exe: d_srv.join("placeholder.exe"),
                                prefix: d_srv,
                                install_dir: None,
                                working_dir: None,
                                args: vec!["--skip-launcher".into()],
                                env,
                            },
                        );
                        live.save_atomic(&cfg_p).unwrap();
                    }
                    write_http(&mut stream, "200 OK", &ec).await;
                } else {
                    write_http(&mut stream, "404 Not Found", b"").await;
                }
            });
        }
    });

    let lib_client = LibraryClient::with_base_urls(base.clone(), base.clone(), base).unwrap();
    let cache = LibraryCache {
        synced_at: 1,
        user_id: None,
        games: vec![crate::library::OwnedGame {
            id: 6001,
            title: "Concurrent Game".into(),
            slug: "concurrent_game".into(),
            image: None,
            works_on: crate::library::WorksOn {
                windows: true,
                mac: false,
                linux: false,
            },
            dlc_count: 0,
        }],
        owned_ids: vec![6001],
    };

    install_game(
        &mut cfg,
        &cfg_path,
        &lib_client,
        &cache,
        &mock_tokens(),
        None,
        "6001",
        Some(&dir.join("install_container")),
        DownloadOptions {
            os: GameOs::Windows,
            lang: "en-US".into(),
            include_dlcs: true,
            concurrency: ConcurrencyMode::Fixed(1),
        },
        None,
        std::future::pending(),
    )
    .await
    .unwrap();

    let reloaded = AppConfig::load_or_init(&cfg_path).unwrap();
    assert_eq!(reloaded.runner.proton_path, "GE-Proton-Custom");
    assert!(
        reloaded.get_game("other").is_ok(),
        "unrelated game edit lost"
    );
    let installed = reloaded.get_game("concurrent_game").unwrap();
    assert_eq!(
        installed.env.get("MANGOHUD").map(String::as_str),
        Some("1"),
        "concurrent env edit on installing slug lost"
    );
    assert_eq!(
        installed.args,
        vec!["--skip-launcher"],
        "concurrent args edit on installing slug lost"
    );
    assert_eq!(cfg.runner.proton_path, "GE-Proton-Custom");

    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_install_game_fails_preflight_on_invalid_config_toml_without_downloading() {
    let dir = unique_test_dir("install_preflight_bad_cfg");
    let cfg_path = dir.join("config.toml");
    let broken_toml = "[runner]\numu_path = \"/usr/bin/true\"\n[games.broken";
    fs::write(&cfg_path, broken_toml).unwrap();

    let mut cfg = AppConfig::default_for_host();
    cfg.games.clear();
    cfg.runner.install_root = dir.join("games");

    let cache = LibraryCache {
        synced_at: 1,
        user_id: None,
        games: vec![crate::library::OwnedGame {
            id: 6002,
            title: "Preflight Test".into(),
            slug: "preflight_test".into(),
            image: None,
            works_on: crate::library::WorksOn {
                windows: true,
                mac: false,
                linux: false,
            },
            dlc_count: 0,
        }],
        owned_ids: vec![6002],
    };

    // Unreachable URL: proves preflight fails BEFORE any network request.
    let lib_client = LibraryClient::with_base_urls(
        "http://127.0.0.1:1".into(),
        "http://127.0.0.1:1".into(),
        "http://127.0.0.1:1".into(),
    )
    .unwrap();
    let tokens = crate::auth::AuthTokens {
        user_id: "1".into(),
        username: "u".into(),
        access_token: "tok".into(),
        refresh_token: "ref".into(),
        expires_at: u64::MAX,
    };

    let err = install_game(
        &mut cfg,
        &cfg_path,
        &lib_client,
        &cache,
        &tokens,
        None,
        "6002",
        None,
        DownloadOptions {
            os: GameOs::Windows,
            lang: "en-US".into(),
            include_dlcs: true,
            concurrency: ConcurrencyMode::Fixed(1),
        },
        None,
        std::future::pending(),
    )
    .await
    .unwrap_err();

    assert!(
        matches!(err, NebulaError::Config(_)),
        "expected Config preflight error, got: {err:?}"
    );
    assert_eq!(
        fs::read_to_string(&cfg_path).unwrap(),
        broken_toml,
        "broken config.toml must remain untouched"
    );
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_gen2_update_marks_cancel_leaves_unplayable_and_ignores_cancel_in_finalizing() {
    let new_raw = b"new-build-200-payload".to_vec();
    let new_md5 = md5_hex(&new_raw);
    let new_comp = zlib_compress(&new_raw);
    let new_comp_md5 = md5_hex(&new_comp);

    let depot_json = format!(
        r#"{{"depot":{{"items":[{{"type":"DepotFile","path":"game.bin","flags":[],"chunks":[{{"md5":"{new_md5}","size":{},"compressedMd5":"{new_comp_md5}","compressedSize":{}}}]}}]}}}}"#,
        new_raw.len(),
        new_comp.len()
    );
    let depot_hash = "aa11bb22cc33dd44ee55ff6600112233";
    let bm_json = format!(
        r#"{{"version":2,"baseProductId":"7788","installDirectory":"CritGame","depots":[{{"productId":"7788","languages":["*"],"manifest":"{depot_hash}","size":{}}}]}}"#,
        new_raw.len()
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv_url = format!("http://{addr}");
    let srv_url_clone = srv_url.clone();
    let new_comp_clone = new_comp;
    let new_comp_md5_clone = new_comp_md5;
    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let srv = srv_url_clone.clone();
            let bm = bm_json.clone();
            let dep = depot_json.clone();
            let chunk = new_comp_clone.clone();
            let chunk_md5 = new_comp_md5_clone.clone();
            tokio::spawn(async move {
                use tokio::io::AsyncReadExt;
                let mut buf = vec![0u8; 4096];
                let n = stream.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]);
                let path = req
                    .lines()
                    .next()
                    .and_then(|l| l.split_whitespace().nth(1))
                    .unwrap_or("");
                let (status, body) = if path.contains("/builds") {
                    (
                        "200 OK",
                        format!(
                            r#"{{"items":[{{"build_id":"200","product_id":"7788","version_name":"2.0","os":"windows","public":true,"generation":2,"link":"{srv}/meta/bm200"}}]}}"#
                        )
                        .into_bytes(),
                    )
                } else if path.contains("/meta/bm200") {
                    ("200 OK", zlib_compress(bm.as_bytes()))
                } else if path.contains(depot_hash) {
                    ("200 OK", zlib_compress(dep.as_bytes()))
                } else if path.contains("/secure_link") {
                    (
                        "200 OK",
                        format!(r#"{{"urls":[{{"url_format":"{srv}/cdn/{{path}}","parameters":{{"path":"chunks"}}}}]}}"#)
                            .into_bytes(),
                    )
                } else if path.contains(&chunk_md5) {
                    ("200 OK", chunk)
                } else {
                    ("404 Not Found", b"not found".to_vec())
                };
                write_http(&mut stream, status, &body).await;
            });
        }
    });

    let dir = unique_test_dir("gen2_crit_finalizing");
    fs::write(dir.join("game.bin"), b"old-build-100").unwrap();
    let mut prior_files = vec!["game.bin".to_string()];
    for i in 0..500 {
        let name = format!("obsolete_{i:04}.dat");
        fs::write(dir.join(&name), b"remove-me").unwrap();
        prior_files.push(name);
    }
    let prior = InstallRecord {
        product_id: "7788".into(),
        build_id: "100".into(),
        version_name: "1.0".into(),
        os: GameOs::Windows,
        language: "en-US".into(),
        source: InstallSource::Gen2,
        installer_id: None,
        include_dlcs: true,
        installed_dlcs: vec![],
        files: prior_files,
        file_md5s: BTreeMap::new(),
    };
    save_install_record_atomic(&dir, &prior).unwrap();

    let mut cfg = AppConfig::default_for_host();
    cfg.games.clear();
    cfg.add_game(
        "crit".into(),
        GameConfig {
            name: "Crit Game".into(),
            gog_id: Some("7788".into()),
            os: GameOs::Windows,
            exe: dir.join("game.bin"),
            prefix: dir.clone(),
            install_dir: Some(dir.clone()),
            working_dir: None,
            args: vec![],
            env: BTreeMap::new(),
        },
    );

    let lib_client =
        LibraryClient::with_base_urls(srv_url.clone(), srv_url.clone(), srv_url).unwrap();
    let owned: HashSet<u64> = [7788].into_iter().collect();

    let (tx, mut rx) = watch::channel(DownloadProgress::default());
    let (cancel_tx, cancel_rx) = tokio::sync::oneshot::channel::<()>();
    let cancel_fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let cancel_fired_clone = cancel_fired.clone();
    let snapshots = Arc::new(Mutex::new(Vec::new()));
    let snapshots_clone = snapshots.clone();
    let watcher = tokio::spawn(async move {
        let mut cancel_tx = Some(cancel_tx);
        while rx.changed().await.is_ok() {
            let p = rx.borrow().clone();
            if p.phase == DownloadPhase::Finalizing {
                if let Some(tx) = cancel_tx.take() {
                    let _ = tx.send(());
                    cancel_fired_clone.store(true, Ordering::Relaxed);
                }
            }
            snapshots_clone.lock().unwrap().push((
                p.phase,
                p.in_critical_phase,
                p.cancel_leaves_unplayable,
            ));
        }
    });

    let summary = update_game(
        &cfg,
        "crit",
        &lib_client,
        &owned,
        &mock_tokens(),
        None,
        UpdateOptions {
            concurrency: ConcurrencyMode::Fixed(1),
            ..Default::default()
        },
        Some(tx),
        async move {
            let _ = cancel_rx.await;
        },
    )
    .await
    .expect("cancel during Gen 2 Finalizing/cleanup must be ignored");
    let _ = watcher.await;

    assert!(
        cancel_fired.load(Ordering::Relaxed),
        "test must actually fire cancel during Finalizing"
    );
    assert_eq!(summary.build_id, "200");
    assert_eq!(summary.files_removed, 500);
    assert!(!dir.join("obsolete_0000.dat").exists());
    assert!(!dir.join("obsolete_0499.dat").exists());
    assert_eq!(fs::read(dir.join("game.bin")).unwrap(), new_raw);
    assert_eq!(load_install_record(&dir).unwrap().unwrap().build_id, "200");

    let log = snapshots.lock().unwrap().clone();
    assert!(
        log.iter()
            .any(|(ph, crit, unp)| *ph == DownloadPhase::Downloading && !*crit && *unp),
        "expected Downloading with cancel_leaves_unplayable=true, in_critical_phase=false: {log:?}"
    );
    assert!(
        log.iter()
            .any(|(ph, crit, _)| *ph == DownloadPhase::Finalizing && *crit),
        "expected Finalizing with in_critical_phase=true: {log:?}"
    );

    let _ = fs::remove_dir_all(&dir);
}
