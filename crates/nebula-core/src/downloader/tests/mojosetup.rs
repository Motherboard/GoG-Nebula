use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use crate::config::{AppConfig, GameConfig, GameOs};
use crate::downloader::mojosetup::{installer_part_name, MAX_INSTALLER_TRANSIENT_RETRIES};
use crate::downloader::test_support::{
    build_fake_mojosetup_sh, install_mock_linux_game, linux_install_opts, mock_owned_cache,
    mock_tokens, mojo_v, spawn_mock_mojosetup_server, spawn_route_server, unique_test_dir,
    MockInstallerFault, MockMojoOffer, RouteAction,
};
use crate::downloader::{
    estimate_update_size, install_game, update_game, verify_game, ConcurrencyMode, DownloadOptions,
    InstallSummary, UpdateOptions,
};
use crate::error::NebulaError;
use crate::library::LibraryClient;
use crate::manifest::{
    load_install_record, md5_hex, save_install_record_atomic, InstallRecord, InstallSource,
};

#[tokio::test]
async fn test_mojosetup_linux_install_resume_symlinks_verify_and_update() {
    let v1_sh = Arc::new(build_fake_mojosetup_sh(&[
        ("meta/gtk-2.0/ignored.txt", b"ignore-me", 0o100644),
        (
            "data/noarch/start.sh",
            b"#!/bin/sh\nexec ./game/bin\n",
            0o100755,
        ),
        (
            "data/noarch/gameinfo",
            b"Linux Quest\n1.0.0\n1000\nen-US\n9001\n",
            0o100644,
        ),
        ("data/noarch/old_asset.dat", b"obsolete-v1", 0o100644),
        ("data/noarch/lib/libfoo.so.1", b"ELF-LIB-V1", 0o100644),
        ("data/noarch/lib/libfoo.so", b"libfoo.so.1", 0o120777),
        ("data/x86_64/game/bin", b"ELF-64-V1", 0o100755),
        ("data/x86/game/bin", b"ELF-32-SHOULD-SKIP", 0o100755),
    ]));
    let v1_md5 = md5_hex(&v1_sh);

    let v2_sh = Arc::new(build_fake_mojosetup_sh(&[
        (
            "data/noarch/start.sh",
            b"#!/bin/sh\nexec ./game/bin --v2\n",
            0o100755,
        ),
        (
            "data/noarch/gameinfo",
            b"Linux Quest\n2.0.0\n2000\nen-US\n9001\n",
            0o100644,
        ),
        ("data/noarch/new_asset.dat", b"fresh-v2", 0o100644),
        ("data/noarch/lib/libfoo.so.1", b"ELF-LIB-V2", 0o100644),
        ("data/noarch/lib/libfoo.so", b"libfoo.so.1", 0o120777),
        ("data/x86_64/game/bin", b"ELF-64-V2", 0o100755),
    ]));
    let v2_md5 = md5_hex(&v2_sh);

    let version_flag = Arc::new(AtomicUsize::new(1));
    let range_hits = Arc::new(AtomicUsize::new(0));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base_url = format!("http://{addr}");

    let base_clone = base_url.clone();
    let v1_c = v1_sh.clone();
    let v2_c = v2_sh.clone();
    let v1_md5_c = v1_md5.clone();
    let v2_md5_c = v2_md5.clone();
    let ver_c = version_flag.clone();
    let range_c = range_hits.clone();

    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let base_url = base_clone.clone();
            let v1 = v1_c.clone();
            let v2 = v2_c.clone();
            let v1_md5 = v1_md5_c.clone();
            let v2_md5 = v2_md5_c.clone();
            let ver = ver_c.clone();
            let range_hits = range_c.clone();
            tokio::spawn(async move {
                let mut req_buf = vec![0u8; 8192];
                let n = stream.read(&mut req_buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&req_buf[..n]).into_owned();
                let line = req.lines().next().unwrap_or("");
                let cur_ver = ver.load(Ordering::SeqCst);

                if line.contains("/products/9001/os/linux/builds") {
                    let body = br#"{"items":[]}"#;
                    let hdr = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = stream.write_all(hdr.as_bytes()).await;
                    let _ = stream.write_all(body).await;
                } else if line.contains("/products/9001?expand=downloads") {
                    let (v_str, size) = if cur_ver == 1 {
                        ("1.0.0", v1.len())
                    } else {
                        ("2.0.0", v2.len())
                    };
                    let body = format!(
                        r#"{{
                            "downloads": {{
                                "installers": [{{
                                    "id": "installer_linux_en",
                                    "name": "Linux Quest",
                                    "os": "linux",
                                    "language": "en",
                                    "version": "{v_str}",
                                    "total_size": {size},
                                    "files": [{{
                                        "id": "en3installer0",
                                        "size": {size},
                                        "downlink": "{base_url}/downlink/9001"
                                    }}]
                                }}]
                            }},
                            "dlcs": []
                        }}"#
                    );
                    let hdr = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = stream.write_all(hdr.as_bytes()).await;
                    let _ = stream.write_all(body.as_bytes()).await;
                } else if line.contains("/downlink/9001") {
                    let body = format!(
                        r#"{{"downlink":"{base_url}/cdn/game.sh","checksum":"{base_url}/cdn/game.xml"}}"#
                    );
                    let hdr = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = stream.write_all(hdr.as_bytes()).await;
                    let _ = stream.write_all(body.as_bytes()).await;
                } else if line.contains("/cdn/game.xml") {
                    let (md5, size) = if cur_ver == 1 {
                        (v1_md5.as_str(), v1.len())
                    } else {
                        (v2_md5.as_str(), v2.len())
                    };
                    let body = format!(
                        r#"<file name="game.sh" available="1" md5="{md5}" total_size="{size}"></file>"#
                    );
                    let hdr = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = stream.write_all(hdr.as_bytes()).await;
                    let _ = stream.write_all(body.as_bytes()).await;
                } else if line.contains("/cdn/game.sh") {
                    let data: &[u8] = if cur_ver == 1 { &v1 } else { &v2 };
                    let range_start = req.lines().find_map(|l| {
                        let lower = l.to_ascii_lowercase();
                        lower
                            .strip_prefix("range: bytes=")
                            .and_then(|r| r.split('-').next())
                            .and_then(|s| s.trim().parse::<usize>().ok())
                    });
                    if let Some(start) = range_start {
                        range_hits.fetch_add(1, Ordering::SeqCst);
                        let slice = &data[start.min(data.len())..];
                        let hdr = format!(
                            "HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            slice.len()
                        );
                        let _ = stream.write_all(hdr.as_bytes()).await;
                        let _ = stream.write_all(slice).await;
                    } else {
                        let hdr = format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            data.len()
                        );
                        let _ = stream.write_all(hdr.as_bytes()).await;
                        let _ = stream.write_all(data).await;
                    }
                } else {
                    let _ = stream
                        .write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                        .await;
                }
            });
        }
    });

    let root = unique_test_dir("mojosetup_e2e");
    let install_dir = root.join("linux_quest");
    fs::create_dir_all(&install_dir).unwrap();
    // Seed first 64 bytes of .part to exercise HTTP Range resume
    fs::write(
        install_dir.join(".installer-en3installer0.v1_0_0.sh.part"),
        &v1_sh[..64],
    )
    .unwrap();

    let cfg_path = root.join("config.toml");
    let mut cfg = AppConfig::default_for_host();
    cfg.games.clear();
    let lib_client =
        LibraryClient::with_base_urls(base_url.clone(), base_url.clone(), base_url.clone())
            .unwrap()
            .with_api_base_url(base_url);
    let cache = mock_owned_cache(9001, "Linux Quest", "linux_quest", GameOs::Linux);

    // 1. Install v1 (with Range resume)
    let summary = install_game(
        &mut cfg,
        &cfg_path,
        &lib_client,
        &cache,
        &mock_tokens(),
        None,
        "9001",
        Some(&install_dir),
        DownloadOptions {
            os: GameOs::Linux,
            lang: "en-US".into(),
            include_dlcs: true,
            concurrency: ConcurrencyMode::Fixed(2),
            in_place: false,
        },
        None,
        std::future::pending(),
    )
    .await
    .unwrap();

    assert_eq!(
        range_hits.load(Ordering::SeqCst),
        1,
        "expected HTTP Range resume"
    );
    assert_eq!(summary.version_name, "1.0.0");
    assert_eq!(summary.exe, install_dir.join("start.sh"));
    assert!(!install_dir
        .join(".installer-en3installer0.v1_0_0.sh.part")
        .exists());
    assert!(!install_dir.join("meta/gtk-2.0/ignored.txt").exists());
    assert_eq!(
        fs::read(install_dir.join("game/bin")).unwrap(),
        b"ELF-64-V1"
    );
    assert_ne!(
        fs::metadata(install_dir.join("start.sh"))
            .unwrap()
            .permissions()
            .mode()
            & 0o111,
        0
    );
    let link_meta = fs::symlink_metadata(install_dir.join("lib/libfoo.so")).unwrap();
    assert!(link_meta.file_type().is_symlink());
    assert_eq!(
        fs::read_link(install_dir.join("lib/libfoo.so")).unwrap(),
        PathBuf::from("libfoo.so.1")
    );
    let rec = load_install_record(&install_dir).unwrap().unwrap();
    assert_eq!(rec.source, InstallSource::MojoSetup);
    assert!(rec.file_md5s.contains_key("game/bin"));

    // 2. Verify intact install -> 0 bytes downloaded
    let owned_set = cache.owned_id_set();
    let ver_ok = verify_game(
        &cfg,
        "linux_quest",
        &lib_client,
        &owned_set,
        &mock_tokens(),
        None,
        ConcurrencyMode::Fixed(2),
        None,
        std::future::pending(),
    )
    .await
    .unwrap();
    assert_eq!(ver_ok.bytes_downloaded, 0);
    assert!(ver_ok.bytes_reused > 0);

    // 3. Corrupt game/bin -> verify re-downloads and repairs it
    fs::write(install_dir.join("game/bin"), b"CORRUPTED").unwrap();
    let ver_fix = verify_game(
        &cfg,
        "linux_quest",
        &lib_client,
        &owned_set,
        &mock_tokens(),
        None,
        ConcurrencyMode::Fixed(2),
        None,
        std::future::pending(),
    )
    .await
    .unwrap();
    assert!(ver_fix.bytes_downloaded > 0);
    assert_eq!(
        fs::read(install_dir.join("game/bin")).unwrap(),
        b"ELF-64-V1"
    );

    // 4. Update v1 -> v2: removes obsolete file, preserves untracked save
    fs::write(install_dir.join("user_save.sav"), b"MY-SAVE").unwrap();
    version_flag.store(2, Ordering::SeqCst);
    let upd = update_game(
        &cfg,
        "linux_quest",
        &lib_client,
        &owned_set,
        &mock_tokens(),
        None,
        UpdateOptions::default(),
        None,
        std::future::pending(),
    )
    .await
    .unwrap();
    assert_eq!(upd.version_name, "2.0.0");
    assert_eq!(upd.files_removed, 1);
    assert!(!install_dir.join("old_asset.dat").exists());
    assert_eq!(
        fs::read(install_dir.join("new_asset.dat")).unwrap(),
        b"fresh-v2"
    );
    assert_eq!(
        fs::read(install_dir.join("user_save.sav")).unwrap(),
        b"MY-SAVE"
    );

    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn test_mojosetup_verify_refuses_to_repair_with_a_newer_installer() {
    let srv = spawn_mock_mojosetup_server(
        "9101",
        MockMojoOffer {
            version: "1.0.0".into(),
            file_id: "en3installer0".into(),
            sh: Arc::new(mojo_v("v1")),
            with_checksum: true,
            truncate_next_full_download_at: None,
            hide_size: false,
            fail_next_n_with: None,
        },
    )
    .await;
    let root = unique_test_dir("mojo_verify_pin");
    let install_dir = root.join("game");
    let mut cfg = AppConfig::default_for_host();
    cfg.games.clear();
    let cache = mock_owned_cache(9101, "Mock Linux Game", "mock_game", GameOs::Linux);
    let lib = srv.lib_client();
    install_game(
        &mut cfg,
        &root.join("config.toml"),
        &lib,
        &cache,
        &mock_tokens(),
        None,
        "9101",
        Some(&install_dir),
        linux_install_opts(),
        None,
        std::future::pending(),
    )
    .await
    .unwrap();

    // GOG now ships 1.1.0, and the local install is damaged
    {
        let mut o = srv.offer.lock().unwrap();
        o.version = "1.1.0".into();
        o.sh = Arc::new(mojo_v("v1.1"));
    }
    fs::write(install_dir.join("game.bin"), b"CORRUPT").unwrap();

    let err = verify_game(
        &cfg,
        "mock_game",
        &lib,
        &cache.owned_id_set(),
        &mock_tokens(),
        None,
        ConcurrencyMode::Fixed(1),
        None,
        std::future::pending(),
    )
    .await
    .expect_err("verify must not repair 1.0.0 with the 1.1.0 installer");
    assert!(
        err.to_string().contains("update the game"),
        "error should point at `update`: {err}"
    );
    let rec = load_install_record(&install_dir).unwrap().unwrap();
    assert_eq!(
        rec.build_id, "1.0.0",
        "install record must not claim the new version"
    );
    assert_eq!(fs::read(install_dir.join("game.bin")).unwrap(), b"CORRUPT");
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn test_gen1_update_check_ignores_gog_version_suffix_for_gameinfo_installs() {
    let srv = spawn_mock_mojosetup_server(
        "9102",
        MockMojoOffer {
            version: "2.6.6.0 (gog-4)".into(),
            file_id: "en3installer0".into(),
            sh: Arc::new(mojo_v("v2")),
            with_checksum: true,
            truncate_next_full_download_at: None,
            hide_size: false,
            fail_next_n_with: None,
        },
    )
    .await;
    let dir = unique_test_dir("gen1_suffix");
    fs::write(
        dir.join("gameinfo"),
        "Mock Linux Game\n2.6.6.0\n91496\nen-US\n9102\n",
    )
    .unwrap();
    fs::write(dir.join("start.sh"), "#!/bin/sh\n").unwrap();
    let game = GameConfig {
        name: "Mock Linux Game".into(),
        gog_id: Some("9102".into()),
        os: GameOs::Linux,
        exe: dir.join("start.sh"),
        prefix: PathBuf::new(),
        install_dir: Some(dir.clone()),
        working_dir: None,
        use_wayland: None,
        args: vec![],
        env: BTreeMap::new(),
    };
    let status = srv
        .lib_client()
        .check_update_with_token(&game, Some("tok"))
        .await
        .unwrap();
    assert!(
        matches!(status, crate::library::UpdateCheckStatus::UpToDate { .. }),
        "2.6.6.0 vs `2.6.6.0 (gog-4)` must be up to date, got {status:?}"
    );
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_mojosetup_never_splices_a_partial_download_of_another_version() {
    // No checksum XML, so nothing would catch a spliced installer after the fact
    let srv = spawn_mock_mojosetup_server(
        "9103",
        MockMojoOffer {
            version: "1.1.0".into(),
            file_id: "en3installer0".into(),
            sh: Arc::new(mojo_v("v1.1")),
            with_checksum: false,
            truncate_next_full_download_at: None,
            hide_size: false,
            fail_next_n_with: None,
        },
    )
    .await;
    let root = unique_test_dir("mojo_stale_part");
    let install_dir = root.join("game");
    fs::create_dir_all(&install_dir).unwrap();
    // Interrupted download of the 1.0.0 installer for the same installer file id
    let stale = install_dir.join(".installer-en3installer0.sh.part");
    fs::write(&stale, &mojo_v("v1")[..60]).unwrap();

    install_mock_linux_game(&srv, 9103, &install_dir)
        .await
        .expect("install must succeed from a clean download");
    assert_eq!(fs::read(install_dir.join("game.bin")).unwrap(), b"ELF-v1.1");
    assert!(
        srv.range_requests.lock().unwrap().is_empty(),
        "must not resume another version's partial download"
    );
    assert!(
        !stale.exists(),
        "stale partial download should be cleaned up"
    );
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn test_mojosetup_resumes_after_a_mid_stream_connection_reset() {
    let sh = mojo_v("v1");
    let cut = 40usize;
    assert!(sh.len() > cut);
    let srv = spawn_mock_mojosetup_server(
        "9104",
        MockMojoOffer {
            version: "1.0.0".into(),
            file_id: "en3installer0".into(),
            sh: Arc::new(sh),
            with_checksum: true,
            truncate_next_full_download_at: Some(cut),
            hide_size: false,
            fail_next_n_with: None,
        },
    )
    .await;
    let root = unique_test_dir("mojo_reset");
    let install_dir = root.join("game");

    install_mock_linux_game(&srv, 9104, &install_dir)
        .await
        .expect("a dropped connection should be retried, not fail the install");
    assert_eq!(fs::read(install_dir.join("game.bin")).unwrap(), b"ELF-v1");
    assert_eq!(
        *srv.range_requests.lock().unwrap(),
        vec![cut],
        "retry should resume from the bytes already on disk"
    );
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn test_mojosetup_discards_an_oversized_partial_download() {
    let sh = mojo_v("v1");
    let srv = spawn_mock_mojosetup_server(
        "9105",
        MockMojoOffer {
            version: "1.0.0".into(),
            file_id: "en3installer0".into(),
            sh: Arc::new(sh.clone()),
            with_checksum: false,
            truncate_next_full_download_at: None,
            hide_size: false,
            fail_next_n_with: None,
        },
    )
    .await;
    let root = unique_test_dir("mojo_oversized");
    let install_dir = root.join("game");
    fs::create_dir_all(&install_dir).unwrap();
    let mut junk = mojo_v("OLD");
    junk.resize(sh.len() + 64, b'X');
    fs::write(
        install_dir.join(installer_part_name("en3installer0", "1.0.0")),
        &junk,
    )
    .unwrap();

    install_mock_linux_game(&srv, 9105, &install_dir)
        .await
        .expect("install must succeed from a fresh download");
    assert_eq!(fs::read(install_dir.join("game.bin")).unwrap(), b"ELF-v1");
    assert_eq!(srv.installer_requests.load(Ordering::SeqCst), 1);
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn test_mojosetup_restarts_cleanly_on_416_when_size_is_unknown() {
    let sh = mojo_v("v1");
    let srv = spawn_mock_mojosetup_server(
        "9106",
        MockMojoOffer {
            version: "1.0.0".into(),
            file_id: "en3installer0".into(),
            sh: Arc::new(sh.clone()),
            with_checksum: false,
            truncate_next_full_download_at: None,
            hide_size: true,
            fail_next_n_with: None,
        },
    )
    .await;
    let root = unique_test_dir("mojo_416");
    let install_dir = root.join("game");
    fs::create_dir_all(&install_dir).unwrap();
    // A leftover at least as long as the installer makes the Range request unsatisfiable
    let mut leftover = mojo_v("OLD");
    leftover.resize(sh.len() + 8, b'X');
    fs::write(
        install_dir.join(installer_part_name("en3installer0", "1.0.0")),
        &leftover,
    )
    .unwrap();

    install_mock_linux_game(&srv, 9106, &install_dir)
        .await
        .expect("a 416 on an unknown-size leftover should restart the download");
    assert_eq!(fs::read(install_dir.join("game.bin")).unwrap(), b"ELF-v1");
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn test_mojosetup_reports_no_reused_bytes_after_discarding_a_bad_resume() {
    let sh = mojo_v("v1");
    let srv = spawn_mock_mojosetup_server(
        "9107",
        MockMojoOffer {
            version: "1.0.0".into(),
            file_id: "en3installer0".into(),
            sh: Arc::new(sh.clone()),
            with_checksum: true,
            truncate_next_full_download_at: None,
            hide_size: false,
            fail_next_n_with: None,
        },
    )
    .await;
    let root = unique_test_dir("mojo_bad_resume");
    let install_dir = root.join("game");
    fs::create_dir_all(&install_dir).unwrap();
    // Same length prefix, wrong bytes: resume succeeds but the MD5 check fails
    let bad_prefix = vec![b'Z'; sh.len() / 2];
    fs::write(
        install_dir.join(installer_part_name("en3installer0", "1.0.0")),
        &bad_prefix,
    )
    .unwrap();

    let summary = install_mock_linux_game(&srv, 9107, &install_dir)
        .await
        .expect("bad resume should fall back to a clean download");
    assert_eq!(fs::read(install_dir.join("game.bin")).unwrap(), b"ELF-v1");
    assert_eq!(
        summary.bytes_reused, 0,
        "discarded bytes must not count as reused"
    );
    assert_eq!(
        summary.bytes_downloaded,
        (sh.len() - sh.len() / 2 + sh.len()) as u64
    );
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn test_reinstall_keeps_custom_args_of_the_same_product() {
    let srv = spawn_mock_mojosetup_server(
        "9108",
        MockMojoOffer {
            version: "1.0.0".into(),
            file_id: "en3installer0".into(),
            sh: Arc::new(mojo_v("v1")),
            with_checksum: true,
            truncate_next_full_download_at: None,
            hide_size: false,
            fail_next_n_with: None,
        },
    )
    .await;
    let root = unique_test_dir("reinstall_args");
    let install_dir = root.join("game");
    let mut cfg = AppConfig::default_for_host();
    cfg.games.clear();
    cfg.add_game(
        "mock_game".into(),
        GameConfig {
            name: "Mock Linux Game".into(),
            gog_id: Some("9108".into()),
            os: GameOs::Linux,
            exe: install_dir.join("start.sh"),
            prefix: PathBuf::new(),
            install_dir: Some(install_dir.clone()),
            working_dir: None,
            use_wayland: None,
            args: vec!["--windowed".into()],
            env: BTreeMap::new(),
        },
    );
    install_game(
        &mut cfg,
        &root.join("config.toml"),
        &srv.lib_client(),
        &mock_owned_cache(9108, "Mock Linux Game", "mock_game", GameOs::Linux),
        &mock_tokens(),
        None,
        "9108",
        Some(&install_dir),
        linux_install_opts(),
        None,
        std::future::pending(),
    )
    .await
    .unwrap();
    assert_eq!(
        cfg.get_game("mock_game").unwrap().args,
        vec!["--windowed".to_string()]
    );
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn test_verify_without_install_record_does_not_claim_corruption_when_unowned() {
    let dir = unique_test_dir("verify_no_record");
    fs::write(
        dir.join("gameinfo"),
        "Mock Linux Game\n1.0.0\n100\nen-US\n9109\n",
    )
    .unwrap();
    fs::write(dir.join("start.sh"), "#!/bin/sh\n").unwrap();
    let mut cfg = AppConfig::default_for_host();
    cfg.games.clear();
    cfg.add_game(
        "manual".into(),
        GameConfig {
            name: "Manual".into(),
            gog_id: Some("9109".into()),
            os: GameOs::Linux,
            exe: dir.join("start.sh"),
            prefix: PathBuf::new(),
            install_dir: Some(dir.clone()),
            working_dir: None,
            use_wayland: None,
            args: vec![],
            env: BTreeMap::new(),
        },
    );
    let lib = LibraryClient::with_base_urls(
        "http://127.0.0.1:1".into(),
        "http://127.0.0.1:1".into(),
        "http://127.0.0.1:1".into(),
    )
    .unwrap();
    let err = verify_game(
        &cfg,
        "manual",
        &lib,
        &HashSet::new(),
        &mock_tokens(),
        None,
        ConcurrencyMode::Fixed(1),
        None,
        std::future::pending(),
    )
    .await
    .unwrap_err();
    let msg = err.to_string();
    assert!(
        !msg.contains("found missing/corrupt files"),
        "no hashes were checked, so the error must not claim corruption: {msg}"
    );
    assert!(
        msg.contains("not owned"),
        "error should still explain ownership: {msg}"
    );
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_mojosetup_update_skips_redownload_when_only_gog_suffix_differs() {
    let srv = spawn_mock_mojosetup_server(
        "9112",
        MockMojoOffer {
            version: "1.0.0 (gog-2)".into(),
            file_id: "en3installer0".into(),
            sh: Arc::new(mojo_v("v1")),
            with_checksum: true,
            truncate_next_full_download_at: None,
            hide_size: false,
            fail_next_n_with: None,
        },
    )
    .await;

    let dir = unique_test_dir("mojo_upd_suffix");
    fs::write(dir.join("start.sh"), b"#!/bin/sh\n").unwrap();
    save_install_record_atomic(
        &dir,
        &InstallRecord {
            product_id: "9112".into(),
            build_id: "1.0.0".into(),
            version_name: "1.0.0".into(),
            os: GameOs::Linux,
            language: "en-US".into(),
            source: InstallSource::MojoSetup,
            installer_id: Some("installer_linux_en".into()),
            include_dlcs: true,
            installed_dlcs: vec![],
            files: vec!["start.sh".into()],
            file_md5s: BTreeMap::new(),
        },
    )
    .unwrap();

    let mut cfg = AppConfig::default_for_host();
    cfg.games.clear();
    cfg.add_game(
        "suffixgame".into(),
        GameConfig {
            name: "Suffix Game".into(),
            gog_id: Some("9112".into()),
            os: GameOs::Linux,
            exe: dir.join("start.sh"),
            prefix: PathBuf::new(),
            install_dir: Some(dir.clone()),
            working_dir: None,
            use_wayland: None,
            args: vec![],
            env: BTreeMap::new(),
        },
    );
    let owned: HashSet<u64> = [9112].into_iter().collect();

    let summary = update_game(
        &cfg,
        "suffixgame",
        &srv.lib_client(),
        &owned,
        &mock_tokens(),
        None,
        UpdateOptions::default(),
        None,
        std::future::pending(),
    )
    .await
    .unwrap();

    assert_eq!(summary.bytes_downloaded, 0);
    assert_eq!(
        srv.installer_requests.load(Ordering::SeqCst),
        0,
        "update_game should treat 1.0.0 vs 1.0.0 (gog-2) as up to date"
    );
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_mojosetup_retries_transient_503_and_succeeds() {
    let sh = mojo_v("v1");
    let srv = spawn_mock_mojosetup_server(
        "9113",
        MockMojoOffer {
            version: "1.0.0".into(),
            file_id: "en3installer0".into(),
            sh: Arc::new(sh),
            with_checksum: true,
            truncate_next_full_download_at: None,
            hide_size: false,
            fail_next_n_with: Some((MockInstallerFault::Status(503), 1)),
        },
    )
    .await;
    let root = unique_test_dir("mojo_503_once");
    let install_dir = root.join("game");

    install_mock_linux_game(&srv, 9113, &install_dir)
        .await
        .expect("single transient 503 should be retried and succeed");
    assert_eq!(fs::read(install_dir.join("game.bin")).unwrap(), b"ELF-v1");
    assert_eq!(
        srv.installer_requests.load(Ordering::SeqCst),
        2,
        "expected 1 failed attempt + 1 retry"
    );
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn test_mojosetup_fails_after_exhausting_transient_503_retries() {
    let sh = mojo_v("v1");
    let srv = spawn_mock_mojosetup_server(
        "9114",
        MockMojoOffer {
            version: "1.0.0".into(),
            file_id: "en3installer0".into(),
            sh: Arc::new(sh),
            with_checksum: true,
            truncate_next_full_download_at: None,
            hide_size: false,
            fail_next_n_with: Some((MockInstallerFault::Status(503), usize::MAX)),
        },
    )
    .await;
    let root = unique_test_dir("mojo_503_exhaust");
    let install_dir = root.join("game");

    let err = install_mock_linux_game(&srv, 9114, &install_dir)
        .await
        .expect_err("persistent 503 must fail once retries are exhausted");
    assert!(
        matches!(err, NebulaError::Download(ref msg) if msg.contains("503")),
        "expected Download error mentioning HTTP 503, got {err:?}"
    );
    assert_eq!(
        srv.installer_requests.load(Ordering::SeqCst),
        MAX_INSTALLER_TRANSIENT_RETRIES + 1,
        "expected exactly MAX_INSTALLER_TRANSIENT_RETRIES + 1 attempts"
    );
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn test_mojosetup_retries_a_failed_installer_request_and_succeeds() {
    let sh = mojo_v("v1");
    let srv = spawn_mock_mojosetup_server(
        "9115",
        MockMojoOffer {
            version: "1.0.0".into(),
            file_id: "en3installer0".into(),
            sh: Arc::new(sh),
            with_checksum: true,
            truncate_next_full_download_at: None,
            hide_size: false,
            fail_next_n_with: Some((MockInstallerFault::HangUp, 1)),
        },
    )
    .await;
    let root = unique_test_dir("mojo_hangup_once");
    let install_dir = root.join("game");

    install_mock_linux_game(&srv, 9115, &install_dir)
        .await
        .expect("a single failed installer request should be retried and succeed");
    assert_eq!(fs::read(install_dir.join("game.bin")).unwrap(), b"ELF-v1");
    assert_eq!(
        srv.installer_requests.load(Ordering::SeqCst),
        2,
        "expected 1 failed request + 1 retry"
    );
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn test_mojosetup_fails_after_exhausting_failed_installer_request_retries() {
    let sh = mojo_v("v1");
    let srv = spawn_mock_mojosetup_server(
        "9116",
        MockMojoOffer {
            version: "1.0.0".into(),
            file_id: "en3installer0".into(),
            sh: Arc::new(sh),
            with_checksum: true,
            truncate_next_full_download_at: None,
            hide_size: false,
            fail_next_n_with: Some((MockInstallerFault::HangUp, usize::MAX)),
        },
    )
    .await;
    let root = unique_test_dir("mojo_hangup_exhaust");
    let install_dir = root.join("game");

    let err = install_mock_linux_game(&srv, 9116, &install_dir)
        .await
        .expect_err("installer requests that keep failing must fail once retries are exhausted");
    assert!(
        matches!(err, NebulaError::Http(_)),
        "expected an Http error from the failed request, got {err:?}"
    );
    assert_eq!(
        srv.installer_requests.load(Ordering::SeqCst),
        MAX_INSTALLER_TRANSIENT_RETRIES + 1,
        "expected exactly MAX_INSTALLER_TRANSIENT_RETRIES + 1 attempts"
    );
    let _ = fs::remove_dir_all(&root);
}

/// Installs a game whose next `times` installer requests fail with `fault`. The first
/// `on_disk` bytes are there from an earlier try. Also returns the number of requests.
async fn install_with_faults(
    name: &str,
    on_disk: usize,
    fault: MockInstallerFault,
    times: usize,
) -> (Result<InstallSummary, NebulaError>, usize) {
    let sh = mojo_v("v1");
    let root = unique_test_dir(name);
    let install_dir = root.join("game");
    fs::create_dir_all(&install_dir).unwrap();
    let part = install_dir.join(installer_part_name("en3installer0", "1.0.0"));
    fs::write(part, &sh[..on_disk]).unwrap();
    let mut offer = MockMojoOffer::new("1.0.0", sh);
    offer.fail_next_n_with = Some((fault, times));
    let srv = spawn_mock_mojosetup_server("9117", offer).await;

    let result = install_mock_linux_game(&srv, 9117, &install_dir).await;

    if result.is_ok() {
        assert_eq!(fs::read(install_dir.join("game.bin")).unwrap(), b"ELF-v1");
    }
    let _ = fs::remove_dir_all(&root);
    (result, srv.installer_requests.load(Ordering::SeqCst))
}

#[tokio::test]
async fn test_mojosetup_goes_on_while_each_connection_brings_something() {
    let interruptions = MAX_INSTALLER_TRANSIENT_RETRIES + 2;
    let size = mojo_v("v1").len();
    assert!(size > 30 + 40 * interruptions, "{size}");

    let fault = MockInstallerFault::BreakOff(40);
    let (result, requests) = install_with_faults("mojo_poor_line", 30, fault, interruptions).await;

    let summary = result.expect("every connection brought something");
    assert_eq!(requests, interruptions + 1);
    assert_eq!(summary.bytes_reused, 30, "only what an earlier try left");
    assert_eq!(summary.bytes_downloaded, size as u64 - 30);
}

#[tokio::test]
async fn test_mojosetup_gives_up_if_connections_bring_nothing_new() {
    for (name, fault) in [
        ("mojo_no_bytes", MockInstallerFault::BreakOff(0)),
        ("mojo_no_range", MockInstallerFault::BreakOffFromStart(40)),
    ] {
        let attempts = install_with_faults(name, 40, fault, usize::MAX);
        let (result, requests) = tokio::time::timeout(Duration::from_secs(20), attempts)
            .await
            .unwrap_or_else(|_| panic!("{name} never ends"));

        let err = result.expect_err(name);
        assert!(matches!(err, NebulaError::Http(_)), "{name}: {err:?}");
        assert_eq!(requests, MAX_INSTALLER_TRANSIENT_RETRIES + 1, "{name}");
    }
}

/// The useless file that was deleted was longer than what each connection brings.
#[tokio::test]
async fn test_mojosetup_goes_on_after_it_had_to_start_over() {
    let sh = mojo_v("v1");
    let interruptions = MAX_INSTALLER_TRANSIENT_RETRIES + 2;
    let root = unique_test_dir("mojo_start_over");
    let install_dir = root.join("game");
    fs::create_dir_all(&install_dir).unwrap();
    let part = install_dir.join(installer_part_name("en3installer0", "1.0.0"));
    fs::write(part, vec![b'Z'; sh.len() + 1]).unwrap();
    let mut offer = MockMojoOffer::new("1.0.0", sh);
    // Nebula then finds out only from the server that the file is too long.
    offer.hide_size = true;
    offer.with_checksum = false;
    offer.fail_next_n_with = Some((MockInstallerFault::BreakOff(40), interruptions));
    let srv = spawn_mock_mojosetup_server("9118", offer).await;

    let result = install_mock_linux_game(&srv, 9118, &install_dir).await;

    result.expect("every connection brought something");
    assert_eq!(fs::read(install_dir.join("game.bin")).unwrap(), b"ELF-v1");
    let requests = srv.installer_requests.load(Ordering::SeqCst);
    assert_eq!(requests, 1 + interruptions + 1);
    let _ = fs::remove_dir_all(&root);
}

#[tokio::test]
async fn test_mojosetup_counts_reused_bytes_if_the_first_request_fails() {
    let fault = MockInstallerFault::Status(503);
    let (result, _) = install_with_faults("mojo_reused_after_503", 40, fault, 1).await;

    let summary = result.unwrap();
    assert_eq!(summary.bytes_reused, 40);
    assert_eq!(summary.bytes_downloaded, mojo_v("v1").len() as u64 - 40);
}

/// A Linux game (9001) at `version` with a DLC (9002) of one file each.
async fn game_with_dlc(version: &str, dlc_status: &'static str) -> LibraryClient {
    let version = version.to_string();
    let base = spawn_route_server(
        move |base| {
            let mut routes = HashMap::new();
            for (id, file, dlcs) in [
                (
                    "9001",
                    "data/noarch/start.sh",
                    json!({"products": [{"id": 9002}]}),
                ),
                ("9002", "data/noarch/dlc.dat", json!([])),
            ] {
                let sh = build_fake_mojosetup_sh(&[(file, version.as_bytes(), 0o100755)]);
                let product = json!({
                    "downloads": {"installers": [{
                        "id": "installer_linux_en", "name": id, "os": "linux", "language": "en",
                        "version": version, "total_size": sh.len(),
                        "files": [{
                            "id": "en3installer0", "size": sh.len(),
                            "downlink": format!("{base}/downlink/{id}"),
                        }],
                    }]},
                    "dlcs": dlcs,
                });
                let link = json!({
                    "downlink": format!("{base}/cdn/{id}.sh"),
                    "checksum": format!("{base}/cdn/{id}.xml"),
                });
                let sum = format!(
                    r#"<file name="{id}.sh" available="1" md5="{}" total_size="{}"></file>"#,
                    md5_hex(&sh),
                    sh.len()
                );
                routes.insert(format!("/products/{id}"), product.to_string().into_bytes());
                routes.insert(format!("/downlink/{id}"), link.to_string().into_bytes());
                routes.insert(format!("/cdn/{id}.xml"), sum.into_bytes());
                routes.insert(format!("/cdn/{id}.sh"), sh);
            }
            routes
        },
        move |line| {
            if line.contains("/products/9002") && dlc_status != "200" {
                RouteAction::Status(dlc_status)
            } else {
                RouteAction::Serve
            }
        },
    )
    .await;
    LibraryClient::with_base_urls(base.clone(), base.clone(), base.clone())
        .unwrap()
        .with_api_base_url(base)
}

#[tokio::test]
async fn test_failed_request_for_a_dlc_never_removes_it() {
    let root = unique_test_dir("mojo_dlc");
    let install_dir = root.join("game");
    let mut cfg = AppConfig::default_for_host();
    cfg.games.clear();
    let mut cache = mock_owned_cache(9001, "Linux Quest", "linux_quest", GameOs::Linux);
    cache.owned_ids.push(9002);
    let owned = cache.owned_id_set();
    install_game(
        &mut cfg,
        &root.join("config.toml"),
        &game_with_dlc("1", "200").await,
        &cache,
        &mock_tokens(),
        None,
        "9001",
        Some(&install_dir),
        DownloadOptions {
            include_dlcs: true,
            ..linux_install_opts()
        },
        None,
        std::future::pending(),
    )
    .await
    .unwrap();
    let update = async |client: LibraryClient| {
        update_game(
            &cfg,
            "linux_quest",
            &client,
            &owned,
            &mock_tokens(),
            None,
            UpdateOptions::default(),
            None,
            std::future::pending(),
        )
        .await
    };
    let read = |name: &str| fs::read_to_string(install_dir.join(name)).ok();

    assert_eq!(read("dlc.dat").as_deref(), Some("1"), "installed");
    // With and without a new version of the game.
    for (version, status) in [("1", "503 Service Unavailable"), ("2", "403 Forbidden")] {
        let client = game_with_dlc(version, status).await;
        let tokens = mock_tokens();
        let size = estimate_update_size(&cfg, "linux_quest", &client, &owned, Some(&tokens), None);
        assert!(size.await.is_err(), "size of version {version}");
        let result = update(client).await;
        assert_eq!(read("dlc.dat").as_deref(), Some("1"), "version {version}");
        assert_eq!(read("start.sh").as_deref(), Some("1"), "version {version}");
        assert!(result.is_err(), "version {version}");
    }

    update(game_with_dlc("2", "200").await).await.unwrap();
    assert_eq!(read("dlc.dat").as_deref(), Some("2"));

    // GOG lists some DLCs that it does not offer any more. The game still updates.
    update(game_with_dlc("3", "404 Not Found").await)
        .await
        .unwrap();
    assert_eq!(read("start.sh").as_deref(), Some("3"));
    let _ = fs::remove_dir_all(&root);
}
