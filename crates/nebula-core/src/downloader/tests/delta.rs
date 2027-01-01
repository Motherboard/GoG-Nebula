use std::collections::HashMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use crate::downloader::adaptive::ADAPTIVE_WINDOW_SECS;
use crate::downloader::fs_safety::check_available_space;
use crate::downloader::test_support::{make_chunk, spawn_mock_cdn, unique_test_dir, zlib_compress};
use crate::downloader::{
    execute_delta_plan, plan_delta, ConcurrencyMode, DownloadPhase, SecureLinkCache,
};
use crate::error::NebulaError;
use crate::manifest::{
    md5_hex, DepotBody, DepotItem, DepotManifestEnvelope, SfcRef, SmallFilesContainer,
};

#[tokio::test]
async fn test_downloader_full_install_delta_skip_and_sfc_extraction() {
    let c1_raw = b"chunk-one-payload-data-00001";
    let c2_raw = b"chunk-two-payload-data-00002";
    let exe_raw = b"#!/bin/sh\necho hi\n";
    let sfc_file1 = b"tiny-one";
    let sfc_file2 = b"tiny-two!!";
    let mut sfc_blob = Vec::new();
    sfc_blob.extend_from_slice(sfc_file1);
    sfc_blob.extend_from_slice(sfc_file2);

    let (c1, c1_comp) = make_chunk(c1_raw);
    let (c2, c2_comp) = make_chunk(c2_raw);
    let (ce, ce_comp) = make_chunk(exe_raw);
    let (csfc, csfc_comp) = make_chunk(&sfc_blob);

    let mut map = HashMap::new();
    map.insert(c1.compressed_md5.clone(), c1_comp);
    map.insert(c2.compressed_md5.clone(), c2_comp);
    map.insert(ce.compressed_md5.clone(), ce_comp);
    map.insert(csfc.compressed_md5.clone(), csfc_comp);

    let (base, _, chunk_calls) = spawn_mock_cdn(map, false).await;

    let mut full_data = Vec::new();
    full_data.extend_from_slice(c1_raw);
    full_data.extend_from_slice(c2_raw);

    let depot = DepotManifestEnvelope {
        version: 2,
        depot: DepotBody {
            items: vec![
                DepotItem::DepotDirectory {
                    path: "empty_dir".into(),
                },
                DepotItem::DepotFile {
                    path: r"data\big.pak".into(),
                    chunks: vec![c1.clone(), c2.clone()],
                    flags: vec![],
                    md5: Some(md5_hex(&full_data)),
                    sha256: None,
                    sfc_ref: None,
                },
                DepotItem::DepotFile {
                    path: r"bin\game.sh".into(),
                    chunks: vec![ce.clone()],
                    flags: vec!["executable".into()],
                    md5: Some(md5_hex(exe_raw)),
                    sha256: None,
                    sfc_ref: None,
                },
                DepotItem::DepotFile {
                    path: "small/one.txt".into(),
                    chunks: vec![],
                    flags: vec![],
                    md5: Some(md5_hex(sfc_file1)),
                    sha256: None,
                    sfc_ref: Some(SfcRef {
                        offset: 0,
                        size: sfc_file1.len() as u64,
                    }),
                },
                DepotItem::DepotFile {
                    path: "small/two.txt".into(),
                    chunks: vec![],
                    flags: vec![],
                    md5: Some(md5_hex(sfc_file2)),
                    sha256: None,
                    sfc_ref: Some(SfcRef {
                        offset: sfc_file1.len() as u64,
                        size: sfc_file2.len() as u64,
                    }),
                },
            ],
            small_files_container: Some(SmallFilesContainer { chunks: vec![csfc] }),
        },
    };

    let dir = unique_test_dir("full_delta");
    let depots = vec![("100".to_string(), depot)];
    let plan = plan_delta(&dir, &depots).unwrap();
    assert_eq!(plan.chunks_to_download.len(), 3);
    assert_eq!(plan.small_files[0].files.len(), 2);

    let http = reqwest::Client::new();
    let sl = SecureLinkCache::new(http.clone(), base, "bearer_tok".into());
    let progress = execute_delta_plan(
        &dir,
        &plan,
        &sl,
        &http,
        ConcurrencyMode::Fixed(4),
        None,
        std::future::pending(),
    )
    .await
    .unwrap();
    assert_eq!(progress.phase, DownloadPhase::Completed);
    assert!(dir.join("empty_dir").is_dir());
    assert_eq!(std::fs::read(dir.join("data/big.pak")).unwrap(), full_data);
    assert_eq!(std::fs::read(dir.join("small/one.txt")).unwrap(), sfc_file1);
    assert_eq!(std::fs::read(dir.join("small/two.txt")).unwrap(), sfc_file2);
    let exe_mode = std::fs::metadata(dir.join("bin/game.sh"))
        .unwrap()
        .permissions()
        .mode()
        & 0o111;
    assert_ne!(exe_mode, 0, "executable bit not set");

    // 2. Re-running plan_delta on intact install skips everything
    let plan2 = plan_delta(&dir, &depots).unwrap();
    assert!(plan2.chunks_to_download.is_empty());
    assert!(plan2.small_files.is_empty());
    assert!(plan2.bytes_reused >= full_data.len() as u64);

    // 3. Corrupt 1 byte inside chunk #2 -> only chunk #2 re-downloaded
    let mut corrupted = std::fs::read(dir.join("data/big.pak")).unwrap();
    corrupted[c1_raw.len() + 2] ^= 0xFF;
    std::fs::write(dir.join("data/big.pak"), &corrupted).unwrap();
    let before_calls = chunk_calls.load(Ordering::SeqCst);
    let plan3 = plan_delta(&dir, &depots).unwrap();
    assert_eq!(plan3.chunks_to_download.len(), 1);
    assert_eq!(plan3.chunks_to_download[0].offset, c1_raw.len() as u64);
    execute_delta_plan(
        &dir,
        &plan3,
        &sl,
        &http,
        ConcurrencyMode::Fixed(2),
        None,
        std::future::pending(),
    )
    .await
    .unwrap();
    assert_eq!(chunk_calls.load(Ordering::SeqCst) - before_calls, 1);
    assert_eq!(std::fs::read(dir.join("data/big.pak")).unwrap(), full_data);

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_downloader_refreshes_secure_link_on_403_and_rejects_corrupt_chunk() {
    let good_raw = b"valid-data-block";
    let (good_chunk, good_comp) = make_chunk(good_raw);
    let (bad_chunk, _) = make_chunk(b"expected-clean-bytes");

    let mut map = HashMap::new();
    map.insert(good_chunk.compressed_md5.clone(), good_comp);
    // Serve wrong compressed bytes for bad_chunk
    map.insert(
        bad_chunk.compressed_md5.clone(),
        zlib_compress(b"corrupt!!"),
    );

    let (base, sl_calls, chunk_calls) = spawn_mock_cdn(map, true).await;
    let dir = unique_test_dir("refresh_corrupt");
    let http = reqwest::Client::new();
    let sl = SecureLinkCache::new(http.clone(), base, "bearer_tok".into());

    // 1. 403 triggers secure_link refresh and succeeds
    let depot_ok = DepotManifestEnvelope {
        version: 2,
        depot: DepotBody {
            items: vec![DepotItem::DepotFile {
                path: "ok.bin".into(),
                chunks: vec![good_chunk],
                flags: vec![],
                md5: Some(md5_hex(good_raw)),
                sha256: None,
                sfc_ref: None,
            }],
            ..DepotBody::default()
        },
    };
    let plan_ok = plan_delta(&dir, &[("100".into(), depot_ok)]).unwrap();
    execute_delta_plan(
        &dir,
        &plan_ok,
        &sl,
        &http,
        ConcurrencyMode::Fixed(2),
        None,
        std::future::pending(),
    )
    .await
    .unwrap();
    assert_eq!(sl_calls.load(Ordering::SeqCst), 2);
    assert_eq!(std::fs::read(dir.join("ok.bin")).unwrap(), good_raw);

    // 2. Corrupt chunk fails with ChecksumMismatch and never leaks token/wsSecret
    let depot_bad = DepotManifestEnvelope {
        version: 2,
        depot: DepotBody {
            items: vec![DepotItem::DepotFile {
                path: "bad.bin".into(),
                chunks: vec![bad_chunk],
                flags: vec![],
                md5: None,
                sha256: None,
                sfc_ref: None,
            }],
            ..DepotBody::default()
        },
    };
    let plan_bad = plan_delta(&dir, &[("100".into(), depot_bad)]).unwrap();
    let err = execute_delta_plan(
        &dir,
        &plan_bad,
        &sl,
        &http,
        ConcurrencyMode::Fixed(2),
        None,
        std::future::pending(),
    )
    .await
    .unwrap_err();
    assert!(matches!(err, NebulaError::ChecksumMismatch { .. }));
    // Two for the good chunk, and three tries for the corrupt one.
    assert_eq!(chunk_calls.load(Ordering::SeqCst), 5);
    let msg = err.to_string();
    assert!(!msg.contains("wsSecret"));
    assert!(!msg.contains("fresh_tok"));

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_downloader_preflight_space_check_and_resume_skips_valid_chunks() {
    let dir = unique_test_dir("space_resume");
    let err = check_available_space(&dir, u64::MAX).unwrap_err();
    assert!(matches!(err, NebulaError::InsufficientSpace { .. }));

    let c1_raw = b"resume-chunk-1-content";
    let c2_raw = b"resume-chunk-2-content";
    let (c1, c1_comp) = make_chunk(c1_raw);
    let (c2, c2_comp) = make_chunk(c2_raw);
    let mut map = HashMap::new();
    map.insert(c1.compressed_md5.clone(), c1_comp);
    map.insert(c2.compressed_md5.clone(), c2_comp);
    let (base, _, chunk_calls) = spawn_mock_cdn(map, false).await;

    let depot = DepotManifestEnvelope {
        version: 2,
        depot: DepotBody {
            items: vec![DepotItem::DepotFile {
                path: "partial.dat".into(),
                chunks: vec![c1, c2],
                flags: vec![],
                md5: None,
                sha256: None,
                sfc_ref: None,
            }],
            ..DepotBody::default()
        },
    };

    // Pre-write chunk 1 on disk to simulate resuming an interrupted download
    std::fs::write(dir.join("partial.dat"), c1_raw).unwrap();
    let plan = plan_delta(&dir, &[("100".into(), depot)]).unwrap();
    assert_eq!(plan.chunks_to_download.len(), 1);

    let http = reqwest::Client::new();
    let sl = SecureLinkCache::new(http.clone(), base, "bearer_tok".into());

    // Already-resolved cancel future returns Cancelled immediately
    let err = execute_delta_plan(
        &dir,
        &plan,
        &sl,
        &http,
        ConcurrencyMode::Fixed(2),
        None,
        async {},
    )
    .await
    .unwrap_err();
    assert!(matches!(err, NebulaError::Cancelled));

    // Resume downloads ONLY chunk 2 (1 request)
    execute_delta_plan(
        &dir,
        &plan,
        &sl,
        &http,
        ConcurrencyMode::Fixed(2),
        None,
        std::future::pending(),
    )
    .await
    .unwrap();
    assert_eq!(chunk_calls.load(Ordering::SeqCst), 1);

    let mut expected = Vec::new();
    expected.extend_from_slice(c1_raw);
    expected.extend_from_slice(c2_raw);
    assert_eq!(std::fs::read(dir.join("partial.dat")).unwrap(), expected);

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_sfc_extraction_handles_1500_files_without_emfile() {
    let mut sfc_blob = Vec::new();
    let mut items = Vec::new();
    for i in 0..1500usize {
        let content = format!("tiny-file-{i:04}");
        let offset = sfc_blob.len() as u64;
        sfc_blob.extend_from_slice(content.as_bytes());
        items.push(DepotItem::DepotFile {
            path: format!("assets/f_{i:04}.txt"),
            chunks: vec![],
            flags: vec![],
            md5: Some(md5_hex(content.as_bytes())),
            sha256: None,
            sfc_ref: Some(SfcRef {
                offset,
                size: content.len() as u64,
            }),
        });
    }
    // Split across 2 SFC chunks so files straddle chunk boundaries too
    let mid = sfc_blob.len() / 2;
    let (c1, c1_comp) = make_chunk(&sfc_blob[..mid]);
    let (c2, c2_comp) = make_chunk(&sfc_blob[mid..]);
    let mut map = HashMap::new();
    map.insert(c1.compressed_md5.clone(), c1_comp);
    map.insert(c2.compressed_md5.clone(), c2_comp);
    let (base, _, _) = spawn_mock_cdn(map, false).await;

    let depot = DepotManifestEnvelope {
        version: 2,
        depot: DepotBody {
            items,
            small_files_container: Some(SmallFilesContainer {
                chunks: vec![c1, c2],
            }),
        },
    };

    let dir = unique_test_dir("sfc_1500");
    let plan = plan_delta(&dir, &[("100".into(), depot)]).unwrap();
    assert_eq!(plan.small_files[0].files.len(), 1500);

    let http = reqwest::Client::new();
    let sl = SecureLinkCache::new(http.clone(), base, "bearer_tok".into());
    execute_delta_plan(
        &dir,
        &plan,
        &sl,
        &http,
        ConcurrencyMode::Fixed(2),
        None,
        std::future::pending(),
    )
    .await
    .unwrap();

    assert_eq!(
        fs::read_to_string(dir.join("assets/f_0000.txt")).unwrap(),
        "tiny-file-0000"
    );
    assert_eq!(
        fs::read_to_string(dir.join("assets/f_0750.txt")).unwrap(),
        "tiny-file-0750"
    );
    assert_eq!(
        fs::read_to_string(dir.join("assets/f_1499.txt")).unwrap(),
        "tiny-file-1499"
    );
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_downloader_fails_fast_on_first_chunk_error() {
    let mut map = HashMap::new();
    let mut chunks = Vec::new();
    // Chunk 0 is intentionally missing from CDN (HTTP 404)
    let (missing_c, _) = make_chunk(b"missing-chunk-0");
    chunks.push(missing_c);
    for i in 1..20u32 {
        let raw = format!("ok-chunk-{i:02}");
        let (c, comp) = make_chunk(raw.as_bytes());
        map.insert(c.compressed_md5.clone(), comp);
        chunks.push(c);
    }
    let (base, _, chunk_calls) = spawn_mock_cdn(map, false).await;
    let depot = DepotManifestEnvelope {
        version: 2,
        depot: DepotBody {
            items: vec![DepotItem::DepotFile {
                path: "many.bin".into(),
                chunks,
                flags: vec![],
                md5: None,
                sha256: None,
                sfc_ref: None,
            }],
            ..DepotBody::default()
        },
    };
    let dir = unique_test_dir("failfast_chunks");
    let plan = plan_delta(&dir, &[("100".into(), depot)]).unwrap();
    let http = reqwest::Client::new();
    let sl = SecureLinkCache::new(http.clone(), base, "tok".into());

    let err = execute_delta_plan(
        &dir,
        &plan,
        &sl,
        &http,
        ConcurrencyMode::Fixed(2),
        None,
        std::future::pending(),
    )
    .await
    .unwrap_err();
    assert!(matches!(err, NebulaError::Download(_)));
    let calls = chunk_calls.load(Ordering::SeqCst);
    assert!(
        calls <= 4,
        "expected fail-fast (<= 4 requests), but downloaded {calls} chunks"
    );
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_downloader_adaptive_mode_handles_429_retry_and_completes_all_chunks() {
    let mut expected = Vec::new();
    let mut chunks = Vec::new();
    let mut map = HashMap::new();
    for i in 0..8u32 {
        let raw = format!("adaptive-chunk-payload-{i:02}");
        expected.extend_from_slice(raw.as_bytes());
        let (c, comp) = make_chunk(raw.as_bytes());
        map.insert(c.compressed_md5.clone(), comp);
        chunks.push(c);
    }

    // Mock CDN that returns HTTP 429 on the first 2 chunk requests, then 200 OK
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base = format!("http://{addr}");
    let base_clone = base.clone();
    let remaining_429 = Arc::new(AtomicUsize::new(2));
    let map = Arc::new(map);
    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let mut buf = vec![0u8; 8192];
            let n = stream.read(&mut buf).await.unwrap_or(0);
            let req = String::from_utf8_lossy(&buf[..n]);
            let req_path = req
                .lines()
                .next()
                .and_then(|l| l.split_whitespace().nth(1))
                .unwrap_or("");
            if req_path.contains("/secure_link") {
                let body = format!(
                    r#"{{"product_id":100,"urls":[{{"endpoint_name":"mock","url_format":"{{base_url}}/{{path}}","parameters":{{"base_url":"{base_clone}","path":"store/100"}},"priority":10,"supports_generation":[2],"fallback_only":false}}]}}"#
                );
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            } else if req_path.starts_with("/store/100/") {
                if remaining_429
                    .try_update(Ordering::SeqCst, Ordering::SeqCst, |v| v.checked_sub(1))
                    .is_ok()
                {
                    let resp = "HTTP/1.1 429 Too Many Requests\r\nRetry-After: 0\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                    let _ = stream.write_all(resp.as_bytes()).await;
                } else {
                    let hash = req_path.rsplit('/').next().unwrap_or("");
                    if let Some(bytes) = map.get(hash) {
                        let hdr = format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            bytes.len()
                        );
                        let _ = stream.write_all(hdr.as_bytes()).await;
                        let _ = stream.write_all(bytes).await;
                    }
                }
            }
            let _ = stream.shutdown().await;
        }
    });

    let depot = DepotManifestEnvelope {
        version: 2,
        depot: DepotBody {
            items: vec![DepotItem::DepotFile {
                path: "adaptive.bin".into(),
                chunks,
                flags: vec![],
                md5: Some(md5_hex(&expected)),
                sha256: None,
                sfc_ref: None,
            }],
            ..DepotBody::default()
        },
    };
    let dir = unique_test_dir("adaptive_429");
    let plan = plan_delta(&dir, &[("100".into(), depot)]).unwrap();
    let http = reqwest::Client::new();
    let sl = SecureLinkCache::new(http.clone(), base, "tok".into());

    let prog = tokio::time::timeout(
        Duration::from_secs(1),
        execute_delta_plan(
            &dir,
            &plan,
            &sl,
            &http,
            ConcurrencyMode::Adaptive {
                min: 2,
                initial: 4,
                max: 8,
            },
            None,
            std::future::pending(),
        ),
    )
    .await
    .expect("idle adaptive workers hung after queue drained")
    .unwrap();
    assert_eq!(prog.chunks_completed, 8);
    assert_eq!(fs::read(dir.join("adaptive.bin")).unwrap(), expected);
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_delta_execute_succeeds_with_readonly_0444_intact_file() {
    let raw = b"intact-readonly-file-bytes";
    let (chunk, _) = make_chunk(raw);
    let dir = unique_test_dir("ro_0444");
    let file_path = dir.join("readonly.dat");
    fs::write(&file_path, raw).unwrap();
    fs::set_permissions(&file_path, fs::Permissions::from_mode(0o444)).unwrap();

    let depot = DepotManifestEnvelope {
        version: 2,
        depot: DepotBody {
            items: vec![DepotItem::DepotFile {
                path: "readonly.dat".into(),
                chunks: vec![chunk],
                flags: vec![],
                md5: Some(md5_hex(raw)),
                sha256: None,
                sfc_ref: None,
            }],
            ..DepotBody::default()
        },
    };
    let plan = plan_delta(&dir, &[("100".into(), depot)]).unwrap();
    assert!(plan.chunks_to_download.is_empty());

    let http = reqwest::Client::new();
    let sl = SecureLinkCache::new(http.clone(), "http://127.0.0.1:1".into(), "tok".into());
    let res = execute_delta_plan(
        &dir,
        &plan,
        &sl,
        &http,
        ConcurrencyMode::Fixed(2),
        None,
        std::future::pending(),
    )
    .await;
    // Restore writable bit before cleanup
    let _ = fs::set_permissions(&file_path, fs::Permissions::from_mode(0o644));
    let _ = fs::remove_dir_all(&dir);
    res.expect("intact 0444 file should not fail with EACCES");
}

/// Answer a `/secure_link` request with one CDN endpoint serving `{base_url}/store/100/...`.
async fn respond_secure_link(stream: &mut tokio::net::TcpStream, base_url: &str) {
    let body = format!(
        r#"{{"product_id":100,"urls":[{{"endpoint_name":"mock","url_format":"{{base_url}}/{{path}}","parameters":{{"base_url":"{base_url}","path":"store/100"}},"priority":10,"supports_generation":[2],"fallback_only":false}}]}}"#
    );
    let resp = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(resp.as_bytes()).await;
    let _ = stream.shutdown().await;
}

#[tokio::test]
async fn test_downloader_cancels_mid_chunk_download_and_exits_cleanly() {
    let mut chunks = Vec::new();
    let mut expected = Vec::new();
    for i in 0..4u32 {
        let raw = format!("stalled-chunk-payload-{i:02}");
        expected.extend_from_slice(raw.as_bytes());
        let (c, _) = make_chunk(raw.as_bytes());
        chunks.push(c);
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let base_clone = base.clone();
    let chunk_started = Arc::new(tokio::sync::Notify::new());
    let chunk_started_srv = chunk_started.clone();
    let (release_tx, release_rx) = tokio::sync::watch::channel(false);

    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let base_url = base_clone.clone();
            let started = chunk_started_srv.clone();
            let mut release = release_rx.clone();
            tokio::spawn(async move {
                let mut buf = vec![0u8; 8192];
                let n = stream.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]);
                let req_path = req
                    .lines()
                    .next()
                    .and_then(|l| l.split_whitespace().nth(1))
                    .unwrap_or("");
                if req_path.contains("/secure_link") {
                    respond_secure_link(&mut stream, &base_url).await;
                } else if req_path.starts_with("/store/100/") {
                    started.notify_one();
                    // Stall the chunk response until the test tears down
                    let _ = release.wait_for(|&done| done).await;
                }
            });
        }
    });

    let depot = DepotManifestEnvelope {
        version: 2,
        depot: DepotBody {
            items: vec![DepotItem::DepotFile {
                path: "stalled.bin".into(),
                chunks,
                flags: vec![],
                md5: Some(md5_hex(&expected)),
                sha256: None,
                sfc_ref: None,
            }],
            ..DepotBody::default()
        },
    };
    let dir = unique_test_dir("mid_download_cancel");
    let plan = plan_delta(&dir, &[("100".into(), depot)]).unwrap();
    let http = reqwest::Client::new();
    let sl = SecureLinkCache::new(http.clone(), base, "tok".into());

    let (cancel_tx, cancel_rx) = tokio::sync::oneshot::channel::<()>();
    tokio::spawn(async move {
        chunk_started.notified().await;
        let _ = cancel_tx.send(());
    });

    let res = tokio::time::timeout(
        Duration::from_secs(2),
        execute_delta_plan(
            &dir,
            &plan,
            &sl,
            &http,
            ConcurrencyMode::Adaptive {
                min: 1,
                initial: 2,
                max: 4,
            },
            None,
            async move {
                let _ = cancel_rx.await;
            },
        ),
    )
    .await
    .expect("execute_delta_plan hung instead of cancelling mid-download");

    let _ = release_tx.send(true);
    let _ = fs::remove_dir_all(&dir);
    assert!(
        matches!(res, Err(NebulaError::Cancelled)),
        "expected Cancelled, got {res:?}"
    );
}

/// One adaptive window with traffic and no errors must scale the workers up (1 -> 3 for
/// `min 1, initial 1, max 4`), wake the extra workers and report the new concurrency.
#[tokio::test]
async fn test_adaptive_adjuster_scales_up_workers_after_a_window_with_traffic() {
    let mut chunks = Vec::new();
    let mut comp = Vec::new();
    let mut expected = Vec::new();
    for i in 0..8u32 {
        let raw = format!("adaptive-chunk-payload-{i:02}");
        expected.extend_from_slice(raw.as_bytes());
        let (c, c_comp) = make_chunk(raw.as_bytes());
        chunks.push(c);
        comp.push(c_comp);
    }
    // Worker 0 gets chunk 0 at once; every other chunk request stalls until teardown
    let first_md5 = chunks[0].compressed_md5.clone();
    let first_comp = comp[0].clone();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let base_clone = base.clone();
    let stalled = Arc::new(AtomicUsize::new(0));
    let stalled_srv = stalled.clone();
    let stall_seen = Arc::new(tokio::sync::Notify::new());
    let stall_seen_srv = stall_seen.clone();
    let (release_tx, release_rx) = tokio::sync::watch::channel(false);

    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let base_url = base_clone.clone();
            let first_md5 = first_md5.clone();
            let first_comp = first_comp.clone();
            let stalled = stalled_srv.clone();
            let stall_seen = stall_seen_srv.clone();
            let mut release = release_rx.clone();
            tokio::spawn(async move {
                let mut buf = vec![0u8; 8192];
                let n = stream.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]);
                let req_path = req
                    .lines()
                    .next()
                    .and_then(|l| l.split_whitespace().nth(1))
                    .unwrap_or("");
                if req_path.contains("/secure_link") {
                    respond_secure_link(&mut stream, &base_url).await;
                } else if req_path.starts_with("/store/100/") && req_path.contains(&first_md5) {
                    let hdr = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        first_comp.len()
                    );
                    let _ = stream.write_all(hdr.as_bytes()).await;
                    let _ = stream.write_all(&first_comp).await;
                    let _ = stream.shutdown().await;
                } else if req_path.starts_with("/store/100/") {
                    stalled.fetch_add(1, Ordering::SeqCst);
                    stall_seen.notify_one();
                    let _ = release.wait_for(|&done| done).await;
                }
            });
        }
    });

    let depot = DepotManifestEnvelope {
        version: 2,
        depot: DepotBody {
            items: vec![DepotItem::DepotFile {
                path: "adaptive.bin".into(),
                chunks,
                flags: vec![],
                md5: Some(md5_hex(&expected)),
                sha256: None,
                sfc_ref: None,
            }],
            ..DepotBody::default()
        },
    };
    let dir = unique_test_dir("adaptive_scale_up");
    let plan = plan_delta(&dir, &[("100".into(), depot)]).unwrap();
    let http = reqwest::Client::new();
    let sl = SecureLinkCache::new(http.clone(), base, "tok".into());
    let (progress_tx, progress_rx) = tokio::sync::watch::channel(Default::default());

    // Cancel once three chunk requests are stalled at the same time: only the adjuster
    // can raise the worker count from 1 to 3
    let stalled_cancel = stalled.clone();
    let cancel = async move {
        while stalled_cancel.load(Ordering::SeqCst) < 3 {
            stall_seen.notified().await;
        }
    };

    let res = tokio::time::timeout(
        Duration::from_secs(ADAPTIVE_WINDOW_SECS * 3),
        execute_delta_plan(
            &dir,
            &plan,
            &sl,
            &http,
            ConcurrencyMode::Adaptive {
                min: 1,
                initial: 1,
                max: 4,
            },
            Some(progress_tx),
            cancel,
        ),
    )
    .await;

    let _ = release_tx.send(true);
    let _ = fs::remove_dir_all(&dir);
    let res = res.expect("adjuster never woke the extra workers");
    assert!(
        matches!(res, Err(NebulaError::Cancelled)),
        "expected Cancelled, got {res:?}"
    );
    assert_eq!(stalled.load(Ordering::SeqCst), 3);
    let last = progress_rx.borrow().clone();
    assert_eq!(
        last.active_concurrency, 3,
        "adjuster must report the new concurrency"
    );
    assert_eq!(last.chunks_completed, 1);
}
