use std::fs;
use std::io::{Cursor, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use image::imageops::FilterType;
use image::{ImageReader, Limits};
use nebula_core::library::cover_image_urls;

pub const MAX_COVER_BYTES: usize = 2 * 1024 * 1024;
pub const MAX_COVER_WIDTH: u32 = 640;
const MAX_DECODE_DIMENSION: u32 = 4096;
const MAX_DECODE_ALLOC_BYTES: u64 = 64 * 1024 * 1024;

static COVER_TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone)]
pub struct DecodedCover {
    pub width: u32,
    pub height: u32,
    pub rgba: Vec<u8>,
}

fn cache_file_path(covers_dir: &Path, gog_id: &str) -> Option<PathBuf> {
    let clean: String = gog_id
        .trim()
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
        .collect();
    if clean.is_empty() {
        return None;
    }
    Some(covers_dir.join(format!("{clean}.jpg")))
}

fn decode_bytes(raw: &[u8]) -> Option<DecodedCover> {
    let mut reader = ImageReader::new(Cursor::new(raw))
        .with_guessed_format()
        .ok()?;
    let mut limits = Limits::default();
    limits.max_image_width = Some(MAX_DECODE_DIMENSION);
    limits.max_image_height = Some(MAX_DECODE_DIMENSION);
    limits.max_alloc = Some(MAX_DECODE_ALLOC_BYTES);
    reader.limits(limits);
    let img = reader.decode().ok()?;
    let img = if img.width() > MAX_COVER_WIDTH && img.width() > 0 {
        let new_h =
            ((img.height() as u64 * MAX_COVER_WIDTH as u64) / img.width() as u64).max(1) as u32;
        img.resize_exact(MAX_COVER_WIDTH, new_h, FilterType::Triangle)
    } else {
        img
    };
    let rgba = img.to_rgba8();
    let (width, height) = rgba.dimensions();
    Some(DecodedCover {
        width,
        height,
        rgba: rgba.into_raw(),
    })
}

fn write_atomic(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let seq = COVER_TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let tmp = path.with_extension(format!("jpg.tmp.{}.{seq}", std::process::id()));
    {
        let mut f = fs::File::create(&tmp)?;
        f.write_all(bytes)?;
        f.sync_all()?;
    }
    fs::rename(&tmp, path)?;
    Ok(())
}

async fn fetch_bounded(http: &reqwest::Client, url: &str) -> Option<Vec<u8>> {
    let mut resp = http.get(url).send().await.ok()?;
    if !resp.status().is_success() {
        return None;
    }
    let expected_len = resp.content_length();
    if let Some(cl) = expected_len {
        if cl as usize > MAX_COVER_BYTES {
            return None;
        }
    }
    let mut out = Vec::new();
    loop {
        match resp.chunk().await {
            Ok(Some(chunk)) => {
                if out.len().saturating_add(chunk.len()) > MAX_COVER_BYTES {
                    return None;
                }
                out.extend_from_slice(&chunk);
            }
            Ok(None) => break,
            Err(_) => return None,
        }
    }
    if let Some(expected) = expected_len {
        if out.len() as u64 != expected {
            return None;
        }
    }
    (!out.is_empty()).then_some(out)
}

pub async fn load_or_fetch_cover(
    http: &reqwest::Client,
    covers_dir: &Path,
    gog_id: &str,
    image_prefix: Option<&str>,
) -> Option<DecodedCover> {
    let urls = image_prefix.map(cover_image_urls).unwrap_or_default();
    load_or_fetch_cover_urls(http, covers_dir, gog_id, &urls).await
}

pub async fn load_or_fetch_cover_urls(
    http: &reqwest::Client,
    covers_dir: &Path,
    gog_id: &str,
    urls: &[String],
) -> Option<DecodedCover> {
    let cache_path = cache_file_path(covers_dir, gog_id)?;

    // 1. Try disk cache first
    let cached_path_clone = cache_path.clone();
    let cached = tokio::task::spawn_blocking(move || {
        let bytes = fs::read(&cached_path_clone).ok()?;
        if bytes.len() > MAX_COVER_BYTES {
            return None;
        }
        decode_bytes(&bytes)
    })
    .await
    .ok()
    .flatten();
    if cached.is_some() {
        return cached;
    }

    // 2. Fetch from candidate URLs, decode to verify, then write atomically to disk cache
    for url in urls {
        let Some(raw) = fetch_bounded(http, url).await else {
            continue;
        };
        let cache_dest = cache_path.clone();
        let decoded = tokio::task::spawn_blocking(move || {
            let decoded = decode_bytes(&raw)?;
            let _ = write_atomic(&cache_dest, &raw);
            Some(decoded)
        })
        .await
        .ok()
        .flatten();
        if decoded.is_some() {
            return decoded;
        }
    }

    None
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;
    use std::sync::atomic::{AtomicU64, Ordering};

    use image::{ImageFormat, Rgb, RgbImage};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;

    static TMP_ID: AtomicU64 = AtomicU64::new(0);

    fn temp_dir(tag: &str) -> std::path::PathBuf {
        let id = TMP_ID.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "nebula_gui_covers_{tag}_{}_{id}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn tiny_jpeg_bytes(w: u32, h: u32) -> Vec<u8> {
        let mut img = RgbImage::new(w, h);
        for p in img.pixels_mut() {
            *p = Rgb([124, 92, 255]);
        }
        let mut out = Cursor::new(Vec::new());
        img.write_to(&mut out, ImageFormat::Jpeg).unwrap();
        out.into_inner()
    }

    #[tokio::test]
    async fn test_cover_fetches_caches_serves_offline_and_falls_back_on_404() {
        let jpeg = tiny_jpeg_bytes(4, 2);
        let jpeg_clone = jpeg.clone();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let base = format!("http://{addr}");

        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let body = jpeg_clone.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 4096];
                    let n = stream.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let line = req.lines().next().unwrap_or("");
                    if line.contains("/fallback.jpg") {
                        let hdr = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: image/jpeg\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            body.len()
                        );
                        let _ = stream.write_all(hdr.as_bytes()).await;
                        let _ = stream.write_all(&body).await;
                    } else {
                        let _ = stream
                            .write_all(
                                b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                            )
                            .await;
                    }
                });
            }
        });

        let dir = temp_dir("fallback");
        let http = reqwest::Client::new();
        let urls = vec![
            format!("{base}/missing_392.jpg"),
            format!("{base}/fallback.jpg"),
        ];

        let decoded = load_or_fetch_cover_urls(&http, &dir, "1456460669", &urls)
            .await
            .expect("should fall back to second URL and decode");
        assert_eq!(decoded.width, 4);
        assert_eq!(decoded.height, 2);
        assert_eq!(decoded.rgba.len(), 4 * 2 * 4);
        assert!(dir.join("1456460669.jpg").is_file());

        let cached = load_or_fetch_cover_urls(&http, &dir, "1456460669", &[])
            .await
            .expect("should load from disk cache offline");
        assert_eq!(cached.width, 4);
        assert_eq!(cached.height, 2);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn test_cover_rejects_oversized_and_corrupt_responses_gracefully() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let base = format!("http://{addr}");

        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 4096];
                    let n = stream.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let line = req.lines().next().unwrap_or("");
                    if line.contains("/corrupt.jpg") {
                        let body = b"not a valid jpeg image at all";
                        let hdr = format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            body.len()
                        );
                        let _ = stream.write_all(hdr.as_bytes()).await;
                        let _ = stream.write_all(body).await;
                    } else if line.contains("/huge.jpg") {
                        let body = vec![0u8; MAX_COVER_BYTES + 1024];
                        let hdr = format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            body.len()
                        );
                        let _ = stream.write_all(hdr.as_bytes()).await;
                        let _ = stream.write_all(&body).await;
                    }
                });
            }
        });

        let dir = temp_dir("invalid");
        let http = reqwest::Client::new();

        assert!(
            load_or_fetch_cover_urls(&http, &dir, "777", &[format!("{base}/corrupt.jpg")])
                .await
                .is_none()
        );
        assert!(
            !dir.join("777.jpg").exists(),
            "corrupt bytes must not be cached"
        );

        assert!(
            load_or_fetch_cover_urls(&http, &dir, "888", &[format!("{base}/huge.jpg")])
                .await
                .is_none()
        );
        assert!(
            !dir.join("888.jpg").exists(),
            "oversized bytes must not be cached"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn test_cover_rejects_truncated_stream_without_caching() {
        let full_jpeg = tiny_jpeg_bytes(400, 200);
        assert!(full_jpeg.len() > 200);
        let partial = full_jpeg[..full_jpeg.len() / 2].to_vec();
        let advertised_len = full_jpeg.len();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let base = format!("http://{addr}");

        tokio::spawn(async move {
            if let Ok((mut stream, _)) = listener.accept().await {
                let mut buf = vec![0u8; 4096];
                let _ = stream.read(&mut buf).await;
                let hdr = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: image/jpeg\r\nContent-Length: {advertised_len}\r\nConnection: close\r\n\r\n"
                );
                let _ = stream.write_all(hdr.as_bytes()).await;
                let _ = stream.write_all(&partial).await;
                let _ = stream.shutdown().await;
            }
        });

        let dir = temp_dir("truncated");
        let http = reqwest::Client::new();

        let res =
            load_or_fetch_cover_urls(&http, &dir, "999", &[format!("{base}/trunc.jpg")]).await;
        assert!(
            res.is_none(),
            "truncated JPEG stream must be rejected instead of decoded partially"
        );
        assert!(
            !dir.join("999.jpg").exists(),
            "truncated cover must not be written to disk cache"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_cover_rejects_oversized_dimensions() {
        // Tiny valid JPEG declaring width > 4096 px (4200x16 is only a few KB compressed)
        let wide_jpeg = tiny_jpeg_bytes(4200, 16);
        assert!(wide_jpeg.len() < 64 * 1024);
        assert!(
            decode_bytes(&wide_jpeg).is_none(),
            "image declaring dimensions > 4096 must be rejected before full decode"
        );
    }
}
