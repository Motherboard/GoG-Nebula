use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ffi::CString;
use std::fs::{self, File, OpenOptions};
use std::future::Future;
use std::io::{Read, Seek, SeekFrom, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{FileExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use flate2::read::ZlibDecoder;
use md5::{Digest, Md5};
use serde::Deserialize;
use tokio::sync::{watch, Mutex, Semaphore};
use tokio::task::JoinSet;
use tracing::{debug, warn};

use crate::config::GameOs;
use crate::error::NebulaError;
use crate::manifest::{
    hex_encode, md5_hex, sanitize_depot_path, DepotChunk, DepotItem, DepotManifestEnvelope,
    SfcRef, SmallFilesContainer,
};

const MAX_CHUNK_RETRIES: usize = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DownloadPhase {
    FetchingManifest,
    PlanningDelta,
    Downloading,
    ExtractingSmallFiles,
    Finalizing,
    Completed,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DownloadProgress {
    pub phase: DownloadPhase,
    pub bytes_downloaded: u64,
    pub bytes_to_download: u64,
    pub bytes_reused: u64,
    pub chunks_completed: usize,
    pub chunks_total: usize,
    pub files_total: usize,
}

impl Default for DownloadProgress {
    fn default() -> Self {
        Self {
            phase: DownloadPhase::FetchingManifest,
            bytes_downloaded: 0,
            bytes_to_download: 0,
            bytes_reused: 0,
            chunks_completed: 0,
            chunks_total: 0,
            files_total: 0,
        }
    }
}

#[derive(Debug, Clone)]
pub struct DownloadOptions {
    pub lang: String,
    pub include_dlcs: bool,
    pub concurrency: usize,
    pub os: GameOs,
}

impl Default for DownloadOptions {
    fn default() -> Self {
        Self {
            lang: "en-US".to_string(),
            include_dlcs: true,
            concurrency: 6,
            os: GameOs::Windows,
        }
    }
}

#[derive(Debug, Clone)]
pub struct PlannedFile {
    pub rel_path: PathBuf,
    pub expected_size: u64,
    pub flags: Vec<String>,
    pub is_sfc: bool,
}

#[derive(Debug, Clone)]
pub struct PlannedChunk {
    pub product_id: String,
    pub rel_path: PathBuf,
    pub offset: u64,
    pub chunk: DepotChunk,
}

#[derive(Debug, Clone)]
pub struct PlannedSfcFile {
    pub rel_path: PathBuf,
    pub sfc_ref: SfcRef,
    pub expected_md5: Option<String>,
    pub flags: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct DeltaPlan {
    pub directories: Vec<PathBuf>,
    pub files: Vec<PlannedFile>,
    pub chunks_to_download: Vec<PlannedChunk>,
    pub sfc_files_needed: Vec<PlannedSfcFile>,
    pub bytes_to_download: u64,
    pub bytes_reused: u64,
    pub total_installed_bytes: u64,
    pub tracked_relative_paths: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
struct SecureLinkResponse {
    #[serde(default)]
    urls: Vec<SecureLinkEntry>,
}

#[derive(Debug, Clone, Deserialize)]
struct SecureLinkEntry {
    url_format: String,
    #[serde(default)]
    parameters: HashMap<String, serde_json::Value>,
    #[serde(default)]
    priority: i32,
    #[serde(default)]
    supports_generation: Vec<u32>,
    #[serde(default)]
    fallback_only: bool,
}

impl SecureLinkEntry {
    fn format_chunk_url(&self, compressed_md5: &str) -> Result<String, NebulaError> {
        if compressed_md5.len() < 4 || !compressed_md5.is_ascii() {
            return Err(NebulaError::Download(format!(
                "invalid chunk hash: {compressed_md5}"
            )));
        }
        let base_path = self
            .parameters
            .get("path")
            .and_then(json_val_to_string)
            .unwrap_or_default();
        let trimmed_path = base_path.trim_matches('/');
        let chunk_subpath = if trimmed_path.is_empty() {
            format!(
                "{}/{}/{}",
                &compressed_md5[0..2],
                &compressed_md5[2..4],
                compressed_md5
            )
        } else {
            format!(
                "{trimmed_path}/{}/{}/{}",
                &compressed_md5[0..2],
                &compressed_md5[2..4],
                compressed_md5
            )
        };

        let mut url = self.url_format.replace("{path}", &chunk_subpath);
        for (k, v) in &self.parameters {
            if k == "path" {
                continue;
            }
            if let Some(val_str) = json_val_to_string(v) {
                let cleaned = if k == "base_url" {
                    val_str.trim_end_matches('/').to_string()
                } else {
                    val_str
                };
                url = url.replace(&format!("{{{k}}}"), &cleaned);
            }
        }
        Ok(url)
    }
}

fn json_val_to_string(v: &serde_json::Value) -> Option<String> {
    match v {
        serde_json::Value::String(s) => Some(s.clone()),
        serde_json::Value::Number(n) => Some(n.to_string()),
        serde_json::Value::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}

#[derive(Clone)]
pub struct SecureLinkCache {
    http: reqwest::Client,
    content_base_url: String,
    access_token: String,
    cache: Arc<Mutex<HashMap<String, SecureLinkEntry>>>,
}

impl SecureLinkCache {
    pub fn new(http: reqwest::Client, content_base_url: String, access_token: String) -> Self {
        Self {
            http,
            content_base_url: content_base_url.trim_end_matches('/').to_string(),
            access_token,
            cache: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub async fn chunk_url(
        &self,
        product_id: &str,
        compressed_md5: &str,
    ) -> Result<String, NebulaError> {
        {
            let guard = self.cache.lock().await;
            if let Some(entry) = guard.get(product_id) {
                return entry.format_chunk_url(compressed_md5);
            }
        }

        let entry = self.fetch_entry(product_id).await?;
        let url = entry.format_chunk_url(compressed_md5)?;
        let mut guard = self.cache.lock().await;
        guard.insert(product_id.to_string(), entry);
        Ok(url)
    }

    pub async fn invalidate(&self, product_id: &str) {
        let mut guard = self.cache.lock().await;
        guard.remove(product_id);
    }

    async fn fetch_entry(&self, product_id: &str) -> Result<SecureLinkEntry, NebulaError> {
        let url = format!(
            "{}/products/{product_id}/secure_link?_version=2&generation=2&path=/",
            self.content_base_url
        );
        let resp = self
            .http
            .get(&url)
            .bearer_auth(&self.access_token)
            .send()
            .await
            .map_err(|e| NebulaError::Http(e.without_url()))?;
        let status = resp.status();
        if !status.is_success() {
            let reason = status.canonical_reason().unwrap_or("request failed");
            return Err(NebulaError::AuthHttp {
                status: status.as_u16(),
                message: format!("secure_link for product {product_id}: {reason}"),
            });
        }
        let body: SecureLinkResponse = resp
            .json()
            .await
            .map_err(|e| NebulaError::Http(e.without_url()))?;

        let gen2: Vec<SecureLinkEntry> = body
            .urls
            .into_iter()
            .filter(|u| u.supports_generation.is_empty() || u.supports_generation.contains(&2))
            .collect();

        let primary = gen2
            .iter()
            .filter(|u| !u.fallback_only)
            .max_by_key(|u| u.priority)
            .cloned()
            .or_else(|| gen2.into_iter().max_by_key(|u| u.priority));

        primary.ok_or_else(|| {
            NebulaError::Download(format!(
                "no Gen 2 secure_link endpoint returned for product {product_id}"
            ))
        })
    }
}

struct FileSpec {
    product_id: String,
    chunks: Vec<DepotChunk>,
    flags: Vec<String>,
    md5: Option<String>,
    sfc_ref: Option<SfcRef>,
}

fn streaming_file_md5(path: &Path) -> Result<String, NebulaError> {
    let mut file = File::open(path)?;
    let mut hasher = Md5::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hex_encode(&hasher.finalize()))
}

fn streaming_range_md5(file: &mut File, offset: u64, len: u64) -> Result<String, NebulaError> {
    file.seek(SeekFrom::Start(offset))?;
    let mut hasher = Md5::new();
    let mut remaining = len;
    let mut buf = [0u8; 64 * 1024];
    while remaining > 0 {
        let to_read = (remaining as usize).min(buf.len());
        file.read_exact(&mut buf[..to_read])?;
        hasher.update(&buf[..to_read]);
        remaining -= to_read as u64;
    }
    Ok(hex_encode(&hasher.finalize()))
}

pub fn plan_delta(
    install_dir: &Path,
    depots: &[(String, DepotManifestEnvelope)],
) -> Result<DeltaPlan, NebulaError> {
    let mut directories = BTreeSet::new();
    let mut file_specs: BTreeMap<PathBuf, FileSpec> = BTreeMap::new();

    for (product_id, depot_env) in depots {
        for item in &depot_env.depot.items {
            match item {
                DepotItem::DepotDirectory { path } => {
                    let clean = sanitize_depot_path(path)?;
                    directories.insert(clean);
                }
                DepotItem::DepotFile {
                    path,
                    chunks,
                    flags,
                    md5,
                    sfc_ref,
                    ..
                } => {
                    let clean = sanitize_depot_path(path)?;
                    file_specs.insert(
                        clean,
                        FileSpec {
                            product_id: product_id.clone(),
                            chunks: chunks.clone(),
                            flags: flags.clone(),
                            md5: md5.clone(),
                            sfc_ref: sfc_ref.clone(),
                        },
                    );
                }
                DepotItem::Other => {}
            }
        }
    }

    let mut files = Vec::with_capacity(file_specs.len());
    let mut chunks_to_download = Vec::new();
    let mut sfc_files_needed = Vec::new();
    let mut bytes_to_download = 0u64;
    let mut bytes_reused = 0u64;
    let mut total_installed_bytes = 0u64;
    let mut tracked_relative_paths = Vec::with_capacity(file_specs.len());

    for (rel_path, spec) in file_specs {
        tracked_relative_paths.push(rel_path.to_string_lossy().into_owned());
        let abs_path = install_dir.join(&rel_path);

        if let Some(sfc_ref) = spec.sfc_ref {
            total_installed_bytes = total_installed_bytes.saturating_add(sfc_ref.size);
            files.push(PlannedFile {
                rel_path: rel_path.clone(),
                expected_size: sfc_ref.size,
                flags: spec.flags.clone(),
                is_sfc: true,
            });

            let already_valid = match fs::metadata(&abs_path) {
                Ok(meta) if meta.is_file() && meta.len() == sfc_ref.size => match spec.md5 {
                    Some(ref expected) => streaming_file_md5(&abs_path)
                        .map(|actual| actual.eq_ignore_ascii_case(expected))
                        .unwrap_or(false),
                    None => true,
                },
                _ => false,
            };

            if already_valid {
                bytes_reused = bytes_reused.saturating_add(sfc_ref.size);
            } else {
                sfc_files_needed.push(PlannedSfcFile {
                    rel_path,
                    sfc_ref,
                    expected_md5: spec.md5,
                    flags: spec.flags,
                });
            }
            continue;
        }

        let expected_size: u64 = spec.chunks.iter().map(|c| c.size).sum();
        total_installed_bytes = total_installed_bytes.saturating_add(expected_size);
        files.push(PlannedFile {
            rel_path: rel_path.clone(),
            expected_size,
            flags: spec.flags,
            is_sfc: false,
        });

        let existing_meta = fs::metadata(&abs_path).ok().filter(|m| m.is_file());
        if let Some(ref meta) = existing_meta {
            if meta.len() == expected_size {
                if let Some(ref expected_md5) = spec.md5 {
                    if let Ok(actual) = streaming_file_md5(&abs_path) {
                        if actual.eq_ignore_ascii_case(expected_md5) {
                            bytes_reused = bytes_reused.saturating_add(expected_size);
                            continue;
                        }
                    }
                }
            }
        }

        let mut existing_file = existing_meta
            .as_ref()
            .and_then(|_| File::open(&abs_path).ok());
        let existing_len = existing_meta.map(|m| m.len()).unwrap_or(0);

        let mut offset = 0u64;
        for chunk in spec.chunks {
            let chunk_end = offset.saturating_add(chunk.size);
            let reused = if let Some(ref mut f) = existing_file {
                if chunk_end <= existing_len {
                    streaming_range_md5(f, offset, chunk.size)
                        .map(|actual| actual.eq_ignore_ascii_case(&chunk.md5))
                        .unwrap_or(false)
                } else {
                    false
                }
            } else {
                false
            };

            if reused {
                bytes_reused = bytes_reused.saturating_add(chunk.size);
            } else {
                bytes_to_download = bytes_to_download.saturating_add(chunk.compressed_size);
                chunks_to_download.push(PlannedChunk {
                    product_id: spec.product_id.clone(),
                    rel_path: rel_path.clone(),
                    offset,
                    chunk,
                });
            }
            offset = chunk_end;
        }
    }

    Ok(DeltaPlan {
        directories: directories.into_iter().collect(),
        files,
        chunks_to_download,
        sfc_files_needed,
        bytes_to_download,
        bytes_reused,
        total_installed_bytes,
        tracked_relative_paths,
    })
}

pub fn check_available_space(target_dir: &Path, required_bytes: u64) -> Result<(), NebulaError> {
    let mut probe = target_dir;
    while !probe.exists() {
        match probe.parent() {
            Some(p) if !p.as_os_str().is_empty() => probe = p,
            _ => {
                probe = Path::new("/");
                break;
            }
        }
    }

    let c_path = CString::new(probe.as_os_str().as_bytes())
        .map_err(|_| NebulaError::Config("target path contains interior NUL byte".into()))?;
    let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
    let rc = unsafe { libc::statvfs(c_path.as_ptr(), &mut stat) };
    if rc != 0 {
        return Err(NebulaError::Io(std::io::Error::last_os_error()));
    }
    let available = (stat.f_bavail as u64).saturating_mul(stat.f_frsize as u64);
    if available < required_bytes {
        return Err(NebulaError::InsufficientSpace {
            required: required_bytes,
            available,
        });
    }
    Ok(())
}

async fn download_and_decompress_chunk(
    http: &reqwest::Client,
    secure_links: &SecureLinkCache,
    product_id: &str,
    chunk: &DepotChunk,
    rel_path: &Path,
) -> Result<Vec<u8>, NebulaError> {
    let mut refreshed_after_auth_err = false;
    let mut attempt = 0usize;

    loop {
        attempt += 1;
        let url = secure_links
            .chunk_url(product_id, &chunk.compressed_md5)
            .await?;
        let resp_res = http.get(&url).send().await;

        let resp = match resp_res {
            Ok(r) => r,
            Err(e) => {
                if attempt < MAX_CHUNK_RETRIES {
                    warn!(attempt, "chunk HTTP transport error; retrying");
                    tokio::time::sleep(Duration::from_millis(200 * attempt as u64)).await;
                    continue;
                }
                return Err(NebulaError::Http(e.without_url()));
            }
        };

        let status = resp.status();
        if (status.as_u16() == 401 || status.as_u16() == 403) && !refreshed_after_auth_err {
            debug!(
                product_id,
                status = status.as_u16(),
                "CDN secure_link expired; refreshing"
            );
            secure_links.invalidate(product_id).await;
            refreshed_after_auth_err = true;
            attempt = attempt.saturating_sub(1);
            continue;
        }

        if !status.is_success() {
            if status.is_server_error() && attempt < MAX_CHUNK_RETRIES {
                warn!(attempt, status = status.as_u16(), "CDN 5xx; retrying chunk");
                tokio::time::sleep(Duration::from_millis(250 * attempt as u64)).await;
                continue;
            }
            return Err(NebulaError::Download(format!(
                "CDN returned HTTP {} for chunk {}",
                status.as_u16(),
                chunk.compressed_md5
            )));
        }

        let comp_bytes = match resp.bytes().await {
            Ok(b) => b,
            Err(e) => {
                if attempt < MAX_CHUNK_RETRIES {
                    tokio::time::sleep(Duration::from_millis(200 * attempt as u64)).await;
                    continue;
                }
                return Err(NebulaError::Http(e.without_url()));
            }
        };

        let actual_comp_md5 = md5_hex(&comp_bytes);
        if !actual_comp_md5.eq_ignore_ascii_case(&chunk.compressed_md5) {
            if attempt < MAX_CHUNK_RETRIES {
                warn!(attempt, "compressed chunk MD5 mismatch; retrying");
                continue;
            }
            return Err(NebulaError::ChecksumMismatch {
                path: rel_path.to_path_buf(),
                expected: chunk.compressed_md5.clone(),
                actual: actual_comp_md5,
            });
        }

        let raw_bytes = decompress_chunk_bytes(&comp_bytes, chunk)?;
        let actual_md5 = md5_hex(&raw_bytes);
        if !actual_md5.eq_ignore_ascii_case(&chunk.md5) {
            if attempt < MAX_CHUNK_RETRIES {
                warn!(attempt, "uncompressed chunk MD5 mismatch; retrying");
                continue;
            }
            return Err(NebulaError::ChecksumMismatch {
                path: rel_path.to_path_buf(),
                expected: chunk.md5.clone(),
                actual: actual_md5,
            });
        }

        return Ok(raw_bytes);
    }
}

fn decompress_chunk_bytes(comp_bytes: &[u8], chunk: &DepotChunk) -> Result<Vec<u8>, NebulaError> {
    let mut decoder = ZlibDecoder::new(comp_bytes);
    let mut out = Vec::with_capacity(chunk.size as usize);
    match decoder.read_to_end(&mut out) {
        Ok(_) => Ok(out),
        Err(e) => {
            // Some GOG chunks are stored uncompressed when compressed_md5 == md5
            if chunk.compressed_md5.eq_ignore_ascii_case(&chunk.md5)
                && comp_bytes.len() as u64 == chunk.size
            {
                Ok(comp_bytes.to_vec())
            } else {
                Err(NebulaError::Download(format!(
                    "failed to decompress chunk {}: {e}",
                    chunk.compressed_md5
                )))
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn execute_delta_plan<F: Future<Output = ()>>(
    install_dir: &Path,
    plan: &DeltaPlan,
    sfc: Option<(&str, &SmallFilesContainer)>,
    secure_links: &SecureLinkCache,
    http: &reqwest::Client,
    concurrency: usize,
    progress_tx: Option<watch::Sender<DownloadProgress>>,
    cancel: F,
) -> Result<DownloadProgress, NebulaError> {
    tokio::pin!(cancel);

    // Check if cancellation is already signalled before doing any I/O
    tokio::select! {
        biased;
        _ = &mut cancel => return Err(NebulaError::Cancelled),
        _ = tokio::task::yield_now() => {}
    }

    fs::create_dir_all(install_dir)?;
    for dir in &plan.directories {
        fs::create_dir_all(install_dir.join(dir))?;
    }
    for file in &plan.files {
        let abs = install_dir.join(&file.rel_path);
        if let Some(parent) = abs.parent() {
            fs::create_dir_all(parent)?;
        }
        if !file.is_sfc && file.expected_size == 0 && !abs.exists() {
            File::create(&abs)?;
        }
    }

    let sfc_chunk_count = if !plan.sfc_files_needed.is_empty() {
        sfc.map(|(_, c)| c.chunks.len()).unwrap_or(0)
    } else {
        0
    };
    let sfc_bytes: u64 = if !plan.sfc_files_needed.is_empty() {
        sfc.map(|(_, c)| c.chunks.iter().map(|ch| ch.compressed_size).sum())
            .unwrap_or(0)
    } else {
        0
    };

    let total_chunks = plan.chunks_to_download.len() + sfc_chunk_count;
    let total_bytes_to_download = plan.bytes_to_download.saturating_add(sfc_bytes);

    let emit = |phase: DownloadPhase, downloaded: u64, completed: usize| {
        if let Some(ref tx) = progress_tx {
            let _ = tx.send(DownloadProgress {
                phase,
                bytes_downloaded: downloaded,
                bytes_to_download: total_bytes_to_download,
                bytes_reused: plan.bytes_reused,
                chunks_completed: completed,
                chunks_total: total_chunks,
                files_total: plan.files.len(),
            });
        }
    };

    emit(DownloadPhase::Downloading, 0, 0);

    let downloaded_bytes = Arc::new(AtomicU64::new(0));
    let completed_chunks = Arc::new(AtomicUsize::new(0));
    let sem = Arc::new(Semaphore::new(concurrency.max(1)));
    let mut join_set: JoinSet<Result<(), NebulaError>> = JoinSet::new();

    for planned in &plan.chunks_to_download {
        let permit = tokio::select! {
            biased;
            _ = &mut cancel => {
                join_set.abort_all();
                return Err(NebulaError::Cancelled);
            }
            p = sem.clone().acquire_owned() => {
                p.map_err(|_| NebulaError::Cancelled)?
            }
        };

        let http = http.clone();
        let secure_links = secure_links.clone();
        let install_dir = install_dir.to_path_buf();
        let planned = planned.clone();
        let downloaded_bytes = downloaded_bytes.clone();
        let completed_chunks = completed_chunks.clone();
        let progress_tx = progress_tx.clone();
        let bytes_reused = plan.bytes_reused;
        let files_total = plan.files.len();

        join_set.spawn(async move {
            let _permit = permit;
            let raw = download_and_decompress_chunk(
                &http,
                &secure_links,
                &planned.product_id,
                &planned.chunk,
                &planned.rel_path,
            )
            .await?;

            let abs_path = install_dir.join(&planned.rel_path);
            let offset = planned.offset;
            tokio::task::spawn_blocking(move || -> Result<(), NebulaError> {
                let file = OpenOptions::new().write(true).create(true).open(&abs_path)?;
                file.write_all_at(&raw, offset)?;
                Ok(())
            })
            .await
            .map_err(|e| NebulaError::Download(format!("chunk write task failed: {e}")))??;

            let dl = downloaded_bytes
                .fetch_add(planned.chunk.compressed_size, Ordering::Relaxed)
                + planned.chunk.compressed_size;
            let done = completed_chunks.fetch_add(1, Ordering::Relaxed) + 1;
            if let Some(ref tx) = progress_tx {
                let _ = tx.send(DownloadProgress {
                    phase: DownloadPhase::Downloading,
                    bytes_downloaded: dl,
                    bytes_to_download: total_bytes_to_download,
                    bytes_reused,
                    chunks_completed: done,
                    chunks_total: total_chunks,
                    files_total,
                });
            }
            Ok(())
        });
    }

    while !join_set.is_empty() {
        let next = tokio::select! {
            biased;
            _ = &mut cancel => {
                join_set.abort_all();
                return Err(NebulaError::Cancelled);
            }
            res = join_set.join_next() => res,
        };
        if let Some(res) = next {
            match res {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    join_set.abort_all();
                    return Err(e);
                }
                Err(e) => {
                    join_set.abort_all();
                    return Err(NebulaError::Download(format!("worker panicked: {e}")));
                }
            }
        }
    }

    // Truncate regular files to exact target size and apply executable permissions
    for file in &plan.files {
        if file.is_sfc {
            continue;
        }
        let abs = install_dir.join(&file.rel_path);
        if abs.exists() {
            let f = OpenOptions::new().write(true).open(&abs)?;
            f.set_len(file.expected_size)?;
            if file.flags.iter().any(|fl| fl == "executable") {
                fs::set_permissions(&abs, fs::Permissions::from_mode(0o755))?;
            }
        }
    }

    // Extract needed smallFilesContainer files by streaming SFC chunks one at a time
    if !plan.sfc_files_needed.is_empty() {
        let Some((sfc_product_id, container)) = sfc else {
            return Err(NebulaError::Download(
                "depot references smallFilesContainer but build manifest has none".into(),
            ));
        };

        emit(
            DownloadPhase::ExtractingSmallFiles,
            downloaded_bytes.load(Ordering::Relaxed),
            completed_chunks.load(Ordering::Relaxed),
        );

        let mut writers: Vec<(PlannedSfcFile, File)> = Vec::with_capacity(plan.sfc_files_needed.len());
        for sf in &plan.sfc_files_needed {
            let abs = install_dir.join(&sf.rel_path);
            if let Some(parent) = abs.parent() {
                fs::create_dir_all(parent)?;
            }
            let f = File::create(&abs)?;
            writers.push((sf.clone(), f));
        }

        let mut stream_offset = 0u64;
        for chunk in &container.chunks {
            let raw = tokio::select! {
                biased;
                _ = &mut cancel => return Err(NebulaError::Cancelled),
                res = download_and_decompress_chunk(
                    http,
                    secure_links,
                    sfc_product_id,
                    chunk,
                    Path::new("smallFilesContainer"),
                ) => res?,
            };

            let chunk_start = stream_offset;
            let chunk_end = stream_offset.saturating_add(raw.len() as u64);

            for (sf, file) in &mut writers {
                let file_start = sf.sfc_ref.offset;
                let file_end = file_start.saturating_add(sf.sfc_ref.size);
                let overlap_start = chunk_start.max(file_start);
                let overlap_end = chunk_end.min(file_end);
                if overlap_start < overlap_end {
                    let src_start = (overlap_start - chunk_start) as usize;
                    let src_end = (overlap_end - chunk_start) as usize;
                    file.write_all(&raw[src_start..src_end])?;
                }
            }

            stream_offset = chunk_end;
            let dl = downloaded_bytes.fetch_add(chunk.compressed_size, Ordering::Relaxed)
                + chunk.compressed_size;
            let done = completed_chunks.fetch_add(1, Ordering::Relaxed) + 1;
            emit(DownloadPhase::ExtractingSmallFiles, dl, done);
        }

        drop(writers);

        for sf in &plan.sfc_files_needed {
            let abs = install_dir.join(&sf.rel_path);
            if let Some(ref expected) = sf.expected_md5 {
                let actual = streaming_file_md5(&abs)?;
                if !actual.eq_ignore_ascii_case(expected) {
                    return Err(NebulaError::ChecksumMismatch {
                        path: sf.rel_path.clone(),
                        expected: expected.clone(),
                        actual,
                    });
                }
            }
            if sf.flags.iter().any(|fl| fl == "executable") {
                fs::set_permissions(&abs, fs::Permissions::from_mode(0o755))?;
            }
        }
    }

    let final_progress = DownloadProgress {
        phase: DownloadPhase::Completed,
        bytes_downloaded: downloaded_bytes.load(Ordering::Relaxed),
        bytes_to_download: total_bytes_to_download,
        bytes_reused: plan.bytes_reused,
        chunks_completed: completed_chunks.load(Ordering::Relaxed),
        chunks_total: total_chunks,
        files_total: plan.files.len(),
    };
    if let Some(ref tx) = progress_tx {
        let _ = tx.send(final_progress.clone());
    }
    Ok(final_progress)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::manifest::{md5_hex, DepotBody, DepotItem};
    use flate2::write::ZlibEncoder;
    use flate2::Compression;
    use std::collections::HashMap;
    use std::io::Write;
    use std::os::unix::fs::PermissionsExt;
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    static COUNTER: AtomicU64 = AtomicU64::new(0);

    fn unique_test_dir(prefix: &str) -> PathBuf {
        let id = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "gog_nebula_dl_{prefix}_{}_{id}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn zlib_compress(raw: &[u8]) -> Vec<u8> {
        let mut enc = ZlibEncoder::new(Vec::new(), Compression::default());
        enc.write_all(raw).unwrap();
        enc.finish().unwrap()
    }

    fn make_chunk(raw: &[u8]) -> (DepotChunk, Vec<u8>) {
        let comp = zlib_compress(raw);
        let chunk = DepotChunk {
            md5: md5_hex(raw),
            size: raw.len() as u64,
            compressed_md5: md5_hex(&comp),
            compressed_size: comp.len() as u64,
        };
        (chunk, comp)
    }

    async fn spawn_mock_cdn(
        chunks: HashMap<String, Vec<u8>>,
        fail_first_token: bool,
    ) -> (String, Arc<AtomicUsize>, Arc<AtomicUsize>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let base = format!("http://{addr}");
        let base_for_task = base.clone();
        let secure_link_calls = Arc::new(AtomicUsize::new(0));
        let chunk_calls = Arc::new(AtomicUsize::new(0));
        let sl_clone = secure_link_calls.clone();
        let cc_clone = chunk_calls.clone();
        let chunks = Arc::new(Mutex::new(chunks));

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
                    let call_num = sl_clone.fetch_add(1, Ordering::SeqCst);
                    let token = if fail_first_token && call_num == 0 {
                        "expired_tok"
                    } else {
                        "fresh_tok"
                    };
                    let body = format!(
                        r#"{{
                            "product_id": 100,
                            "urls": [{{
                                "endpoint_name": "mock",
                                "url_format": "{{base_url}}/{{path}}?wsSecret={{token}}",
                                "parameters": {{
                                    "base_url": "{base_for_task}",
                                    "path": "store/100",
                                    "token": "{token}"
                                }},
                                "priority": 10,
                                "max_fails": 10,
                                "supports_generation": [2],
                                "fallback_only": false
                            }}]
                        }}"#
                    );
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                    let _ = stream.shutdown().await;
                } else if req_path.starts_with("/store/100/") {
                    cc_clone.fetch_add(1, Ordering::SeqCst);
                    if req_path.contains("wsSecret=expired_tok") {
                        let resp = "HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                        let _ = stream.write_all(resp.as_bytes()).await;
                        let _ = stream.shutdown().await;
                        continue;
                    }
                    let path_only = req_path.split('?').next().unwrap_or("");
                    let hash = path_only.rsplit('/').next().unwrap_or("");
                    let maybe_bytes = chunks.lock().unwrap().get(hash).cloned();
                    match maybe_bytes {
                        Some(bytes) => {
                            let hdr = format!(
                                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                bytes.len()
                            );
                            let _ = stream.write_all(hdr.as_bytes()).await;
                            let _ = stream.write_all(&bytes).await;
                            let _ = stream.shutdown().await;
                        }
                        None => {
                            let resp = "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                            let _ = stream.write_all(resp.as_bytes()).await;
                            let _ = stream.shutdown().await;
                        }
                    }
                }
            }
        });

        (base, secure_link_calls, chunk_calls)
    }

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
            },
        };
        let sfc = SmallFilesContainer {
            chunks: vec![csfc],
            size: sfc_blob.len() as u64,
            compressed_size: 0,
        };

        let dir = unique_test_dir("full_delta");
        let depots = vec![("100".to_string(), depot)];
        let plan = plan_delta(&dir, &depots).unwrap();
        assert_eq!(plan.chunks_to_download.len(), 3);
        assert_eq!(plan.sfc_files_needed.len(), 2);

        let http = reqwest::Client::new();
        let sl = SecureLinkCache::new(http.clone(), base, "bearer_tok".into());
        let progress = execute_delta_plan(
            &dir,
            &plan,
            Some(("100", &sfc)),
            &sl,
            &http,
            4,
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
        assert!(plan2.sfc_files_needed.is_empty());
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
            Some(("100", &sfc)),
            &sl,
            &http,
            2,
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
        map.insert(bad_chunk.compressed_md5.clone(), zlib_compress(b"corrupt!!"));

        let (base, sl_calls, _) = spawn_mock_cdn(map, true).await;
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
            },
        };
        let plan_ok = plan_delta(&dir, &[("100".into(), depot_ok)]).unwrap();
        execute_delta_plan(
            &dir,
            &plan_ok,
            None,
            &sl,
            &http,
            2,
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
            },
        };
        let plan_bad = plan_delta(&dir, &[("100".into(), depot_bad)]).unwrap();
        let err = execute_delta_plan(
            &dir,
            &plan_bad,
            None,
            &sl,
            &http,
            2,
            None,
            std::future::pending(),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, NebulaError::ChecksumMismatch { .. }));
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
            },
        };

        // Pre-write chunk 1 on disk to simulate resuming an interrupted download
        std::fs::write(dir.join("partial.dat"), c1_raw).unwrap();
        let plan = plan_delta(&dir, &[("100".into(), depot)]).unwrap();
        assert_eq!(plan.chunks_to_download.len(), 1);

        let http = reqwest::Client::new();
        let sl = SecureLinkCache::new(http.clone(), base, "bearer_tok".into());

        // Already-resolved cancel future returns Cancelled immediately
        let err = execute_delta_plan(&dir, &plan, None, &sl, &http, 2, None, async {})
            .await
            .unwrap_err();
        assert!(matches!(err, NebulaError::Cancelled));

        // Resume downloads ONLY chunk 2 (1 request)
        execute_delta_plan(
            &dir,
            &plan,
            None,
            &sl,
            &http,
            2,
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
}
