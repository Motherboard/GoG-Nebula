use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::ffi::CString;
use std::fs::{self, File, OpenOptions};
use std::future::Future;
use std::io::{Read, Seek, SeekFrom};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{FileExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use flate2::read::ZlibDecoder;
use md5::{Digest, Md5};
use serde::Deserialize;
use tokio::sync::{watch, Mutex};
use tokio::task::JoinSet;
use tracing::{debug, warn};

use crate::auth::{current_unix_secs, save_tokens_atomic, AuthClient, AuthTokens};
use crate::config::{AppConfig, GameConfig, GameOs};
use crate::error::NebulaError;
use crate::library::{LibraryCache, LibraryClient};
use crate::manifest::{
    detect_primary_executable, hex_encode, load_install_record, md5_hex, read_local_build_info,
    sanitize_depot_path, save_install_record_atomic, select_depots, update_goggame_info_build_id,
    DepotChunk, DepotItem, DepotManifestEnvelope, InstallRecord, SfcRef, SmallFilesContainer,
};

const MAX_CHUNK_RETRIES: usize = 3;
const ADAPTIVE_WINDOW_SECS: u64 = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DownloadPhase {
    FetchingManifest,
    PlanningDelta,
    Downloading,
    ExtractingSmallFiles,
    Finalizing,
    Completed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConcurrencyMode {
    Adaptive {
        min: usize,
        initial: usize,
        max: usize,
    },
    Fixed(usize),
}

impl Default for ConcurrencyMode {
    fn default() -> Self {
        Self::Adaptive {
            min: 2,
            initial: 4,
            max: 16,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ScaleAction {
    Initial,
    ScaledUp,
    ScaledDown,
    Held,
}

#[derive(Debug, Clone)]
pub struct AdaptiveConcurrency {
    min: usize,
    max: usize,
    current: usize,
    best_bps: f64,
    prev_bps: Option<f64>,
    last_action: ScaleAction,
    cooldown_windows: u8,
    held_windows: u8,
}

impl AdaptiveConcurrency {
    pub fn new(min: usize, initial: usize, max: usize) -> Self {
        let min = min.max(1);
        let max = max.max(min);
        let current = initial.clamp(min, max);
        Self {
            min,
            max,
            current,
            best_bps: 0.0,
            prev_bps: None,
            last_action: ScaleAction::Initial,
            cooldown_windows: 0,
            held_windows: 0,
        }
    }

    pub fn current(&self) -> usize {
        self.current
    }

    pub fn record_window(
        &mut self,
        bytes: u64,
        elapsed: Duration,
        transient_errors: usize,
    ) -> usize {
        if transient_errors > 0 {
            self.current = (self.current / 2).max(self.min);
            self.cooldown_windows = 1;
            self.held_windows = 0;
            self.prev_bps = None;
            self.last_action = ScaleAction::ScaledDown;
            return self.current;
        }

        let secs = elapsed.as_secs_f64();
        if secs <= 0.0 || bytes == 0 {
            return self.current;
        }
        let bps = bytes as f64 / secs;

        if self.cooldown_windows > 0 {
            self.cooldown_windows -= 1;
            self.prev_bps = Some(bps);
            self.best_bps = self.best_bps.max(bps);
            self.last_action = ScaleAction::Held;
            return self.current;
        }

        let step = if self.current < 8 { 2 } else { 1 };
        match self.prev_bps {
            None => {
                self.prev_bps = Some(bps);
                self.best_bps = self.best_bps.max(bps);
                if self.current < self.max {
                    self.current = (self.current + step).min(self.max);
                    self.last_action = ScaleAction::ScaledUp;
                } else {
                    self.last_action = ScaleAction::Held;
                }
            }
            Some(prev) => {
                if self.last_action == ScaleAction::ScaledUp {
                    if bps >= prev * 1.10 {
                        self.prev_bps = Some(bps);
                        self.best_bps = self.best_bps.max(bps);
                        if self.current < self.max {
                            self.current = (self.current + step).min(self.max);
                            self.last_action = ScaleAction::ScaledUp;
                        } else {
                            self.last_action = ScaleAction::Held;
                        }
                    } else if bps < prev * 0.90 {
                        self.current = self.current.saturating_sub(1).max(self.min);
                        self.cooldown_windows = 1;
                        self.held_windows = 0;
                        self.prev_bps = Some(bps);
                        self.last_action = ScaleAction::ScaledDown;
                    } else {
                        self.prev_bps = Some(bps);
                        self.best_bps = self.best_bps.max(bps);
                        self.held_windows = 1;
                        self.last_action = ScaleAction::Held;
                    }
                } else {
                    self.prev_bps = Some(bps);
                    self.best_bps = self.best_bps.max(bps);
                    self.held_windows = self.held_windows.saturating_add(1);
                    // Periodically re-probe +1 after 3 quiet windows in case bandwidth freed up
                    if self.held_windows >= 3 && self.current < self.max {
                        self.current = (self.current + 1).min(self.max);
                        self.held_windows = 0;
                        self.last_action = ScaleAction::ScaledUp;
                    } else {
                        self.last_action = ScaleAction::Held;
                    }
                }
            }
        }

        self.current
    }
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
    pub active_concurrency: usize,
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
            active_concurrency: 0,
        }
    }
}

#[derive(Debug, Clone)]
pub struct DownloadOptions {
    pub lang: String,
    pub include_dlcs: bool,
    pub concurrency: ConcurrencyMode,
    pub os: GameOs,
}

impl Default for DownloadOptions {
    fn default() -> Self {
        Self {
            lang: "en-US".to_string(),
            include_dlcs: true,
            concurrency: ConcurrencyMode::default(),
            os: GameOs::Windows,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct UpdateOptions {
    pub lang: Option<String>,
    pub include_dlcs: Option<bool>,
    pub concurrency: ConcurrencyMode,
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
struct TokenRefresher {
    auth_client: AuthClient,
    tokens: Arc<Mutex<AuthTokens>>,
    auth_path: Option<PathBuf>,
}

#[derive(Clone)]
pub struct SecureLinkCache {
    http: reqwest::Client,
    content_base_url: String,
    access_token: Arc<Mutex<String>>,
    refresher: Option<TokenRefresher>,
    cache: Arc<Mutex<HashMap<String, (u64, SecureLinkEntry)>>>,
    refresh_lock: Arc<Mutex<()>>,
    next_gen: Arc<AtomicU64>,
}

impl SecureLinkCache {
    pub fn new(http: reqwest::Client, content_base_url: String, access_token: String) -> Self {
        Self {
            http,
            content_base_url: content_base_url.trim_end_matches('/').to_string(),
            access_token: Arc::new(Mutex::new(access_token)),
            refresher: None,
            cache: Arc::new(Mutex::new(HashMap::new())),
            refresh_lock: Arc::new(Mutex::new(())),
            next_gen: Arc::new(AtomicU64::new(1)),
        }
    }

    pub fn with_auth_refresh(
        http: reqwest::Client,
        content_base_url: String,
        auth_client: AuthClient,
        tokens: AuthTokens,
        auth_path: Option<PathBuf>,
    ) -> Self {
        let initial_token = tokens.access_token.clone();
        Self {
            http,
            content_base_url: content_base_url.trim_end_matches('/').to_string(),
            access_token: Arc::new(Mutex::new(initial_token)),
            refresher: Some(TokenRefresher {
                auth_client,
                tokens: Arc::new(Mutex::new(tokens)),
                auth_path,
            }),
            cache: Arc::new(Mutex::new(HashMap::new())),
            refresh_lock: Arc::new(Mutex::new(())),
            next_gen: Arc::new(AtomicU64::new(1)),
        }
    }

    pub async fn chunk_url(
        &self,
        product_id: &str,
        compressed_md5: &str,
    ) -> Result<String, NebulaError> {
        let (_, url) = self.chunk_url_with_gen(product_id, compressed_md5).await?;
        Ok(url)
    }

    pub async fn chunk_url_with_gen(
        &self,
        product_id: &str,
        compressed_md5: &str,
    ) -> Result<(u64, String), NebulaError> {
        {
            let guard = self.cache.lock().await;
            if let Some((gen, entry)) = guard.get(product_id) {
                return Ok((*gen, entry.format_chunk_url(compressed_md5)?));
            }
        }

        // Serialize concurrent refreshes so a thundering herd of workers only fetches once
        let _refresh_guard = self.refresh_lock.lock().await;
        {
            let guard = self.cache.lock().await;
            if let Some((gen, entry)) = guard.get(product_id) {
                return Ok((*gen, entry.format_chunk_url(compressed_md5)?));
            }
        }

        let entry = self.fetch_entry(product_id).await?;
        let gen = self.next_gen.fetch_add(1, Ordering::SeqCst);
        let url = entry.format_chunk_url(compressed_md5)?;
        let mut guard = self.cache.lock().await;
        guard.insert(product_id.to_string(), (gen, entry));
        Ok((gen, url))
    }

    pub async fn invalidate(&self, product_id: &str) {
        let mut guard = self.cache.lock().await;
        guard.remove(product_id);
    }

    pub async fn invalidate_if_generation(&self, product_id: &str, stale_gen: u64) {
        let mut guard = self.cache.lock().await;
        if let Some((current_gen, _)) = guard.get(product_id) {
            if *current_gen == stale_gen {
                guard.remove(product_id);
            }
        }
    }

    async fn current_bearer(&self, force_refresh: bool) -> Result<String, NebulaError> {
        if let Some(ref refresher) = self.refresher {
            let mut guard = refresher.tokens.lock().await;
            if force_refresh || guard.is_expired_or_near(current_unix_secs()) {
                debug!("refreshing GOG OAuth access token for secure_link");
                let refreshed = refresher.auth_client.refresh_galaxy_token(&guard).await?;
                if let Some(ref path) = refresher.auth_path {
                    if let Err(e) = save_tokens_atomic(path, &refreshed) {
                        warn!("failed to persist refreshed auth tokens: {e}");
                    }
                }
                let new_access = refreshed.access_token.clone();
                *guard = refreshed;
                *self.access_token.lock().await = new_access.clone();
                return Ok(new_access);
            }
            return Ok(guard.access_token.clone());
        }
        Ok(self.access_token.lock().await.clone())
    }

    async fn fetch_entry(&self, product_id: &str) -> Result<SecureLinkEntry, NebulaError> {
        let url = format!(
            "{}/products/{product_id}/secure_link?_version=2&generation=2&path=/",
            self.content_base_url
        );
        let mut refreshed_oauth = false;

        loop {
            let bearer = self.current_bearer(refreshed_oauth).await?;
            let resp = self
                .http
                .get(&url)
                .bearer_auth(&bearer)
                .send()
                .await
                .map_err(|e| NebulaError::Http(e.without_url()))?;
            let status = resp.status();
            if status.as_u16() == 401 && !refreshed_oauth && self.refresher.is_some() {
                debug!(product_id, "secure_link returned 401; refreshing OAuth token");
                refreshed_oauth = true;
                continue;
            }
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

            return primary.ok_or_else(|| {
                NebulaError::Download(format!(
                    "no Gen 2 secure_link endpoint returned for product {product_id}"
                ))
            });
        }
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
    let never_cancel = AtomicBool::new(false);
    plan_delta_cancellable(install_dir, depots, &never_cancel)
}

pub fn plan_delta_cancellable(
    install_dir: &Path,
    depots: &[(String, DepotManifestEnvelope)],
    cancel_flag: &AtomicBool,
) -> Result<DeltaPlan, NebulaError> {
    let mut directories = BTreeSet::new();
    let mut file_specs: BTreeMap<PathBuf, FileSpec> = BTreeMap::new();

    for (product_id, depot_env) in depots {
        if cancel_flag.load(Ordering::Relaxed) {
            return Err(NebulaError::Cancelled);
        }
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
        if cancel_flag.load(Ordering::Relaxed) {
            return Err(NebulaError::Cancelled);
        }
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
            if cancel_flag.load(Ordering::Relaxed) {
                return Err(NebulaError::Cancelled);
            }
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
    let abs_target = std::path::absolute(target_dir)?;
    let mut probe = abs_target.as_path();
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
    transient_errors: Option<&AtomicUsize>,
) -> Result<Vec<u8>, NebulaError> {
    let mut refreshed_after_auth_err = false;
    let mut attempt = 0usize;

    loop {
        attempt += 1;
        let (gen, url) = secure_links
            .chunk_url_with_gen(product_id, &chunk.compressed_md5)
            .await?;
        let resp_res = http.get(&url).send().await;

        let resp = match resp_res {
            Ok(r) => r,
            Err(e) => {
                if let Some(counter) = transient_errors {
                    counter.fetch_add(1, Ordering::Relaxed);
                }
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
            secure_links.invalidate_if_generation(product_id, gen).await;
            refreshed_after_auth_err = true;
            attempt = attempt.saturating_sub(1);
            continue;
        }

        if status.as_u16() == 429 || status.is_server_error() {
            if let Some(counter) = transient_errors {
                counter.fetch_add(1, Ordering::Relaxed);
            }
            if attempt < MAX_CHUNK_RETRIES {
                let wait = if status.as_u16() == 429 {
                    resp.headers()
                        .get(reqwest::header::RETRY_AFTER)
                        .and_then(|v| v.to_str().ok())
                        .and_then(|s| s.trim().parse::<u64>().ok())
                        .map(|s| Duration::from_secs(s.min(5)))
                        .unwrap_or_else(|| Duration::from_millis(300 * attempt as u64))
                } else {
                    Duration::from_millis(250 * attempt as u64)
                };
                warn!(attempt, status = status.as_u16(), "CDN transient status; retrying chunk");
                if !wait.is_zero() {
                    tokio::time::sleep(wait).await;
                }
                continue;
            }
            return Err(NebulaError::Download(format!(
                "CDN returned HTTP {} for chunk {}",
                status.as_u16(),
                chunk.compressed_md5
            )));
        }

        if !status.is_success() {
            return Err(NebulaError::Download(format!(
                "CDN returned HTTP {} for chunk {}",
                status.as_u16(),
                chunk.compressed_md5
            )));
        }

        let comp_bytes = match resp.bytes().await {
            Ok(b) => b,
            Err(e) => {
                if let Some(counter) = transient_errors {
                    counter.fetch_add(1, Ordering::Relaxed);
                }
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
    concurrency_mode: ConcurrencyMode,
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

    let (initial_target, max_workers, adaptive_bounds) = match concurrency_mode {
        ConcurrencyMode::Fixed(n) => {
            let n = n.max(1);
            (n, n, None)
        }
        ConcurrencyMode::Adaptive { min, initial, max } => {
            let min = min.max(1);
            let max = max.max(min);
            let initial = initial.clamp(min, max);
            (initial, max, Some((min, initial, max)))
        }
    };

    let active_concurrency = Arc::new(AtomicUsize::new(initial_target));
    let emit = |phase: DownloadPhase, downloaded: u64, completed: usize, active: usize| {
        if let Some(ref tx) = progress_tx {
            let _ = tx.send(DownloadProgress {
                phase,
                bytes_downloaded: downloaded,
                bytes_to_download: total_bytes_to_download,
                bytes_reused: plan.bytes_reused,
                chunks_completed: completed,
                chunks_total: total_chunks,
                files_total: plan.files.len(),
                active_concurrency: active,
            });
        }
    };

    emit(DownloadPhase::Downloading, 0, 0, initial_target);

    let downloaded_bytes = Arc::new(AtomicU64::new(0));
    let completed_chunks = Arc::new(AtomicUsize::new(0));

    if !plan.chunks_to_download.is_empty() {
        let chunks = Arc::new(plan.chunks_to_download.clone());
        let next_idx = Arc::new(AtomicUsize::new(0));
        let window_bytes = Arc::new(AtomicU64::new(0));
        let window_errors = Arc::new(AtomicUsize::new(0));
        let (stop_tx, stop_rx) = watch::channel(false);
        let worker_pool_size = max_workers.min(chunks.len());
        let initial_clamped = initial_target.min(worker_pool_size).max(1);
        active_concurrency.store(initial_clamped, Ordering::Relaxed);
        let (target_tx, target_rx) = watch::channel(initial_clamped);
        let mut join_set: JoinSet<Result<(), NebulaError>> = JoinSet::new();

        for worker_id in 0..worker_pool_size {
            let chunks = chunks.clone();
            let next_idx = next_idx.clone();
            let window_bytes = window_bytes.clone();
            let window_errors = window_errors.clone();
            let stop_tx = stop_tx.clone();
            let mut stop_rx = stop_rx.clone();
            let target_tx_done = target_tx.clone();
            let mut target_rx = target_rx.clone();
            let http = http.clone();
            let secure_links = secure_links.clone();
            let install_dir = install_dir.to_path_buf();
            let downloaded_bytes = downloaded_bytes.clone();
            let completed_chunks = completed_chunks.clone();
            let active_concurrency = active_concurrency.clone();
            let progress_tx = progress_tx.clone();
            let bytes_reused = plan.bytes_reused;
            let files_total = plan.files.len();

            join_set.spawn(async move {
                loop {
                    // Gate worker against current target concurrency without busy-looping
                    loop {
                        if *stop_rx.borrow() {
                            return Ok(());
                        }
                        if next_idx.load(Ordering::Relaxed) >= chunks.len() {
                            let _ = target_tx_done.send(worker_pool_size);
                            return Ok(());
                        }
                        if worker_id < *target_rx.borrow() {
                            break;
                        }
                        tokio::select! {
                            biased;
                            _ = stop_rx.changed() => return Ok(()),
                            res = target_rx.changed() => {
                                if res.is_err() {
                                    return Ok(());
                                }
                            }
                        }
                    }

                    let idx = next_idx.fetch_add(1, Ordering::Relaxed);
                    let Some(planned) = chunks.get(idx) else {
                        // Wake any sleeping idle workers so they exit immediately
                        let _ = target_tx_done.send(worker_pool_size);
                        return Ok(());
                    };

                    let raw = tokio::select! {
                        biased;
                        _ = stop_rx.changed() => return Ok(()),
                        res = download_and_decompress_chunk(
                            &http,
                            &secure_links,
                            &planned.product_id,
                            &planned.chunk,
                            &planned.rel_path,
                            Some(window_errors.as_ref()),
                        ) => match res {
                            Ok(bytes) => bytes,
                            Err(e) => {
                                let _ = stop_tx.send(true);
                                return Err(e);
                            }
                        }
                    };

                    if *stop_rx.borrow() {
                        return Ok(());
                    }

                    let abs_path = install_dir.join(&planned.rel_path);
                    let offset = planned.offset;
                    let write_res = tokio::task::spawn_blocking(move || -> Result<(), NebulaError> {
                        let file = OpenOptions::new()
                            .write(true)
                            .create(true)
                            .truncate(false)
                            .open(&abs_path)?;
                        file.write_all_at(&raw, offset)?;
                        Ok(())
                    })
                    .await
                    .map_err(|e| NebulaError::Download(format!("chunk write task failed: {e}")))?;

                    if let Err(e) = write_res {
                        let _ = stop_tx.send(true);
                        return Err(e);
                    }

                    window_bytes.fetch_add(planned.chunk.compressed_size, Ordering::Relaxed);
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
                            active_concurrency: active_concurrency.load(Ordering::Relaxed),
                        });
                    }
                }
            });
        }

        // Adaptive concurrency adjuster task (exits automatically when workers finish or stop)
        let adjuster_handle = adaptive_bounds.map(|(min, initial, max)| {
            let mut ctrl = AdaptiveConcurrency::new(min, initial.min(worker_pool_size), max.min(worker_pool_size));
            let mut stop_rx = stop_rx.clone();
            let target_tx = target_tx.clone();
            let window_bytes = window_bytes.clone();
            let window_errors = window_errors.clone();
            let active_concurrency = active_concurrency.clone();
            let downloaded_bytes = downloaded_bytes.clone();
            let completed_chunks = completed_chunks.clone();
            let progress_tx = progress_tx.clone();
            let bytes_reused = plan.bytes_reused;
            let files_total = plan.files.len();

            tokio::spawn(async move {
                let window = Duration::from_secs(ADAPTIVE_WINDOW_SECS);
                let mut ticker = tokio::time::interval(window);
                ticker.tick().await; // skip immediate first tick
                loop {
                    tokio::select! {
                        biased;
                        _ = stop_rx.changed() => break,
                        _ = ticker.tick() => {
                            let b = window_bytes.swap(0, Ordering::Relaxed);
                            let errs = window_errors.swap(0, Ordering::Relaxed);
                            let prev = ctrl.current();
                            let next = ctrl.record_window(b, window, errs);
                            if next != prev {
                                debug!(prev, next, bytes = b, errors = errs, "adjusted download concurrency");
                                active_concurrency.store(next, Ordering::Relaxed);
                                let _ = target_tx.send(next);
                                if let Some(ref tx) = progress_tx {
                                    let _ = tx.send(DownloadProgress {
                                        phase: DownloadPhase::Downloading,
                                        bytes_downloaded: downloaded_bytes.load(Ordering::Relaxed),
                                        bytes_to_download: total_bytes_to_download,
                                        bytes_reused,
                                        chunks_completed: completed_chunks.load(Ordering::Relaxed),
                                        chunks_total: total_chunks,
                                        files_total,
                                        active_concurrency: next,
                                    });
                                }
                            }
                        }
                    }
                }
            })
        });

        let mut first_err: Option<NebulaError> = None;
        let mut cancelled = false;

        while !join_set.is_empty() {
            tokio::select! {
                biased;
                _ = &mut cancel, if !cancelled => {
                    cancelled = true;
                    let _ = stop_tx.send(true);
                    join_set.abort_all();
                }
                res = join_set.join_next() => {
                    if let Some(res) = res {
                        match res {
                            Ok(Ok(())) => {}
                            Ok(Err(e)) => {
                                if first_err.is_none() {
                                    first_err = Some(e);
                                }
                                let _ = stop_tx.send(true);
                                join_set.abort_all();
                            }
                            Err(e) if !e.is_cancelled() => {
                                if first_err.is_none() {
                                    first_err = Some(NebulaError::Download(format!("worker panicked: {e}")));
                                }
                                let _ = stop_tx.send(true);
                                join_set.abort_all();
                            }
                            Err(_) => {}
                        }
                    }
                }
            }
        }

        let _ = stop_tx.send(true);
        if let Some(h) = adjuster_handle {
            let _ = h.await;
        }

        if cancelled {
            return Err(NebulaError::Cancelled);
        }
        if let Some(err) = first_err {
            return Err(err);
        }
    }

    // Truncate modified regular files to exact target size and ensure executable permissions
    // without touching intact read-only (0444) files or blocking Tokio async worker threads.
    {
        let install_dir_owned = install_dir.to_path_buf();
        let files_owned = plan.files.clone();
        tokio::task::spawn_blocking(move || -> Result<(), NebulaError> {
            for file in &files_owned {
                if file.is_sfc {
                    continue;
                }
                let abs = install_dir_owned.join(&file.rel_path);
                let Ok(meta) = fs::metadata(&abs) else {
                    continue;
                };
                if meta.len() != file.expected_size {
                    let f = OpenOptions::new().write(true).open(&abs)?;
                    f.set_len(file.expected_size)?;
                }
                if file.flags.iter().any(|fl| fl == "executable")
                    && (meta.permissions().mode() & 0o111) != 0o111
                {
                    fs::set_permissions(&abs, fs::Permissions::from_mode(0o755))?;
                }
            }
            Ok(())
        })
        .await
        .map_err(|e| NebulaError::Download(format!("post-download finalize task failed: {e}")))??;
    }

    // Extract needed smallFilesContainer files without holding all FDs open (avoids EMFILE)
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
            1,
        );

        let mut needed = plan.sfc_files_needed.clone();
        needed.sort_by_key(|sf| sf.sfc_ref.offset);
        let needed = Arc::new(needed);
        {
            let install_dir_owned = install_dir.to_path_buf();
            let needed_prep = needed.clone();
            tokio::task::spawn_blocking(move || -> Result<(), NebulaError> {
                for sf in needed_prep.iter() {
                    let abs = install_dir_owned.join(&sf.rel_path);
                    if let Some(parent) = abs.parent() {
                        fs::create_dir_all(parent)?;
                    }
                    if sf.sfc_ref.size == 0 {
                        File::create(&abs)?;
                    }
                }
                Ok(())
            })
            .await
            .map_err(|e| NebulaError::Download(format!("SFC directory prep failed: {e}")))??;
        }
        let created = Arc::new(std::sync::Mutex::new(vec![false; needed.len()]));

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
                    None,
                ) => res?,
            };

            let chunk_start = stream_offset;
            let chunk_end = stream_offset.saturating_add(raw.len() as u64);

            let install_dir_owned = install_dir.to_path_buf();
            let needed_chunk = needed.clone();
            let created_chunk = created.clone();
            tokio::task::spawn_blocking(move || -> Result<(), NebulaError> {
                let mut created_guard = created_chunk.lock().unwrap();
                for (idx, sf) in needed_chunk.iter().enumerate() {
                    let file_start = sf.sfc_ref.offset;
                    let file_end = file_start.saturating_add(sf.sfc_ref.size);
                    if file_start >= chunk_end {
                        break;
                    }
                    let overlap_start = chunk_start.max(file_start);
                    let overlap_end = chunk_end.min(file_end);
                    if overlap_start < overlap_end {
                        let src_start = (overlap_start - chunk_start) as usize;
                        let src_end = (overlap_end - chunk_start) as usize;
                        let abs = install_dir_owned.join(&sf.rel_path);
                        let file = if !created_guard[idx] {
                            created_guard[idx] = true;
                            OpenOptions::new()
                                .write(true)
                                .create(true)
                                .truncate(true)
                                .open(&abs)?
                        } else {
                            OpenOptions::new().write(true).open(&abs)?
                        };
                        file.write_all_at(&raw[src_start..src_end], overlap_start - file_start)?;
                    }
                }
                Ok(())
            })
            .await
            .map_err(|e| NebulaError::Download(format!("SFC write task failed: {e}")))??;

            stream_offset = chunk_end;
            let dl = downloaded_bytes.fetch_add(chunk.compressed_size, Ordering::Relaxed)
                + chunk.compressed_size;
            let done = completed_chunks.fetch_add(1, Ordering::Relaxed) + 1;
            emit(DownloadPhase::ExtractingSmallFiles, dl, done, 1);
        }

        let install_dir_owned = install_dir.to_path_buf();
        let needed_verify = needed.clone();
        tokio::task::spawn_blocking(move || -> Result<(), NebulaError> {
            for sf in needed_verify.iter() {
                let abs = install_dir_owned.join(&sf.rel_path);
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
            Ok(())
        })
        .await
        .map_err(|e| NebulaError::Download(format!("SFC verify task failed: {e}")))??;
    }

    let final_progress = DownloadProgress {
        phase: DownloadPhase::Completed,
        bytes_downloaded: downloaded_bytes.load(Ordering::Relaxed),
        bytes_to_download: total_bytes_to_download,
        bytes_reused: plan.bytes_reused,
        chunks_completed: completed_chunks.load(Ordering::Relaxed),
        chunks_total: total_chunks,
        files_total: plan.files.len(),
        active_concurrency: active_concurrency.load(Ordering::Relaxed),
    };
    Ok(final_progress)
}

#[derive(Debug, Clone)]
pub struct InstallSummary {
    pub slug: String,
    pub name: String,
    pub build_id: String,
    pub version_name: String,
    pub install_dir: PathBuf,
    pub exe: PathBuf,
    pub bytes_downloaded: u64,
    pub bytes_reused: u64,
    pub files_removed: usize,
}

async fn fetch_selected_depots(
    library_client: &LibraryClient,
    build_manifest: &crate::manifest::BuildManifest,
    owned_ids: &HashSet<u64>,
    language: &str,
    include_dlcs: bool,
) -> Result<(Vec<(String, DepotManifestEnvelope)>, Vec<String>), NebulaError> {
    let selected = select_depots(build_manifest, owned_ids, language, include_dlcs);
    let mut depots = Vec::with_capacity(selected.len() + 1);
    let mut installed_dlcs = BTreeSet::new();

    for dref in selected {
        if dref.product_id != build_manifest.base_product_id {
            installed_dlcs.insert(dref.product_id.clone());
        }
        let env = library_client.fetch_depot_manifest(&dref.manifest).await?;
        depots.push((dref.product_id.clone(), env));
    }

    if let Some(ref offline) = build_manifest.offline_depot {
        let pid = offline
            .product_id
            .clone()
            .unwrap_or_else(|| build_manifest.base_product_id.clone());
        if let Ok(env) = library_client.fetch_depot_manifest(&offline.manifest).await {
            depots.push((pid, env));
        }
    }

    Ok((depots, installed_dlcs.into_iter().collect()))
}

fn emit_phase(progress_tx: &Option<watch::Sender<DownloadProgress>>, phase: DownloadPhase) {
    if let Some(ref tx) = progress_tx {
        let mut p = tx.borrow().clone();
        p.phase = phase;
        let _ = tx.send(p);
    }
}

/// Prevent `offlineDepot` from overwriting an existing customized `goggame-<id>.info`
/// (e.g., custom `playTasks` launching `bin/bg3_dx11.exe` directly) during update/verify,
/// while keeping it in `tracked_relative_paths` so obsolete-file cleanup never removes it.
fn preserve_existing_goggame_info(install_dir: &Path, gog_id: &str, plan: &mut DeltaPlan) {
    let info_rel = PathBuf::from(format!("goggame-{gog_id}.info"));
    if !install_dir.join(&info_rel).is_file() {
        return;
    }
    let mut skipped_comp_bytes = 0u64;
    plan.chunks_to_download.retain(|c| {
        if c.rel_path == info_rel {
            skipped_comp_bytes = skipped_comp_bytes.saturating_add(c.chunk.compressed_size);
            false
        } else {
            true
        }
    });
    plan.bytes_to_download = plan.bytes_to_download.saturating_sub(skipped_comp_bytes);
    plan.sfc_files_needed.retain(|sf| sf.rel_path != info_rel);
    plan.files.retain(|f| f.rel_path != info_rel);
}

fn make_secure_link_cache(
    library_client: &LibraryClient,
    tokens: &AuthTokens,
    auth_refresher: Option<(&AuthClient, Option<&Path>)>,
) -> SecureLinkCache {
    match auth_refresher {
        Some((auth_client, auth_path)) => SecureLinkCache::with_auth_refresh(
            library_client.http_client().clone(),
            library_client.content_base_url().to_string(),
            auth_client.clone(),
            tokens.clone(),
            auth_path.map(Path::to_path_buf),
        ),
        None => SecureLinkCache::new(
            library_client.http_client().clone(),
            library_client.content_base_url().to_string(),
            tokens.access_token.clone(),
        ),
    }
}

async fn plan_delta_async<F: Future<Output = ()> + Unpin>(
    install_dir: &Path,
    depots: Vec<(String, DepotManifestEnvelope)>,
    cancel: &mut F,
) -> Result<DeltaPlan, NebulaError> {
    let cancel_flag = Arc::new(AtomicBool::new(false));
    let flag_clone = cancel_flag.clone();
    let dir_owned = install_dir.to_path_buf();
    let mut handle = tokio::task::spawn_blocking(move || {
        plan_delta_cancellable(&dir_owned, &depots, &flag_clone)
    });

    tokio::select! {
        biased;
        _ = cancel => {
            cancel_flag.store(true, Ordering::Relaxed);
            let _ = handle.await;
            Err(NebulaError::Cancelled)
        }
        res = &mut handle => {
            res.map_err(|e| NebulaError::Download(format!("delta planning task failed: {e}")))?
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn install_game<F: Future<Output = ()>>(
    config: &mut AppConfig,
    config_path: &Path,
    library_client: &LibraryClient,
    cache: &LibraryCache,
    tokens: &AuthTokens,
    auth_refresher: Option<(&AuthClient, Option<&Path>)>,
    id_or_slug: &str,
    dir_override: Option<&Path>,
    options: DownloadOptions,
    progress_tx: Option<watch::Sender<DownloadProgress>>,
    cancel: F,
) -> Result<InstallSummary, NebulaError> {
    tokio::pin!(cancel);
    let owned = cache
        .resolve_game(id_or_slug)
        .ok_or_else(|| NebulaError::GameNotFound(id_or_slug.to_string()))?;
    let product_id = owned.id.to_string();

    emit_phase(&progress_tx, DownloadPhase::FetchingManifest);
    let builds = library_client.fetch_builds(&product_id, options.os).await?;
    let latest = LibraryClient::select_latest_public_build(&builds).ok_or_else(|| {
        NebulaError::BuildNotFound(format!(
            "no public Gen 2 {} build found for `{}` ({product_id})",
            options.os.as_gog_os(),
            owned.title
        ))
    })?;

    let build_manifest = library_client.fetch_build_manifest(&latest.link).await?;
    let owned_ids = cache.owned_id_set();
    let (depots, installed_dlcs) = fetch_selected_depots(
        library_client,
        &build_manifest,
        &owned_ids,
        &options.lang,
        options.include_dlcs,
    )
    .await?;

    let container = config.resolve_install_container(&owned.slug, dir_override);
    let (install_dir, prefix) = match options.os {
        GameOs::Windows => {
            let folder_name = sanitize_depot_path(&build_manifest.install_directory)
                .unwrap_or_else(|_| PathBuf::from(&owned.slug));
            (
                container.join("drive_c").join("Games").join(folder_name),
                container.clone(),
            )
        }
        GameOs::Linux => (container.clone(), PathBuf::new()),
    };

    emit_phase(&progress_tx, DownloadPhase::PlanningDelta);
    let plan = plan_delta_async(&install_dir, depots, &mut cancel).await?;
    let space_needed = plan.total_installed_bytes.saturating_sub(plan.bytes_reused);
    check_available_space(&install_dir, space_needed)?;

    if options.os == GameOs::Windows {
        fs::create_dir_all(&container)?;
    }

    let secure_links = make_secure_link_cache(library_client, tokens, auth_refresher);
    let sfc_arg = build_manifest
        .small_files_container
        .as_ref()
        .map(|s| (build_manifest.base_product_id.as_str(), s));

    let final_prog = execute_delta_plan(
        &install_dir,
        &plan,
        sfc_arg,
        &secure_links,
        library_client.http_client(),
        options.concurrency,
        progress_tx.clone(),
        cancel,
    )
    .await?;

    emit_phase(&progress_tx, DownloadPhase::Finalizing);
    let record = InstallRecord {
        product_id: product_id.clone(),
        build_id: latest.build_id.clone(),
        version_name: latest.version_name.clone(),
        os: options.os,
        language: options.lang.clone(),
        include_dlcs: options.include_dlcs,
        installed_dlcs,
        files: plan.tracked_relative_paths.clone(),
    };
    save_install_record_atomic(&install_dir, &record)?;
    let _ = update_goggame_info_build_id(&install_dir, &product_id, &latest.build_id)?;

    let depot_file_refs: Vec<(&PathBuf, &[String])> = plan
        .files
        .iter()
        .map(|f| (&f.rel_path, f.flags.as_slice()))
        .collect();
    let (exe, working_dir) = detect_primary_executable(&install_dir, &product_id, &depot_file_refs)
        .or_else(|| {
            plan.files
                .first()
                .map(|f| (install_dir.join(&f.rel_path), None))
        })
        .ok_or_else(|| {
            NebulaError::Download(format!(
                "installed build {} contained no files",
                latest.build_id
            ))
        })?;

    let existing_env = config
        .games
        .get(&owned.slug)
        .map(|g| g.env.clone())
        .unwrap_or_default();
    config.add_game(
        owned.slug.clone(),
        GameConfig {
            name: owned.title.clone(),
            gog_id: Some(product_id),
            os: options.os,
            exe: exe.clone(),
            prefix,
            install_dir: Some(install_dir.clone()),
            working_dir,
            args: Vec::new(),
            env: existing_env,
        },
    );
    config.save_atomic(config_path)?;
    emit_phase(&progress_tx, DownloadPhase::Completed);

    Ok(InstallSummary {
        slug: owned.slug.clone(),
        name: owned.title.clone(),
        build_id: latest.build_id.clone(),
        version_name: latest.version_name.clone(),
        install_dir,
        exe,
        bytes_downloaded: final_prog.bytes_downloaded,
        bytes_reused: final_prog.bytes_reused,
        files_removed: 0,
    })
}

#[allow(clippy::too_many_arguments)]
pub async fn update_game<F: Future<Output = ()>>(
    config: &AppConfig,
    slug: &str,
    library_client: &LibraryClient,
    owned_ids: &HashSet<u64>,
    tokens: &AuthTokens,
    auth_refresher: Option<(&AuthClient, Option<&Path>)>,
    options: UpdateOptions,
    progress_tx: Option<watch::Sender<DownloadProgress>>,
    cancel: F,
) -> Result<InstallSummary, NebulaError> {
    tokio::pin!(cancel);
    let game = config.get_game(slug)?;
    let gog_id = game.gog_id.as_deref().ok_or_else(|| {
        NebulaError::Config(format!("game `{slug}` has no `gog_id` configured"))
    })?;
    let install_dir = game.resolve_install_dir().ok_or_else(|| {
        NebulaError::InvalidPath {
            field: "install_dir",
            path: game.exe.clone(),
        }
    })?;
    if !install_dir.is_dir() {
        return Err(NebulaError::InvalidPath {
            field: "install_dir",
            path: install_dir,
        });
    }

    let prior_record = load_install_record(&install_dir)?;
    let local_info = read_local_build_info(&install_dir, gog_id)?;
    let effective_lang = options
        .lang
        .or_else(|| local_info.as_ref().and_then(|l| l.language.clone()))
        .unwrap_or_else(|| "en-US".to_string());
    let effective_include_dlcs = options
        .include_dlcs
        .or_else(|| local_info.as_ref().and_then(|l| l.include_dlcs))
        .unwrap_or(true);

    emit_phase(&progress_tx, DownloadPhase::FetchingManifest);
    let builds = library_client.fetch_builds(gog_id, game.os).await?;
    let latest = LibraryClient::select_latest_public_build(&builds).ok_or_else(|| {
        NebulaError::BuildNotFound(format!(
            "no public Gen 2 {} build found for `{slug}` ({gog_id})",
            game.os.as_gog_os()
        ))
    })?;

    let build_manifest = library_client.fetch_build_manifest(&latest.link).await?;
    let (depots, installed_dlcs) = fetch_selected_depots(
        library_client,
        &build_manifest,
        owned_ids,
        &effective_lang,
        effective_include_dlcs,
    )
    .await?;

    emit_phase(&progress_tx, DownloadPhase::PlanningDelta);
    let mut plan = plan_delta_async(&install_dir, depots, &mut cancel).await?;
    preserve_existing_goggame_info(&install_dir, gog_id, &mut plan);
    let space_needed = plan.total_installed_bytes.saturating_sub(plan.bytes_reused);
    check_available_space(&install_dir, space_needed)?;

    let secure_links = make_secure_link_cache(library_client, tokens, auth_refresher);
    let sfc_arg = build_manifest
        .small_files_container
        .as_ref()
        .map(|s| (build_manifest.base_product_id.as_str(), s));

    let final_prog = execute_delta_plan(
        &install_dir,
        &plan,
        sfc_arg,
        &secure_links,
        library_client.http_client(),
        options.concurrency,
        progress_tx.clone(),
        cancel,
    )
    .await?;

    emit_phase(&progress_tx, DownloadPhase::Finalizing);
    let mut files_removed = 0usize;
    if let Some(prev) = prior_record {
        let new_set: HashSet<&str> = plan
            .tracked_relative_paths
            .iter()
            .map(String::as_str)
            .collect();
        for old_rel in prev.files {
            if !new_set.contains(old_rel.as_str()) {
                if let Ok(clean) = sanitize_depot_path(&old_rel) {
                    let abs = install_dir.join(clean);
                    if abs.is_file() && fs::remove_file(&abs).is_ok() {
                        files_removed += 1;
                    }
                }
            }
        }
    }

    let record = InstallRecord {
        product_id: gog_id.to_string(),
        build_id: latest.build_id.clone(),
        version_name: latest.version_name.clone(),
        os: game.os,
        language: effective_lang,
        include_dlcs: effective_include_dlcs,
        installed_dlcs,
        files: plan.tracked_relative_paths.clone(),
    };
    save_install_record_atomic(&install_dir, &record)?;
    let _ = update_goggame_info_build_id(&install_dir, gog_id, &latest.build_id)?;
    emit_phase(&progress_tx, DownloadPhase::Completed);

    Ok(InstallSummary {
        slug: slug.to_string(),
        name: game.name.clone(),
        build_id: latest.build_id.clone(),
        version_name: latest.version_name.clone(),
        install_dir,
        exe: game.exe.clone(),
        bytes_downloaded: final_prog.bytes_downloaded,
        bytes_reused: final_prog.bytes_reused,
        files_removed,
    })
}

#[allow(clippy::too_many_arguments)]
pub async fn verify_game<F: Future<Output = ()>>(
    config: &AppConfig,
    slug: &str,
    library_client: &LibraryClient,
    owned_ids: &HashSet<u64>,
    tokens: &AuthTokens,
    auth_refresher: Option<(&AuthClient, Option<&Path>)>,
    concurrency: ConcurrencyMode,
    progress_tx: Option<watch::Sender<DownloadProgress>>,
    cancel: F,
) -> Result<InstallSummary, NebulaError> {
    tokio::pin!(cancel);
    let game = config.get_game(slug)?;
    let gog_id = game.gog_id.as_deref().ok_or_else(|| {
        NebulaError::Config(format!("game `{slug}` has no `gog_id` configured"))
    })?;
    let install_dir = game.resolve_install_dir().ok_or_else(|| {
        NebulaError::InvalidPath {
            field: "install_dir",
            path: game.exe.clone(),
        }
    })?;
    if !install_dir.is_dir() {
        return Err(NebulaError::InvalidPath {
            field: "install_dir",
            path: install_dir,
        });
    }

    let local = read_local_build_info(&install_dir, gog_id)?.ok_or_else(|| {
        NebulaError::BuildNotFound(format!(
            "cannot detect installed build_id for `{slug}` — run `gog-nebula update {slug}`"
        ))
    })?;

    emit_phase(&progress_tx, DownloadPhase::FetchingManifest);
    let builds = library_client.fetch_builds(gog_id, game.os).await?;
    let target_build = builds
        .iter()
        .find(|b| b.build_id == local.build_id && b.generation == 2)
        .ok_or_else(|| {
            NebulaError::BuildNotFound(format!(
                "installed build {} for `{slug}` is no longer available on GOG — run `gog-nebula update {slug}` to upgrade",
                local.build_id
            ))
        })?;

    let build_manifest = library_client
        .fetch_build_manifest(&target_build.link)
        .await?;
    let lang = local.language.unwrap_or_else(|| "en-US".to_string());
    let include_dlcs = local.include_dlcs.unwrap_or(true);
    let verify_ids = match (include_dlcs, local.installed_dlcs) {
        (false, _) => {
            let mut set = HashSet::new();
            if let Ok(base_id) = gog_id.parse::<u64>() {
                set.insert(base_id);
            }
            set
        }
        (true, Some(dlcs)) => {
            let mut set = HashSet::new();
            if let Ok(base_id) = gog_id.parse::<u64>() {
                set.insert(base_id);
            }
            for dlc in &dlcs {
                if let Ok(id) = dlc.parse::<u64>() {
                    set.insert(id);
                }
            }
            set
        }
        (true, None) => owned_ids.clone(),
    };

    let (depots, _) = fetch_selected_depots(
        library_client,
        &build_manifest,
        &verify_ids,
        &lang,
        include_dlcs,
    )
    .await?;

    emit_phase(&progress_tx, DownloadPhase::PlanningDelta);
    let mut plan = plan_delta_async(&install_dir, depots, &mut cancel).await?;
    preserve_existing_goggame_info(&install_dir, gog_id, &mut plan);
    let space_needed = plan.total_installed_bytes.saturating_sub(plan.bytes_reused);
    check_available_space(&install_dir, space_needed)?;

    let secure_links = make_secure_link_cache(library_client, tokens, auth_refresher);
    let sfc_arg = build_manifest
        .small_files_container
        .as_ref()
        .map(|s| (build_manifest.base_product_id.as_str(), s));

    let final_prog = execute_delta_plan(
        &install_dir,
        &plan,
        sfc_arg,
        &secure_links,
        library_client.http_client(),
        concurrency,
        progress_tx.clone(),
        cancel,
    )
    .await?;

    emit_phase(&progress_tx, DownloadPhase::Completed);

    Ok(InstallSummary {
        slug: slug.to_string(),
        name: game.name.clone(),
        build_id: target_build.build_id.clone(),
        version_name: target_build.version_name.clone(),
        install_dir,
        exe: game.exe.clone(),
        bytes_downloaded: final_prog.bytes_downloaded,
        bytes_reused: final_prog.bytes_reused,
        files_removed: 0,
    })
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
            },
        };
        let plan_bad = plan_delta(&dir, &[("100".into(), depot_bad)]).unwrap();
        let err = execute_delta_plan(
            &dir,
            &plan_bad,
            None,
            &sl,
            &http,
            ConcurrencyMode::Fixed(2),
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
        let err = execute_delta_plan(&dir, &plan, None, &sl, &http, ConcurrencyMode::Fixed(2), None, async {})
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

    async fn spawn_full_mock_gog_server(
        routes: HashMap<String, Vec<u8>>,
        product_id: &str,
    ) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let base = format!("http://{addr}");
        let base_clone = base.clone();
        let pid = product_id.to_string();
        let routes = Arc::new(routes);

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
                        r#"{{
                            "product_id": {pid},
                            "urls": [{{
                                "endpoint_name": "mock",
                                "url_format": "{{base_url}}/{{path}}?wsSecret={{token}}",
                                "parameters": {{
                                    "base_url": "{base_clone}",
                                    "path": "store/{pid}",
                                    "token": "tok123"
                                }},
                                "priority": 10,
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
                    continue;
                }

                let path_no_query = req_path.split('?').next().unwrap_or("");
                let maybe = routes
                    .get(req_path)
                    .or_else(|| routes.get(path_no_query))
                    .cloned();
                match maybe {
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
                        let resp =
                            "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                        let _ = stream.write_all(resp.as_bytes()).await;
                        let _ = stream.shutdown().await;
                    }
                }
            }
        });

        base
    }

    fn mock_tokens() -> AuthTokens {
        AuthTokens {
            user_id: "46988776515139971".into(),
            username: "cantfind".into(),
            access_token: "acc".into(),
            refresh_token: "ref".into(),
            expires_at: u64::MAX,
        }
    }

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
    async fn test_update_preserves_custom_exe_playtasks_and_untracked_files_while_cleaning_obsolete()
    {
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
                include_dlcs: true,
                installed_dlcs: vec![],
                files: vec!["bin/bg3_dx11.exe".into(), "old_obsolete.dat".into()],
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
        assert_eq!(fs::read(dir.join("Data/Mods/my_mod.pak")).unwrap(), b"user-mod-keep");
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
                include_dlcs: true,
                installed_dlcs: vec![],
                files: vec!["game.bin".into()],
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
                include_dlcs: true,
                installed_dlcs: vec![],
                files: vec!["game.bin".into()],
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
            depot: DepotBody { items },
        };
        let sfc = SmallFilesContainer {
            chunks: vec![c1, c2],
            size: sfc_blob.len() as u64,
            compressed_size: 0,
        };

        let dir = unique_test_dir("sfc_1500");
        let plan = plan_delta(&dir, &[("100".into(), depot)]).unwrap();
        assert_eq!(plan.sfc_files_needed.len(), 1500);

        let http = reqwest::Client::new();
        let sl = SecureLinkCache::new(http.clone(), base, "bearer_tok".into());
        execute_delta_plan(
            &dir,
            &plan,
            Some(("100", &sfc)),
            &sl,
            &http,
            ConcurrencyMode::Fixed(2),
            None,
            std::future::pending(),
        )
        .await
        .unwrap();

        assert_eq!(fs::read_to_string(dir.join("assets/f_0000.txt")).unwrap(), "tiny-file-0000");
        assert_eq!(fs::read_to_string(dir.join("assets/f_0750.txt")).unwrap(), "tiny-file-0750");
        assert_eq!(fs::read_to_string(dir.join("assets/f_1499.txt")).unwrap(), "tiny-file-1499");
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
            },
        };
        let dir = unique_test_dir("failfast_chunks");
        let plan = plan_delta(&dir, &[("100".into(), depot)]).unwrap();
        let http = reqwest::Client::new();
        let sl = SecureLinkCache::new(http.clone(), base, "tok".into());

        let err = execute_delta_plan(&dir, &plan, None, &sl, &http, ConcurrencyMode::Fixed(2), None, std::future::pending())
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
    async fn test_secure_link_cache_refreshes_expired_oauth_token_on_401() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let base = format!("http://{addr}");
        let base_clone = base.clone();

        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let mut buf = vec![0u8; 8192];
                let n = stream.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]);
                let req_line = req.lines().next().unwrap_or("");

                if req_line.contains("/token") {
                    let body = r#"{"access_token":"fresh_oauth_acc","refresh_token":"fresh_oauth_ref","expires_in":3600,"user_id":"46988776515139971"}"#;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                } else if req_line.contains("/secure_link") {
                    if req.contains("Bearer fresh_oauth_acc") {
                        let body = format!(
                            r#"{{"product_id":100,"urls":[{{"endpoint_name":"mock","url_format":"{{base_url}}/{{path}}","parameters":{{"base_url":"{base_clone}","path":"store/100"}},"priority":10,"supports_generation":[2],"fallback_only":false}}]}}"#
                        );
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        );
                        let _ = stream.write_all(resp.as_bytes()).await;
                    } else {
                        let resp = "HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                        let _ = stream.write_all(resp.as_bytes()).await;
                    }
                }
                let _ = stream.shutdown().await;
            }
        });

        let dir = unique_test_dir("sl_oauth_refresh");
        let auth_path = dir.join("auth.json");
        let auth_client = crate::auth::AuthClient::with_base_urls(base.clone(), base.clone()).unwrap();
        let stale_tokens = AuthTokens {
            user_id: "46988776515139971".into(),
            username: "cantfind".into(),
            access_token: "expired_oauth_acc".into(),
            refresh_token: "old_ref".into(),
            expires_at: u64::MAX, // force 401 path even when local clock thinks unexpired
        };
        let sl = SecureLinkCache::with_auth_refresh(
            reqwest::Client::new(),
            base,
            auth_client,
            stale_tokens,
            Some(auth_path.clone()),
        );
        let url = sl.chunk_url("100", "abcdef012345").await.unwrap();
        assert!(url.ends_with("/store/100/ab/cd/abcdef012345"));
        let persisted = crate::auth::load_tokens(&auth_path).unwrap();
        assert_eq!(persisted.access_token, "fresh_oauth_acc");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_adaptive_concurrency_scales_up_plateaus_and_backs_off_on_errors_or_regression() {
        let mut ctrl = AdaptiveConcurrency::new(2, 4, 16);
        assert_eq!(ctrl.current(), 4);

        // First clean window (10 MB/s) probes up (+2 -> 6)
        assert_eq!(ctrl.record_window(30_000_000, Duration::from_secs(3), 0), 6);
        // Throughput improved +40% (14 MB/s) -> scales up again (+2 -> 8)
        assert_eq!(ctrl.record_window(42_000_000, Duration::from_secs(3), 0), 8);
        // Plateau (+2%, 14.3 MB/s) -> holds at 8
        assert_eq!(ctrl.record_window(42_900_000, Duration::from_secs(3), 0), 8);
        // Transient congestion (429 / 5xx) -> halves immediately to 4
        assert_eq!(ctrl.record_window(20_000_000, Duration::from_secs(3), 1), 4);
        // Cooldown holds steady before probing again
        assert_eq!(ctrl.record_window(30_000_000, Duration::from_secs(3), 0), 4);

        // Regression after scale-up steps back down by 1
        let mut reg = AdaptiveConcurrency::new(2, 4, 16);
        assert_eq!(reg.record_window(60_000_000, Duration::from_secs(3), 0), 6);
        // Throughput dropped 25% after scaling up -> step back to 5
        assert_eq!(reg.record_window(45_000_000, Duration::from_secs(3), 0), 5);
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
                None,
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
    async fn test_secure_link_cache_deduplicates_concurrent_403_refreshes() {
        let (base, sl_calls, _) = spawn_mock_cdn(HashMap::new(), true).await;
        let http = reqwest::Client::new();
        let sl = Arc::new(SecureLinkCache::new(http, base, "tok".into()));

        // Initial fetch (call 1) -> gen 1 with expired_tok
        let (gen1, url1) = sl.chunk_url_with_gen("100", "abcdef012345").await.unwrap();
        assert!(url1.contains("expired_tok"));
        assert_eq!(sl_calls.load(Ordering::SeqCst), 1);

        // 6 workers simultaneously hit 403 on gen1 and invalidate + re-fetch
        let mut set = JoinSet::new();
        for _ in 0..6 {
            let sl = sl.clone();
            set.spawn(async move {
                sl.invalidate_if_generation("100", gen1).await;
                sl.chunk_url_with_gen("100", "abcdef012345").await.unwrap()
            });
        }
        while let Some(res) = set.join_next().await {
            let (gen2, url2) = res.unwrap();
            assert!(gen2 > gen1);
            assert!(url2.contains("fresh_tok"));
        }
        // Only ONE refresh should have occurred across all 6 concurrent workers
        assert_eq!(sl_calls.load(Ordering::SeqCst), 2);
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
            },
        };
        let plan = plan_delta(&dir, &[("100".into(), depot)]).unwrap();
        assert!(plan.chunks_to_download.is_empty());

        let http = reqwest::Client::new();
        let sl = SecureLinkCache::new(http.clone(), "http://127.0.0.1:1".into(), "tok".into());
        let res = execute_delta_plan(
            &dir,
            &plan,
            None,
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

    #[test]
    fn test_plan_delta_cancellable_stops_when_flag_set() {
        let raw = b"cancel-me";
        let (chunk, _) = make_chunk(raw);
        let dir = unique_test_dir("plan_cancel");
        let depot = DepotManifestEnvelope {
            version: 2,
            depot: DepotBody {
                items: vec![DepotItem::DepotFile {
                    path: "a.bin".into(),
                    chunks: vec![chunk],
                    flags: vec![],
                    md5: Some(md5_hex(raw)),
                    sha256: None,
                    sfc_ref: None,
                }],
            },
        };
        let flag = std::sync::atomic::AtomicBool::new(true);
        let err = plan_delta_cancellable(&dir, &[("100".into(), depot)], &flag).unwrap_err();
        assert!(matches!(err, NebulaError::Cancelled));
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
        routes.insert("/meta/b200".into(), zlib_compress(manifest.to_string().as_bytes()));
        routes.insert(format!("/content-system/v2/meta/f1/11/{d_fr}"), zlib_compress(depot_fr.to_string().as_bytes()));
        routes.insert(format!("/content-system/v2/meta/e2/22/{d_en}"), zlib_compress(depot_en.to_string().as_bytes()));
        routes.insert(format!("/content-system/v2/meta/d3/33/{d_dlc}"), zlib_compress(depot_dlc.to_string().as_bytes()));
        routes.insert(format!("/store/8001/{}/{}/{}", &c_fr.compressed_md5[0..2], &c_fr.compressed_md5[2..4], c_fr.compressed_md5), c_fr_comp);
        routes.insert(format!("/store/8001/{}/{}/{}", &c_en.compressed_md5[0..2], &c_en.compressed_md5[2..4], c_en.compressed_md5), c_en_comp);
        routes.insert(format!("/store/8001/{}/{}/{}", &c_dlc.compressed_md5[0..2], &c_dlc.compressed_md5[2..4], c_dlc.compressed_md5), c_dlc_comp);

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
                include_dlcs: false,
                installed_dlcs: vec![],
                files: vec!["fr.dat".into()],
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
        assert!(matches!(err, NebulaError::InvalidPath { field: "install_dir", .. }));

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
        assert!(!dir.join("dlc.dat").exists(), "should NOT install DLCs when prior include_dlcs=false");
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
}
