use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fs::{self, File, OpenOptions};
use std::future::Future;
use std::io::{Read, Seek, SeekFrom};
use std::os::unix::fs::{FileExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use flate2::read::ZlibDecoder;
use md5::{Digest, Md5};
use tokio::sync::watch;
use tokio::task::JoinSet;
use tracing::{debug, warn};

use crate::error::NebulaError;
use crate::fs_util::sync_disk_of;
use crate::manifest::{
    hex_encode, mark_update_unfinished, md5_hex, sanitize_depot_path, DepotChunk, DepotItem,
    DepotManifestEnvelope, SfcRef, SmallFilesContainer,
};

use super::adaptive::{AdaptiveConcurrency, ADAPTIVE_WINDOW_SECS};
use super::blocking::run_blocking_cancellable;
use super::fs_safety::{
    available_space, hash_file_md5, prepare_contained_parent, validate_relative_symlink_target,
};
use super::secure_link::SecureLinkCache;
use super::size::{room_for, Room, UpdateSize};
use super::staging::{chunk_name, Staging};
use super::{ConcurrencyMode, DownloadPhase, DownloadProgress, ProgressReporter};

const MAX_CHUNK_RETRIES: usize = 3;
/// Named in errors about the chunks that hold a build's small files.
const SMALL_FILES_CONTAINER: &str = "smallFilesContainer";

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
pub struct PlannedLink {
    pub rel_path: PathBuf,
    pub target: String,
}

#[derive(Debug, Clone)]
pub struct DeltaPlan {
    pub directories: Vec<PathBuf>,
    pub files: Vec<PlannedFile>,
    pub links: Vec<PlannedLink>,
    pub chunks_to_download: Vec<PlannedChunk>,
    pub sfc_files_needed: Vec<PlannedSfcFile>,
    pub bytes_to_download: u64,
    pub bytes_reused: u64,
    pub total_installed_bytes: u64,
    pub tracked_relative_paths: Vec<String>,
}

pub(super) struct FileSpec {
    pub(super) product_id: String,
    pub(super) chunks: Vec<DepotChunk>,
    pub(super) flags: Vec<String>,
    pub(super) md5: Option<String>,
    pub(super) sfc_ref: Option<SfcRef>,
}

impl FileSpec {
    pub(super) fn size(&self) -> u64 {
        match &self.sfc_ref {
            Some(small) => small.size,
            None => self.chunks.iter().map(|chunk| chunk.size).sum(),
        }
    }
}

/// What a build consists of.
pub(super) struct MergedDepots {
    pub(super) directories: BTreeSet<PathBuf>,
    pub(super) files: BTreeMap<PathBuf, FileSpec>,
    pub(super) links: BTreeMap<PathBuf, String>,
}

/// A later depot's entry for the same path wins, whatever its type.
pub(super) fn merge_depots(
    depots: &[(String, DepotManifestEnvelope)],
) -> Result<MergedDepots, NebulaError> {
    let mut directories = BTreeSet::new();
    let mut files = BTreeMap::new();
    let mut links = BTreeMap::new();
    for (product_id, depot_env) in depots {
        for item in &depot_env.depot.items {
            match item {
                DepotItem::DepotDirectory { path } => {
                    directories.insert(sanitize_depot_path(path)?);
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
                    links.remove(&clean);
                    files.insert(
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
                DepotItem::DepotLink { path, target } => {
                    let clean = sanitize_depot_path(path)?;
                    files.remove(&clean);
                    links.insert(clean, target.clone());
                }
                DepotItem::Other => {}
            }
        }
    }
    Ok(MergedDepots {
        directories,
        files,
        links,
    })
}

fn streaming_range_md5(
    file: &mut File,
    offset: u64,
    len: u64,
    cancel_flag: &AtomicBool,
    on_read: &mut dyn FnMut(u64),
) -> Result<String, NebulaError> {
    if cancel_flag.load(Ordering::Relaxed) {
        return Err(NebulaError::Cancelled);
    }
    file.seek(SeekFrom::Start(offset))?;
    let mut hasher = Md5::new();
    let mut remaining = len;
    let mut buf = [0u8; 64 * 1024];
    while remaining > 0 {
        if cancel_flag.load(Ordering::Relaxed) {
            return Err(NebulaError::Cancelled);
        }
        let to_read = (remaining as usize).min(buf.len());
        file.read_exact(&mut buf[..to_read])?;
        hasher.update(&buf[..to_read]);
        remaining -= to_read as u64;
        on_read(len - remaining);
    }
    Ok(hex_encode(&hasher.finalize()))
}

pub fn plan_delta(
    install_dir: &Path,
    depots: &[(String, DepotManifestEnvelope)],
) -> Result<DeltaPlan, NebulaError> {
    let never_cancel = AtomicBool::new(false);
    plan_delta_cancellable(install_dir, depots, &never_cancel, &mut |_, _| {})
}

/// Whether the whole-file MD5 of `path` equals `expected`. A read error counts
/// as "no match"; a cancel during the hash (which can take a long time for a
/// multi-GB file) returns `Cancelled`.
const CHECK_REPORT_STEP: u64 = 16 * 1024 * 1024;

/// Reports how many of the game's bytes have been checked.
struct CheckReports<'a> {
    total: u64,
    /// The end of the last file that was checked.
    files_end: u64,
    reported: u64,
    report: &'a mut dyn FnMut(u64, u64),
}

impl CheckReports<'_> {
    /// `position` counts from the beginning of the current file.
    fn reading(&mut self, position: u64) {
        let checked = self.files_end + position;
        if checked - self.reported >= CHECK_REPORT_STEP {
            self.send(checked);
        }
    }

    fn file_done(&mut self, size: u64) {
        self.files_end += size;
        self.send(self.files_end);
    }

    fn send(&mut self, checked: u64) {
        self.reported = checked;
        (self.report)(checked, self.total);
    }
}

fn file_md5_matches(
    path: &Path,
    expected: &str,
    cancel_flag: &AtomicBool,
) -> Result<bool, NebulaError> {
    match hash_file_md5(path, Some(cancel_flag)) {
        Ok(actual) => Ok(actual.eq_ignore_ascii_case(expected)),
        Err(NebulaError::Cancelled) => Err(NebulaError::Cancelled),
        Err(_) => Ok(false),
    }
}

pub fn plan_delta_cancellable(
    install_dir: &Path,
    depots: &[(String, DepotManifestEnvelope)],
    cancel_flag: &AtomicBool,
    report: &mut dyn FnMut(u64, u64),
) -> Result<DeltaPlan, NebulaError> {
    if cancel_flag.load(Ordering::Relaxed) {
        return Err(NebulaError::Cancelled);
    }
    let MergedDepots {
        directories,
        files: file_specs,
        links: link_specs,
    } = merge_depots(depots)?;

    let mut files = Vec::with_capacity(file_specs.len());
    let mut chunks_to_download = Vec::new();
    let mut sfc_files_needed = Vec::new();
    let mut bytes_to_download = 0u64;
    let mut bytes_reused = 0u64;
    let total_installed_bytes = file_specs.values().map(FileSpec::size).sum();
    let mut reports = CheckReports {
        total: total_installed_bytes,
        files_end: 0,
        reported: 0,
        report,
    };
    let mut tracked_relative_paths = Vec::with_capacity(file_specs.len());

    for (rel_path, spec) in file_specs {
        if cancel_flag.load(Ordering::Relaxed) {
            return Err(NebulaError::Cancelled);
        }
        tracked_relative_paths.push(rel_path.to_string_lossy().into_owned());
        let abs_path = install_dir.join(&rel_path);
        let expected_size = spec.size();

        if let Some(sfc_ref) = spec.sfc_ref {
            files.push(PlannedFile {
                rel_path: rel_path.clone(),
                expected_size: sfc_ref.size,
                flags: spec.flags.clone(),
                is_sfc: true,
            });

            let already_valid = match fs::symlink_metadata(&abs_path) {
                Ok(meta) if meta.is_file() && meta.len() == sfc_ref.size => match spec.md5 {
                    Some(ref expected) => file_md5_matches(&abs_path, expected, cancel_flag)?,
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
            reports.file_done(expected_size);
            continue;
        }

        files.push(PlannedFile {
            rel_path: rel_path.clone(),
            expected_size,
            flags: spec.flags,
            is_sfc: false,
        });

        let existing_meta = fs::symlink_metadata(&abs_path).ok().filter(|m| m.is_file());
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
                    match streaming_range_md5(f, offset, chunk.size, cancel_flag, &mut |read| {
                        reports.reading(offset + read)
                    }) {
                        Ok(actual) => actual.eq_ignore_ascii_case(&chunk.md5),
                        Err(NebulaError::Cancelled) => return Err(NebulaError::Cancelled),
                        Err(_) => false,
                    }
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
        reports.file_done(expected_size);
    }

    let mut links = Vec::with_capacity(link_specs.len());
    for (rel_path, target) in link_specs {
        tracked_relative_paths.push(rel_path.to_string_lossy().into_owned());
        links.push(PlannedLink { rel_path, target });
    }
    tracked_relative_paths.sort();

    Ok(DeltaPlan {
        directories: directories.into_iter().collect(),
        files,
        links,
        chunks_to_download,
        sfc_files_needed,
        bytes_to_download,
        bytes_reused,
        total_installed_bytes,
        tracked_relative_paths,
    })
}

/// Returns the chunk as GOG sends it, and unpacked. Both are checked.
async fn download_chunk(
    http: &reqwest::Client,
    secure_links: &SecureLinkCache,
    product_id: &str,
    chunk: &DepotChunk,
    rel_path: &Path,
    transient_errors: Option<&AtomicUsize>,
) -> Result<(impl AsRef<[u8]> + Send + 'static, Vec<u8>), NebulaError> {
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
                warn!(
                    attempt,
                    status = status.as_u16(),
                    "CDN transient status; retrying chunk"
                );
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

        match unpack_chunk(&comp_bytes, chunk, rel_path) {
            Ok(raw_bytes) => return Ok((comp_bytes, raw_bytes)),
            Err(NebulaError::ChecksumMismatch { .. }) if attempt < MAX_CHUNK_RETRIES => {
                warn!(attempt, "uncompressed chunk MD5 mismatch; retrying");
            }
            Err(e) => return Err(e),
        }
    }
}

/// Unpacks a chunk and checks the result. `path` is named if it is wrong.
pub(super) fn unpack_chunk(
    packed: &[u8],
    chunk: &DepotChunk,
    path: &Path,
) -> Result<Vec<u8>, NebulaError> {
    let raw = decompress_chunk_bytes(packed, chunk)?;
    let actual = md5_hex(&raw);
    if !actual.eq_ignore_ascii_case(&chunk.md5) {
        return Err(NebulaError::ChecksumMismatch {
            path: path.to_path_buf(),
            expected: chunk.md5.clone(),
            actual,
        });
    }
    Ok(raw)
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

struct ConcurrencyBounds {
    initial_target: usize,
    max_workers: usize,
    adaptive: Option<(usize, usize, usize)>,
}

fn download_totals(plan: &DeltaPlan, sfc: Option<(&str, &SmallFilesContainer)>) -> (usize, u64) {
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
    (
        plan.chunks_to_download.len() + sfc_chunk_count,
        plan.bytes_to_download.saturating_add(sfc_bytes),
    )
}

fn concurrency_bounds(mode: ConcurrencyMode) -> ConcurrencyBounds {
    match mode {
        ConcurrencyMode::Fixed(n) => {
            let n = n.max(1);
            ConcurrencyBounds {
                initial_target: n,
                max_workers: n,
                adaptive: None,
            }
        }
        ConcurrencyMode::Adaptive { min, initial, max } => {
            let min = min.max(1);
            let max = max.max(min);
            let initial = initial.clamp(min, max);
            ConcurrencyBounds {
                initial_target: initial,
                max_workers: max,
                adaptive: Some((min, initial, max)),
            }
        }
    }
}

#[derive(Clone)]
struct TransferCounters {
    downloaded_bytes: Arc<AtomicU64>,
    completed_chunks: Arc<AtomicUsize>,
    active_concurrency: Arc<AtomicUsize>,
}

#[derive(Clone)]
struct DeltaTransfer {
    counters: TransferCounters,
    progress: ProgressReporter,
}

impl DeltaTransfer {
    fn completed(&self) -> DownloadProgress {
        self.progress.snapshot(
            DownloadPhase::Completed,
            self.counters.downloaded_bytes.load(Ordering::Relaxed),
            self.counters.completed_chunks.load(Ordering::Relaxed),
            self.counters.active_concurrency.load(Ordering::Relaxed),
        )
    }
}

#[derive(Clone)]
struct ChunkRunState {
    chunks: Arc<Vec<PlannedChunk>>,
    next_idx: Arc<AtomicUsize>,
    window_bytes: Arc<AtomicU64>,
    window_errors: Arc<AtomicUsize>,
    stop_tx: watch::Sender<bool>,
    stop_rx: watch::Receiver<bool>,
    target_tx: watch::Sender<usize>,
    target_rx: watch::Receiver<usize>,
    worker_pool_size: usize,
    http: reqwest::Client,
    secure_links: SecureLinkCache,
    target: ChunkTarget,
    transfer: DeltaTransfer,
}

/// Where downloaded chunks go.
#[derive(Clone)]
enum ChunkTarget {
    /// Into the files of the game in this folder.
    Files(PathBuf),
    Staging(Staging),
}

impl ChunkTarget {
    fn write(&self, planned: &PlannedChunk, packed: &[u8], raw: &[u8]) -> Result<(), NebulaError> {
        match self {
            Self::Files(install_dir) => write_chunk(install_dir, planned, raw),
            Self::Staging(staging) => staging.store(&planned.chunk, packed),
        }
    }
}

fn write_chunk(install_dir: &Path, planned: &PlannedChunk, raw: &[u8]) -> Result<(), NebulaError> {
    let file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .open(install_dir.join(&planned.rel_path))?;
    file.write_all_at(raw, planned.offset)?;
    Ok(())
}

async fn download_chunks<F: Future<Output = ()> + Unpin>(
    target: ChunkTarget,
    chunks: &[PlannedChunk],
    bounds: ConcurrencyBounds,
    http: &reqwest::Client,
    secure_links: &SecureLinkCache,
    transfer: &DeltaTransfer,
    cancel: &mut F,
) -> Result<(), NebulaError> {
    if chunks.is_empty() {
        return Ok(());
    }

    let chunks = Arc::new(chunks.to_vec());
    let worker_pool_size = bounds.max_workers.min(chunks.len());
    let initial_clamped = bounds.initial_target.min(worker_pool_size).max(1);
    transfer
        .counters
        .active_concurrency
        .store(initial_clamped, Ordering::Relaxed);
    let (stop_tx, stop_rx) = watch::channel(false);
    let (target_tx, target_rx) = watch::channel(initial_clamped);

    let state = ChunkRunState {
        chunks,
        next_idx: Arc::new(AtomicUsize::new(0)),
        window_bytes: Arc::new(AtomicU64::new(0)),
        window_errors: Arc::new(AtomicUsize::new(0)),
        stop_tx,
        stop_rx,
        target_tx,
        target_rx,
        worker_pool_size,
        http: http.clone(),
        secure_links: secure_links.clone(),
        target,
        transfer: transfer.clone(),
    };

    let mut join_set = spawn_chunk_workers(&state);
    let adjuster_handle = spawn_concurrency_adjuster(bounds.adaptive, &state);
    await_workers(&mut join_set, &state.stop_tx, adjuster_handle, cancel).await
}

fn spawn_chunk_workers(state: &ChunkRunState) -> JoinSet<Result<(), NebulaError>> {
    let mut join_set: JoinSet<Result<(), NebulaError>> = JoinSet::new();
    for worker_id in 0..state.worker_pool_size {
        join_set.spawn(run_chunk_worker(worker_id, state.clone()));
    }
    join_set
}

async fn run_chunk_worker(worker_id: usize, mut state: ChunkRunState) -> Result<(), NebulaError> {
    loop {
        // Gate worker against current target concurrency without busy-looping
        loop {
            if *state.stop_rx.borrow() {
                return Ok(());
            }
            if state.next_idx.load(Ordering::Relaxed) >= state.chunks.len() {
                let _ = state.target_tx.send(state.worker_pool_size);
                return Ok(());
            }
            if worker_id < *state.target_rx.borrow() {
                break;
            }
            tokio::select! {
                biased;
                _ = state.stop_rx.changed() => return Ok(()),
                res = state.target_rx.changed() => {
                    if res.is_err() {
                        return Ok(());
                    }
                }
            }
        }

        let idx = state.next_idx.fetch_add(1, Ordering::Relaxed);
        let Some(planned) = state.chunks.get(idx) else {
            // Wake any sleeping idle workers so they exit immediately
            let _ = state.target_tx.send(state.worker_pool_size);
            return Ok(());
        };

        let (packed, raw) = tokio::select! {
            biased;
            _ = state.stop_rx.changed() => return Ok(()),
            res = download_chunk(
                &state.http,
                &state.secure_links,
                &planned.product_id,
                &planned.chunk,
                &planned.rel_path,
                Some(state.window_errors.as_ref()),
            ) => match res {
                Ok(bytes) => bytes,
                Err(e) => {
                    let _ = state.stop_tx.send(true);
                    return Err(e);
                }
            }
        };

        if *state.stop_rx.borrow() {
            return Ok(());
        }

        let (target, to_write) = (state.target.clone(), planned.clone());
        let write_res =
            tokio::task::spawn_blocking(move || target.write(&to_write, packed.as_ref(), &raw))
                .await
                .map_err(|e| NebulaError::Download(format!("chunk write task failed: {e}")))?;

        if let Err(e) = write_res {
            let _ = state.stop_tx.send(true);
            return Err(e);
        }

        state
            .window_bytes
            .fetch_add(planned.chunk.compressed_size, Ordering::Relaxed);
        let dl = state
            .transfer
            .counters
            .downloaded_bytes
            .fetch_add(planned.chunk.compressed_size, Ordering::Relaxed)
            + planned.chunk.compressed_size;
        let done = state
            .transfer
            .counters
            .completed_chunks
            .fetch_add(1, Ordering::Relaxed)
            + 1;
        state.transfer.progress.downloading(
            dl,
            done,
            state
                .transfer
                .counters
                .active_concurrency
                .load(Ordering::Relaxed),
        );
    }
}

fn spawn_concurrency_adjuster(
    adaptive_bounds: Option<(usize, usize, usize)>,
    state: &ChunkRunState,
) -> Option<tokio::task::JoinHandle<()>> {
    // Adaptive concurrency adjuster task (exits automatically when workers finish or stop)
    adaptive_bounds.map(|(min, initial, max)| {
        let mut ctrl = AdaptiveConcurrency::new(
            min,
            initial.min(state.worker_pool_size),
            max.min(state.worker_pool_size),
        );
        let mut state = state.clone();

        tokio::spawn(async move {
            let window = Duration::from_secs(ADAPTIVE_WINDOW_SECS);
            let mut ticker = tokio::time::interval(window);
            ticker.tick().await; // skip immediate first tick
            loop {
                tokio::select! {
                    biased;
                    _ = state.stop_rx.changed() => break,
                    _ = ticker.tick() => {
                        let b = state.window_bytes.swap(0, Ordering::Relaxed);
                        let errs = state.window_errors.swap(0, Ordering::Relaxed);
                        let prev = ctrl.current();
                        let next = ctrl.record_window(b, window, errs);
                        if next != prev {
                            debug!(prev, next, bytes = b, errors = errs, "adjusted download concurrency");
                            state.transfer.counters.active_concurrency.store(next, Ordering::Relaxed);
                            let _ = state.target_tx.send(next);
                            state.transfer.progress.downloading(
                                state.transfer.counters.downloaded_bytes.load(Ordering::Relaxed),
                                state.transfer.counters.completed_chunks.load(Ordering::Relaxed),
                                next,
                            );
                        }
                    }
                }
            }
        })
    })
}

async fn await_workers<F: Future<Output = ()> + Unpin>(
    join_set: &mut JoinSet<Result<(), NebulaError>>,
    stop_tx: &watch::Sender<bool>,
    adjuster_handle: Option<tokio::task::JoinHandle<()>>,
    cancel: &mut F,
) -> Result<(), NebulaError> {
    let mut first_err: Option<NebulaError> = None;
    let mut cancelled = false;

    while !join_set.is_empty() {
        tokio::select! {
            biased;
            _ = &mut *cancel, if !cancelled => {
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
    Ok(())
}
/// How much larger files get, each given as its size now and then.
fn growth(sizes: impl IntoIterator<Item = (u64, u64)>) -> u64 {
    let grows = sizes.into_iter().map(|(now, new)| new.saturating_sub(now));
    grows.fold(0, u64::saturating_add)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DeltaExecutionMode {
    Install,
    Verify,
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
    execute_delta_plan_with_mode(
        install_dir,
        plan,
        sfc,
        secure_links,
        http,
        concurrency_mode,
        progress_tx,
        DeltaExecutionMode::Verify,
        cancel,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn execute_delta_plan_with_mode<F: Future<Output = ()>>(
    install_dir: &Path,
    plan: &DeltaPlan,
    sfc: Option<(&str, &SmallFilesContainer)>,
    secure_links: &SecureLinkCache,
    http: &reqwest::Client,
    concurrency_mode: ConcurrencyMode,
    progress_tx: Option<watch::Sender<DownloadProgress>>,
    mode: DeltaExecutionMode,
    cancel: F,
) -> Result<DownloadProgress, NebulaError> {
    tokio::pin!(cancel);

    // Check if cancellation is already signalled before doing any I/O
    tokio::select! {
        biased;
        _ = &mut cancel => return Err(NebulaError::Cancelled),
        _ = tokio::task::yield_now() => {}
    }

    {
        let install_dir_owned = install_dir.to_path_buf();
        let directories_owned = plan.directories.clone();
        let files_owned = plan.files.clone();
        run_blocking_cancellable(&mut cancel, "install tree prep", move |flag| {
            prepare_install_tree_cancellable(
                &install_dir_owned,
                &directories_owned,
                &files_owned,
                flag,
            )
        })
        .await?;
    }

    let (total_chunks, total_bytes_to_download) = download_totals(plan, sfc);
    let bounds = concurrency_bounds(concurrency_mode);

    let active_concurrency = Arc::new(AtomicUsize::new(bounds.initial_target));
    let progress = ProgressReporter::new(progress_tx).with_totals(
        total_bytes_to_download,
        plan.bytes_reused,
        total_chunks,
        plan.files.len(),
    );

    progress.downloading(0, 0, bounds.initial_target);

    let transfer = DeltaTransfer {
        counters: TransferCounters {
            downloaded_bytes: Arc::new(AtomicU64::new(0)),
            completed_chunks: Arc::new(AtomicUsize::new(0)),
            active_concurrency,
        },
        progress: progress.clone(),
    };

    download_chunks(
        ChunkTarget::Files(install_dir.to_path_buf()),
        &plan.chunks_to_download,
        bounds,
        http,
        secure_links,
        &transfer,
        &mut cancel,
    )
    .await?;

    let extracted_sfc = download_and_extract_small_files(
        install_dir,
        &plan.sfc_files_needed,
        sfc,
        http,
        secure_links,
        &transfer,
        &mut cancel,
    )
    .await?;

    if mode == DeltaExecutionMode::Verify {
        finalize_file_sizes_and_modes(install_dir, &plan.files, &mut cancel).await?;
        if let Some(needed) = extracted_sfc {
            verify_small_files(install_dir, needed, &mut cancel).await?;
        }
    } else {
        // Critical finalization phase for Gen 2 installs: all network
        // downloads have succeeded; ignore cancel while truncating files,
        // verifying extracted small files, and creating symlinks.
        progress.enter_critical_phase(DownloadPhase::Finalizing);
        let mut never_cancel = std::future::pending::<()>();
        finalize_file_sizes_and_modes(install_dir, &plan.files, &mut never_cancel).await?;
        if let Some(needed) = extracted_sfc {
            verify_small_files(install_dir, needed, &mut never_cancel).await?;
        }
    }

    // Create symlinks last, so no file of this plan is ever written through one of them
    if !plan.links.is_empty() {
        let install_dir_owned = install_dir.to_path_buf();
        let links = plan.links.clone();
        tokio::task::spawn_blocking(move || create_depot_links(&install_dir_owned, &links))
            .await
            .map_err(|e| NebulaError::Download(format!("symlink creation task failed: {e}")))??;
    }

    Ok(transfer.completed())
}
/// An update whose chunks can be downloaded now.
pub(super) struct StagedUpdate {
    staging: Staging,
    missing: Vec<PlannedChunk>,
    small_files_chunks: Vec<DepotChunk>,
    chunks_total: usize,
    pub(super) size: UpdateSize,
    pub(super) room: Room,
}

/// Finds out what is still to download, and whether there is room for it.
pub(super) async fn prepare_staged_update<F: Future<Output = ()> + Unpin>(
    install_dir: &Path,
    plan: &DeltaPlan,
    sfc: Option<(&str, &SmallFilesContainer)>,
    cancel: &mut F,
) -> Result<StagedUpdate, NebulaError> {
    let staging = Staging::new(install_dir);
    let mut chunks = plan.chunks_to_download.clone();
    let mut small_files_chunks = Vec::new();
    if !plan.sfc_files_needed.is_empty() {
        let (product_id, container) = sfc.ok_or_else(missing_small_files_container)?;
        small_files_chunks.clone_from(&container.chunks);
        chunks.extend(container.chunks.iter().map(|chunk| PlannedChunk {
            product_id: product_id.to_string(),
            rel_path: SMALL_FILES_CONTAINER.into(),
            offset: 0,
            chunk: chunk.clone(),
        }));
    }
    let mut names = HashSet::new();
    chunks.retain(|planned| names.insert(chunk_name(&planned.chunk)));

    let (dir, files) = (install_dir.to_path_buf(), plan.files.clone());
    run_blocking_cancellable(cancel, "staged update check", move |flag| {
        staging.keep_only(&names)?;
        let chunks_total = chunks.len();
        let (mut download, mut staged) = (0u64, 0u64);
        let mut missing = Vec::new();
        for planned in chunks {
            if flag.load(Ordering::Relaxed) {
                return Err(NebulaError::Cancelled);
            }
            let bytes = planned.chunk.compressed_size;
            download = download.saturating_add(bytes);
            if staging.has(&planned.chunk) {
                staged = staged.saturating_add(bytes);
            } else {
                missing.push(planned);
            }
        }
        let size = UpdateSize {
            download,
            growth: growth(files.iter().map(|file| {
                let now = fs::symlink_metadata(dir.join(&file.rel_path));
                let now = now.ok().filter(|meta| meta.is_file());
                (now.map_or(0, |meta| meta.len()), file.expected_size)
            })),
        };
        let room = room_for(&size, staged, available_space(&dir)?);
        Ok(StagedUpdate {
            staging,
            missing,
            small_files_chunks,
            chunks_total,
            size,
            room,
        })
    })
    .await
}

/// Downloads everything before it changes the game. Until then the update can be
/// cancelled or fail, and the game is as before.
#[allow(clippy::too_many_arguments)]
pub(super) async fn execute_staged_update<F: Future<Output = ()> + Unpin>(
    install_dir: &Path,
    plan: &DeltaPlan,
    update: StagedUpdate,
    secure_links: &SecureLinkCache,
    http: &reqwest::Client,
    concurrency_mode: ConcurrencyMode,
    progress_tx: Option<watch::Sender<DownloadProgress>>,
    cancel: &mut F,
) -> Result<DownloadProgress, NebulaError> {
    let StagedUpdate {
        staging,
        missing,
        small_files_chunks,
        chunks_total,
        size: UpdateSize {
            download: bytes_total,
            ..
        },
        ..
    } = update;
    let bytes_missing = missing.iter().map(|c| c.chunk.compressed_size).sum::<u64>();
    let bounds = concurrency_bounds(concurrency_mode);
    let transfer = DeltaTransfer {
        counters: TransferCounters {
            downloaded_bytes: Arc::new(AtomicU64::new(bytes_total - bytes_missing)),
            completed_chunks: Arc::new(AtomicUsize::new(chunks_total - missing.len())),
            active_concurrency: Arc::new(AtomicUsize::new(bounds.initial_target)),
        },
        progress: ProgressReporter::new(progress_tx).with_totals(
            bytes_total,
            plan.bytes_reused,
            chunks_total,
            plan.files.len(),
        ),
    };
    transfer.progress.downloading(
        bytes_total - bytes_missing,
        chunks_total - missing.len(),
        bounds.initial_target,
    );
    download_chunks(
        ChunkTarget::Staging(staging.clone()),
        &missing,
        bounds,
        http,
        secure_links,
        &transfer,
        &mut *cancel,
    )
    .await?;

    let (dir, plan, progress) = (
        install_dir.to_path_buf(),
        plan.clone(),
        transfer.progress.clone(),
    );
    tokio::task::spawn_blocking(move || {
        install_staged_update(&dir, &plan, &small_files_chunks, &staging, &progress)
    })
    .await
    .map_err(|e| NebulaError::Download(format!("update install task failed: {e}")))??;
    Ok(transfer.completed())
}

/// Changes the game, from staged chunks only. If this fails, the game stays marked
/// as unfinished, and the next update goes on from the same chunks.
fn install_staged_update(
    install_dir: &Path,
    plan: &DeltaPlan,
    small_files_chunks: &[DepotChunk],
    staging: &Staging,
    progress: &ProgressReporter,
) -> Result<(), NebulaError> {
    let chunks = plan.chunks_to_download.iter().map(|c| &c.chunk);
    let total = chunks.chain(small_files_chunks).map(|c| c.size).sum();
    let mut installed = 0;
    progress.installing(installed, total);

    sync_disk_of(install_dir)?;
    mark_update_unfinished(install_dir)?;

    let not_cancelled = AtomicBool::new(false);
    prepare_install_tree_cancellable(install_dir, &plan.directories, &plan.files, &not_cancelled)?;
    for planned in &plan.chunks_to_download {
        write_chunk(install_dir, planned, &staging.load(&planned.chunk)?)?;
        installed += planned.chunk.size;
        progress.installing(installed, total);
    }
    let mut small_files = SmallFilesWriter::new(install_dir, &plan.sfc_files_needed)?;
    for chunk in small_files_chunks {
        small_files.write_next(&staging.load(chunk)?)?;
        installed += chunk.size;
        progress.installing(installed, total);
    }
    finalize_file_sizes_and_modes_cancellable(install_dir, &plan.files, &not_cancelled)?;
    verify_small_files_cancellable(install_dir, &plan.sfc_files_needed, &not_cancelled)?;
    // Last, so that no file of this plan is ever written through one of them.
    create_depot_links(install_dir, &plan.links)
}

pub(super) async fn plan_delta_async<F: Future<Output = ()> + Unpin>(
    install_dir: &Path,
    depots: Vec<(String, DepotManifestEnvelope)>,
    progress: &ProgressReporter,
    cancel: &mut F,
) -> Result<DeltaPlan, NebulaError> {
    let dir_owned = install_dir.to_path_buf();
    let progress = progress.clone();
    progress.phase(DownloadPhase::PlanningDelta);
    run_blocking_cancellable(cancel, "delta planning", move |flag| {
        plan_delta_cancellable(&dir_owned, &depots, flag, &mut |checked, total| {
            progress.checking(checked, total)
        })
    })
    .await
}

/// Truncate modified regular files to exact target size and ensure executable permissions
/// without touching intact read-only (0444) files or blocking Tokio async worker threads.
async fn finalize_file_sizes_and_modes<F: Future<Output = ()> + Unpin>(
    install_dir: &Path,
    files: &[PlannedFile],
    cancel: &mut F,
) -> Result<(), NebulaError> {
    let install_dir_owned = install_dir.to_path_buf();
    let files_owned = files.to_vec();
    run_blocking_cancellable(cancel, "post-download finalize", move |flag| {
        finalize_file_sizes_and_modes_cancellable(&install_dir_owned, &files_owned, flag)
    })
    .await
}

fn finalize_file_sizes_and_modes_cancellable(
    install_dir: &Path,
    files: &[PlannedFile],
    cancel_flag: &AtomicBool,
) -> Result<(), NebulaError> {
    for file in files {
        if cancel_flag.load(Ordering::Relaxed) {
            return Err(NebulaError::Cancelled);
        }
        if file.is_sfc {
            continue;
        }
        let abs = install_dir.join(&file.rel_path);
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
}

/// Download and extract needed `smallFilesContainer` files without holding all FDs open (avoids EMFILE).
async fn download_and_extract_small_files<F: Future<Output = ()> + Unpin>(
    install_dir: &Path,
    sfc_files_needed: &[PlannedSfcFile],
    sfc: Option<(&str, &SmallFilesContainer)>,
    http: &reqwest::Client,
    secure_links: &SecureLinkCache,
    transfer: &DeltaTransfer,
    cancel: &mut F,
) -> Result<Option<Arc<Vec<PlannedSfcFile>>>, NebulaError> {
    if sfc_files_needed.is_empty() {
        return Ok(None);
    }

    let Some((sfc_product_id, container)) = sfc else {
        return Err(missing_small_files_container());
    };

    transfer.progress.report(
        DownloadPhase::ExtractingSmallFiles,
        transfer.counters.downloaded_bytes.load(Ordering::Relaxed),
        transfer.counters.completed_chunks.load(Ordering::Relaxed),
        1,
    );

    let mut writer = {
        let (dir, needed) = (install_dir.to_path_buf(), sfc_files_needed.to_vec());
        tokio::task::spawn_blocking(move || SmallFilesWriter::new(&dir, &needed))
            .await
            .map_err(|e| NebulaError::Download(format!("SFC directory prep failed: {e}")))??
    };

    for chunk in &container.chunks {
        let (_, raw) = tokio::select! {
            biased;
            _ = &mut *cancel => return Err(NebulaError::Cancelled),
            res = download_chunk(
                http,
                secure_links,
                sfc_product_id,
                chunk,
                Path::new(SMALL_FILES_CONTAINER),
                None,
            ) => res?,
        };
        writer = tokio::task::spawn_blocking(move || {
            writer.write_next(&raw)?;
            Ok::<_, NebulaError>(writer)
        })
        .await
        .map_err(|e| NebulaError::Download(format!("SFC write task failed: {e}")))??;

        let dl = transfer
            .counters
            .downloaded_bytes
            .fetch_add(chunk.compressed_size, Ordering::Relaxed)
            + chunk.compressed_size;
        let done = transfer
            .counters
            .completed_chunks
            .fetch_add(1, Ordering::Relaxed)
            + 1;
        transfer
            .progress
            .report(DownloadPhase::ExtractingSmallFiles, dl, done, 1);
    }

    Ok(Some(Arc::new(writer.needed)))
}

fn missing_small_files_container() -> NebulaError {
    NebulaError::Download("depot references smallFilesContainer but build manifest has none".into())
}

/// Cuts the needed files out of the container, chunk by chunk.
struct SmallFilesWriter {
    install_dir: PathBuf,
    /// In the order of the container.
    needed: Vec<PlannedSfcFile>,
    created: Vec<bool>,
    /// Where in the container the next chunk begins.
    offset: u64,
}

impl SmallFilesWriter {
    fn new(install_dir: &Path, needed: &[PlannedSfcFile]) -> Result<Self, NebulaError> {
        let mut needed = needed.to_vec();
        needed.sort_by_key(|sf| sf.sfc_ref.offset);
        for sf in &needed {
            let abs = install_dir.join(&sf.rel_path);
            if let Some(parent) = abs.parent() {
                fs::create_dir_all(parent)?;
            }
            if sf.sfc_ref.size == 0 {
                File::create(&abs)?;
            }
        }
        Ok(Self {
            install_dir: install_dir.to_path_buf(),
            created: vec![false; needed.len()],
            needed,
            offset: 0,
        })
    }

    fn write_next(&mut self, raw: &[u8]) -> Result<(), NebulaError> {
        let chunk_start = self.offset;
        let chunk_end = chunk_start.saturating_add(raw.len() as u64);
        for (sf, created) in self.needed.iter().zip(&mut self.created) {
            let file_start = sf.sfc_ref.offset;
            let file_end = file_start.saturating_add(sf.sfc_ref.size);
            if file_start >= chunk_end {
                break;
            }
            let overlap_start = chunk_start.max(file_start);
            let overlap_end = chunk_end.min(file_end);
            if overlap_start < overlap_end {
                let part =
                    (overlap_start - chunk_start) as usize..(overlap_end - chunk_start) as usize;
                // Opened for each chunk: a build can have more small files than
                // a program may keep open.
                let first = !std::mem::replace(created, true);
                let file = OpenOptions::new()
                    .write(true)
                    .create(first)
                    .truncate(first)
                    .open(self.install_dir.join(&sf.rel_path))?;
                file.write_all_at(&raw[part], overlap_start - file_start)?;
            }
        }
        self.offset = chunk_end;
        Ok(())
    }
}

async fn verify_small_files<F: Future<Output = ()> + Unpin>(
    install_dir: &Path,
    needed: Arc<Vec<PlannedSfcFile>>,
    cancel: &mut F,
) -> Result<(), NebulaError> {
    let install_dir_owned = install_dir.to_path_buf();
    run_blocking_cancellable(cancel, "SFC verify", move |flag| {
        verify_small_files_cancellable(&install_dir_owned, &needed, flag)
    })
    .await
}

fn verify_small_files_cancellable(
    install_dir: &Path,
    needed: &[PlannedSfcFile],
    cancel_flag: &AtomicBool,
) -> Result<(), NebulaError> {
    for sf in needed {
        if cancel_flag.load(Ordering::Relaxed) {
            return Err(NebulaError::Cancelled);
        }
        let abs = install_dir.join(&sf.rel_path);
        if let Some(ref expected) = sf.expected_md5 {
            let actual = hash_file_md5(&abs, Some(cancel_flag))?;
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
}

fn prepare_install_tree_cancellable(
    install_dir: &Path,
    directories: &[PathBuf],
    files: &[PlannedFile],
    cancel_flag: &AtomicBool,
) -> Result<(), NebulaError> {
    if cancel_flag.load(Ordering::Relaxed) {
        return Err(NebulaError::Cancelled);
    }
    fs::create_dir_all(install_dir)?;
    for dir in directories {
        if cancel_flag.load(Ordering::Relaxed) {
            return Err(NebulaError::Cancelled);
        }
        fs::create_dir_all(install_dir.join(dir))?;
    }
    for file in files {
        if cancel_flag.load(Ordering::Relaxed) {
            return Err(NebulaError::Cancelled);
        }
        let abs = install_dir.join(&file.rel_path);
        if let Some(parent) = abs.parent() {
            fs::create_dir_all(parent)?;
        }
        if fs::symlink_metadata(&abs)
            .map(|m| m.file_type().is_symlink())
            .unwrap_or(false)
        {
            fs::remove_file(&abs)?;
        }
        if !file.is_sfc && file.expected_size == 0 && !abs.exists() {
            File::create(&abs)?;
        }
    }
    Ok(())
}

fn create_depot_links(install_dir: &Path, links: &[PlannedLink]) -> Result<(), NebulaError> {
    fs::create_dir_all(install_dir)?;
    let canon_root = fs::canonicalize(install_dir)?;
    for link in links {
        let canon_parent = prepare_contained_parent(&canon_root, install_dir, &link.rel_path)?;
        validate_relative_symlink_target(&canon_root, &canon_parent, &link.target)?;
        let dest = install_dir.join(&link.rel_path);
        match fs::symlink_metadata(&dest) {
            Ok(meta) if meta.file_type().is_symlink() => {
                if fs::read_link(&dest)? == Path::new(&link.target) {
                    continue;
                }
                fs::remove_file(&dest)?;
            }
            Ok(meta) if meta.is_dir() => {
                return Err(NebulaError::Download(format!(
                    "cannot create symlink {}: a directory exists at that path",
                    link.rel_path.display()
                )));
            }
            Ok(_) => fs::remove_file(&dest)?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(NebulaError::Io(e)),
        }
        std::os::unix::fs::symlink(&link.target, &dest)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::downloader::test_support::{make_chunk, run_offline_plan, unique_test_dir};
    use crate::manifest::{DepotBody, DepotItem};

    #[test]
    fn test_growth_ignores_files_that_shrink() {
        let grows = (100, 150);
        let is_new = (0, 30);
        // Its space is free only after everything else was written.
        let shrinks = (80, 10);
        assert_eq!(growth([grows, is_new, shrinks]), 80);
        assert_eq!(growth([]), 0);
    }

    #[test]
    fn test_plan_delta_reports_checked_bytes() {
        const MIB: usize = 1024 * 1024;
        let dir = unique_test_dir("plan_reports");
        let part = |fill: u8, mib: usize| vec![fill; mib * MIB];
        let chunk = |raw: &[u8]| DepotChunk {
            md5: md5_hex(raw),
            size: raw.len() as u64,
            compressed_md5: md5_hex(raw),
            compressed_size: raw.len() as u64,
        };
        let file = |path: &str, parts: &[Vec<u8>]| DepotItem::DepotFile {
            path: path.into(),
            chunks: parts.iter().map(|raw| chunk(raw)).collect(),
            flags: vec![],
            md5: Some(md5_hex(&parts.concat())),
            sha256: None,
            sfc_ref: None,
        };
        let changed = [part(2, 20), part(3, 4)];
        let items = vec![
            file("intact.bin", &[part(1, 10)]),
            file("large.bin", &changed),
            file("missing.bin", &[part(4, 6)]),
        ];
        fs::write(dir.join("intact.bin"), part(1, 10)).unwrap();
        fs::write(dir.join("large.bin"), [part(2, 20), part(9, 4)].concat()).unwrap();
        let depot = DepotManifestEnvelope {
            version: 2,
            depot: DepotBody { items },
        };

        let mut reports = Vec::new();
        let not_cancelled = AtomicBool::new(false);
        let plan = plan_delta_cancellable(
            &dir,
            &[("100".into(), depot)],
            &not_cancelled,
            &mut |checked, total| reports.push((checked / MIB as u64, total / MIB as u64)),
        )
        .unwrap();

        // After 16 MiB, after 32 MiB, and after each file. The changed file is
        // read once, chunk by chunk.
        assert_eq!(reports, [(10, 40), (26, 40), (34, 40), (40, 40)]);
        let needed: Vec<_> = plan.chunks_to_download.iter().map(|c| c.offset).collect();
        assert_eq!(needed, [20 * MIB as u64, 0]);
        assert_eq!(plan.bytes_reused, 30 * MIB as u64);
        let _ = fs::remove_dir_all(&dir);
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
        let err = plan_delta_cancellable(&dir, &[("100".into(), depot)], &flag, &mut |_, _| {})
            .unwrap_err();
        assert!(matches!(err, NebulaError::Cancelled));
        let _ = fs::remove_dir_all(&dir);
    }

    /// Plans one 2 GiB sparse small file (no real disk or RAM use) whose MD5
    /// doesn't match, sets the cancel flag from a plain thread after 200 ms, and returns
    /// the result and how long planning took.
    fn plan_big_file_cancelled_after_200ms(
        tag: &str,
    ) -> (Result<DeltaPlan, NebulaError>, Duration) {
        const SIZE: u64 = 2 * 1024 * 1024 * 1024;
        let dir = unique_test_dir(tag);
        File::create(dir.join("big.bin"))
            .unwrap()
            .set_len(SIZE)
            .unwrap();
        let depot = DepotManifestEnvelope {
            version: 2,
            depot: DepotBody {
                items: vec![DepotItem::DepotFile {
                    path: "big.bin".into(),
                    chunks: vec![],
                    flags: vec![],
                    md5: Some("0".repeat(32)),
                    sha256: None,
                    sfc_ref: Some(SfcRef {
                        offset: 0,
                        size: SIZE,
                    }),
                }],
            },
        };
        let flag = Arc::new(AtomicBool::new(false));
        let setter_flag = flag.clone();
        let setter = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(200));
            setter_flag.store(true, Ordering::Relaxed);
        });
        let start = std::time::Instant::now();
        let res = plan_delta_cancellable(&dir, &[("100".into(), depot)], &flag, &mut |_, _| {});
        let elapsed = start.elapsed();
        setter.join().unwrap();
        let _ = fs::remove_dir_all(&dir);
        (res, elapsed)
    }

    #[test]
    fn test_plan_delta_cancel_interrupts_small_file_hash() {
        // Small files (SFC) are hashed whole too; this one is also the last file,
        // so the cancel must come from the hash itself, not the next loop check.
        let (res, elapsed) = plan_big_file_cancelled_after_200ms("plan_cancel_sfc");
        assert!(
            matches!(res, Err(NebulaError::Cancelled)),
            "{:?}",
            res.err()
        );
        assert!(elapsed < Duration::from_secs(1), "cancel took {elapsed:?}");
    }

    #[test]
    fn test_plan_delta_cancel_interrupts_chunk_range_hash() {
        // Without a whole-file MD5, plan_delta falls through to streaming_range_md5
        // on the single chunk; cancel must interrupt it mid-chunk.
        const SIZE: u64 = 2 * 1024 * 1024 * 1024;
        let dir = unique_test_dir("plan_cancel_range_md5");
        File::create(dir.join("big.bin"))
            .unwrap()
            .set_len(SIZE)
            .unwrap();
        let zero = "00000000000000000000000000000000".to_string();
        let depot = DepotManifestEnvelope {
            version: 2,
            depot: DepotBody {
                items: vec![DepotItem::DepotFile {
                    path: "big.bin".into(),
                    chunks: vec![DepotChunk {
                        md5: zero.clone(),
                        size: SIZE,
                        compressed_md5: zero,
                        compressed_size: 1,
                    }],
                    flags: vec![],
                    md5: None,
                    sha256: None,
                    sfc_ref: None,
                }],
            },
        };
        let flag = Arc::new(AtomicBool::new(false));
        let setter_flag = flag.clone();
        let setter = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(200));
            setter_flag.store(true, Ordering::Relaxed);
        });
        let start = std::time::Instant::now();
        let res = plan_delta_cancellable(&dir, &[("100".into(), depot)], &flag, &mut |_, _| {});
        let elapsed = start.elapsed();
        setter.join().unwrap();
        let _ = fs::remove_dir_all(&dir);
        assert!(
            matches!(res, Err(NebulaError::Cancelled)),
            "{:?}",
            res.err()
        );
        assert!(elapsed < Duration::from_secs(1), "cancel took {elapsed:?}");
    }

    #[test]
    fn test_finalize_file_sizes_and_modes_stops_when_cancelled() {
        let dir = unique_test_dir("finalize_cancel");
        let path = dir.join("oversized.bin");
        fs::write(&path, b"1234567890").unwrap();
        let files = vec![PlannedFile {
            rel_path: PathBuf::from("oversized.bin"),
            expected_size: 4,
            flags: vec!["executable".into()],
            is_sfc: false,
        }];
        let flag = AtomicBool::new(true);
        let err = finalize_file_sizes_and_modes_cancellable(&dir, &files, &flag).unwrap_err();
        assert!(matches!(err, NebulaError::Cancelled));
        assert_eq!(fs::metadata(&path).unwrap().len(), 10);
        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn test_verify_small_files_cancel_interrupts_hash() {
        const SIZE: u64 = 2 * 1024 * 1024 * 1024;
        let dir = unique_test_dir("sfc_verify_cancel");
        File::create(dir.join("big_sfc.bin"))
            .unwrap()
            .set_len(SIZE)
            .unwrap();
        let needed = Arc::new(vec![PlannedSfcFile {
            rel_path: PathBuf::from("big_sfc.bin"),
            sfc_ref: crate::manifest::SfcRef {
                offset: 0,
                size: SIZE,
            },
            flags: vec![],
            expected_md5: Some("00000000000000000000000000000000".into()),
        }]);
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(200)).await;
            let _ = tx.send(());
        });
        let cancel = async move {
            let _ = rx.await;
        };
        tokio::pin!(cancel);
        let start = std::time::Instant::now();
        let res = verify_small_files(&dir, needed, &mut cancel).await;
        let elapsed = start.elapsed();
        let _ = fs::remove_dir_all(&dir);
        assert!(
            matches!(res, Err(NebulaError::Cancelled)),
            "{:?}",
            res.err()
        );
        assert!(elapsed < Duration::from_secs(1), "cancel took {elapsed:?}");
    }

    #[test]
    fn test_prepare_install_tree_cancellable_stops_when_flag_set() {
        let dir = unique_test_dir("prep_cancel");
        let flag = AtomicBool::new(true);
        let dirs = vec![PathBuf::from("sub/dir")];
        let files = vec![PlannedFile {
            rel_path: PathBuf::from("empty.bin"),
            expected_size: 0,
            flags: vec![],
            is_sfc: false,
        }];
        let err = prepare_install_tree_cancellable(&dir, &dirs, &files, &flag).unwrap_err();
        assert!(matches!(err, NebulaError::Cancelled));
        assert!(!dir.join("sub/dir").exists());
        assert!(!dir.join("empty.bin").exists());
        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn test_gen2_depot_links_are_created_and_tracked() {
        let dir = unique_test_dir("depot_links");
        let plan = run_offline_plan(
            &dir,
            serde_json::json!({"version": 2, "depot": {"items": [
                {"type": "DepotFile", "path": "lib/libfoo.so.1", "chunks": []},
                {"type": "DepotLink", "path": "lib/libfoo.so", "target": "libfoo.so.1"},
                {"type": "DepotLink", "path": "bin/libfoo.so", "target": "../lib/libfoo.so.1"}
            ]}}),
        )
        .await
        .unwrap();

        assert_eq!(
            fs::read_link(dir.join("lib/libfoo.so")).unwrap(),
            PathBuf::from("libfoo.so.1")
        );
        assert_eq!(
            fs::read_link(dir.join("bin/libfoo.so")).unwrap(),
            PathBuf::from("../lib/libfoo.so.1")
        );
        assert!(plan
            .tracked_relative_paths
            .contains(&"lib/libfoo.so".to_string()));
        assert!(plan
            .tracked_relative_paths
            .contains(&"bin/libfoo.so".to_string()));
        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn test_gen2_depot_link_escaping_install_dir_is_rejected() {
        let root = unique_test_dir("depot_link_escape");
        let dir = root.join("game");
        fs::create_dir_all(&dir).unwrap();
        let res = run_offline_plan(
            &dir,
            serde_json::json!({"version": 2, "depot": {"items": [
                {"type": "DepotLink", "path": "data/up", "target": "../../.."}
            ]}}),
        )
        .await;
        assert!(
            matches!(res, Err(NebulaError::Protocol(_))),
            "escaping DepotLink must be rejected, got {res:?}"
        );
        assert!(fs::symlink_metadata(dir.join("data/up")).is_err());
        let _ = fs::remove_dir_all(&root);
    }
}
