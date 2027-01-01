use std::collections::{BTreeMap, BTreeSet, HashMap};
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
use tokio::time::Instant;
use tracing::{debug, warn};

use crate::config::GameOs;
use crate::error::NebulaError;
use crate::manifest::{
    hex_encode, md5_hex, sanitize_depot_path, DepotChunk, DepotItem, DepotManifestEnvelope, SfcRef,
};
use crate::path_case::PathSpelling;

use super::adaptive::{AdaptiveConcurrency, ADAPTIVE_WINDOW_SECS};
use super::blocking::run_blocking_cancellable;
use super::fs_safety::{hash_file_md5, prepare_contained_parent, validate_relative_symlink_target};
use super::secure_link::SecureLinkCache;
use super::{ConcurrencyMode, DownloadPhase, DownloadProgress, ProgressReporter};

const MAX_CHUNK_RETRIES: usize = 3;
/// How long to go on trying GOG's servers in turn for a chunk while they are down.
const CHUNK_RETRY_TIME: Duration = Duration::from_secs(120);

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

/// Small files to write, and the container of their depot that holds them.
#[derive(Debug, Clone)]
pub struct PlannedSmallFiles {
    pub product_id: String,
    pub container: Vec<DepotChunk>,
    pub files: Vec<PlannedSfcFile>,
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
    /// Only containers with files that are needed.
    pub small_files: Vec<PlannedSmallFiles>,
    pub bytes_to_download: u64,
    pub bytes_reused: u64,
    pub total_installed_bytes: u64,
    pub tracked_relative_paths: Vec<String>,
}

struct FileSpec {
    /// Its place in the list of depots.
    depot: usize,
    chunks: Vec<DepotChunk>,
    flags: Vec<String>,
    md5: Option<String>,
    sfc_ref: Option<SfcRef>,
}

fn streaming_range_md5(
    file: &mut File,
    offset: u64,
    len: u64,
    cancel_flag: &AtomicBool,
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

/// Whether the whole-file MD5 of `path` equals `expected`. A read error counts
/// as "no match"; a cancel during the hash (which can take a long time for a
/// multi-GB file) returns `Cancelled`.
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
) -> Result<DeltaPlan, NebulaError> {
    let mut directories = BTreeSet::new();
    let mut file_specs: BTreeMap<PathBuf, FileSpec> = BTreeMap::new();
    let mut link_specs: BTreeMap<PathBuf, String> = BTreeMap::new();

    for (depot, (_, depot_env)) in depots.iter().enumerate() {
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
                    // A later depot's entry for the same path wins, whatever its type
                    link_specs.remove(&clean);
                    file_specs.insert(
                        clean,
                        FileSpec {
                            depot,
                            chunks: chunks.clone(),
                            flags: flags.clone(),
                            md5: md5.clone(),
                            sfc_ref: sfc_ref.clone(),
                        },
                    );
                }
                DepotItem::DepotLink { path, target } => {
                    let clean = sanitize_depot_path(path)?;
                    file_specs.remove(&clean);
                    link_specs.insert(clean, target.clone());
                }
                DepotItem::Other => {}
            }
        }
    }

    let mut files = Vec::with_capacity(file_specs.len());
    let mut chunks_to_download = Vec::new();
    let mut small_files: BTreeMap<usize, Vec<PlannedSfcFile>> = BTreeMap::new();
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
            // GOG gives a small file no checksum of its own, but lists its whole
            // content as one chunk.
            let expected_md5 = spec.md5.or_else(|| match &spec.chunks[..] {
                [whole] => Some(whole.md5.clone()),
                _ => None,
            });
            total_installed_bytes = total_installed_bytes.saturating_add(sfc_ref.size);
            files.push(PlannedFile {
                rel_path: rel_path.clone(),
                expected_size: sfc_ref.size,
                flags: spec.flags.clone(),
                is_sfc: true,
            });

            let already_valid = match fs::symlink_metadata(&abs_path) {
                Ok(meta) if meta.is_file() && meta.len() == sfc_ref.size => match expected_md5 {
                    Some(ref expected) => file_md5_matches(&abs_path, expected, cancel_flag)?,
                    None => true,
                },
                _ => false,
            };

            if already_valid {
                bytes_reused = bytes_reused.saturating_add(sfc_ref.size);
            } else {
                small_files
                    .entry(spec.depot)
                    .or_default()
                    .push(PlannedSfcFile {
                        rel_path,
                        sfc_ref,
                        expected_md5,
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

        let existing_meta = fs::symlink_metadata(&abs_path).ok().filter(|m| m.is_file());
        if let Some(ref meta) = existing_meta {
            if meta.len() == expected_size {
                if let Some(ref expected_md5) = spec.md5 {
                    if file_md5_matches(&abs_path, expected_md5, cancel_flag)? {
                        bytes_reused = bytes_reused.saturating_add(expected_size);
                        continue;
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
                    match streaming_range_md5(f, offset, chunk.size, cancel_flag) {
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
                    product_id: depots[spec.depot].0.clone(),
                    rel_path: rel_path.clone(),
                    offset,
                    chunk,
                });
            }
            offset = chunk_end;
        }
    }

    let mut links = Vec::with_capacity(link_specs.len());
    for (rel_path, target) in link_specs {
        tracked_relative_paths.push(rel_path.to_string_lossy().into_owned());
        links.push(PlannedLink { rel_path, target });
    }
    tracked_relative_paths.sort();

    let small_files = small_files.into_iter().map(|(depot, files)| {
        let (product_id, depot) = &depots[depot];
        let container = depot.depot.small_files_container.as_ref().ok_or_else(|| {
            NebulaError::Download("a depot has small files, but no smallFilesContainer".into())
        })?;
        Ok(PlannedSmallFiles {
            product_id: product_id.clone(),
            container: container.chunks.clone(),
            files,
        })
    });
    let small_files = small_files.collect::<Result<_, NebulaError>>()?;

    Ok(DeltaPlan {
        directories: directories.into_iter().collect(),
        files,
        links,
        chunks_to_download,
        small_files,
        bytes_to_download,
        bytes_reused,
        total_installed_bytes,
        tracked_relative_paths,
    })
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
    let mut last_gen = 0;
    // What each server said that will not give us this chunk, by the chunk's URL there.
    // A temporary failure clears this, as the server that failed may still have the chunk.
    let mut refusals = HashMap::new();
    let mut first_failure = None;
    let mut keep_trying = |attempt| {
        let since = *first_failure.get_or_insert_with(Instant::now);
        attempt < MAX_CHUNK_RETRIES || since.elapsed() < CHUNK_RETRY_TIME
    };

    loop {
        attempt += 1;
        secure_links.leave_server(product_id, last_gen).await;
        let (gen, url) = secure_links
            .chunk_url_with_gen(product_id, &chunk.compressed_md5)
            .await?;
        last_gen = gen;
        if let Some(refusal) = refusals.remove(&url) {
            return Err(refusal);
        }
        let resp_res = http.get(&url).send().await;

        let resp = match resp_res {
            Ok(r) => r,
            Err(e) => {
                if let Some(counter) = transient_errors {
                    counter.fetch_add(1, Ordering::Relaxed);
                }
                if keep_trying(attempt) {
                    refusals.clear();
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
            if keep_trying(attempt) {
                refusals.clear();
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
            let refusal = NebulaError::Download(format!(
                "CDN returned HTTP {} for chunk {}",
                status.as_u16(),
                chunk.compressed_md5
            ));
            refusals.insert(url, refusal);
            continue;
        }

        let comp_bytes = match resp.bytes().await {
            Ok(b) => b,
            Err(e) => {
                if let Some(counter) = transient_errors {
                    counter.fetch_add(1, Ordering::Relaxed);
                }
                if keep_trying(attempt) {
                    refusals.clear();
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

struct ConcurrencyBounds {
    initial_target: usize,
    max_workers: usize,
    adaptive: Option<(usize, usize, usize)>,
}

fn download_totals(plan: &DeltaPlan) -> (usize, u64) {
    let containers = || plan.small_files.iter().flat_map(|group| &group.container);
    (
        plan.chunks_to_download.len() + containers().count(),
        containers().fold(plan.bytes_to_download, |sum, chunk| {
            sum.saturating_add(chunk.compressed_size)
        }),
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
    install_dir: PathBuf,
    transfer: DeltaTransfer,
}

async fn download_chunks<F: Future<Output = ()> + Unpin>(
    install_dir: &Path,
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
        install_dir: install_dir.to_path_buf(),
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

        let raw = tokio::select! {
            biased;
            _ = state.stop_rx.changed() => return Ok(()),
            res = download_and_decompress_chunk(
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

        let abs_path = state.install_dir.join(&planned.rel_path);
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DeltaExecutionMode {
    Install,
    Update,
    Verify,
}

#[allow(clippy::too_many_arguments)]
pub async fn execute_delta_plan<F: Future<Output = ()>>(
    install_dir: &Path,
    plan: &DeltaPlan,
    secure_links: &SecureLinkCache,
    http: &reqwest::Client,
    concurrency_mode: ConcurrencyMode,
    progress_tx: Option<watch::Sender<DownloadProgress>>,
    cancel: F,
) -> Result<DownloadProgress, NebulaError> {
    execute_delta_plan_with_mode(
        install_dir,
        plan,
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

    let (total_chunks, total_bytes_to_download) = download_totals(plan);
    let bounds = concurrency_bounds(concurrency_mode);

    let active_concurrency = Arc::new(AtomicUsize::new(bounds.initial_target));
    let progress = ProgressReporter::new(progress_tx).with_totals(
        total_bytes_to_download,
        plan.bytes_reused,
        total_chunks,
        plan.files.len(),
    );

    if mode == DeltaExecutionMode::Update
        && (!plan.chunks_to_download.is_empty() || !plan.small_files.is_empty())
    {
        // Once Gen 2 update begins writing chunks/small files into install_dir,
        // cancelling leaves a mix of old and new build files until resumed.
        progress.mark_cancel_leaves_unplayable();
    }

    progress.downloading(0, 0, bounds.initial_target);

    let downloaded_bytes = Arc::new(AtomicU64::new(0));
    let completed_chunks = Arc::new(AtomicUsize::new(0));
    let transfer = DeltaTransfer {
        counters: TransferCounters {
            downloaded_bytes: downloaded_bytes.clone(),
            completed_chunks: completed_chunks.clone(),
            active_concurrency: active_concurrency.clone(),
        },
        progress: progress.clone(),
    };

    download_chunks(
        install_dir,
        &plan.chunks_to_download,
        bounds,
        http,
        secure_links,
        &transfer,
        &mut cancel,
    )
    .await?;

    for group in &plan.small_files {
        download_and_extract_small_files(
            install_dir,
            group,
            http,
            secure_links,
            &transfer,
            &mut cancel,
        )
        .await?;
    }
    let extracted = plan.small_files.iter().flat_map(|group| &group.files);
    let extracted: Arc<Vec<_>> = Arc::new(extracted.cloned().collect());

    if mode == DeltaExecutionMode::Verify {
        finalize_file_sizes_and_modes(install_dir, &plan.files, &mut cancel).await?;
        verify_small_files(install_dir, extracted, &mut cancel).await?;
    } else {
        // Critical finalization phase for Gen 2 install/update: all network
        // downloads have succeeded; ignore cancel while truncating files,
        // verifying extracted small files, and creating symlinks.
        progress.enter_critical_phase(DownloadPhase::Finalizing);
        let mut never_cancel = std::future::pending::<()>();
        finalize_file_sizes_and_modes(install_dir, &plan.files, &mut never_cancel).await?;
        verify_small_files(install_dir, extracted, &mut never_cancel).await?;
    }

    // Create symlinks last, so no file of this plan is ever written through one of them
    if !plan.links.is_empty() {
        let install_dir_owned = install_dir.to_path_buf();
        let links = plan.links.clone();
        tokio::task::spawn_blocking(move || create_depot_links(&install_dir_owned, &links))
            .await
            .map_err(|e| NebulaError::Download(format!("symlink creation task failed: {e}")))??;
    }

    let final_progress = progress.snapshot(
        DownloadPhase::Completed,
        downloaded_bytes.load(Ordering::Relaxed),
        completed_chunks.load(Ordering::Relaxed),
        active_concurrency.load(Ordering::Relaxed),
    );
    Ok(final_progress)
}

/// Gives paths that differ only in case the same spelling, the installed one if any.
fn unify_path_case(
    install_dir: &Path,
    depots: &mut [(String, DepotManifestEnvelope)],
) -> Result<(), NebulaError> {
    let mut spelling = PathSpelling::new(install_dir);
    for item in depots.iter_mut().flat_map(|(_, env)| &mut env.depot.items) {
        if let DepotItem::DepotFile { path, .. }
        | DepotItem::DepotDirectory { path }
        | DepotItem::DepotLink { path, .. } = item
        {
            let unified = spelling.resolve(&sanitize_depot_path(path)?);
            *path = unified.to_string_lossy().into_owned();
        }
    }
    Ok(())
}

pub(super) async fn plan_delta_async<F: Future<Output = ()> + Unpin>(
    install_dir: &Path,
    mut depots: Vec<(String, DepotManifestEnvelope)>,
    os: GameOs,
    cancel: &mut F,
) -> Result<DeltaPlan, NebulaError> {
    let dir_owned = install_dir.to_path_buf();
    run_blocking_cancellable(cancel, "delta planning", move |flag| {
        if os == GameOs::Windows {
            unify_path_case(&dir_owned, &mut depots)?;
        }
        plan_delta_cancellable(&dir_owned, &depots, flag)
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

/// Download and extract the needed files of one container without holding all FDs open (avoids EMFILE).
async fn download_and_extract_small_files<F: Future<Output = ()> + Unpin>(
    install_dir: &Path,
    group: &PlannedSmallFiles,
    http: &reqwest::Client,
    secure_links: &SecureLinkCache,
    transfer: &DeltaTransfer,
    cancel: &mut F,
) -> Result<(), NebulaError> {
    transfer.progress.report(
        DownloadPhase::ExtractingSmallFiles,
        transfer.counters.downloaded_bytes.load(Ordering::Relaxed),
        transfer.counters.completed_chunks.load(Ordering::Relaxed),
        1,
    );

    let mut needed = group.files.clone();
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
    for chunk in &group.container {
        let raw = tokio::select! {
            biased;
            _ = &mut *cancel => return Err(NebulaError::Cancelled),
            res = download_and_decompress_chunk(
                http,
                secure_links,
                &group.product_id,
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

    Ok(())
}

async fn verify_small_files<F: Future<Output = ()> + Unpin>(
    install_dir: &Path,
    needed: Arc<Vec<PlannedSfcFile>>,
    cancel: &mut F,
) -> Result<(), NebulaError> {
    let install_dir_owned = install_dir.to_path_buf();
    run_blocking_cancellable(
        cancel,
        "SFC verify",
        move |flag| -> Result<(), NebulaError> {
            for sf in needed.iter() {
                if flag.load(Ordering::Relaxed) {
                    return Err(NebulaError::Cancelled);
                }
                let abs = install_dir_owned.join(&sf.rel_path);
                if let Some(ref expected) = sf.expected_md5 {
                    let actual = hash_file_md5(&abs, Some(flag))?;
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
        },
    )
    .await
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
                ..DepotBody::default()
            },
        };
        let flag = std::sync::atomic::AtomicBool::new(true);
        let err = plan_delta_cancellable(&dir, &[("100".into(), depot)], &flag).unwrap_err();
        assert!(matches!(err, NebulaError::Cancelled));
        let _ = fs::remove_dir_all(&dir);
    }

    /// Plans one 2 GiB sparse file (no real disk or RAM use) whose MD5 doesn't
    /// match, sets the cancel flag from a plain thread after 200 ms, and returns
    /// the result and how long planning took.
    fn plan_big_file_cancelled_after_200ms(
        tag: &str,
        sfc: bool,
    ) -> (Result<DeltaPlan, NebulaError>, Duration) {
        const SIZE: u64 = 2 * 1024 * 1024 * 1024;
        let dir = unique_test_dir(tag);
        File::create(dir.join("big.bin"))
            .unwrap()
            .set_len(SIZE)
            .unwrap();
        let zero = "00000000000000000000000000000000".to_string();
        let (chunks, sfc_ref) = if sfc {
            (
                vec![],
                Some(crate::manifest::SfcRef {
                    offset: 0,
                    size: SIZE,
                }),
            )
        } else {
            (
                vec![DepotChunk {
                    md5: zero.clone(),
                    size: SIZE,
                    compressed_md5: zero.clone(),
                    compressed_size: 1,
                }],
                None,
            )
        };
        let depot = DepotManifestEnvelope {
            version: 2,
            depot: DepotBody {
                items: vec![DepotItem::DepotFile {
                    path: "big.bin".into(),
                    chunks,
                    flags: vec![],
                    md5: Some(zero),
                    sha256: None,
                    sfc_ref,
                }],
                ..DepotBody::default()
            },
        };
        let flag = Arc::new(AtomicBool::new(false));
        let setter_flag = flag.clone();
        let setter = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(200));
            setter_flag.store(true, Ordering::Relaxed);
        });
        let start = std::time::Instant::now();
        let res = plan_delta_cancellable(&dir, &[("100".into(), depot)], &flag);
        let elapsed = start.elapsed();
        setter.join().unwrap();
        let _ = fs::remove_dir_all(&dir);
        (res, elapsed)
    }

    #[test]
    fn test_plan_delta_cancel_interrupts_whole_file_hash() {
        let (res, elapsed) = plan_big_file_cancelled_after_200ms("plan_cancel_bigfile", false);
        assert!(
            matches!(res, Err(NebulaError::Cancelled)),
            "{:?}",
            res.err()
        );
        assert!(elapsed < Duration::from_secs(1), "cancel took {elapsed:?}");
    }

    #[test]
    fn test_plan_delta_cancel_interrupts_small_file_hash() {
        // Small files (SFC) are hashed whole too; this one is also the last file,
        // so the cancel must come from the hash itself, not the next loop check.
        let (res, elapsed) = plan_big_file_cancelled_after_200ms("plan_cancel_sfc", true);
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
                ..DepotBody::default()
            },
        };
        let flag = Arc::new(AtomicBool::new(false));
        let setter_flag = flag.clone();
        let setter = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(200));
            setter_flag.store(true, Ordering::Relaxed);
        });
        let start = std::time::Instant::now();
        let res = plan_delta_cancellable(&dir, &[("100".into(), depot)], &flag);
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
