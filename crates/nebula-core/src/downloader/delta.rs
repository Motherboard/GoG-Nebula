use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::future::Future;
use std::io::{Read, Seek, SeekFrom};
use std::os::unix::fs::{FileExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use md5::{Digest, Md5};
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio::time::Instant;
use tracing::{debug, warn};

use crate::config::GameOs;
use crate::error::NebulaError;
use crate::fs_util::sync_disk_of;
use crate::manifest::{hex_encode, md5_hex, DepotChunk, DepotManifestEnvelope, SfcRef};

use super::adaptive::{AdaptiveConcurrency, ADAPTIVE_WINDOW_SECS};
use super::blocking::run_blocking_cancellable;
use super::depot::{
    merge_depots, small_files_container, unify_path_case, unpack_chunk, FileSpec, MergedDepots,
};
use super::fs_safety::{
    available_space, check_available_space, growth_of, hash_file_md5, open_to_write,
    prepare_contained_parent, validate_relative_symlink_target,
};
use super::game_files::{FileChange, GameFiles};
use super::patch::{apply_patch, Patches};
use super::secure_link::SecureLinkCache;
use super::size::{room_beside, room_for_update, PatchCost, Room, UpdateSize};
use super::staging::{chunk_name, Staging};
use super::{ConcurrencyMode, DownloadPhase, DownloadProgress, ProgressReporter};

const MAX_CHUNK_RETRIES: usize = 3;
/// Named in errors about the chunks that hold a depot's small files.
const SMALL_FILES_CONTAINER: &str = "smallFilesContainer";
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

/// A file that one of GOG's patches turns into the new one.
#[derive(Debug, Clone)]
pub struct PlannedPatch {
    pub product_id: String,
    pub rel_path: PathBuf,
    /// Together they are the patch.
    pub chunks: Vec<DepotChunk>,
    pub target_md5: String,
    pub target_size: u64,
    /// Room for the new file beside the old one.
    pub beside: u64,
    /// What to download without the patch.
    pub instead_of: Vec<PlannedChunk>,
}

#[derive(Debug, Clone)]
pub struct DeltaPlan {
    pub directories: Vec<PathBuf>,
    pub files: Vec<PlannedFile>,
    pub links: Vec<PlannedLink>,
    pub chunks_to_download: Vec<PlannedChunk>,
    /// Files that are not in `chunks_to_download`. Only a staged update has them.
    pub patches: Vec<PlannedPatch>,
    /// Only containers with files that are needed.
    pub small_files: Vec<PlannedSmallFiles>,
    pub bytes_reused: u64,
    pub total_installed_bytes: u64,
    pub tracked_relative_paths: Vec<String>,
}

impl DeltaPlan {
    /// What a staged update writes, for the progress.
    fn bytes_to_install(&self) -> u64 {
        let chunks = self.chunks_to_download.iter().map(|c| &c.chunk);
        let containers = self.small_files.iter().flat_map(|group| &group.container);
        let patched = self.patches.iter().map(|patch| patch.target_size);
        let unpacked = chunks.chain(containers).map(|c| c.size);
        unpacked.chain(patched).sum()
    }

    /// Downloads the chunks of these files instead of their patches.
    fn give_up_patches(&mut self, is_given_up: impl Fn(&PlannedPatch) -> bool) {
        let patches = std::mem::take(&mut self.patches).into_iter();
        let (given_up, kept): (Vec<_>, _) = patches.partition(is_given_up);
        self.patches = kept;
        let chunks = given_up.into_iter().flat_map(|patch| patch.instead_of);
        self.chunks_to_download.extend(chunks);
    }

    pub(super) fn without_patches(mut self) -> Self {
        self.give_up_patches(|_| true);
        self
    }
}

/// `whole` gets the same bytes.
fn streaming_range_md5(
    file: &mut File,
    offset: u64,
    len: u64,
    cancel_flag: &AtomicBool,
    mut whole: Option<&mut Md5>,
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
        if let Some(whole) = &mut whole {
            whole.update(&buf[..to_read]);
        }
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
    plan_delta_with_patches(
        install_dir,
        depots,
        &Patches::default(),
        &never_cancel,
        &mut |_, _| {},
    )
}

/// Bytes read between two reports.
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

fn plan_delta_with_patches(
    install_dir: &Path,
    depots: &[(String, DepotManifestEnvelope)],
    patches: &Patches,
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
    let mut planned_patches = Vec::new();
    let mut small_files: BTreeMap<usize, Vec<PlannedSfcFile>> = BTreeMap::new();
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
                small_files
                    .entry(spec.depot)
                    .or_default()
                    .push(PlannedSfcFile {
                        rel_path,
                        sfc_ref,
                        expected_md5: spec.md5,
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

        // Only the exact file that a patch is for can be patched.
        let target_md5 = spec.md5.filter(|md5| patches.make(md5));
        let mut whole = target_md5.as_ref().map(|_| Md5::new());
        let mut whole_end = 0;
        let mut missing = Vec::new();
        let mut offset = 0u64;
        for chunk in spec.chunks {
            if cancel_flag.load(Ordering::Relaxed) {
                return Err(NebulaError::Cancelled);
            }
            let chunk_end = offset.saturating_add(chunk.size);
            let reused = if let Some(ref mut f) = existing_file {
                if chunk_end <= existing_len {
                    whole_end = chunk_end;
                    let whole = whole.as_mut();
                    match streaming_range_md5(
                        f,
                        offset,
                        chunk.size,
                        cancel_flag,
                        whole,
                        &mut |read| reports.reading(offset + read),
                    ) {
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
                missing.push(PlannedChunk {
                    product_id: depots[spec.depot].0.clone(),
                    rel_path: rel_path.clone(),
                    offset,
                    chunk,
                });
            }
            offset = chunk_end;
        }

        let patch = match (target_md5, whole, &mut existing_file) {
            (Some(target_md5), Some(mut whole), Some(file)) if !missing.is_empty() => {
                let rest = existing_len.saturating_sub(whole_end);
                let read_rest = streaming_range_md5(
                    file,
                    whole_end,
                    rest,
                    cancel_flag,
                    Some(&mut whole),
                    &mut |_| {},
                );
                if let Err(NebulaError::Cancelled) = read_rest {
                    return Err(NebulaError::Cancelled);
                }
                // After a read error this is the checksum of something else.
                let source_md5 = hex_encode(&whole.finalize());
                let instead_of = missing.iter().map(|c| &c.chunk);
                patches
                    .choose(&source_md5, &target_md5, instead_of, install_dir, &abs_path)
                    .map(|patch| (patch, target_md5))
            }
            _ => None,
        };
        if let Some((patch, target_md5)) = patch {
            planned_patches.push(PlannedPatch {
                product_id: patch.product_id.clone(),
                rel_path,
                chunks: patch.chunks.clone(),
                target_md5,
                target_size: expected_size,
                beside: expected_size.min(existing_len),
                instead_of: missing,
            });
        } else {
            chunks_to_download.extend(missing);
        }
        reports.file_done(expected_size);
    }

    let mut links = Vec::with_capacity(link_specs.len());
    for (rel_path, target) in link_specs {
        tracked_relative_paths.push(rel_path.to_string_lossy().into_owned());
        links.push(PlannedLink { rel_path, target });
    }
    tracked_relative_paths.sort();

    let small_files = small_files.into_iter().map(|(depot, files)| {
        let (product_id, depot) = &depots[depot];
        Ok(PlannedSmallFiles {
            product_id: product_id.clone(),
            container: small_files_container(depot)?.to_vec(),
            files,
        })
    });
    let small_files = small_files.collect::<Result<_, NebulaError>>()?;

    Ok(DeltaPlan {
        directories: directories.into_iter().collect(),
        files,
        links,
        chunks_to_download,
        patches: planned_patches,
        small_files,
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
    let mut last_gen = 0;
    // The refusals (4xx) for this chunk, by URL. We give up when we are sent to one of these
    // URLs again. A temporary failure clears them, so that every server gets another turn.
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
                        .filter(|secs| *secs > 0)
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
                tokio::time::sleep(wait).await;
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

        match unpack_chunk(&comp_bytes, chunk, rel_path) {
            Ok(raw_bytes) => return Ok((comp_bytes, raw_bytes)),
            Err(NebulaError::ChecksumMismatch { .. }) if attempt < MAX_CHUNK_RETRIES => {
                warn!(attempt, "uncompressed chunk MD5 mismatch; retrying");
            }
            Err(e) => return Err(e),
        }
    }
}

struct ConcurrencyBounds {
    initial_target: usize,
    max_workers: usize,
    adaptive: Option<(usize, usize, usize)>,
}

fn download_totals(plan: &DeltaPlan) -> (usize, u64) {
    let containers = plan.small_files.iter().flat_map(|group| &group.container);
    let chunks = plan.chunks_to_download.iter().map(|c| &c.chunk);
    let sizes = chunks.chain(containers).map(|chunk| chunk.compressed_size);
    (sizes.clone().count(), sizes.fold(0, u64::saturating_add))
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
    let file = open_to_write(
        &install_dir.join(&planned.rel_path),
        OpenOptions::new().write(true).create(true).truncate(false),
    )?;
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

/// Whether a cancel still counts once everything is downloaded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Finishing {
    Cancellable,
    Uninterrupted,
}

#[cfg(test)]
pub(crate) async fn execute_delta_plan<F: Future<Output = ()>>(
    install_dir: &Path,
    plan: &DeltaPlan,
    secure_links: &SecureLinkCache,
    http: &reqwest::Client,
    concurrency_mode: ConcurrencyMode,
    progress_tx: Option<watch::Sender<DownloadProgress>>,
    cancel: F,
) -> Result<DownloadProgress, NebulaError> {
    execute_delta_plan_with_finishing(
        &FileChange::of_test_dir(install_dir).await,
        plan,
        secure_links,
        http,
        concurrency_mode,
        progress_tx,
        Finishing::Cancellable,
        cancel,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn execute_delta_plan_with_finishing<F: Future<Output = ()>>(
    change: &FileChange,
    plan: &DeltaPlan,
    secure_links: &SecureLinkCache,
    http: &reqwest::Client,
    concurrency_mode: ConcurrencyMode,
    progress_tx: Option<watch::Sender<DownloadProgress>>,
    finishing: Finishing,
    cancel: F,
) -> Result<DownloadProgress, NebulaError> {
    let install_dir = change.dir();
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

    let (dir, finished) = (install_dir.to_path_buf(), plan.clone());
    let finish = move |flag: &AtomicBool| finish_files(&dir, &finished, flag);
    if finishing == Finishing::Cancellable {
        run_blocking_cancellable(&mut cancel, "file finishing", finish).await?;
    } else {
        // Critical finalization phase for Gen 2 installs: all network
        // downloads have succeeded; ignore cancel while truncating files,
        // verifying extracted small files, and creating symlinks.
        progress.enter_critical_phase(DownloadPhase::Finalizing);
        let mut never_cancel = std::future::pending::<()>();
        run_blocking_cancellable(&mut never_cancel, "file finishing", finish).await?;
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
    missing_of_patches: Vec<PlannedChunk>,
    /// The chunks this update needs.
    names: HashSet<String>,
    pub(super) size: UpdateSize,
    pub(super) room: Room,
}

impl StagedUpdate {
    /// Counts from what is already there.
    fn start_transfer(
        &self,
        plan: &DeltaPlan,
        bounds: &ConcurrencyBounds,
        progress_tx: Option<watch::Sender<DownloadProgress>>,
    ) -> DeltaTransfer {
        let missing = || self.missing.iter().chain(&self.missing_of_patches);
        let chunks_total = self.names.len();
        let chunks_there = chunks_total - missing().count();
        let bytes_total = self.size.download;
        let bytes_missing = missing().map(|c| c.chunk.compressed_size).sum::<u64>();
        let bytes_there = bytes_total - bytes_missing;
        let transfer = DeltaTransfer {
            counters: TransferCounters {
                downloaded_bytes: Arc::new(AtomicU64::new(bytes_there)),
                completed_chunks: Arc::new(AtomicUsize::new(chunks_there)),
                active_concurrency: Arc::new(AtomicUsize::new(bounds.initial_target)),
            },
            progress: ProgressReporter::new(progress_tx).with_totals(
                bytes_total,
                plan.bytes_reused,
                chunks_total,
                plan.files.len(),
            ),
        };
        transfer
            .progress
            .downloading(bytes_there, chunks_there, bounds.initial_target);
        transfer
    }

    /// Downloads the patches first. If GOG does not give them, the update is still possible
    /// without them, and the chunks that are already there are kept for it.
    pub(super) async fn download_patches<F: Future<Output = ()> + Unpin>(
        &mut self,
        plan: &DeltaPlan,
        secure_links: &SecureLinkCache,
        http: &reqwest::Client,
        concurrency_mode: ConcurrencyMode,
        progress_tx: Option<watch::Sender<DownloadProgress>>,
        cancel: &mut F,
    ) -> Result<(), NebulaError> {
        let bounds = concurrency_bounds(concurrency_mode);
        let transfer = self.start_transfer(plan, &bounds, progress_tx);
        download_chunks(
            ChunkTarget::Staging(self.staging.clone()),
            &self.missing_of_patches,
            bounds,
            http,
            &secure_links.for_patches(),
            &transfer,
            &mut *cancel,
        )
        .await?;
        self.missing_of_patches.clear();
        let (staging, names) = (self.staging.clone(), self.names.clone());
        tokio::task::spawn_blocking(move || staging.keep_only(&names))
            .await
            .map_err(|e| NebulaError::Download(format!("update cleanup task failed: {e}")))?
    }
}

/// Gives up the patches without room, and finds out what is still to download and
/// whether there is room for it.
pub(super) async fn prepare_staged_update<F: Future<Output = ()> + Unpin>(
    install_dir: &Path,
    plan: DeltaPlan,
    cancel: &mut F,
) -> Result<(DeltaPlan, StagedUpdate), NebulaError> {
    let dir = install_dir.to_path_buf();
    run_blocking_cancellable(cancel, "staged update check", move |flag| {
        check_staged_update(&dir, plan, flag)
    })
    .await
}

fn check_staged_update(
    install_dir: &Path,
    mut plan: DeltaPlan,
    cancel_flag: &AtomicBool,
) -> Result<(DeltaPlan, StagedUpdate), NebulaError> {
    let growth = plan
        .files
        .iter()
        .map(|file| growth_of(&install_dir.join(&file.rel_path), file.expected_size))
        .fold(0, u64::saturating_add);
    let containers = plan.small_files.iter().flat_map(|group| &group.container);
    let other_chunks = plan.chunks_to_download.iter().map(|c| &c.chunk);
    let costs = plan.patches.iter().map(|patch| PatchCost {
        chunks: &patch.chunks,
        instead_of: patch.instead_of.iter().map(|c| &c.chunk).collect(),
        beside: patch.beside,
    });
    let other_chunks = other_chunks.chain(containers);
    let patching = room_beside(install_dir, other_chunks, costs.collect(), growth)?;
    plan.give_up_patches(|patch| patch.beside > patching);

    let staging = Staging::new(install_dir);
    let mut chunks = plan.chunks_to_download.clone();
    for group in &plan.small_files {
        chunks.extend(group.container.iter().map(|chunk| PlannedChunk {
            product_id: group.product_id.clone(),
            rel_path: SMALL_FILES_CONTAINER.into(),
            offset: 0,
            chunk: chunk.clone(),
        }));
    }
    let mut chunks_of_patches = Vec::new();
    for patch in &plan.patches {
        chunks_of_patches.extend(patch.chunks.iter().map(|chunk| PlannedChunk {
            product_id: patch.product_id.clone(),
            rel_path: patch.rel_path.clone(),
            offset: 0,
            chunk: chunk.clone(),
        }));
    }
    let mut names = HashSet::new();
    let mut is_new = |planned: &PlannedChunk| names.insert(chunk_name(&planned.chunk));
    chunks.retain(&mut is_new);
    chunks_of_patches.retain(&mut is_new);

    let mut kept = names.clone();
    let instead_of_patches = plan.patches.iter().flat_map(|patch| &patch.instead_of);
    kept.extend(instead_of_patches.map(|c| chunk_name(&c.chunk)));
    staging.keep_only(&kept)?;

    let mut download = 0u64;
    let mut find_missing = |chunks: Vec<PlannedChunk>| {
        let mut missing = Vec::new();
        for planned in chunks {
            if cancel_flag.load(Ordering::Relaxed) {
                return Err(NebulaError::Cancelled);
            }
            download = download.saturating_add(planned.chunk.compressed_size);
            if !staging.has(&planned.chunk) {
                missing.push(planned);
            }
        }
        Ok(missing)
    };
    let missing = find_missing(chunks)?;
    let missing_of_patches = find_missing(chunks_of_patches)?;
    let size = UpdateSize {
        download,
        growth,
        patching,
        can_update_in_place: true,
        is_downloaded: missing.is_empty() && missing_of_patches.is_empty(),
    };
    let room = room_for_update(install_dir, &size)?;
    // The chunks kept for an update without patches were counted as room.
    let patches = missing_of_patches.iter().map(|c| c.chunk.compressed_size);
    if room == Room::Enough && available_space(install_dir)? < patches.sum() {
        staging.keep_only(&names)?;
    }
    let update = StagedUpdate {
        staging,
        missing,
        missing_of_patches,
        names,
        size,
        room,
    };
    Ok((plan, update))
}

/// Downloads everything but the patches, which must be there, before it changes the
/// game. Until then the update can be cancelled or fail, and the game is as before.
#[allow(clippy::too_many_arguments)]
pub(super) async fn execute_staged_update<F: Future<Output = ()> + Unpin>(
    files: &GameFiles,
    plan: &DeltaPlan,
    update: StagedUpdate,
    secure_links: &SecureLinkCache,
    http: &reqwest::Client,
    concurrency_mode: ConcurrencyMode,
    progress_tx: Option<watch::Sender<DownloadProgress>>,
    cancel: &mut F,
) -> Result<(DownloadProgress, FileChange), NebulaError> {
    let bounds = concurrency_bounds(concurrency_mode);
    let mut transfer = update.start_transfer(plan, &bounds, progress_tx);
    let to_install = update.size.room_to_install();
    download_chunks(
        ChunkTarget::Staging(update.staging.clone()),
        &update.missing,
        bounds,
        http,
        secure_links,
        &transfer,
        &mut *cancel,
    )
    .await?;

    let (files, owned_plan) = (files.clone(), plan.clone());
    let (staging, progress) = (update.staging, transfer.progress.clone());
    let (change, chunks_of_failed) = tokio::task::spawn_blocking(move || {
        progress.installing(0, owned_plan.bytes_to_install());
        let change = begin_staged_change(&files, to_install)?;
        let chunks_of_failed = write_staged_update(&change, &owned_plan, &staging, &progress)?;
        Ok::<_, NebulaError>((change, chunks_of_failed))
    })
    .await
    .map_err(|e| NebulaError::Download(format!("update install task failed: {e}")))??;

    if !chunks_of_failed.is_empty() {
        download_instead_of_patches(
            &change,
            &chunks_of_failed,
            secure_links,
            http,
            concurrency_mode,
            &mut transfer,
        )
        .await?;
    }
    let change = finish_staged_update(change, plan.clone()).await?;
    Ok((transfer.completed(), change))
}

/// The last moment at which the update can fail and leave the game as before.
fn begin_staged_change(files: &GameFiles, to_install: u64) -> Result<FileChange, NebulaError> {
    // Else the mark could survive a power cut that the downloaded pieces do not.
    sync_disk_of(files.dir())?;
    // The download can have taken hours, and something else can have filled the disk.
    check_available_space(files.dir(), to_install)?;
    files.begin_change()
}

/// Writes `chunks` into the files whose patch failed. The game is already changed, so
/// this can't be cancelled.
async fn download_instead_of_patches(
    change: &FileChange,
    chunks: &[PlannedChunk],
    secure_links: &SecureLinkCache,
    http: &reqwest::Client,
    concurrency_mode: ConcurrencyMode,
    transfer: &mut DeltaTransfer,
) -> Result<(), NebulaError> {
    let bytes = chunks.iter().map(|c| c.chunk.compressed_size).sum();
    transfer.progress = transfer.progress.with_more(bytes, chunks.len());
    download_chunks(
        ChunkTarget::Files(change.dir().to_path_buf()),
        chunks,
        concurrency_bounds(concurrency_mode),
        http,
        secure_links,
        transfer,
        &mut std::future::pending::<()>(),
    )
    .await
}

/// Takes the change, so that the game stays locked until the last file is written, also
/// if nobody waits for the result any more.
async fn finish_staged_update(
    change: FileChange,
    plan: DeltaPlan,
) -> Result<FileChange, NebulaError> {
    tokio::task::spawn_blocking(move || {
        finish_files(change.dir(), &plan, &AtomicBool::new(false))?;
        // Last, so that no file of this plan is ever written through one of them.
        create_depot_links(change.dir(), &plan.links)?;
        Ok(change)
    })
    .await
    .map_err(|e| NebulaError::Download(format!("file finishing task failed: {e}")))?
}

/// Changes the game, from staged chunks only. If this fails, the next update goes on
/// from the same chunks.
///
/// Returns what to download for the files whose patch failed. They are as before.
fn write_staged_update(
    change: &FileChange,
    plan: &DeltaPlan,
    staging: &Staging,
    progress: &ProgressReporter,
) -> Result<Vec<PlannedChunk>, NebulaError> {
    let install_dir = change.dir();
    let total = plan.bytes_to_install();
    let mut installed = 0;
    let not_cancelled = AtomicBool::new(false);
    prepare_install_tree_cancellable(install_dir, &plan.directories, &plan.files, &not_cancelled)?;
    for planned in &plan.chunks_to_download {
        write_chunk(install_dir, planned, &staging.load(&planned.chunk)?)?;
        installed += planned.chunk.size;
        progress.installing(installed, total);
    }
    for group in &plan.small_files {
        let mut files = SmallFilesWriter::new(install_dir, &group.files)?;
        for chunk in &group.container {
            files.write_next(&staging.load(chunk)?)?;
            installed += chunk.size;
            progress.installing(installed, total);
        }
    }
    let mut chunks_of_failed = Vec::new();
    for patch in &plan.patches {
        let applied = apply_patch(change, patch, staging, &mut |written| {
            progress.installing(installed + written, total)
        });
        if let Err(error) = applied {
            let path = patch.rel_path.display();
            warn!(%path, %error, "patching failed; downloading the chunks");
            chunks_of_failed.extend_from_slice(&patch.instead_of);
        }
        installed += patch.target_size;
        progress.installing(installed, total);
    }
    Ok(chunks_of_failed)
}

pub(super) async fn plan_delta_async<F: Future<Output = ()> + Unpin>(
    install_dir: &Path,
    mut depots: Vec<(String, DepotManifestEnvelope)>,
    os: GameOs,
    patches: Patches,
    progress: &ProgressReporter,
    cancel: &mut F,
) -> Result<DeltaPlan, NebulaError> {
    let dir_owned = install_dir.to_path_buf();
    let progress = progress.clone();
    progress.phase(DownloadPhase::PlanningDelta);
    run_blocking_cancellable(cancel, "delta planning", move |flag| {
        unify_path_case(&dir_owned, os, &mut depots)?;
        plan_delta_with_patches(
            &dir_owned,
            &depots,
            &patches,
            flag,
            &mut |checked, total| progress.checking(checked, total),
        )
    })
    .await
}

/// What is left to do for the files once all their content is written.
fn finish_files(
    install_dir: &Path,
    plan: &DeltaPlan,
    cancel_flag: &AtomicBool,
) -> Result<(), NebulaError> {
    finalize_file_sizes_and_modes_cancellable(install_dir, &plan.files, cancel_flag)?;
    for group in &plan.small_files {
        verify_small_files_cancellable(install_dir, &group.files, cancel_flag)?;
    }
    Ok(())
}

/// Truncate modified regular files to exact target size and ensure executable permissions
/// without touching intact read-only (0444) files.
fn finalize_file_sizes_and_modes_cancellable(
    install_dir: &Path,
    files: &[PlannedFile],
    cancel_flag: &AtomicBool,
) -> Result<(), NebulaError> {
    for file in files {
        if cancel_flag.load(Ordering::Relaxed) {
            return Err(NebulaError::Cancelled);
        }
        let abs = install_dir.join(&file.rel_path);
        let Ok(meta) = fs::metadata(&abs) else {
            continue;
        };
        if !file.is_sfc && meta.len() != file.expected_size {
            let f = open_to_write(&abs, OpenOptions::new().write(true))?;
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

    let mut writer = {
        let (dir, needed) = (install_dir.to_path_buf(), group.files.clone());
        tokio::task::spawn_blocking(move || SmallFilesWriter::new(&dir, &needed))
            .await
            .map_err(|e| NebulaError::Download(format!("SFC directory prep failed: {e}")))??
    };

    for chunk in &group.container {
        let (_, raw) = tokio::select! {
            biased;
            _ = &mut *cancel => return Err(NebulaError::Cancelled),
            res = download_chunk(
                http,
                secure_links,
                &group.product_id,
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

    Ok(())
}

/// Cuts the needed files out of the container, chunk by chunk.
struct SmallFilesWriter {
    install_dir: PathBuf,
    /// In the order of the container.
    needed: Vec<PlannedSfcFile>,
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
                open_to_write(
                    &abs,
                    OpenOptions::new().write(true).create(true).truncate(true),
                )?;
            }
        }
        Ok(Self {
            install_dir: install_dir.to_path_buf(),
            needed,
            offset: 0,
        })
    }

    fn write_next(&mut self, raw: &[u8]) -> Result<(), NebulaError> {
        let chunk_start = self.offset;
        let chunk_end = chunk_start.saturating_add(raw.len() as u64);
        for sf in &self.needed {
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
                let first = overlap_start == file_start;
                let file = open_to_write(
                    &self.install_dir.join(&sf.rel_path),
                    OpenOptions::new().write(true).create(first).truncate(first),
                )?;
                file.write_all_at(&raw[part], overlap_start - file_start)?;
            }
        }
        self.offset = chunk_end;
        Ok(())
    }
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
    use futures_util::FutureExt;

    use super::*;
    use crate::downloader::test_support::{make_chunk, run_offline_plan, unique_test_dir};
    use crate::game_lock::GameLock;
    use crate::manifest::{DepotBody, DepotItem};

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
            depot: DepotBody {
                items,
                ..DepotBody::default()
            },
        };

        let mut reports = Vec::new();
        let not_cancelled = AtomicBool::new(false);
        let plan = plan_delta_with_patches(
            &dir,
            &[("100".into(), depot)],
            &Patches::default(),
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
                ..DepotBody::default()
            },
        };
        let flag = std::sync::atomic::AtomicBool::new(true);
        let err = plan_delta_with_patches(
            &dir,
            &[("100".into(), depot)],
            &Patches::default(),
            &flag,
            &mut |_, _| {},
        )
        .unwrap_err();
        assert!(matches!(err, NebulaError::Cancelled));
        let _ = fs::remove_dir_all(&dir);
    }

    const BIG: u64 = 2 * 1024 * 1024 * 1024;

    fn cancel_after_200ms(flag: &Arc<AtomicBool>) -> std::thread::JoinHandle<()> {
        let flag = flag.clone();
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(200));
            flag.store(true, Ordering::Relaxed);
        })
    }

    /// Plans one sparse file of `BIG` bytes (no real disk or RAM use) whose MD5
    /// does not match, and cancels after 200 ms. As it is the only file, the cancel
    /// must come from the hash itself, not from the next loop check.
    fn assert_cancel_interrupts_hash(tag: &str, chunks: Vec<DepotChunk>, sfc_ref: Option<SfcRef>) {
        let dir = unique_test_dir(tag);
        let file = File::create(dir.join("big.bin")).unwrap();
        file.set_len(BIG).unwrap();
        let depot = DepotManifestEnvelope {
            version: 2,
            depot: DepotBody {
                items: vec![DepotItem::DepotFile {
                    path: "big.bin".into(),
                    chunks,
                    flags: vec![],
                    md5: Some("0".repeat(32)),
                    sha256: None,
                    sfc_ref,
                }],
                ..DepotBody::default()
            },
        };
        let flag = Arc::new(AtomicBool::new(false));
        let setter = cancel_after_200ms(&flag);
        let start = std::time::Instant::now();
        let res = plan_delta_with_patches(
            &dir,
            &[("100".into(), depot)],
            &Patches::default(),
            &flag,
            &mut |_, _| {},
        );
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
    fn test_plan_delta_cancel_interrupts_small_file_hash() {
        let whole = SfcRef {
            offset: 0,
            size: BIG,
        };
        assert_cancel_interrupts_hash("plan_cancel_sfc", vec![], Some(whole));
    }

    #[test]
    fn test_plan_delta_cancel_interrupts_chunk_range_hash() {
        let chunk = DepotChunk {
            md5: "0".repeat(32),
            size: BIG,
            compressed_md5: "0".repeat(32),
            compressed_size: 1,
        };
        assert_cancel_interrupts_hash("plan_cancel_range_md5", vec![chunk], None);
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

    /// An interrupted download can leave it complete, but not yet executable.
    #[test]
    fn test_intact_small_file_becomes_executable() {
        let dir = unique_test_dir("small_file_mode");
        let path = dir.join("start.sh");
        fs::write(&path, b"#!/bin/sh\n").unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
        let depot = DepotManifestEnvelope {
            version: 2,
            depot: DepotBody {
                items: vec![DepotItem::DepotFile {
                    path: "start.sh".into(),
                    chunks: vec![],
                    flags: vec!["executable".into()],
                    md5: Some(md5_hex(b"#!/bin/sh\n")),
                    sha256: None,
                    sfc_ref: Some(SfcRef {
                        offset: 0,
                        size: 10,
                    }),
                }],
                ..DepotBody::default()
            },
        };
        let plan = plan_delta(&dir, &[("100".into(), depot)]).unwrap();
        assert!(plan.small_files.is_empty());

        finish_files(&dir, &plan, &AtomicBool::new(false)).unwrap();

        let mode = fs::metadata(&path).unwrap().permissions().mode();
        assert_eq!(mode & 0o111, 0o111);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_verify_small_files_cancel_interrupts_hash() {
        let dir = unique_test_dir("sfc_verify_cancel");
        File::create(dir.join("big_sfc.bin"))
            .unwrap()
            .set_len(BIG)
            .unwrap();
        let needed = [PlannedSfcFile {
            rel_path: PathBuf::from("big_sfc.bin"),
            sfc_ref: crate::manifest::SfcRef {
                offset: 0,
                size: BIG,
            },
            expected_md5: Some("00000000000000000000000000000000".into()),
        }];
        let flag = Arc::new(AtomicBool::new(false));
        let setter = cancel_after_200ms(&flag);
        let start = std::time::Instant::now();
        let res = verify_small_files_cancellable(&dir, &needed, &flag);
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

    #[test]
    fn the_game_stays_locked_while_an_abandoned_update_finishes() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        let dir = unique_test_dir("abandoned_update");
        let plan = plan_delta(&dir, &[]).unwrap();
        let locked = || GameLock::acquire(&dir, "Stub Game").is_err();
        let (go_on, wait) = std::sync::mpsc::channel::<()>();
        runtime.block_on(async {
            let change = FileChange::of_test_dir(&dir).await;
            // Keeps the only thread for such work busy, so that finishing has to wait.
            let busy = tokio::task::spawn_blocking(move || wait.recv());
            let finish = finish_staged_update(change, plan);
            // Starts it, and drops it as it is not ready.
            assert!(finish.now_or_never().is_none());
            assert!(locked());

            go_on.send(()).unwrap();
            busy.await.unwrap().unwrap();
            // Runs after the finishing.
            tokio::task::spawn_blocking(|| ()).await.unwrap();
            assert!(!locked());
        });
        let _ = std::fs::remove_dir_all(&dir);
    }
}
