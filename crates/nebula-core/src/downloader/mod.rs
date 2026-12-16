mod adaptive;
mod delta;
mod fs_safety;
mod gen2;
mod mojosetup;
mod ops;
mod secure_link;
#[cfg(test)]
mod test_support;
#[cfg(test)]
mod tests;

use std::path::PathBuf;

use tokio::sync::watch;

use crate::config::GameOs;

pub use adaptive::AdaptiveConcurrency;
pub use delta::{
    execute_delta_plan, plan_delta, plan_delta_cancellable, DeltaPlan, PlannedChunk, PlannedFile,
    PlannedLink, PlannedSfcFile,
};
pub use fs_safety::check_available_space;
pub use ops::{install_game, update_game, verify_game};
pub use secure_link::SecureLinkCache;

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

pub(super) fn emit_phase(
    progress_tx: &Option<watch::Sender<DownloadProgress>>,
    phase: DownloadPhase,
) {
    if let Some(ref tx) = progress_tx {
        let mut p = tx.borrow().clone();
        p.phase = phase;
        let _ = tx.send(p);
    }
}
