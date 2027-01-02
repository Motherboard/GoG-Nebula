mod adaptive;
pub(crate) mod blocking;
mod delta;
mod depot;
mod fs_safety;
mod game_files;
mod gen2;
mod mojosetup;
mod ops;
mod patch;
mod secure_link;
mod size;
mod staging;
#[cfg(test)]
mod test_support;
#[cfg(test)]
mod tests;

use std::collections::HashSet;
use std::path::PathBuf;

use tokio::sync::watch;

use crate::config::GameOs;
use crate::error::NebulaError;
use crate::manifest::{InstallRecord, LocalBuildInfo};

pub use adaptive::AdaptiveConcurrency;
#[cfg(test)]
pub(crate) use delta::execute_delta_plan;
pub use delta::{
    plan_delta, DeltaPlan, PlannedChunk, PlannedFile, PlannedLink, PlannedPatch, PlannedSfcFile,
    PlannedSmallFiles,
};
pub use fs_safety::{available_space, check_available_space};
pub use ops::{estimate_update_size, install_game, update_game, verify_game};
pub use secure_link::SecureLinkCache;
pub use size::{room_for, room_for_update, Room, UpdateSize};

use game_files::FileChange;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DownloadPhase {
    FetchingManifest,
    PlanningDelta,
    Downloading,
    ExtractingSmallFiles,
    /// A downloaded update is being written into the game's files.
    Installing,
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
    /// How far [`DownloadPhase::PlanningDelta`] is.
    pub bytes_checked: u64,
    pub bytes_to_check: u64,
    /// How far [`DownloadPhase::Installing`] is, in unpacked bytes.
    pub bytes_installed: u64,
    pub bytes_to_install: u64,
    pub chunks_completed: usize,
    pub chunks_total: usize,
    pub files_total: usize,
    pub active_concurrency: usize,
    /// True once the job is in an uninterruptible critical phase (e.g. Gen 1 Linux
    /// extraction after `.part` downloads finish, or Gen 2 cleanup/finalization)
    /// where cancellation is ignored to avoid half-applied state.
    pub in_critical_phase: bool,
}

impl Default for DownloadProgress {
    fn default() -> Self {
        Self {
            phase: DownloadPhase::FetchingManifest,
            bytes_downloaded: 0,
            bytes_to_download: 0,
            bytes_reused: 0,
            bytes_checked: 0,
            bytes_to_check: 0,
            bytes_installed: 0,
            bytes_to_install: 0,
            chunks_completed: 0,
            chunks_total: 0,
            files_total: 0,
            active_concurrency: 0,
            in_critical_phase: false,
        }
    }
}

#[derive(Debug, Clone)]
pub struct DownloadOptions {
    pub lang: String,
    pub include_dlcs: bool,
    pub concurrency: ConcurrencyMode,
    pub os: GameOs,
    /// As in [`UpdateOptions::in_place`], when installing over a game.
    pub in_place: bool,
}

impl Default for DownloadOptions {
    fn default() -> Self {
        Self {
            lang: "en-US".to_string(),
            include_dlcs: true,
            concurrency: ConcurrencyMode::default(),
            os: GameOs::Windows,
            in_place: false,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct UpdateOptions {
    pub lang: Option<String>,
    pub include_dlcs: Option<bool>,
    pub concurrency: ConcurrencyMode,
    /// The user agreed to change the game's files directly if there is no room to
    /// download the update first. This cannot be cancelled.
    pub in_place: bool,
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

struct InstallOutcome {
    pub(super) change: FileChange,
    pub(super) record: InstallRecord,
    pub(super) exe: PathBuf,
    pub(super) working_dir: Option<PathBuf>,
    pub(super) bytes_downloaded: u64,
    pub(super) bytes_reused: u64,
    pub(super) files_removed: usize,
}

enum UpdateOutcome {
    UpToDate {
        change: FileChange,
        build_id: String,
        version_name: String,
    },
    Updated {
        change: FileChange,
        record: InstallRecord,
        bytes_downloaded: u64,
        bytes_reused: u64,
        files_removed: usize,
    },
}

struct VerifyOutcome {
    pub(super) change: FileChange,
    pub(super) build_id: String,
    pub(super) version_name: String,
    pub(super) record: Option<InstallRecord>,
    pub(super) bytes_downloaded: u64,
    pub(super) bytes_reused: u64,
}

#[derive(Clone, Default)]
pub(super) struct ProgressReporter {
    tx: Option<watch::Sender<DownloadProgress>>,
    bytes_to_download: u64,
    bytes_reused: u64,
    chunks_total: usize,
    files_total: usize,
}

impl ProgressReporter {
    pub(super) fn new(tx: Option<watch::Sender<DownloadProgress>>) -> Self {
        Self {
            tx,
            ..Self::default()
        }
    }

    pub(super) fn with_totals(
        &self,
        bytes_to_download: u64,
        bytes_reused: u64,
        chunks_total: usize,
        files_total: usize,
    ) -> Self {
        Self {
            tx: self.tx.clone(),
            bytes_to_download,
            bytes_reused,
            chunks_total,
            files_total,
        }
    }

    /// For a download that turned out to need more than was planned.
    pub(super) fn with_more(&self, bytes: u64, chunks: usize) -> Self {
        Self {
            bytes_to_download: self.bytes_to_download.saturating_add(bytes),
            chunks_total: self.chunks_total + chunks,
            ..self.clone()
        }
    }

    pub(super) fn phase(&self, phase: DownloadPhase) {
        if let Some(ref tx) = self.tx {
            let mut p = tx.borrow().clone();
            p.phase = phase;
            if phase == DownloadPhase::Completed {
                p.in_critical_phase = false;
            }
            let _ = tx.send(p);
        }
    }

    pub(super) fn enter_critical_phase(&self, phase: DownloadPhase) {
        if let Some(ref tx) = self.tx {
            let mut p = tx.borrow().clone();
            p.phase = phase;
            p.in_critical_phase = true;
            let _ = tx.send(p);
        }
    }

    pub(super) fn checking(&self, bytes_checked: u64, bytes_to_check: u64) {
        if let Some(ref tx) = self.tx {
            tx.send_modify(|p| {
                p.bytes_checked = bytes_checked;
                p.bytes_to_check = bytes_to_check;
            });
        }
    }

    /// The step that writes a downloaded update into the game. It cannot be
    /// cancelled.
    pub(super) fn installing(&self, bytes_installed: u64, bytes_to_install: u64) {
        if let Some(ref tx) = self.tx {
            tx.send_modify(|p| {
                p.phase = DownloadPhase::Installing;
                p.in_critical_phase = true;
                p.bytes_installed = bytes_installed;
                p.bytes_to_install = bytes_to_install;
            });
        }
    }

    pub(super) fn snapshot(
        &self,
        phase: DownloadPhase,
        bytes_downloaded: u64,
        chunks_completed: usize,
        active_concurrency: usize,
    ) -> DownloadProgress {
        let now = self
            .tx
            .as_ref()
            .map(|tx| tx.borrow().clone())
            .unwrap_or_default();
        DownloadProgress {
            phase,
            bytes_downloaded,
            bytes_to_download: self.bytes_to_download,
            bytes_reused: self.bytes_reused,
            bytes_checked: now.bytes_checked,
            bytes_to_check: now.bytes_to_check,
            bytes_installed: now.bytes_installed,
            bytes_to_install: now.bytes_to_install,
            chunks_completed,
            chunks_total: self.chunks_total,
            files_total: self.files_total,
            active_concurrency,
            in_critical_phase: now.in_critical_phase && phase != DownloadPhase::Completed,
        }
    }

    pub(super) fn report(
        &self,
        phase: DownloadPhase,
        bytes_downloaded: u64,
        chunks_completed: usize,
        active_concurrency: usize,
    ) {
        if let Some(ref tx) = self.tx {
            let _ = tx.send(self.snapshot(
                phase,
                bytes_downloaded,
                chunks_completed,
                active_concurrency,
            ));
        }
    }

    pub(super) fn downloading(
        &self,
        bytes_downloaded: u64,
        chunks_completed: usize,
        active_concurrency: usize,
    ) {
        self.report(
            DownloadPhase::Downloading,
            bytes_downloaded,
            chunks_completed,
            active_concurrency,
        );
    }

    pub(super) fn sender(&self) -> Option<watch::Sender<DownloadProgress>> {
        self.tx.clone()
    }
}

pub(super) fn ensure_product_owned(
    slug: &str,
    gog_id: &str,
    owned_ids: &HashSet<u64>,
    context: &str,
) -> Result<(), NebulaError> {
    let product_id = gog_id.trim().parse::<u64>().map_err(|_| {
        NebulaError::Config(format!(
            "game {slug} has an invalid GOG ID in config.toml (expected a number)"
        ))
    })?;
    if !owned_ids.contains(&product_id) {
        return Err(NebulaError::Config(format!(
            "game {slug} is not owned by the current GOG account ({context}) — sync your library if you recently purchased it"
        )));
    }
    Ok(())
}

pub(super) fn product_ids_for_local(
    gog_id: &str,
    local: &LocalBuildInfo,
    owned: &HashSet<u64>,
) -> HashSet<u64> {
    let include_dlcs = local.include_dlcs.unwrap_or(true);
    match (include_dlcs, local.installed_dlcs.as_deref()) {
        (false, _) => gog_id.parse::<u64>().into_iter().collect(),
        (true, Some(dlcs)) => {
            let mut set = HashSet::new();
            if let Ok(base_id) = gog_id.parse::<u64>() {
                set.insert(base_id);
            }
            for dlc in dlcs {
                if let Ok(id) = dlc.parse::<u64>() {
                    set.insert(id);
                }
            }
            set
        }
        (true, None) => owned.clone(),
    }
}

/// Race a request against the job's cancel future, so Cancel takes effect while a
/// slow or stalled request (up to the HTTP connect + read timeouts) is still pending, and
/// return the same `Cancelled` error the download phase returns.
pub(super) async fn until_cancelled<T, F, R>(cancel: &mut F, request: R) -> Result<T, NebulaError>
where
    F: std::future::Future<Output = ()> + Unpin,
    R: std::future::Future<Output = Result<T, NebulaError>>,
{
    tokio::select! {
        biased;
        _ = &mut *cancel => Err(NebulaError::Cancelled),
        res = request => res,
    }
}

#[cfg(test)]
mod unit_tests {
    use super::*;

    #[test]
    fn test_installing_an_update_cannot_be_cancelled() {
        let (tx, rx) = watch::channel(DownloadProgress::default());
        ProgressReporter::new(Some(tx)).installing(5, 10);
        let progress = rx.borrow().clone();
        assert_eq!(progress.phase, DownloadPhase::Installing);
        assert!(progress.in_critical_phase);
        assert_eq!(
            (progress.bytes_installed, progress.bytes_to_install),
            (5, 10)
        );
    }

    #[test]
    fn test_ownership_check_rejects_non_numeric_gog_id() {
        let owned: HashSet<u64> = [1u64].into_iter().collect();
        assert!(ensure_product_owned("g", "1", &owned, "ctx").is_ok());
        assert!(ensure_product_owned("g", "2", &owned, "ctx").is_err());
        assert!(
            matches!(
                ensure_product_owned("g", "not-a-number", &owned, "ctx"),
                Err(NebulaError::Config(_))
            ),
            "a non-numeric gog_id must be rejected, not treated as owned"
        );
    }
}
