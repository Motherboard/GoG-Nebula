use std::future::Future;
use std::time::Duration;

use nebula_core::auth::AuthTokens;
use nebula_core::downloader::{
    update_game, verify_game, ConcurrencyMode, DownloadPhase, DownloadProgress, InstallSummary,
    UpdateOptions,
};
use nebula_core::error::NebulaError;
use nebula_core::library::LibraryCache;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;

use crate::state::{job_matches_game, JobKind, JobRef, JobView};

use super::events::InternalEvent;
use super::{UiCommand, WorkerState};

const PROGRESS_THROTTLE_MS: u64 = 100;

pub(super) struct JobSpec {
    pub(super) slug: String,
    pub(super) gog_id: Option<String>,
    pub(super) title: String,
    pub(super) kind: JobKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ExistingJobKind {
    Update { in_place: bool },
    Verify,
}

impl ExistingJobKind {
    fn as_job_kind(self) -> JobKind {
        match self {
            ExistingJobKind::Update { .. } => JobKind::Update,
            ExistingJobKind::Verify => JobKind::Verify,
        }
    }
}

pub(super) struct ActiveJobHandle {
    pub(super) id: u64,
    pub(super) slug: String,
    pub(super) gog_id: Option<String>,
    pub(super) kind: JobKind,
    pub(super) cancel_tx: Option<oneshot::Sender<()>>,
    pub(super) progress_rx: Option<watch::Receiver<DownloadProgress>>,
    pub(super) progress_task: JoinHandle<()>,
    pub(super) join: JoinHandle<()>,
    pub(super) latest_view: JobView,
}

impl ActiveJobHandle {
    pub(super) fn as_job_ref(&self) -> JobRef {
        JobRef {
            slug: self.slug.clone(),
            gog_id: self.gog_id.clone(),
            kind: self.kind,
        }
    }

    pub(super) fn is_in_critical_phase(&self) -> bool {
        let from_rx = self.progress_rx.as_ref().is_some_and(|rx| {
            let p = rx.borrow();
            p.in_critical_phase || p.phase == DownloadPhase::Completed
        });
        from_rx || !self.latest_view.can_cancel
    }

    /// Ends the job because the program quits. In its critical phase it is
    /// neither cancelled nor cut short by `timeout`, which would end the
    /// process in the middle of writing files.
    pub(super) async fn shutdown(mut self, timeout: Duration) {
        self.progress_task.abort();
        if !self.is_in_critical_phase() {
            // Dropping the sender cancels the job.
            self.cancel_tx = None;
            let ended = tokio::time::timeout(timeout, &mut self.join).await.is_ok();
            // It may have become critical before it noticed.
            if ended || !self.is_in_critical_phase() {
                return;
            }
        }
        let _ = self.join.await;
    }
}

/// How a job ended. Cancellation is decided from the error type, never from the
/// message text.
#[derive(Debug)]
pub(super) enum JobOutcome {
    Done(InstallSummary),
    Cancelled,
    Failed(NebulaError),
}

impl From<Result<InstallSummary, NebulaError>> for JobOutcome {
    fn from(res: Result<InstallSummary, NebulaError>) -> Self {
        match res {
            Ok(summary) => JobOutcome::Done(summary),
            Err(NebulaError::Cancelled) => JobOutcome::Cancelled,
            Err(e) => JobOutcome::Failed(e),
        }
    }
}

impl WorkerState {
    pub(super) fn is_job_on_game(&self, slug: &str, gog_id: Option<&str>) -> bool {
        self.active_job
            .as_ref()
            .is_some_and(|job| job_matches_game(&job.as_job_ref(), Some(slug), gog_id))
    }

    pub(super) fn is_job_on_configured_slug(&self, slug: &str) -> bool {
        let gog_id = self
            .config
            .games
            .get(slug)
            .and_then(|g| g.gog_id.as_deref());
        self.is_job_on_game(slug, gog_id)
    }

    /// Returns `false` if there is nothing to cancel, or it is too late.
    pub(super) fn cancel_active_job(&mut self) -> bool {
        let job = self.active_job.as_mut();
        let cancel = job.filter(|job| !job.is_in_critical_phase());
        let cancel = cancel.and_then(|job| job.cancel_tx.take());
        cancel.is_some_and(|cancel| cancel.send(()).is_ok())
    }

    pub(super) fn alloc_job_id(&mut self) -> u64 {
        self.next_job_id = self.next_job_id.wrapping_add(1);
        self.next_job_id
    }

    pub(super) fn spawn_job<Run, Fut>(&mut self, spec: JobSpec, run: Run)
    where
        Run: FnOnce(AuthTokens, watch::Sender<DownloadProgress>, oneshot::Receiver<()>) -> Fut
            + Send
            + 'static,
        Fut: Future<Output = Result<InstallSummary, NebulaError>> + Send,
    {
        let job_id = self.alloc_job_id();
        let (cancel_tx, mut cancel_rx) = oneshot::channel();
        let (prog_tx, prog_rx) = watch::channel(DownloadProgress::default());
        let state_progress_rx = prog_tx.subscribe();
        let initial_view = JobView::from_progress(
            spec.slug.clone(),
            spec.gog_id.clone(),
            spec.title.clone(),
            spec.kind,
            &DownloadProgress::default(),
            0,
        );
        let progress_task = spawn_progress_forwarder(
            job_id,
            spec.slug.clone(),
            spec.gog_id.clone(),
            spec.title.clone(),
            spec.kind,
            prog_rx,
            self.ev_tx.clone(),
        );

        let auth_client = self.auth_client.clone();
        let auth_path = self.auth_path();
        let slug_for_ev = spec.slug.clone();
        let kind = spec.kind;
        let ev_tx = self.ev_tx.clone();
        let join = tokio::spawn(async move {
            let res = async {
                let tokens = tokio::select! {
                    biased;
                    _ = &mut cancel_rx => return Err(NebulaError::Cancelled),
                    res = auth_client.ensure_fresh_tokens(&auth_path) => res?,
                };
                run(tokens, prog_tx, cancel_rx).await
            }
            .await;
            let _ = ev_tx.send(InternalEvent::JobFinished {
                job_id,
                kind,
                slug: slug_for_ev,
                outcome: res.into(),
            });
        });

        self.sink.push_job(Some(initial_view.clone()));
        self.active_job = Some(ActiveJobHandle {
            id: job_id,
            slug: spec.slug,
            gog_id: spec.gog_id,
            kind,
            cancel_tx: Some(cancel_tx),
            progress_rx: Some(state_progress_rx),
            progress_task,
            join,
            latest_view: initial_view,
        });
        self.cancel_update_checks_for_active_job();
        self.push_snapshot_and_maybe_cover();
    }

    pub(super) fn start_existing_game_job(&mut self, slug: String, existing_kind: ExistingJobKind) {
        let kind = existing_kind.as_job_kind();
        let guards = self.session_guards_for_configured_slug(&slug);
        let allowed = match existing_kind {
            ExistingJobKind::Update { .. } => guards.can_update,
            ExistingJobKind::Verify => guards.can_verify,
        };
        if !allowed {
            if self.active_job.is_some() {
                self.banner_err("Another download/verify job is already running.");
            } else {
                self.banner_err(format!(
                    "Cannot {} {slug} while it is running.",
                    kind.verb().to_ascii_lowercase()
                ));
            }
            return;
        }
        let Some(game) = self.config.games.get(&slug).cloned() else {
            self.banner_err(format!("Game {slug} not found."));
            return;
        };
        // Update checks ownership and Verify picks the owned DLCs from the library;
        // without it both would run as if no games were owned.
        let Some(owned_ids) = self.library_cache.as_ref().map(LibraryCache::owned_id_set) else {
            self.banner_err(format!(
                "Sync your GOG library first before {}.",
                kind.verb().to_ascii_lowercase()
            ));
            return;
        };

        if let ExistingJobKind::Update { .. } = existing_kind {
            self.in_place_job = Some(UiCommand::UpdateGame {
                slug: slug.clone(),
                in_place: true,
            });
        }
        let cfg_clone = self.config.clone();
        let lib_client = self.library_client.clone();
        let auth_client = self.auth_client.clone();
        let auth_path = self.auth_path();
        let slug_clone = slug.clone();
        self.spawn_job(
            JobSpec {
                slug,
                gog_id: game.gog_id,
                title: game.name,
                kind,
            },
            move |tokens, prog_tx, cancel_rx| async move {
                let cancel = async move {
                    let _ = cancel_rx.await;
                };
                match existing_kind {
                    ExistingJobKind::Update { in_place } => {
                        update_game(
                            &cfg_clone,
                            &slug_clone,
                            &lib_client,
                            &owned_ids,
                            &tokens,
                            Some((&auth_client, Some(auth_path.as_path()))),
                            UpdateOptions {
                                in_place,
                                ..UpdateOptions::default()
                            },
                            Some(prog_tx),
                            cancel,
                        )
                        .await
                    }
                    ExistingJobKind::Verify => {
                        verify_game(
                            &cfg_clone,
                            &slug_clone,
                            &lib_client,
                            &owned_ids,
                            &tokens,
                            Some((&auth_client, Some(auth_path.as_path()))),
                            ConcurrencyMode::default(),
                            Some(prog_tx),
                            cancel,
                        )
                        .await
                    }
                }
            },
        );
    }
}

fn sample_speed(
    snap: &DownloadProgress,
    now: tokio::time::Instant,
    min_dt: f64,
    anchor_time: &mut tokio::time::Instant,
    anchor_bytes: &mut u64,
) -> Option<u64> {
    let dt = now.duration_since(*anchor_time).as_secs_f64();
    if dt < min_dt {
        return None;
    }
    let delta = snap.bytes_downloaded.saturating_sub(*anchor_bytes);
    *anchor_time = now;
    *anchor_bytes = snap.bytes_downloaded;
    Some((delta as f64 / dt) as u64)
}

pub(super) fn spawn_progress_forwarder(
    job_id: u64,
    slug: String,
    gog_id: Option<String>,
    title: String,
    kind: JobKind,
    mut rx: watch::Receiver<DownloadProgress>,
    ev_tx: mpsc::UnboundedSender<InternalEvent>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut last_emit: Option<tokio::time::Instant> = None;
        let mut last_phase = DownloadPhase::FetchingManifest;
        let mut last_in_critical = false;
        let mut last_emitted_pct: i32 = -1;
        let mut speed_anchor_time = tokio::time::Instant::now();
        let mut speed_anchor_bytes = 0u64;
        let mut current_bps = 0u64;
        let mut latest_snap: Option<DownloadProgress> = None;

        let mut stall_tick = tokio::time::interval_at(
            tokio::time::Instant::now() + Duration::from_secs(1),
            Duration::from_secs(1),
        );
        stall_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        let emit = |snap: &DownloadProgress,
                    bps: u64,
                    force_snapshot: bool,
                    last_emitted_pct: Option<&mut i32>|
         -> bool {
            let view = JobView::from_progress(
                slug.clone(),
                gog_id.clone(),
                title.clone(),
                kind,
                snap,
                bps,
            );
            let update_snapshot = match last_emitted_pct {
                Some(prev_pct) => {
                    let pct = view.progress_fraction_milli / 10;
                    let changed = force_snapshot || pct != *prev_pct;
                    if changed {
                        *prev_pct = pct;
                    }
                    changed
                }
                None => force_snapshot,
            };
            ev_tx
                .send(InternalEvent::JobProgress {
                    job_id,
                    view,
                    update_snapshot,
                })
                .is_ok()
        };

        loop {
            tokio::select! {
                changed = rx.changed() => {
                    if changed.is_err() {
                        break;
                    }
                    let snap = rx.borrow_and_update().clone();
                    let now = tokio::time::Instant::now();
                    // What is there when the download begins was not downloaded now.
                    if snap.phase != DownloadPhase::Downloading || snap.phase != last_phase {
                        current_bps = 0;
                        speed_anchor_time = now;
                        speed_anchor_bytes = snap.bytes_downloaded;
                    } else if let Some(bps) = sample_speed(
                        &snap,
                        now,
                        0.5,
                        &mut speed_anchor_time,
                        &mut speed_anchor_bytes,
                    ) {
                        current_bps = bps;
                        stall_tick.reset();
                    }
                    let phase_changed = snap.phase != last_phase
                        || snap.in_critical_phase != last_in_critical;
                    let throttle_ok = last_emit.is_none_or(|prev| {
                        now.duration_since(prev) >= Duration::from_millis(PROGRESS_THROTTLE_MS)
                    });
                    latest_snap = Some(snap.clone());
                    if phase_changed || throttle_ok || snap.phase == DownloadPhase::Completed {
                        last_phase = snap.phase;
                        last_in_critical = snap.in_critical_phase;
                        last_emit = Some(now);
                        let force_snapshot =
                            phase_changed || snap.phase == DownloadPhase::Completed;
                        if !emit(&snap, current_bps, force_snapshot, Some(&mut last_emitted_pct)) {
                            break;
                        }
                    }
                }
                _ = stall_tick.tick() => {
                    if let Some(ref snap) = latest_snap {
                        let now = tokio::time::Instant::now();
                        if snap.phase == DownloadPhase::Downloading {
                            if let Some(new_bps) = sample_speed(
                                snap,
                                now,
                                0.95,
                                &mut speed_anchor_time,
                                &mut speed_anchor_bytes,
                            ) {
                                if new_bps != current_bps {
                                    current_bps = new_bps;
                                    last_emit = Some(now);
                                    if !emit(snap, current_bps, false, None) {
                                        break;
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    })
}
