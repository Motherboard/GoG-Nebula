use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::future::Future;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use nebula_core::auth::{
    authorization_url, current_unix_secs, extract_auth_code, load_tokens, save_tokens_atomic,
    AuthClient, AuthTokens, AUTH_HTTP_TIMEOUT_SECS,
};
use nebula_core::config::{
    auth_file_path, config_file_path, covers_cache_dir, library_cache_path, AppConfig, GameConfig,
    GameOs,
};
use nebula_core::downloader::{
    install_game, update_game, verify_game, ConcurrencyMode, DownloadOptions, DownloadPhase,
    DownloadProgress, InstallSummary, UpdateOptions,
};
use nebula_core::error::NebulaError;
use nebula_core::launcher::{
    launch_game_with_progress, LaunchOptions, LaunchPhase, LaunchProgress,
};
use nebula_core::library::{
    load_library_cache, save_library_cache_atomic, LibraryCache, LibraryClient, UpdateCheckStatus,
};
use nebula_core::manifest::{
    read_local_build_info, require_addable_gog_game, slugify_game_name, LocalBuildInfo,
};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

use crate::covers::{load_or_fetch_cover, DecodedCover};
use crate::state::{
    add_refusal_text, default_tab, detect_add_existing, format_args_lines, format_bytes,
    format_env_lines, job_matches_game, parse_args_lines, parse_env_lines,
    parse_parallel_update_checks, project_detail, project_rows, AddDetection, AddExistingDraft,
    AuthView, BannerMessage, DetectSource, GameDetailView, GameKey, GameRowView, JobKind, JobRef,
    JobView, LaunchOptionsDraft, RunnerSettingsDraft, TabKind, UpdateCheckRecord,
};

const PROGRESS_THROTTLE_MS: u64 = 100;
const QUIT_SHUTDOWN_TIMEOUT_SECS: u64 = 5;
const QUIT_AUTH_REFRESH_TIMEOUT_SECS: u64 = AUTH_HTTP_TIMEOUT_SECS + 2;
const AUTO_UPDATE_INTERVAL_SECS: u64 = 3600;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ModalKind {
    Login,
    AddExisting,
    LaunchOptions,
    RunnerSettings,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PickerTarget {
    InstallDir,
    AddDir,
    AddExe,
    AddPrefix,
    LaunchExe,
    LaunchWorkingDir,
    LaunchPrefix,
    RunnerUmuPath,
    RunnerInstallRoot,
}

/// What a Browse click was for, captured when it was clicked. The file dialog has
/// no parent window, so the UI can change while it is open; the UI drops the
/// picked path if the form it was for is gone when the dialog returns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PickContext {
    /// The install-folder field of the game selected at click time (encoded key).
    InstallDir {
        selected_key: String,
    },
    /// The Add Existing dialog opened as `session`. A folder or executable pick
    /// also starts detection `generation`, which must still be the latest.
    AddExisting {
        session: u64,
        generation: Option<u64>,
    },
    /// The Launch Options form of game `slug`.
    LaunchOptions {
        slug: String,
    },
    RunnerSettings,
}

impl PickerTarget {
    /// The Add Existing detection a pick for this target runs, if any.
    pub fn add_detect_source(self) -> Option<DetectSource> {
        match self {
            PickerTarget::AddDir => Some(DetectSource::Dir),
            PickerTarget::AddExe => Some(DetectSource::Exe),
            _ => None,
        }
    }
}

/// Runs Add Existing detection off the worker loop and sends `AutoDetectReady`.
fn spawn_add_detect(
    ev_tx: mpsc::UnboundedSender<InternalEvent>,
    config_dir: PathBuf,
    source: DetectSource,
    path: PathBuf,
    generation: u64,
) {
    tokio::spawn(async move {
        let result =
            tokio::task::spawn_blocking(move || detect_add_existing(&config_dir, source, &path))
                .await
                .map_err(|e| format!("auto-detect task failed: {e}"));
        let _ = ev_tx.send(InternalEvent::AutoDetectReady { generation, result });
    });
}

#[derive(Debug, Clone)]
pub struct UiSnapshot {
    pub tab: TabKind,
    pub installed_count: usize,
    pub library_count: usize,
    pub rows: Vec<GameRowView>,
    pub selected_key: Option<GameKey>,
    pub detail: Option<GameDetailView>,
    pub auth: AuthView,
    pub syncing_library: bool,
    pub checking_updates: bool,
    pub has_active_work: bool,
    pub footer_status: String,
}

pub trait UiSink: Send + Sync + 'static {
    fn push_snapshot(&self, snapshot: UiSnapshot);
    fn push_cover(&self, generation: u64, cover: Option<DecodedCover>);
    fn push_job(&self, job: Option<JobView>);
    fn push_banner(&self, banner: BannerMessage);
    fn push_add_draft(&self, generation: u64, detection: AddDetection);
    fn push_launch_options(&self, draft: LaunchOptionsDraft);
    fn push_runner_settings(&self, draft: RunnerSettingsDraft);
    fn push_picked_path(&self, target: PickerTarget, context: PickContext, path: String);
    fn push_modal_error(&self, modal: ModalKind, message: String);
    fn push_modal_closed(&self, modal: ModalKind);
    fn push_login_busy(&self, busy: bool);
    fn push_confirm_close(&self);
    fn push_shutting_down(&self);
    fn push_quit_ready(&self);
}

#[derive(Debug, Clone)]
pub enum UiCommand {
    Init,
    SetTab(TabKind),
    SetSearch(String),
    SelectGame(GameKey),
    OpenBrowserLogin,
    SubmitLoginCode(String),
    SignOut {
        remove_library: bool,
    },
    SyncLibrary,
    CheckUpdatesAll,
    CheckUpdatesOne(String),
    LaunchGame {
        slug: String,
        offline: bool,
    },
    StopGame {
        slug: String,
    },
    InstallGame {
        id_or_slug: String,
        os: GameOs,
        lang: String,
        include_dlcs: bool,
        dir_override: Option<PathBuf>,
    },
    UpdateGame {
        slug: String,
    },
    VerifyGame {
        slug: String,
    },
    CancelActiveJob,
    DetectExistingDir {
        generation: u64,
        path: PathBuf,
    },
    DetectExistingExe {
        generation: u64,
        path: PathBuf,
    },
    SaveAddedGame(AddExistingDraft),
    OpenLaunchOptions(String),
    SaveLaunchOptions(LaunchOptionsDraft),
    RemoveGame {
        slug: String,
    },
    OpenRunnerSettings,
    SaveRunnerSettings(RunnerSettingsDraft),
    PickPath {
        target: PickerTarget,
        context: PickContext,
    },
    RequestQuit {
        force_stop: bool,
    },
}

struct RunningGameHandle {
    online: bool,
    name: String,
    launch_progress: LaunchProgress,
    stop_requested: bool,
    stop_tx: Option<oneshot::Sender<()>>,
    join: JoinHandle<()>,
}

struct ActiveJobHandle {
    id: u64,
    slug: String,
    gog_id: Option<String>,
    kind: JobKind,
    cancel_tx: Option<oneshot::Sender<()>>,
    progress_task: JoinHandle<()>,
    join: JoinHandle<()>,
    latest_view: JobView,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UpdatePriority {
    High,
    Low,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct QueuedUpdateCheck {
    slug: String,
    manual: bool,
}

#[derive(Debug, Default)]
struct ManualUpdateBatch {
    remaining: HashSet<String>,
    completed_count: usize,
    avail: usize,
    errs: Vec<String>,
}

/// How a job ended. Cancellation is decided from the error type, never from the
/// message text.
#[derive(Debug)]
enum JobOutcome {
    Done(InstallSummary),
    Cancelled,
    Failed(String),
}

impl From<Result<InstallSummary, NebulaError>> for JobOutcome {
    fn from(res: Result<InstallSummary, NebulaError>) -> Self {
        match res {
            Ok(summary) => JobOutcome::Done(summary),
            Err(NebulaError::Cancelled) => JobOutcome::Cancelled,
            Err(e) => JobOutcome::Failed(e.to_string()),
        }
    }
}

#[derive(Debug, Default)]
struct UpdateScheduler {
    next_check_id: u64,
    high_queue: VecDeque<QueuedUpdateCheck>,
    low_queue: VecDeque<QueuedUpdateCheck>,
    in_flight: HashMap<String, (u64, bool, JoinHandle<()>)>,
    in_flight_high: HashSet<String>,
}

impl UpdateScheduler {
    fn alloc_check_id(&mut self) -> u64 {
        self.next_check_id = self.next_check_id.wrapping_add(1);
        self.next_check_id
    }

    fn enqueue(&mut self, slug: String, priority: UpdatePriority, manual: bool) {
        if let Some((_, in_flight_manual, _)) = self.in_flight.get_mut(&slug) {
            if manual {
                *in_flight_manual = true;
            }
            return;
        }
        match priority {
            UpdatePriority::High => {
                let mut merged_manual = manual;
                if let Some(pos) = self.low_queue.iter().position(|q| q.slug == slug) {
                    if let Some(old) = self.low_queue.remove(pos) {
                        merged_manual |= old.manual;
                    }
                }
                if let Some(pos) = self.high_queue.iter().position(|q| q.slug == slug) {
                    if let Some(old) = self.high_queue.remove(pos) {
                        merged_manual |= old.manual;
                    }
                }
                self.high_queue.push_front(QueuedUpdateCheck {
                    slug,
                    manual: merged_manual,
                });
            }
            UpdatePriority::Low => {
                if let Some(existing) = self.high_queue.iter_mut().find(|q| q.slug == slug) {
                    existing.manual |= manual;
                    return;
                }
                if let Some(existing) = self.low_queue.iter_mut().find(|q| q.slug == slug) {
                    existing.manual |= manual;
                    return;
                }
                self.low_queue.push_back(QueuedUpdateCheck { slug, manual });
            }
        }
    }

    fn pop_next_runnable(
        &mut self,
        max_parallel: usize,
    ) -> Option<(QueuedUpdateCheck, UpdatePriority)> {
        let limit = max_parallel.max(1);
        let active = self.in_flight.len();
        // High-priority manual requests go first and receive 1 express slot if all regular
        // slots are currently occupied by low-priority background checks.
        if !self.high_queue.is_empty()
            && (active < limit || (active == limit && self.in_flight_high.is_empty()))
        {
            return self
                .high_queue
                .pop_front()
                .map(|item| (item, UpdatePriority::High));
        }
        if active < limit && !self.low_queue.is_empty() {
            return self
                .low_queue
                .pop_front()
                .map(|item| (item, UpdatePriority::Low));
        }
        None
    }

    fn mark_started(
        &mut self,
        check_id: u64,
        slug: String,
        priority: UpdatePriority,
        manual: bool,
        handle: JoinHandle<()>,
    ) {
        if priority == UpdatePriority::High {
            self.in_flight_high.insert(slug.clone());
        }
        self.in_flight.insert(slug, (check_id, manual, handle));
    }

    fn complete(&mut self, slug: &str, check_id: u64) -> Option<bool> {
        let matches = self
            .in_flight
            .get(slug)
            .is_some_and(|(id, _, _)| *id == check_id);
        if !matches {
            return None;
        }
        self.in_flight_high.remove(slug);
        self.in_flight.remove(slug).map(|(_, manual, _)| manual)
    }

    fn cancel_slug(&mut self, slug: &str) {
        self.high_queue.retain(|q| q.slug != slug);
        self.low_queue.retain(|q| q.slug != slug);
        self.in_flight_high.remove(slug);
        if let Some((_, _, handle)) = self.in_flight.remove(slug) {
            handle.abort();
        }
    }

    fn abort_all(&mut self) {
        self.high_queue.clear();
        self.low_queue.clear();
        self.in_flight_high.clear();
        for (_, (_, _, handle)) in self.in_flight.drain() {
            handle.abort();
        }
    }

    fn is_busy(&self) -> bool {
        !self.in_flight.is_empty() || !self.high_queue.is_empty() || !self.low_queue.is_empty()
    }

    fn has_manual_pending(&self) -> bool {
        self.in_flight.values().any(|(_, m, _)| *m)
            || self.high_queue.iter().any(|q| q.manual)
            || self.low_queue.iter().any(|q| q.manual)
    }
}

enum InternalEvent {
    LoginFinished(Result<AuthTokens, String>),
    TokenWarmed,
    SyncFinished {
        generation: u64,
        result: Result<LibraryCache, String>,
    },
    UpdateCheckFinished {
        check_id: u64,
        slug: String,
        result: Result<UpdateCheckStatus, String>,
    },
    LaunchProgress {
        slug: String,
        progress: LaunchProgress,
    },
    GameExited {
        slug: String,
        result: Result<i32, String>,
    },
    JobProgress {
        job_id: u64,
        view: JobView,
        update_snapshot: bool,
    },
    JobFinished {
        job_id: u64,
        kind: JobKind,
        slug: String,
        outcome: JobOutcome,
    },
    CoverReady {
        generation: u64,
        cover: Option<DecodedCover>,
    },
    AutoDetectReady {
        generation: u64,
        result: Result<AddDetection, String>,
    },
}

pub fn spawn_worker(
    config_dir: PathBuf,
    cache_dir: PathBuf,
    sink: Arc<dyn UiSink>,
) -> mpsc::UnboundedSender<UiCommand> {
    let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
    std::thread::Builder::new()
        .name("nebula-gui-worker".into())
        .spawn(move || {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .expect("failed to build Tokio worker runtime");
            rt.block_on(run_worker_loop(config_dir, cache_dir, sink, cmd_rx));
        })
        .expect("failed to spawn worker thread");
    cmd_tx
}

struct WorkerState {
    config_dir: PathBuf,
    covers_dir: PathBuf,
    config: AppConfig,
    library_cache: Option<LibraryCache>,
    updates: HashMap<String, UpdateCheckRecord>,
    local_builds: HashMap<String, LocalBuildInfo>,
    tab: TabKind,
    search: String,
    selected_key: Option<GameKey>,
    auth_view: AuthView,
    login_in_flight: bool,
    syncing_library: bool,
    sync_gen: u64,
    sync_task: Option<JoinHandle<()>>,
    update_scheduler: UpdateScheduler,
    manual_update_batch: Option<ManualUpdateBatch>,
    running_games: HashMap<String, RunningGameHandle>,
    active_job: Option<ActiveJobHandle>,
    next_job_id: u64,
    token_warm_task: Option<JoinHandle<()>>,
    cover_gen: u64,
    cover_task: Option<JoinHandle<()>>,
    last_cover_key: Option<String>,
    auth_client: AuthClient,
    library_client: LibraryClient,
    cover_http: reqwest::Client,
    sink: Arc<dyn UiSink>,
    ev_tx: mpsc::UnboundedSender<InternalEvent>,
}

impl WorkerState {
    fn cfg_path(&self) -> PathBuf {
        config_file_path(&self.config_dir)
    }

    fn auth_path(&self) -> PathBuf {
        auth_file_path(&self.config_dir)
    }

    fn cache_path(&self) -> PathBuf {
        library_cache_path(&self.config_dir)
    }

    fn reload_auth_view(&mut self) {
        self.auth_view = match load_tokens(&self.auth_path()) {
            Ok(tokens) => {
                let validity = if tokens.is_expired_or_near(current_unix_secs()) {
                    "Expired/near-expiry (auto-refreshes)"
                } else {
                    "Valid"
                };
                AuthView {
                    logged_in: true,
                    username: tokens.username,
                    user_id: tokens.user_id,
                    token_status: validity.to_string(),
                }
            }
            Err(_) => AuthView::default(),
        };
    }

    /// Forgets the library cache and deletes `library_cache.json`. `which` names
    /// the cache in the warning if the delete fails.
    fn drop_library_cache(&mut self, which: &str) {
        self.library_cache = None;
        match std::fs::remove_file(self.cache_path()) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => warn!("failed to remove {which} library_cache.json: {e}"),
        }
    }

    fn refresh_local_builds(&mut self) {
        self.local_builds.clear();
        for (slug, game) in &self.config.games {
            if let (Some(gog_id), Some(dir)) = (game.gog_id.as_deref(), game.resolve_install_dir())
            {
                if let Ok(Some(info)) = read_local_build_info(&dir, gog_id) {
                    self.local_builds.insert(slug.clone(), info);
                }
            }
        }
    }

    fn running_map(&self) -> HashMap<String, bool> {
        self.running_games
            .iter()
            .map(|(slug, h)| (slug.clone(), h.online))
            .collect()
    }

    fn launching_map(&self) -> HashMap<String, LaunchProgress> {
        self.running_games
            .iter()
            .map(|(slug, h)| (slug.clone(), h.launch_progress.clone()))
            .collect()
    }

    fn is_job_on_game(&self, slug: &str, gog_id: Option<&str>) -> bool {
        self.active_job.as_ref().is_some_and(|job| {
            let job_ref = JobRef {
                slug: job.slug.clone(),
                gog_id: job.gog_id.clone(),
                kind: job.kind,
            };
            job_matches_game(&job_ref, Some(slug), gog_id)
        })
    }

    fn is_job_on_configured_slug(&self, slug: &str) -> bool {
        let gog_id = self
            .config
            .games
            .get(slug)
            .and_then(|g| g.gog_id.as_deref());
        self.is_job_on_game(slug, gog_id)
    }

    fn reset_cover(&mut self) {
        if let Some(handle) = self.cover_task.take() {
            handle.abort();
        }
        self.cover_gen = self.cover_gen.wrapping_add(1);
        self.last_cover_key = None;
        self.sink.push_cover(self.cover_gen, None);
    }

    fn footer_status(&self) -> String {
        let mut parts = Vec::new();
        let running_count = self.running_games.len();
        if running_count == 1 {
            if let Some((_, h)) = self.running_games.iter().next() {
                if !h.launch_progress.phase.is_running() {
                    parts.push(format!(
                        "Launching {}: {} ({}%)",
                        h.name,
                        h.launch_progress.detail,
                        h.launch_progress.phase.progress_milli() / 10
                    ));
                } else if h.online {
                    parts.push(format!("127.0.0.1:9977 active for {}", h.name));
                } else {
                    parts.push(format!("Running {} (offline)", h.name));
                }
            }
        } else if running_count > 1 {
            if let Some((_, online_h)) = self.running_games.iter().find(|(_, h)| h.online) {
                parts.push(format!(
                    "{running_count} games running (127.0.0.1:9977 active for {})",
                    online_h.name
                ));
            } else {
                parts.push(format!("{running_count} games running (offline)"));
            }
        }
        if let Some(ref job) = self.active_job {
            parts.push(format!(
                "{} {}: {}%",
                job.kind.verb(),
                job.latest_view.title,
                job.latest_view.progress_fraction_milli / 10
            ));
        }
        if self.update_scheduler.is_busy() {
            parts.push("Checking updates...".to_string());
        }
        if parts.is_empty() {
            "Ready".to_string()
        } else {
            parts.join("  •  ")
        }
    }

    fn ensure_valid_selection(&mut self, rows: &[GameRowView]) {
        if let Some(ref sel) = self.selected_key {
            let exists = match sel {
                GameKey::Installed(s) => self.config.games.contains_key(s),
                GameKey::Library(id) => self
                    .library_cache
                    .as_ref()
                    .and_then(|c| {
                        id.parse::<u64>()
                            .ok()
                            .map(|n| c.games.iter().any(|g| g.id == n))
                    })
                    .unwrap_or(false),
            };
            if exists {
                return;
            }
        }
        self.selected_key = rows.first().map(|r| r.key.clone());
    }

    fn push_snapshot_and_maybe_cover(&mut self) {
        let running_map = self.running_map();
        let launching_map = self.launching_map();
        let job_view = self.active_job.as_ref().map(|j| j.latest_view.clone());
        let rows = project_rows(
            self.tab,
            &self.search,
            &self.config,
            self.library_cache.as_ref(),
            &self.updates,
            &running_map,
            &launching_map,
            job_view.as_ref(),
        );
        self.ensure_valid_selection(&rows);

        let local_build = self.selected_key.as_ref().and_then(|k| match k {
            GameKey::Installed(slug) => self.local_builds.get(slug),
            GameKey::Library(_) => None,
        });
        let detail = project_detail(
            self.selected_key.as_ref(),
            &self.config,
            self.library_cache.as_ref(),
            local_build,
            &self.updates,
            &running_map,
            &launching_map,
            job_view.as_ref(),
            self.auth_view.logged_in,
        );

        let cover_target = detail
            .as_ref()
            .filter(|d| !d.gog_id.is_empty())
            .map(|d| (d.gog_id.clone(), d.image_prefix.clone()));

        let snapshot = UiSnapshot {
            tab: self.tab,
            installed_count: self.config.games.len(),
            library_count: self
                .library_cache
                .as_ref()
                .map(|c| c.games.len())
                .unwrap_or(0),
            rows,
            selected_key: self.selected_key.clone(),
            detail,
            auth: self.auth_view.clone(),
            syncing_library: self.syncing_library,
            checking_updates: self.update_scheduler.has_manual_pending(),
            has_active_work: !self.running_games.is_empty() || self.active_job.is_some(),
            footer_status: self.footer_status(),
        };
        self.sink.push_snapshot(snapshot);

        // Trigger lazy cover load only when selected game's gog_id changed
        let new_cover_id = cover_target.as_ref().map(|(id, _)| id.clone());
        if new_cover_id != self.last_cover_key {
            self.last_cover_key = new_cover_id;
            if let Some(handle) = self.cover_task.take() {
                handle.abort();
            }
            self.cover_gen = self.cover_gen.wrapping_add(1);
            let gen = self.cover_gen;
            self.sink.push_cover(gen, None);

            if let Some((gog_id, image_prefix)) = cover_target {
                let http = self.cover_http.clone();
                let covers_dir = self.covers_dir.clone();
                let ev_tx = self.ev_tx.clone();
                self.cover_task = Some(tokio::spawn(async move {
                    let cover =
                        load_or_fetch_cover(&http, &covers_dir, &gog_id, image_prefix.as_deref())
                            .await;
                    let _ = ev_tx.send(InternalEvent::CoverReady {
                        generation: gen,
                        cover,
                    });
                }));
            }
        }
    }

    fn banner_ok(&self, text: impl Into<String>) {
        self.sink.push_banner(BannerMessage {
            is_error: false,
            text: text.into(),
        });
    }

    fn load_fresh_config_for_open(&self) -> Result<AppConfig, String> {
        AppConfig::load_or_init(&self.cfg_path())
            .map_err(|e| format!("Cannot read config.toml: {e}"))
    }

    fn alloc_job_id(&mut self) -> u64 {
        self.next_job_id = self.next_job_id.wrapping_add(1);
        self.next_job_id
    }

    fn finish_manual_batch_if_complete(&mut self) {
        let done = self
            .manual_update_batch
            .as_ref()
            .is_some_and(|b| b.remaining.is_empty());
        if !done {
            return;
        }
        let finished = self.manual_update_batch.take().unwrap();
        if finished.completed_count == 0 {
            return;
        }
        if !finished.errs.is_empty() {
            self.banner_err(format!("Update check error: {}", finished.errs.join("; ")));
        } else if finished.avail > 0 {
            self.banner_ok(format!("{} game update(s) available.", finished.avail));
        } else {
            self.banner_ok("All checked games are up to date.");
        }
    }

    fn banner_err(&self, text: impl Into<String>) {
        self.sink.push_banner(BannerMessage {
            is_error: true,
            text: text.into(),
        });
    }

    async fn handle_command(&mut self, cmd: UiCommand) -> bool {
        match cmd {
            UiCommand::Init => {
                match AppConfig::load_or_init(&self.cfg_path()) {
                    Ok(cfg) => self.config = cfg,
                    Err(e) => {
                        self.config.games.clear();
                        self.banner_err(format!("Failed to load config.toml: {e}"));
                    }
                }
                self.library_cache = load_library_cache(&self.cache_path()).ok().flatten();
                self.reload_auth_view();
                let cache_owner_mismatch = self.auth_view.logged_in
                    && self
                        .library_cache
                        .as_ref()
                        .and_then(|c| c.user_id.as_deref())
                        .is_some_and(|uid| uid != self.auth_view.user_id);
                if cache_owner_mismatch {
                    self.drop_library_cache("another account's");
                }
                self.refresh_local_builds();
                self.tab = default_tab(&self.config);
                self.push_snapshot_and_maybe_cover();
                if cache_owner_mismatch {
                    let _ = self.start_library_sync();
                }
                // Quietly refresh an expired/near-expiry token in the background on GUI startup
                // so the token is already valid before the user clicks Play or Sync.
                if let Ok(tokens) = load_tokens(&self.auth_path()) {
                    if tokens.is_expired_or_near(current_unix_secs()) {
                        let auth_client = self.auth_client.clone();
                        let auth_path = self.auth_path();
                        let ev_tx = self.ev_tx.clone();
                        self.token_warm_task = Some(tokio::spawn(async move {
                            if auth_client.ensure_fresh_tokens(&auth_path).await.is_ok() {
                                let _ = ev_tx.send(InternalEvent::TokenWarmed);
                            }
                        }));
                    }
                }
                if self.config.updates.auto_check_updates {
                    self.enqueue_auto_update_checks();
                }
            }
            UiCommand::SetTab(tab) => {
                self.tab = tab;
                self.push_snapshot_and_maybe_cover();
            }
            UiCommand::SetSearch(q) => {
                self.search = q;
                self.push_snapshot_and_maybe_cover();
            }
            UiCommand::SelectGame(key) => {
                self.selected_key = Some(key);
                self.push_snapshot_and_maybe_cover();
            }
            UiCommand::OpenBrowserLogin => {
                let url = authorization_url();
                let spawn_res = tokio::task::spawn_blocking(move || {
                    std::process::Command::new("xdg-open").arg(&url).spawn()
                })
                .await;
                match spawn_res {
                    Ok(Ok(mut child)) => {
                        self.sink.push_modal_error(ModalKind::Login, String::new());
                        tokio::task::spawn_blocking(move || {
                            let _ = child.wait();
                        });
                    }
                    Ok(Err(e)) => self.sink.push_modal_error(
                        ModalKind::Login,
                        format!(
                            "Could not run xdg-open ({e}); copy the sign-in URL above into your browser."
                        ),
                    ),
                    Err(e) => self.sink.push_modal_error(
                        ModalKind::Login,
                        format!(
                            "Could not run xdg-open ({e}); copy the sign-in URL above into your browser."
                        ),
                    ),
                }
            }
            UiCommand::SubmitLoginCode(raw) => {
                if self.login_in_flight {
                    return true;
                }
                let code = match extract_auth_code(&raw) {
                    Ok(c) => c,
                    Err(e) => {
                        self.sink.push_modal_error(ModalKind::Login, e.to_string());
                        return true;
                    }
                };
                self.login_in_flight = true;
                self.sink.push_modal_error(ModalKind::Login, String::new());
                self.sink.push_login_busy(true);
                let auth_client = self.auth_client.clone();
                let auth_path = self.auth_path();
                let ev_tx = self.ev_tx.clone();
                tokio::spawn(async move {
                    let res = async {
                        let tokens = auth_client.exchange_code(&code).await?;
                        let p = auth_path.clone();
                        let t = tokens.clone();
                        tokio::task::spawn_blocking(move || save_tokens_atomic(&p, &t))
                            .await
                            .map_err(|e| {
                                NebulaError::Auth(format!("token save task failed: {e}"))
                            })??;
                        Ok::<AuthTokens, NebulaError>(tokens)
                    }
                    .await
                    .map_err(|e| e.to_string());
                    let _ = ev_tx.send(InternalEvent::LoginFinished(res));
                });
            }
            UiCommand::SignOut { remove_library } => {
                let path = self.auth_path();
                if let Err(e) = self.auth_client.sign_out(&path).await {
                    self.banner_err(format!("Failed to remove auth.json: {e}"));
                    return true;
                }
                self.sync_gen = self.sync_gen.wrapping_add(1);
                if let Some(handle) = self.sync_task.take() {
                    handle.abort();
                }
                self.syncing_library = false;
                if remove_library {
                    self.drop_library_cache("signed-out");
                }
                self.reset_cover();
                self.reload_auth_view();
                if remove_library {
                    self.banner_ok("Signed out of GOG and removed cached library.");
                } else {
                    self.banner_ok("Signed out of GOG.");
                }
                self.push_snapshot_and_maybe_cover();
            }
            UiCommand::SyncLibrary => {
                let _ = self.start_library_sync();
            }
            UiCommand::CheckUpdatesAll => {
                let any_gog = self.config.games.values().any(|g| g.gog_id.is_some());
                let slugs: Vec<String> = self
                    .config
                    .games
                    .iter()
                    .filter(|(s, g)| {
                        g.gog_id.is_some() && !self.is_job_on_game(s, g.gog_id.as_deref())
                    })
                    .map(|(s, _)| s.clone())
                    .collect();
                if slugs.is_empty() {
                    if any_gog {
                        self.banner_ok("Skipped update check for games with an active job.");
                    } else {
                        self.banner_ok("No configured GOG games to check for updates.");
                    }
                    return true;
                }
                let mut batch = ManualUpdateBatch::default();
                for slug in slugs {
                    batch.remaining.insert(slug.clone());
                    self.update_scheduler
                        .enqueue(slug, UpdatePriority::Low, true);
                }
                self.manual_update_batch = Some(batch);
                self.drain_update_queue();
                self.push_snapshot_and_maybe_cover();
            }
            UiCommand::CheckUpdatesOne(slug) => {
                if !self
                    .config
                    .games
                    .get(&slug)
                    .is_some_and(|g| g.gog_id.is_some())
                {
                    self.banner_ok(
                        "This game isn't linked to a GOG game, so it can't be checked for updates.",
                    );
                    return true;
                }
                if self.is_job_on_configured_slug(&slug) {
                    self.banner_err(format!(
                        "Cannot check for updates for `{slug}` while an active job is running on it."
                    ));
                    return true;
                }
                self.update_scheduler
                    .enqueue(slug, UpdatePriority::High, true);
                self.drain_update_queue();
                self.push_snapshot_and_maybe_cover();
            }
            UiCommand::LaunchGame { slug, offline } => {
                if self.running_games.contains_key(&slug) {
                    self.banner_err(format!("Game `{slug}` is already running."));
                    return true;
                }
                if self.is_job_on_configured_slug(&slug) {
                    self.banner_err(format!(
                        "Cannot launch `{slug}` while an install/update/verify job is running on it."
                    ));
                    return true;
                }
                if !offline && self.running_games.values().any(|h| h.online) {
                    self.banner_err(
                        "Another game is already running online on 127.0.0.1:9977. Stop it first or use Play Offline.",
                    );
                    return true;
                }
                let game_name = match self.config.get_game(&slug) {
                    Ok(g) => g.name.clone(),
                    Err(e) => {
                        self.banner_err(e.to_string());
                        return true;
                    }
                };
                if let Err(e) = self.config.validate_game(&slug) {
                    self.banner_err(e.to_string());
                    return true;
                }

                let (stop_tx, stop_rx) = oneshot::channel();
                let initial_progress = LaunchProgress::new(LaunchPhase::Validating);
                let (prog_tx, mut prog_rx) = watch::channel(initial_progress.clone());
                let slug_for_prog = slug.clone();
                let ev_tx_prog = self.ev_tx.clone();
                tokio::spawn(async move {
                    while prog_rx.changed().await.is_ok() {
                        let progress = prog_rx.borrow().clone();
                        if ev_tx_prog
                            .send(InternalEvent::LaunchProgress {
                                slug: slug_for_prog.clone(),
                                progress,
                            })
                            .is_err()
                        {
                            break;
                        }
                    }
                });

                let cfg_clone = self.config.clone();
                let auth_client = self.auth_client.clone();
                let auth_path = self.auth_path();
                let slug_clone = slug.clone();
                let ev_tx = self.ev_tx.clone();
                let join = tokio::spawn(async move {
                    let opts = LaunchOptions {
                        offline,
                        ..LaunchOptions::default()
                    };
                    let shutdown = async move {
                        let _ = stop_rx.await;
                    };
                    let res = launch_game_with_progress(
                        &cfg_clone,
                        &slug_clone,
                        &auth_client,
                        &auth_path,
                        opts,
                        Some(prog_tx),
                        shutdown,
                    )
                    .await
                    .map_err(|e| e.to_string());
                    let _ = ev_tx.send(InternalEvent::GameExited {
                        slug: slug_clone,
                        result: res,
                    });
                });

                self.running_games.insert(
                    slug.clone(),
                    RunningGameHandle {
                        online: !offline,
                        name: game_name.clone(),
                        launch_progress: initial_progress,
                        stop_requested: false,
                        stop_tx: Some(stop_tx),
                        join,
                    },
                );
                info!(slug = %slug, offline, "launched game from GUI");
                self.push_snapshot_and_maybe_cover();
            }
            UiCommand::StopGame { slug } => {
                if let Some((tx, name)) = self.running_games.get_mut(&slug).and_then(|h| {
                    h.stop_requested = true;
                    h.stop_tx.take().map(|tx| (tx, h.name.clone()))
                }) {
                    let _ = tx.send(());
                    self.banner_ok(format!("Stopping {name}..."));
                }
            }
            UiCommand::InstallGame {
                id_or_slug,
                os,
                lang,
                include_dlcs,
                dir_override,
            } => {
                if self.active_job.is_some() {
                    self.banner_err("Another download/verify job is already running.");
                    return true;
                }
                let Some(cache) = self.library_cache.clone() else {
                    self.banner_err("Sync your GOG library first before installing.");
                    return true;
                };
                let Some(owned) = cache.resolve_game(&id_or_slug).cloned() else {
                    // `id_or_slug` is often the GOG ID, which is never shown.
                    self.banner_err(
                        "This game is no longer in your synced library. Sync Library and try again.",
                    );
                    return true;
                };
                let id_str = owned.id.to_string();
                let conflicting_running = self.running_games.contains_key(&owned.slug)
                    || self.config.games.iter().any(|(s, g)| {
                        g.gog_id.as_deref() == Some(&id_str) && self.running_games.contains_key(s)
                    });
                if conflicting_running {
                    self.banner_err(format!(
                        "Cannot install `{}` while it is running.",
                        owned.title
                    ));
                    return true;
                }

                let job_id = self.alloc_job_id();
                let (cancel_tx, cancel_rx) = oneshot::channel();
                let (prog_tx, prog_rx) = watch::channel(DownloadProgress::default());
                let initial_view = JobView::from_progress(
                    owned.slug.clone(),
                    Some(id_str.clone()),
                    owned.title.clone(),
                    JobKind::Install,
                    &DownloadProgress::default(),
                    0,
                );
                let progress_task = spawn_progress_forwarder(
                    job_id,
                    owned.slug.clone(),
                    Some(id_str.clone()),
                    owned.title.clone(),
                    JobKind::Install,
                    prog_rx,
                    self.ev_tx.clone(),
                );

                let mut cfg_clone = self.config.clone();
                let cfg_path = self.cfg_path();
                let lib_client = self.library_client.clone();
                let auth_client = self.auth_client.clone();
                let auth_path = self.auth_path();
                let slug_for_ev = owned.slug.clone();
                let ev_tx = self.ev_tx.clone();
                let join = tokio::spawn(async move {
                    let mut cancel_rx = cancel_rx;
                    let res = async {
                        let tokens = tokio::select! {
                            biased;
                            _ = &mut cancel_rx => return Err(NebulaError::Cancelled),
                            res = auth_client.ensure_fresh_tokens(&auth_path) => res?,
                        };
                        install_game(
                            &mut cfg_clone,
                            &cfg_path,
                            &lib_client,
                            &cache,
                            &tokens,
                            Some((&auth_client, Some(auth_path.as_path()))),
                            &id_or_slug,
                            dir_override.as_deref(),
                            DownloadOptions {
                                lang,
                                include_dlcs,
                                concurrency: ConcurrencyMode::default(),
                                os,
                            },
                            Some(prog_tx),
                            async move {
                                let _ = cancel_rx.await;
                            },
                        )
                        .await
                    }
                    .await;
                    let _ = ev_tx.send(InternalEvent::JobFinished {
                        job_id,
                        kind: JobKind::Install,
                        slug: slug_for_ev,
                        outcome: res.into(),
                    });
                });

                self.sink.push_job(Some(initial_view.clone()));
                self.active_job = Some(ActiveJobHandle {
                    id: job_id,
                    slug: owned.slug,
                    gog_id: Some(id_str),
                    kind: JobKind::Install,
                    cancel_tx: Some(cancel_tx),
                    progress_task,
                    join,
                    latest_view: initial_view,
                });
                self.push_snapshot_and_maybe_cover();
            }
            UiCommand::UpdateGame { slug } => {
                self.start_existing_game_job(slug, JobKind::Update);
            }
            UiCommand::VerifyGame { slug } => {
                self.start_existing_game_job(slug, JobKind::Verify);
            }
            UiCommand::CancelActiveJob => {
                if let Some(ref mut job) = self.active_job {
                    if let Some(tx) = job.cancel_tx.take() {
                        let _ = tx.send(());
                        self.banner_ok("Cancelling active job...");
                    }
                }
            }
            UiCommand::DetectExistingDir { generation, path } => {
                spawn_add_detect(
                    self.ev_tx.clone(),
                    self.config_dir.clone(),
                    DetectSource::Dir,
                    path,
                    generation,
                );
            }
            UiCommand::DetectExistingExe { generation, path } => {
                spawn_add_detect(
                    self.ev_tx.clone(),
                    self.config_dir.clone(),
                    DetectSource::Exe,
                    path,
                    generation,
                );
            }
            UiCommand::SaveAddedGame(draft) => {
                let name = draft.name.trim().to_string();
                if name.is_empty() {
                    self.sink
                        .push_modal_error(ModalKind::AddExisting, "Game name is required.".into());
                    return true;
                }
                let slug = if draft.slug.trim().is_empty() {
                    slugify_game_name(&name)
                } else {
                    draft.slug.trim().to_string()
                };
                if slug.is_empty() {
                    self.sink
                        .push_modal_error(ModalKind::AddExisting, "Game slug is required.".into());
                    return true;
                }
                let exe = PathBuf::from(draft.exe.trim());
                let prefix = PathBuf::from(draft.prefix.trim());
                let install_dir =
                    (!draft.dir.trim().is_empty()).then(|| PathBuf::from(draft.dir.trim()));
                let working_dir = (!draft.working_dir.trim().is_empty())
                    .then(|| PathBuf::from(draft.working_dir.trim()));
                let args = parse_args_lines(&draft.args);

                // Owned GOG games only: the same check as CLI `add`. The GOG ID
                // stored is the one this check finds, not the form's (display-only).
                let exe_given = (!draft.exe.trim().is_empty()).then_some(exe.as_path());
                let gog_id = match require_addable_gog_game(
                    &self.config_dir,
                    install_dir.as_deref(),
                    exe_given,
                ) {
                    Ok(install) => install.gog_id,
                    Err(e) => {
                        self.sink
                            .push_modal_error(ModalKind::AddExisting, add_refusal_text(&e));
                        return true;
                    }
                };

                if self.running_games.contains_key(&slug)
                    || self.is_job_on_game(&slug, gog_id.as_deref())
                {
                    self.sink.push_modal_error(
                        ModalKind::AddExisting,
                        format!("Cannot modify `{slug}` while it is running or has an active job."),
                    );
                    return true;
                }

                let slug_for_update = slug.clone();
                let name_for_update = name.clone();
                let updated = AppConfig::update_locked(&self.cfg_path(), move |candidate| {
                    if candidate.games.contains_key(&slug_for_update) {
                        return Err(NebulaError::Config(format!(
                            "A game with slug `{slug_for_update}` already exists — edit it in Launch Options, or choose a different slug."
                        )));
                    }
                    candidate.add_game(
                        slug_for_update.clone(),
                        GameConfig {
                            name: name_for_update,
                            gog_id,
                            os: draft.os,
                            exe,
                            prefix,
                            install_dir,
                            working_dir,
                            args,
                            env: BTreeMap::new(),
                        },
                    );
                    candidate.validate_game(&slug_for_update)?;
                    Ok(())
                });
                let candidate = match updated {
                    Ok((cfg, ())) => cfg,
                    Err(NebulaError::TomlDe(e)) => {
                        self.sink.push_modal_error(
                            ModalKind::AddExisting,
                            format!("Cannot save while config.toml is unreadable or invalid: {e}"),
                        );
                        return true;
                    }
                    Err(e) => {
                        self.sink
                            .push_modal_error(ModalKind::AddExisting, e.to_string());
                        return true;
                    }
                };
                self.config = candidate;
                self.invalidate_update_state_for_slug(&slug);
                self.refresh_local_builds();
                self.tab = TabKind::Installed;
                self.selected_key = Some(GameKey::Installed(slug.clone()));
                self.sink.push_modal_closed(ModalKind::AddExisting);
                self.banner_ok(format!("Added `{name}` ({slug}) to GoG-Nebula."));
                self.push_snapshot_and_maybe_cover();
            }
            UiCommand::OpenLaunchOptions(slug) => {
                let fresh = match self.load_fresh_config_for_open() {
                    Ok(cfg) => cfg,
                    Err(msg) => {
                        self.banner_err(msg);
                        return true;
                    }
                };
                self.config = fresh;
                self.refresh_local_builds();
                self.push_snapshot_and_maybe_cover();
                if self.running_games.contains_key(&slug) || self.is_job_on_configured_slug(&slug) {
                    self.banner_err(format!(
                        "Cannot edit Launch Options for `{slug}` while it is running or has an active job."
                    ));
                    return true;
                }
                if let Some(game) = self.config.games.get(&slug) {
                    self.sink
                        .push_launch_options(LaunchOptionsDraft::from_game(&slug, game));
                } else {
                    self.banner_err(format!("Game `{slug}` is no longer in config.toml."));
                }
            }
            UiCommand::SaveLaunchOptions(draft) => {
                let slug = draft.slug.trim().to_string();
                if self.running_games.contains_key(&slug) || self.is_job_on_configured_slug(&slug) {
                    self.sink.push_modal_error(
                        ModalKind::LaunchOptions,
                        format!(
                            "Cannot save Launch Options for `{slug}` while it is running or has an active job."
                        ),
                    );
                    return true;
                }
                let name = draft.name.trim().to_string();
                if name.is_empty() {
                    self.sink.push_modal_error(
                        ModalKind::LaunchOptions,
                        "Game name cannot be empty.".into(),
                    );
                    return true;
                }
                let slug_for_update = slug.clone();
                let name_for_update = name.clone();
                let updated = AppConfig::update_locked(&self.cfg_path(), move |candidate| {
                    // Removed while the form was open: saving would re-add it
                    // without its GOG ID (the form has none).
                    let existing = candidate
                        .games
                        .get(&slug_for_update)
                        .ok_or_else(|| NebulaError::GameNotFound(slug_for_update.clone()))?;
                    let args = if draft.args == format_args_lines(&existing.args) {
                        existing.args.clone()
                    } else {
                        parse_args_lines(&draft.args)
                    };
                    let env = if draft.env == format_env_lines(&existing.env) {
                        existing.env.clone()
                    } else {
                        parse_env_lines(&draft.env).map_err(NebulaError::Config)?
                    };
                    // The GOG ID isn't in the form (never shown): keep the stored one.
                    let gog_id = existing.gog_id.clone();
                    candidate.add_game(
                        slug_for_update.clone(),
                        GameConfig {
                            name: name_for_update,
                            gog_id,
                            os: draft.os,
                            exe: PathBuf::from(draft.exe.trim()),
                            prefix: PathBuf::from(draft.prefix.trim()),
                            install_dir: (!draft.install_dir.trim().is_empty())
                                .then(|| PathBuf::from(draft.install_dir.trim())),
                            working_dir: (!draft.working_dir.trim().is_empty())
                                .then(|| PathBuf::from(draft.working_dir.trim())),
                            args,
                            env,
                        },
                    );
                    candidate.validate_game(&slug_for_update)?;
                    Ok(())
                });
                let candidate = match updated {
                    Ok((cfg, ())) => cfg,
                    Err(NebulaError::GameNotFound(_)) => {
                        self.sink.push_modal_error(
                            ModalKind::LaunchOptions,
                            format!("Game `{slug}` is no longer in config.toml."),
                        );
                        return true;
                    }
                    Err(NebulaError::TomlDe(e)) => {
                        self.sink.push_modal_error(
                            ModalKind::LaunchOptions,
                            format!("Cannot save while config.toml is unreadable or invalid: {e}"),
                        );
                        return true;
                    }
                    Err(e) => {
                        self.sink
                            .push_modal_error(ModalKind::LaunchOptions, e.to_string());
                        return true;
                    }
                };
                self.config = candidate;
                self.invalidate_update_state_for_slug(&slug);
                self.refresh_local_builds();
                self.sink.push_modal_closed(ModalKind::LaunchOptions);
                self.banner_ok(format!("Saved launch options for `{name}`."));
                self.push_snapshot_and_maybe_cover();
            }
            UiCommand::RemoveGame { slug } => {
                if self.running_games.contains_key(&slug) {
                    self.sink.push_modal_error(
                        ModalKind::LaunchOptions,
                        format!("Cannot remove `{slug}` while it is running."),
                    );
                    return true;
                }
                if self.is_job_on_configured_slug(&slug) {
                    self.sink.push_modal_error(
                        ModalKind::LaunchOptions,
                        format!("Cannot remove `{slug}` while an active job is running on it."),
                    );
                    return true;
                }
                let slug_for_update = slug.clone();
                let updated = AppConfig::update_locked(&self.cfg_path(), move |candidate| {
                    candidate.remove_game(&slug_for_update).ok_or_else(|| {
                        NebulaError::Config(format!(
                            "Game `{slug_for_update}` not found in config."
                        ))
                    })
                });
                let (candidate, removed) = match updated {
                    Ok(pair) => pair,
                    Err(NebulaError::TomlDe(e)) => {
                        self.sink.push_modal_error(
                            ModalKind::LaunchOptions,
                            format!("Cannot save while config.toml is unreadable or invalid: {e}"),
                        );
                        return true;
                    }
                    Err(e) => {
                        self.sink
                            .push_modal_error(ModalKind::LaunchOptions, e.to_string());
                        return true;
                    }
                };
                self.config = candidate;
                self.refresh_local_builds();
                self.sink.push_modal_closed(ModalKind::LaunchOptions);
                self.banner_ok(format!(
                    "Removed `{}` from Nebula (game files on disk were not deleted).",
                    removed.name
                ));
                self.invalidate_update_state_for_slug(&slug);
                self.push_snapshot_and_maybe_cover();
            }
            UiCommand::OpenRunnerSettings => {
                let fresh = match self.load_fresh_config_for_open() {
                    Ok(cfg) => cfg,
                    Err(msg) => {
                        self.banner_err(msg);
                        return true;
                    }
                };
                self.config = fresh;
                self.refresh_local_builds();
                self.push_snapshot_and_maybe_cover();
                self.sink
                    .push_runner_settings(RunnerSettingsDraft::from_config(&self.config));
            }
            UiCommand::SaveRunnerSettings(draft) => {
                let env = match parse_env_lines(&draft.env) {
                    Ok(e) => e,
                    Err(msg) => {
                        self.sink.push_modal_error(ModalKind::RunnerSettings, msg);
                        return true;
                    }
                };
                let max_parallel =
                    match parse_parallel_update_checks(&draft.max_parallel_update_checks) {
                        Ok(n) => n,
                        Err(msg) => {
                            self.sink.push_modal_error(ModalKind::RunnerSettings, msg);
                            return true;
                        }
                    };
                let was_auto = self.config.updates.auto_check_updates;
                let updated = AppConfig::update_locked(&self.cfg_path(), move |candidate| {
                    candidate.runner.umu_path = PathBuf::from(draft.umu_path.trim());
                    candidate.runner.proton_path = draft.proton_path.trim().to_string();
                    candidate.runner.install_root = PathBuf::from(draft.install_root.trim());
                    candidate.runner.env = env;
                    candidate.updates.auto_check_updates = draft.auto_check_updates;
                    candidate.updates.max_parallel_checks = max_parallel;
                    Ok(())
                });
                let candidate = match updated {
                    Ok((cfg, ())) => cfg,
                    Err(NebulaError::TomlDe(e)) => {
                        self.sink.push_modal_error(
                            ModalKind::RunnerSettings,
                            format!("Cannot save while config.toml is unreadable or invalid: {e}"),
                        );
                        return true;
                    }
                    Err(e) => {
                        self.sink.push_modal_error(
                            ModalKind::RunnerSettings,
                            format!("Failed to save runner settings: {e}"),
                        );
                        return true;
                    }
                };
                self.config = candidate;
                self.refresh_local_builds();
                self.sink.push_modal_closed(ModalKind::RunnerSettings);
                self.banner_ok("Saved settings.");
                if !was_auto && self.config.updates.auto_check_updates {
                    self.enqueue_auto_update_checks();
                } else {
                    self.drain_update_queue();
                }
                self.push_snapshot_and_maybe_cover();
            }
            UiCommand::PickPath { target, context } => {
                let sink = self.sink.clone();
                let ev_tx = self.ev_tx.clone();
                let config_dir = self.config_dir.clone();
                tokio::spawn(async move {
                    let is_folder = matches!(
                        target,
                        PickerTarget::InstallDir
                            | PickerTarget::AddDir
                            | PickerTarget::AddPrefix
                            | PickerTarget::LaunchWorkingDir
                            | PickerTarget::LaunchPrefix
                            | PickerTarget::RunnerInstallRoot
                    );
                    let picked = if is_folder {
                        rfd::AsyncFileDialog::new()
                            .pick_folder()
                            .await
                            .map(|h| h.path().to_path_buf())
                    } else {
                        rfd::AsyncFileDialog::new()
                            .pick_file()
                            .await
                            .map(|h| h.path().to_path_buf())
                    };
                    if let Some(path) = picked {
                        let detect_generation = match context {
                            PickContext::AddExisting {
                                generation: Some(generation),
                                ..
                            } => Some(generation),
                            _ => None,
                        };
                        sink.push_picked_path(target, context, path.to_string_lossy().into_owned());
                        if let (Some(source), Some(generation)) =
                            (target.add_detect_source(), detect_generation)
                        {
                            spawn_add_detect(ev_tx, config_dir, source, path, generation);
                        }
                    }
                });
            }
            UiCommand::RequestQuit { force_stop } => {
                if !force_stop && (!self.running_games.is_empty() || self.active_job.is_some()) {
                    // The window may not have processed the latest `has_active_work`
                    // snapshot yet (e.g. close clicked right after Play). Push a fresh
                    // snapshot and ask the UI to show the confirm-close prompt instead
                    // of silently dropping the close click.
                    self.push_snapshot_and_maybe_cover();
                    self.sink.push_confirm_close();
                    return true;
                }
                self.perform_quit().await;
                return false;
            }
        }
        true
    }

    async fn perform_quit(&mut self) {
        // Prevent any new refreshes (including ones from dying games/jobs
        // during the 5s teardown) from starting, while still waiting for
        // any already in-flight refresh to persist its rotated token.
        self.auth_client.begin_shutdown();
        if let Some(h) = self.cover_task.take() {
            h.abort();
        }
        if let Some(h) = self.sync_task.take() {
            h.abort();
        }
        self.update_scheduler.abort_all();
        let mut joins: Vec<JoinHandle<()>> = Vec::new();
        for (_, mut g) in self.running_games.drain() {
            if let Some(tx) = g.stop_tx.take() {
                let _ = tx.send(());
            }
            joins.push(g.join);
        }
        if let Some(mut job) = self.active_job.take() {
            job.progress_task.abort();
            if let Some(tx) = job.cancel_tx.take() {
                let _ = tx.send(());
            }
            joins.push(job.join);
        }
        let _ = tokio::time::timeout(Duration::from_secs(QUIT_SHUTDOWN_TIMEOUT_SECS), async {
            for j in joins {
                let _ = j.await;
            }
        })
        .await;
        let warm_task = self.token_warm_task.take();
        let auth_client = self.auth_client.clone();
        let _ = tokio::time::timeout(Duration::from_secs(QUIT_AUTH_REFRESH_TIMEOUT_SECS), async {
            if let Some(warm) = warm_task {
                let _ = warm.await;
            }
            auth_client.wait_for_inflight_refresh().await;
        })
        .await;
        self.sink.push_quit_ready();
    }

    fn enqueue_auto_update_checks(&mut self) {
        let slugs: Vec<String> = self
            .config
            .games
            .iter()
            .filter(|(s, g)| g.gog_id.is_some() && !self.is_job_on_game(s, g.gog_id.as_deref()))
            .map(|(s, _)| s.clone())
            .collect();
        if slugs.is_empty() {
            return;
        }
        for slug in slugs {
            self.update_scheduler
                .enqueue(slug, UpdatePriority::Low, false);
        }
        self.drain_update_queue();
        self.push_snapshot_and_maybe_cover();
    }

    fn drain_update_queue(&mut self) {
        let max_parallel = self.config.updates.effective_max_parallel_checks();
        while let Some((item, priority)) = self.update_scheduler.pop_next_runnable(max_parallel) {
            // Skip games removed since queueing, or with a job running on them.
            let game = match self.config.games.get(&item.slug) {
                Some(g) if !self.is_job_on_game(&item.slug, g.gog_id.as_deref()) => g.clone(),
                _ => {
                    if let Some(ref mut batch) = self.manual_update_batch {
                        batch.remaining.remove(&item.slug);
                    }
                    self.finish_manual_batch_if_complete();
                    continue;
                }
            };
            let check_id = self.update_scheduler.alloc_check_id();
            let lib_client = self.library_client.clone();
            let auth_client = self.auth_client.clone();
            let auth_path = self.auth_path();
            let ev_tx = self.ev_tx.clone();
            let slug = item.slug.clone();
            let handle = tokio::spawn(async move {
                let result = lib_client
                    .check_update_with_token_provider(&game, || async move {
                        auth_client
                            .ensure_fresh_tokens(&auth_path)
                            .await
                            .ok()
                            .map(|t| t.access_token)
                    })
                    .await
                    .map_err(|e| e.to_string());
                let _ = ev_tx.send(InternalEvent::UpdateCheckFinished {
                    check_id,
                    slug,
                    result,
                });
            });
            self.update_scheduler
                .mark_started(check_id, item.slug, priority, item.manual, handle);
        }
    }

    fn start_existing_game_job(&mut self, slug: String, kind: JobKind) {
        if self.active_job.is_some() {
            self.banner_err("Another download/verify job is already running.");
            return;
        }
        if self.running_games.contains_key(&slug) {
            self.banner_err(format!(
                "Cannot {} `{slug}` while it is running.",
                kind.verb().to_ascii_lowercase()
            ));
            return;
        }
        let Some(game) = self.config.games.get(&slug).cloned() else {
            self.banner_err(format!("Game `{slug}` not found."));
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

        let job_id = self.alloc_job_id();
        let (cancel_tx, cancel_rx) = oneshot::channel();
        let (prog_tx, prog_rx) = watch::channel(DownloadProgress::default());
        let initial_view = JobView::from_progress(
            slug.clone(),
            game.gog_id.clone(),
            game.name.clone(),
            kind,
            &DownloadProgress::default(),
            0,
        );
        let progress_task = spawn_progress_forwarder(
            job_id,
            slug.clone(),
            game.gog_id.clone(),
            game.name.clone(),
            kind,
            prog_rx,
            self.ev_tx.clone(),
        );

        let cfg_clone = self.config.clone();
        let lib_client = self.library_client.clone();
        let auth_client = self.auth_client.clone();
        let auth_path = self.auth_path();
        let slug_clone = slug.clone();
        let ev_tx = self.ev_tx.clone();
        let join = tokio::spawn(async move {
            let mut cancel_rx = cancel_rx;
            let res = async {
                let tokens = tokio::select! {
                    biased;
                    _ = &mut cancel_rx => return Err(NebulaError::Cancelled),
                    res = auth_client.ensure_fresh_tokens(&auth_path) => res?,
                };
                match kind {
                    JobKind::Update => {
                        update_game(
                            &cfg_clone,
                            &slug_clone,
                            &lib_client,
                            &owned_ids,
                            &tokens,
                            Some((&auth_client, Some(auth_path.as_path()))),
                            UpdateOptions::default(),
                            Some(prog_tx),
                            async move {
                                let _ = cancel_rx.await;
                            },
                        )
                        .await
                    }
                    JobKind::Verify => {
                        verify_game(
                            &cfg_clone,
                            &slug_clone,
                            &lib_client,
                            &owned_ids,
                            &tokens,
                            Some((&auth_client, Some(auth_path.as_path()))),
                            ConcurrencyMode::default(),
                            Some(prog_tx),
                            async move {
                                let _ = cancel_rx.await;
                            },
                        )
                        .await
                    }
                    JobKind::Install => unreachable!(),
                }
            }
            .await;
            let _ = ev_tx.send(InternalEvent::JobFinished {
                job_id,
                kind,
                slug: slug_clone,
                outcome: res.into(),
            });
        });

        self.sink.push_job(Some(initial_view.clone()));
        self.active_job = Some(ActiveJobHandle {
            id: job_id,
            slug,
            gog_id: game.gog_id.clone(),
            kind,
            cancel_tx: Some(cancel_tx),
            progress_task,
            join,
            latest_view: initial_view,
        });
        self.push_snapshot_and_maybe_cover();
    }

    fn handle_internal(&mut self, ev: InternalEvent) {
        match ev {
            InternalEvent::LoginFinished(Ok(tokens)) => {
                self.login_in_flight = false;
                self.sink.push_login_busy(false);
                // If a kept library cache belongs to a different GOG user, clear it
                // before starting the fresh sync so the new user never sees another
                // account's library.
                let different_owner = self
                    .library_cache
                    .as_ref()
                    .and_then(|c| c.user_id.as_deref())
                    .is_some_and(|uid| uid != tokens.user_id);
                if different_owner {
                    self.drop_library_cache("previous account's");
                    self.reset_cover();
                }
                self.reload_auth_view();
                self.sink.push_modal_closed(ModalKind::Login);
                self.banner_ok(format!("Signed in as {}.", tokens.username));
                self.push_snapshot_and_maybe_cover();
                let _ = self.start_library_sync();
            }
            InternalEvent::LoginFinished(Err(msg)) => {
                self.login_in_flight = false;
                self.sink.push_login_busy(false);
                self.sink
                    .push_modal_error(ModalKind::Login, format!("Sign-in failed: {msg}"));
            }
            InternalEvent::TokenWarmed => {
                self.token_warm_task = None;
                self.reload_auth_view();
                self.push_snapshot_and_maybe_cover();
            }
            InternalEvent::SyncFinished { generation, result } => {
                if generation != self.sync_gen {
                    // Late result from a sync invalidated by SignOut; ignore.
                    return;
                }
                self.sync_task = None;
                self.syncing_library = false;
                match result {
                    Ok(cache) => {
                        if let Err(e) = save_library_cache_atomic(&self.cache_path(), &cache) {
                            warn!("failed to save library_cache.json: {e}");
                        }
                        let count = cache.games.len();
                        self.library_cache = Some(cache);
                        self.reset_cover();
                        self.banner_ok(format!("Synced {count} owned GOG games."));
                    }
                    Err(msg) => {
                        self.banner_err(format!("Library sync failed: {msg}"));
                    }
                }
                self.push_snapshot_and_maybe_cover();
            }
            InternalEvent::UpdateCheckFinished {
                check_id,
                slug,
                result,
            } => {
                let Some(manual) = self.update_scheduler.complete(&slug, check_id) else {
                    // Late result from a check cancelled by RemoveGame or superseded by a newer check.
                    return;
                };
                if !self.config.games.contains_key(&slug) {
                    self.drain_update_queue();
                    self.push_snapshot_and_maybe_cover();
                    return;
                }
                match &result {
                    Ok(status) => {
                        self.updates
                            .insert(slug.clone(), UpdateCheckRecord::Checked(status.clone()));
                    }
                    Err(err) => {
                        self.updates
                            .insert(slug.clone(), UpdateCheckRecord::Failed(err.clone()));
                    }
                }

                // Batch summary reporting for manual bulk `↑ Updates`
                let mut handled_by_batch = false;
                if let Some(ref mut batch) = self.manual_update_batch {
                    if batch.remaining.remove(&slug) {
                        handled_by_batch = true;
                        batch.completed_count += 1;
                        match &result {
                            Ok(UpdateCheckStatus::UpdateAvailable { .. }) => batch.avail += 1,
                            Err(e) => batch.errs.push(format!("{slug}: {e}")),
                            Ok(_) => {}
                        }
                    }
                }
                self.finish_manual_batch_if_complete();

                // Single-game manual Check Update reports immediately via banner;
                // automatic background checks stay completely silent (badge only).
                if manual && !handled_by_batch {
                    let display = self
                        .config
                        .games
                        .get(&slug)
                        .map(|g| g.name.as_str())
                        .unwrap_or(&slug);
                    match result {
                        Ok(UpdateCheckStatus::UpdateAvailable {
                            latest_version_name,
                            ..
                        }) => self.banner_ok(format!(
                            "Update available for {display}: {latest_version_name}"
                        )),
                        Ok(UpdateCheckStatus::UpToDate { version_name, .. }) => {
                            self.banner_ok(format!("{display} is up to date ({version_name})."))
                        }
                        Ok(UpdateCheckStatus::UnknownLocalBuild {
                            latest_version_name,
                            ..
                        }) => self.banner_ok(format!(
                            "Latest on GOG for {display}: {latest_version_name}"
                        )),
                        Err(e) => {
                            self.banner_err(format!("Update check failed for {display}: {e}"))
                        }
                    }
                }

                self.drain_update_queue();
                self.push_snapshot_and_maybe_cover();
            }
            InternalEvent::LaunchProgress { slug, progress } => {
                if let Some(handle) = self.running_games.get_mut(&slug) {
                    if handle.launch_progress != progress {
                        handle.launch_progress = progress;
                        self.push_snapshot_and_maybe_cover();
                    }
                }
            }
            InternalEvent::GameExited { slug, result } => {
                let handle = self.running_games.remove(&slug);
                let was_stopped = handle.as_ref().is_some_and(|h| h.stop_requested);
                let display = handle.as_ref().map(|h| h.name.as_str()).unwrap_or(&slug);
                match result {
                    Ok(0) => debug!(slug = %slug, "game exited cleanly"),
                    Ok(_) if was_stopped => {
                        debug!(slug = %slug, "game stopped by user");
                        self.banner_ok(format!("Stopped {display}."));
                    }
                    Ok(code) => {
                        self.banner_err(format!("Game `{display}` exited with status {code}."))
                    }
                    Err(e) => self.banner_err(format!("Game `{display}` failed: {e}")),
                }
                self.push_snapshot_and_maybe_cover();
            }
            InternalEvent::JobProgress {
                job_id,
                view,
                update_snapshot,
            } => {
                if let Some(ref mut job) = self.active_job {
                    if job.id != job_id {
                        return;
                    }
                    self.sink.push_job(Some(view.clone()));
                    if update_snapshot {
                        job.latest_view = view;
                        self.push_snapshot_and_maybe_cover();
                    }
                }
            }
            InternalEvent::JobFinished {
                job_id,
                kind,
                slug,
                outcome,
            } => {
                if let Some(job) = self.active_job.take() {
                    if job.id != job_id {
                        self.active_job = Some(job);
                        return;
                    }
                    job.progress_task.abort();
                }
                self.sink.push_job(None);
                match outcome {
                    JobOutcome::Done(summary) => {
                        if let Ok(reloaded) = AppConfig::load_or_init(&self.cfg_path()) {
                            self.config = reloaded;
                        }
                        self.refresh_local_builds();
                        if kind == JobKind::Install {
                            self.tab = TabKind::Installed;
                            self.selected_key = Some(GameKey::Installed(summary.slug.clone()));
                            self.reset_cover();
                        }
                        if matches!(kind, JobKind::Install | JobKind::Update) {
                            self.invalidate_update_state_for_slug(&summary.slug);
                            self.updates.insert(
                                summary.slug.clone(),
                                UpdateCheckRecord::Checked(UpdateCheckStatus::UpToDate {
                                    build_id: summary.build_id.clone(),
                                    version_name: summary.version_name.clone(),
                                }),
                            );
                        }
                        self.banner_ok(format!(
                            "{} `{}` finished ({} downloaded, {} reused).",
                            kind.verb(),
                            summary.name,
                            format_bytes(summary.bytes_downloaded),
                            format_bytes(summary.bytes_reused)
                        ));
                    }
                    JobOutcome::Cancelled => {
                        self.banner_ok(format!("{} `{slug}` cancelled.", kind.verb()));
                    }
                    JobOutcome::Failed(msg) => {
                        self.banner_err(format!("{} `{slug}` failed: {msg}", kind.verb()));
                    }
                }
                self.push_snapshot_and_maybe_cover();
            }
            InternalEvent::CoverReady { generation, cover } => {
                if generation == self.cover_gen {
                    self.sink.push_cover(generation, cover);
                }
            }
            InternalEvent::AutoDetectReady {
                generation,
                result: Ok(detection),
            } => {
                self.sink.push_add_draft(generation, detection);
            }
            InternalEvent::AutoDetectReady {
                result: Err(msg), ..
            } => {
                self.banner_err(msg);
            }
        }
    }

    fn invalidate_update_state_for_slug(&mut self, slug: &str) {
        self.update_scheduler.cancel_slug(slug);
        self.updates.remove(slug);
        if let Some(ref mut batch) = self.manual_update_batch {
            batch.remaining.remove(slug);
        }
        self.finish_manual_batch_if_complete();
        self.drain_update_queue();
    }

    fn start_library_sync(&mut self) -> bool {
        if self.syncing_library {
            return false;
        }
        self.syncing_library = true;
        self.sync_gen = self.sync_gen.wrapping_add(1);
        let generation = self.sync_gen;
        self.push_snapshot_and_maybe_cover();
        let auth_client = self.auth_client.clone();
        let lib_client = self.library_client.clone();
        let auth_path = self.auth_path();
        let ev_tx = self.ev_tx.clone();
        self.sync_task = Some(tokio::spawn(async move {
            let res = async {
                let tokens = auth_client.ensure_fresh_tokens(&auth_path).await?;
                let mut cache = lib_client.sync_library(&tokens.access_token).await?;
                cache.user_id = Some(tokens.user_id.clone());
                Ok::<LibraryCache, NebulaError>(cache)
            }
            .await
            .map_err(|e| e.to_string());
            let _ = ev_tx.send(InternalEvent::SyncFinished {
                generation,
                result: res,
            });
        }));
        true
    }
}

fn spawn_progress_forwarder(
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

        loop {
            tokio::select! {
                changed = rx.changed() => {
                    if changed.is_err() {
                        break;
                    }
                    let snap = rx.borrow_and_update().clone();
                    let now = tokio::time::Instant::now();
                    if snap.phase != DownloadPhase::Downloading {
                        current_bps = 0;
                        speed_anchor_time = now;
                        speed_anchor_bytes = snap.bytes_downloaded;
                    } else {
                        let dt = now.duration_since(speed_anchor_time).as_secs_f64();
                        if dt >= 0.5 {
                            let delta = snap.bytes_downloaded.saturating_sub(speed_anchor_bytes);
                            current_bps = (delta as f64 / dt) as u64;
                            speed_anchor_time = now;
                            speed_anchor_bytes = snap.bytes_downloaded;
                            stall_tick.reset();
                        }
                    }
                    let phase_changed = snap.phase != last_phase;
                    let throttle_ok = last_emit.is_none_or(|prev| {
                        now.duration_since(prev) >= Duration::from_millis(PROGRESS_THROTTLE_MS)
                    });
                    latest_snap = Some(snap.clone());
                    if phase_changed || throttle_ok || snap.phase == DownloadPhase::Completed {
                        last_phase = snap.phase;
                        last_emit = Some(now);
                        let view = JobView::from_progress(
                            slug.clone(),
                            gog_id.clone(),
                            title.clone(),
                            kind,
                            &snap,
                            current_bps,
                        );
                        let pct = view.progress_fraction_milli / 10;
                        let update_snapshot = phase_changed
                            || pct != last_emitted_pct
                            || snap.phase == DownloadPhase::Completed;
                        if update_snapshot {
                            last_emitted_pct = pct;
                        }
                        if ev_tx
                            .send(InternalEvent::JobProgress {
                                job_id,
                                view,
                                update_snapshot,
                            })
                            .is_err()
                        {
                            break;
                        }
                    }
                }
                _ = stall_tick.tick() => {
                    if let Some(ref snap) = latest_snap {
                        let now = tokio::time::Instant::now();
                        let dt = now.duration_since(speed_anchor_time).as_secs_f64();
                        if snap.phase == DownloadPhase::Downloading && dt >= 0.95 {
                            let delta = snap.bytes_downloaded.saturating_sub(speed_anchor_bytes);
                            let new_bps = (delta as f64 / dt) as u64;
                            speed_anchor_time = now;
                            speed_anchor_bytes = snap.bytes_downloaded;
                            if new_bps != current_bps {
                                current_bps = new_bps;
                                last_emit = Some(now);
                                let view = JobView::from_progress(
                                    slug.clone(),
                                    gog_id.clone(),
                                    title.clone(),
                                    kind,
                                    snap,
                                    current_bps,
                                );
                                if ev_tx
                                    .send(InternalEvent::JobProgress {
                                        job_id,
                                        view,
                                        update_snapshot: false,
                                    })
                                    .is_err()
                                {
                                    break;
                                }
                            }
                        }
                    }
                }
            }
        }
    })
}

async fn wait_for_os_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut sigterm = signal(SignalKind::terminate()).ok();
        let mut sigint = signal(SignalKind::interrupt()).ok();
        match (sigterm.as_mut(), sigint.as_mut()) {
            (Some(term), Some(int)) => {
                tokio::select! {
                    _ = term.recv() => {}
                    _ = int.recv() => {}
                }
            }
            (Some(term), None) => {
                let _ = term.recv().await;
            }
            (None, Some(int)) => {
                let _ = int.recv().await;
            }
            (None, None) => {
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

async fn os_shutdown_signal() {
    wait_for_os_signal().await;
    // A second SIGTERM/SIGINT while graceful teardown is running exits immediately.
    tokio::spawn(async {
        wait_for_os_signal().await;
        std::process::exit(130);
    });
}

async fn run_worker_loop(
    config_dir: PathBuf,
    cache_dir: PathBuf,
    sink: Arc<dyn UiSink>,
    cmd_rx: mpsc::UnboundedReceiver<UiCommand>,
) {
    let auth_client = match AuthClient::new() {
        Ok(c) => c,
        Err(e) => {
            warn!("failed to create AuthClient: {e}");
            return;
        }
    };
    let library_client = match LibraryClient::new() {
        Ok(c) => c,
        Err(e) => {
            warn!("failed to create LibraryClient: {e}");
            return;
        }
    };
    run_worker_loop_with_shutdown(
        config_dir,
        cache_dir,
        sink,
        cmd_rx,
        auth_client,
        library_client,
        Duration::from_secs(AUTO_UPDATE_INTERVAL_SECS),
        os_shutdown_signal(),
    )
    .await;
}

#[cfg(test)]
async fn run_worker_loop_with_clients(
    config_dir: PathBuf,
    cache_dir: PathBuf,
    sink: Arc<dyn UiSink>,
    cmd_rx: mpsc::UnboundedReceiver<UiCommand>,
    auth_client: AuthClient,
    library_client: LibraryClient,
    auto_update_interval: Duration,
) {
    run_worker_loop_with_shutdown(
        config_dir,
        cache_dir,
        sink,
        cmd_rx,
        auth_client,
        library_client,
        auto_update_interval,
        std::future::pending(),
    )
    .await;
}

#[allow(clippy::too_many_arguments)]
async fn run_worker_loop_with_shutdown<F: Future<Output = ()>>(
    config_dir: PathBuf,
    cache_dir: PathBuf,
    sink: Arc<dyn UiSink>,
    mut cmd_rx: mpsc::UnboundedReceiver<UiCommand>,
    auth_client: AuthClient,
    library_client: LibraryClient,
    auto_update_interval: Duration,
    shutdown_signal: F,
) {
    tokio::pin!(shutdown_signal);
    let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();
    let cover_http = nebula_core::http::client_builder()
        .connect_timeout(Duration::from_secs(10))
        .timeout(Duration::from_secs(15))
        .user_agent(concat!("gog-nebula-gui/", env!("CARGO_PKG_VERSION")))
        .build()
        .expect("cover HTTP client builder with bundled root certs should not fail");

    let mut state = WorkerState {
        covers_dir: covers_cache_dir(&cache_dir),
        config_dir,
        config: AppConfig::default_for_host(),
        library_cache: None,
        updates: HashMap::new(),
        local_builds: HashMap::new(),
        tab: TabKind::Installed,
        search: String::new(),
        selected_key: None,
        auth_view: AuthView::default(),
        login_in_flight: false,
        syncing_library: false,
        sync_gen: 0,
        sync_task: None,
        update_scheduler: UpdateScheduler::default(),
        manual_update_batch: None,
        running_games: HashMap::new(),
        active_job: None,
        next_job_id: 0,
        token_warm_task: None,
        cover_gen: 0,
        cover_task: None,
        last_cover_key: None,
        auth_client,
        library_client,
        cover_http,
        sink,
        ev_tx,
    };

    let mut auto_update_tick = tokio::time::interval_at(
        tokio::time::Instant::now() + auto_update_interval,
        auto_update_interval,
    );
    auto_update_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        tokio::select! {
            _ = &mut shutdown_signal => {
                info!("received OS shutdown signal; shutting down gracefully");
                state.sink.push_shutting_down();
                state.perform_quit().await;
                break;
            }
            maybe_cmd = cmd_rx.recv() => {
                match maybe_cmd {
                    Some(cmd) => {
                        if !state.handle_command(cmd).await {
                            break;
                        }
                    }
                    None => break,
                }
            }
            maybe_ev = ev_rx.recv() => {
                if let Some(ev) = maybe_ev {
                    state.handle_internal(ev);
                }
            }
            _ = auto_update_tick.tick() => {
                if state.config.updates.auto_check_updates {
                    state.enqueue_auto_update_checks();
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use nebula_core::config::{config_file_path, AppConfig, GameConfig, GameOs};
    use tokio::sync::Notify;

    use crate::covers::DecodedCover;
    use crate::state::{
        AddExistingDraft, BannerMessage, GameKey, JobView, LaunchOptionsDraft, RunnerSettingsDraft,
    };

    use super::*;

    static TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

    fn temp_dir(tag: &str) -> PathBuf {
        let id = TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "nebula_gui_worker_{tag}_{}_{id}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[derive(Default)]
    struct MockSink {
        snapshots: Mutex<Vec<UiSnapshot>>,
        jobs: Mutex<Vec<Option<JobView>>>,
        banners: Mutex<Vec<BannerMessage>>,
        drafts: Mutex<Vec<AddExistingDraft>>,
        launch_options: Mutex<Vec<LaunchOptionsDraft>>,
        runner_settings: Mutex<Vec<RunnerSettingsDraft>>,
        covers: Mutex<Vec<(u64, bool)>>,
        modal_errors: Mutex<Vec<(ModalKind, String)>>,
        modals_closed: Mutex<Vec<ModalKind>>,
        confirm_close_count: Mutex<usize>,
        shutting_down: Mutex<bool>,
        quit_ready: Mutex<bool>,
        notify: Notify,
    }

    impl UiSink for MockSink {
        fn push_snapshot(&self, snapshot: UiSnapshot) {
            self.snapshots.lock().unwrap().push(snapshot);
            self.notify.notify_waiters();
        }
        fn push_cover(&self, generation: u64, cover: Option<DecodedCover>) {
            self.covers
                .lock()
                .unwrap()
                .push((generation, cover.is_some()));
            self.notify.notify_waiters();
        }
        fn push_job(&self, job: Option<JobView>) {
            self.jobs.lock().unwrap().push(job);
            self.notify.notify_waiters();
        }
        fn push_banner(&self, banner: BannerMessage) {
            self.banners.lock().unwrap().push(banner);
            self.notify.notify_waiters();
        }
        fn push_add_draft(&self, _generation: u64, detection: AddDetection) {
            let draft = detection_draft(detection);
            self.drafts.lock().unwrap().push(draft);
            self.notify.notify_waiters();
        }
        fn push_launch_options(&self, draft: LaunchOptionsDraft) {
            self.launch_options.lock().unwrap().push(draft);
            self.notify.notify_waiters();
        }
        fn push_runner_settings(&self, draft: RunnerSettingsDraft) {
            self.runner_settings.lock().unwrap().push(draft);
            self.notify.notify_waiters();
        }
        fn push_picked_path(&self, _target: PickerTarget, _context: PickContext, _path: String) {
            self.notify.notify_waiters();
        }
        fn push_modal_error(&self, modal: ModalKind, message: String) {
            if !message.is_empty() {
                self.modal_errors.lock().unwrap().push((modal, message));
            }
            self.notify.notify_waiters();
        }
        fn push_modal_closed(&self, modal: ModalKind) {
            self.modals_closed.lock().unwrap().push(modal);
            self.notify.notify_waiters();
        }
        fn push_login_busy(&self, _busy: bool) {
            self.notify.notify_waiters();
        }
        fn push_confirm_close(&self) {
            *self.confirm_close_count.lock().unwrap() += 1;
            self.notify.notify_waiters();
        }
        fn push_shutting_down(&self) {
            *self.shutting_down.lock().unwrap() = true;
            self.notify.notify_waiters();
        }
        fn push_quit_ready(&self) {
            *self.quit_ready.lock().unwrap() = true;
            self.notify.notify_waiters();
        }
    }

    async fn wait_until<F: Fn() -> bool>(sink: &MockSink, pred: F) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while !pred() {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            assert!(
                !remaining.is_zero(),
                "timed out waiting for worker condition"
            );
            let _ = tokio::time::timeout(Duration::from_millis(50), sink.notify.notified()).await;
        }
    }

    #[tokio::test]
    async fn test_worker_add_existing_autodetects_validates_and_saves_and_removes() {
        let cfg_dir = temp_dir("add_remove");
        let cache_dir = cfg_dir.join("cache");
        let prefix = cfg_dir.join("prefix-bg3");
        let install_dir = prefix.join("drive_c/Games/BG3");
        let bin_dir = install_dir.join("bin");
        std::fs::create_dir_all(&bin_dir).unwrap();
        let exe = bin_dir.join("bg3_dx11.exe");
        std::fs::write(&exe, b"stub").unwrap();
        std::fs::write(
            install_dir.join("goggame-1456460669.info"),
            r#"{"gameId":"1456460669","rootGameId":"1456460669","name":"Baldur's Gate 3","playTasks":[{"category":"game","isPrimary":true,"path":"bin/bg3_dx11.exe","workingDir":"bin","type":"FileTask"}]}"#,
        )
        .unwrap();

        sign_in_owning(&cfg_dir, &[1456460669]);
        let mut init_cfg = AppConfig::default_for_host();
        init_cfg.games.clear();
        init_cfg.updates.auto_check_updates = false;
        init_cfg.save_atomic(&config_file_path(&cfg_dir)).unwrap();

        let sink = Arc::new(MockSink::default());
        let tx = spawn_worker(cfg_dir.clone(), cache_dir, sink.clone());
        tx.send(UiCommand::Init).unwrap();
        wait_until(&sink, || !sink.snapshots.lock().unwrap().is_empty()).await;

        tx.send(UiCommand::DetectExistingDir {
            generation: 1,
            path: install_dir.clone(),
        })
        .unwrap();
        wait_until(&sink, || !sink.drafts.lock().unwrap().is_empty()).await;
        let draft = sink.drafts.lock().unwrap().last().unwrap().clone();
        assert_eq!(draft.name, "Baldur's Gate 3");
        assert_eq!(draft.slug, "baldurs-gate-3");
        assert_eq!(draft.prefix, prefix.to_string_lossy());

        tx.send(UiCommand::SaveAddedGame(draft)).unwrap();
        wait_until(&sink, || {
            AppConfig::load_or_init(&config_file_path(&cfg_dir))
                .ok()
                .and_then(|c| c.games.get("baldurs-gate-3").cloned())
                .is_some()
        })
        .await;

        tx.send(UiCommand::RemoveGame {
            slug: "baldurs-gate-3".into(),
        })
        .unwrap();
        wait_until(&sink, || {
            AppConfig::load_or_init(&config_file_path(&cfg_dir))
                .ok()
                .map(|c| !c.games.contains_key("baldurs-gate-3"))
                .unwrap_or(false)
        })
        .await;
        assert!(
            exe.is_file(),
            "Remove from Nebula must never delete game files"
        );

        tx.send(UiCommand::RequestQuit { force_stop: true })
            .unwrap();
        wait_until(&sink, || *sink.quit_ready.lock().unwrap()).await;
        let _ = std::fs::remove_dir_all(&cfg_dir);
    }

    #[tokio::test]
    async fn test_worker_rapid_selection_discards_stale_cover_generation_and_guards_launch() {
        let cfg_dir = temp_dir("guards_and_quit");
        let cache_dir = cfg_dir.join("cache");
        let script = cfg_dir.join("sleep_game.sh");
        std::fs::write(&script, "#!/bin/sh\nsleep 30\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        }

        let mut cfg = AppConfig::default_for_host();
        cfg.games.clear();
        cfg.updates.auto_check_updates = false;
        cfg.add_game(
            "g1".into(),
            GameConfig {
                name: "Game One".into(),
                gog_id: Some("1001".into()),
                os: GameOs::Linux,
                exe: script.clone(),
                prefix: PathBuf::new(),
                install_dir: Some(cfg_dir.clone()),
                working_dir: None,
                args: vec![],
                env: BTreeMap::new(),
            },
        );
        cfg.add_game(
            "g2".into(),
            GameConfig {
                name: "Game Two".into(),
                gog_id: Some("1002".into()),
                os: GameOs::Linux,
                exe: script,
                prefix: PathBuf::new(),
                install_dir: Some(cfg_dir.clone()),
                working_dir: None,
                args: vec![],
                env: BTreeMap::new(),
            },
        );
        cfg.save_atomic(&config_file_path(&cfg_dir)).unwrap();

        let sink = Arc::new(MockSink::default());
        let tx = spawn_worker(cfg_dir.clone(), cache_dir, sink.clone());
        tx.send(UiCommand::Init).unwrap();
        wait_until(&sink, || !sink.snapshots.lock().unwrap().is_empty()).await;

        tx.send(UiCommand::SelectGame(GameKey::Installed("g1".into())))
            .unwrap();
        tx.send(UiCommand::SelectGame(GameKey::Installed("g2".into())))
            .unwrap();
        tx.send(UiCommand::SelectGame(GameKey::Installed("g1".into())))
            .unwrap();

        tx.send(UiCommand::LaunchGame {
            slug: "g1".into(),
            offline: true,
        })
        .unwrap();
        wait_until(&sink, || {
            sink.snapshots
                .lock()
                .unwrap()
                .last()
                .is_some_and(|s| s.has_active_work)
        })
        .await;

        tx.send(UiCommand::RemoveGame { slug: "g1".into() })
            .unwrap();
        wait_until(&sink, || {
            sink.modal_errors
                .lock()
                .unwrap()
                .iter()
                .any(|(m, msg)| *m == ModalKind::LaunchOptions && msg.contains("running"))
        })
        .await;

        tx.send(UiCommand::LaunchGame {
            slug: "g2".into(),
            offline: true,
        })
        .unwrap();
        wait_until(&sink, || {
            sink.snapshots
                .lock()
                .unwrap()
                .last()
                .is_some_and(|s| s.footer_status.contains("2 games running"))
        })
        .await;

        // Verify cover generations strictly advanced across rapid switches
        let gens: Vec<u64> = sink
            .covers
            .lock()
            .unwrap()
            .iter()
            .map(|(g, _)| *g)
            .collect();
        assert!(
            gens.windows(2).all(|w| w[1] >= w[0]),
            "stale cover gen pushed: {gens:?}"
        );

        tx.send(UiCommand::RequestQuit { force_stop: true })
            .unwrap();
        wait_until(&sink, || *sink.quit_ready.lock().unwrap()).await;
        let _ = std::fs::remove_dir_all(&cfg_dir);
    }

    #[tokio::test]
    async fn test_worker_modal_errors_stay_inline_and_only_close_on_valid_save() {
        let cfg_dir = temp_dir("modal_errors");
        let cache_dir = cfg_dir.join("cache");
        let exe = cfg_dir.join("game.sh");
        std::fs::write(&exe, "#!/bin/sh\n").unwrap();
        let mut init_cfg = AppConfig::default_for_host();
        init_cfg.games.clear();
        init_cfg.updates.auto_check_updates = false;
        init_cfg.save_atomic(&config_file_path(&cfg_dir)).unwrap();

        let sink = Arc::new(MockSink::default());
        let tx = spawn_worker(cfg_dir.clone(), cache_dir, sink.clone());
        tx.send(UiCommand::Init).unwrap();
        wait_until(&sink, || !sink.snapshots.lock().unwrap().is_empty()).await;

        // 1. Invalid login code -> emits inline Login modal error, does NOT close Login modal
        tx.send(UiCommand::SubmitLoginCode("not-a-valid-code!!!".into()))
            .unwrap();
        wait_until(&sink, || {
            sink.modal_errors
                .lock()
                .unwrap()
                .iter()
                .any(|(m, _)| *m == ModalKind::Login)
        })
        .await;
        assert!(!sink
            .modals_closed
            .lock()
            .unwrap()
            .contains(&ModalKind::Login));

        // 2. Malformed env line in RunnerSettings -> emits inline RunnerSettings error, does NOT close modal
        tx.send(UiCommand::SaveRunnerSettings(RunnerSettingsDraft {
            umu_path: "/usr/bin/true".into(),
            proton_path: "GE-Proton".into(),
            install_root: cfg_dir.to_string_lossy().into_owned(),
            env: "BAD_LINE_WITHOUT_EQUALS".into(),
            auto_check_updates: true,
            max_parallel_update_checks: "4".into(),
        }))
        .unwrap();
        wait_until(&sink, || {
            sink.modal_errors
                .lock()
                .unwrap()
                .iter()
                .any(|(m, _)| *m == ModalKind::RunnerSettings)
        })
        .await;
        assert!(!sink
            .modals_closed
            .lock()
            .unwrap()
            .contains(&ModalKind::RunnerSettings));

        // 3. Valid RunnerSettings -> closes RunnerSettings modal
        tx.send(UiCommand::SaveRunnerSettings(RunnerSettingsDraft {
            umu_path: "/usr/bin/true".into(),
            proton_path: "GE-Proton".into(),
            install_root: cfg_dir.to_string_lossy().into_owned(),
            env: "DXVK_HUD=fps".into(),
            auto_check_updates: false,
            max_parallel_update_checks: "6".into(),
        }))
        .unwrap();
        wait_until(&sink, || {
            sink.modals_closed
                .lock()
                .unwrap()
                .contains(&ModalKind::RunnerSettings)
        })
        .await;

        // 4. Invalid AddExisting (an owned GOG game whose exe is missing) -> passes the
        // GOG/ownership check, then emits the inline exe error, does NOT close the
        // modal and doesn't touch config.toml
        let owned = cfg_dir.join("owned");
        std::fs::create_dir_all(&owned).unwrap();
        std::fs::write(
            owned.join("goggame-1207658924.info"),
            r#"{"gameId":"1207658924","rootGameId":"1207658924","name":"Unreal Gold"}"#,
        )
        .unwrap();
        sign_in_owning(&cfg_dir, &[1207658924]);
        let before = std::fs::read_to_string(config_file_path(&cfg_dir)).unwrap();
        tx.send(UiCommand::SaveAddedGame(AddExistingDraft {
            dir: owned.to_string_lossy().into_owned(),
            slug: "bad".into(),
            name: "Bad".into(),
            os: GameOs::Linux,
            exe: owned.join("nope.sh").to_string_lossy().into_owned(),
            ..AddExistingDraft::default()
        }))
        .unwrap();
        wait_until(&sink, || {
            sink.modal_errors.lock().unwrap().iter().any(|(m, msg)| {
                *m == ModalKind::AddExisting && msg.contains("invalid path for `exe`")
            })
        })
        .await;
        assert!(!sink
            .modals_closed
            .lock()
            .unwrap()
            .contains(&ModalKind::AddExisting));
        assert_eq!(
            std::fs::read_to_string(config_file_path(&cfg_dir)).unwrap(),
            before
        );

        tx.send(UiCommand::RequestQuit { force_stop: true })
            .unwrap();
        wait_until(&sink, || *sink.quit_ready.lock().unwrap()).await;
        let _ = std::fs::remove_dir_all(&cfg_dir);
    }

    #[tokio::test(start_paused = true)]
    async fn test_progress_forwarder_throttles_internal_events_to_integer_percent_changes() {
        let (prog_tx, prog_rx) = watch::channel(DownloadProgress::default());
        let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();

        let _handle = spawn_progress_forwarder(
            7,
            "bg3".into(),
            Some("1456460669".into()),
            "Baldur's Gate 3".into(),
            JobKind::Update,
            prog_rx,
            ev_tx,
        );
        tokio::task::yield_now().await;

        // Send 5 updates all within 10% (100..104 out of 1000) spaced >100ms apart:
        // only ONE snapshot-updating JobProgress should be emitted for 10%!
        for bytes in [100u64, 101, 102, 103, 104] {
            prog_tx
                .send(DownloadProgress {
                    phase: DownloadPhase::Downloading,
                    bytes_downloaded: bytes,
                    bytes_to_download: 1000,
                    ..DownloadProgress::default()
                })
                .unwrap();
            tokio::task::yield_now().await;
            tokio::time::advance(Duration::from_millis(115)).await;
            tokio::task::yield_now().await;
        }
        // Now advance to 11% (112/1000) -> emits a second snapshot-updating JobProgress
        prog_tx
            .send(DownloadProgress {
                phase: DownloadPhase::Downloading,
                bytes_downloaded: 112,
                bytes_to_download: 1000,
                ..DownloadProgress::default()
            })
            .unwrap();
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_millis(150)).await;
        tokio::task::yield_now().await;
        drop(prog_tx);

        let mut events = Vec::new();
        while let Ok(ev) = ev_rx.try_recv() {
            if let InternalEvent::JobProgress {
                job_id,
                view,
                update_snapshot,
            } = ev
            {
                assert_eq!(job_id, 7);
                if update_snapshot {
                    events.push(view.progress_fraction_milli / 10);
                }
            }
        }
        assert_eq!(
            events,
            vec![10, 11],
            "expected one snapshot-updating JobProgress event per integer percent, got: {events:?}"
        );
    }

    #[tokio::test]
    async fn test_worker_launch_emits_launch_progress_and_transitions_to_running() {
        use std::os::unix::fs::PermissionsExt;

        let cfg_dir = temp_dir("launch_progress_worker");
        let cache_dir = cfg_dir.join("cache");
        let script = cfg_dir.join("slow_linux_game.sh");
        std::fs::write(&script, "#!/bin/sh\nsleep 0.8\n").unwrap();
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();

        let mut cfg = AppConfig::default_for_host();
        cfg.games.clear();
        cfg.add_game(
            "demo".into(),
            GameConfig {
                name: "Demo Linux Game".into(),
                gog_id: None,
                os: GameOs::Linux,
                exe: script,
                prefix: PathBuf::new(),
                install_dir: Some(cfg_dir.clone()),
                working_dir: Some(cfg_dir.clone()),
                args: Vec::new(),
                env: std::collections::BTreeMap::new(),
            },
        );
        cfg.save_atomic(&config_file_path(&cfg_dir)).unwrap();

        let sink = Arc::new(MockSink::default());
        let tx = spawn_worker(cfg_dir.clone(), cache_dir, sink.clone());
        tx.send(UiCommand::Init).unwrap();
        wait_until(&sink, || !sink.snapshots.lock().unwrap().is_empty()).await;

        tx.send(UiCommand::LaunchGame {
            slug: "demo".into(),
            offline: true,
        })
        .unwrap();

        // Wait until the game transitions through launching into Running
        wait_until(&sink, || {
            sink.snapshots.lock().unwrap().iter().any(|s| {
                s.detail
                    .as_ref()
                    .is_some_and(|d| d.is_running && !d.is_launching)
            })
        })
        .await;

        let saw_launching = sink.snapshots.lock().unwrap().iter().any(|s| {
            s.detail
                .as_ref()
                .is_some_and(|d| d.is_running && d.is_launching && d.launch_progress_milli > 0)
        });
        assert!(
            saw_launching,
            "expected at least one launching snapshot before Running"
        );

        tx.send(UiCommand::StopGame {
            slug: "demo".into(),
        })
        .unwrap();
        wait_until(&sink, || {
            sink.snapshots
                .lock()
                .unwrap()
                .last()
                .and_then(|s| s.detail.as_ref())
                .is_some_and(|d| !d.is_running && !d.is_launching)
        })
        .await;

        // Stopping a game must NOT produce a red error banner ("exited with status 130")
        let banners = sink.banners.lock().unwrap().clone();
        assert!(
            !banners.iter().any(|b| b.is_error),
            "user-initiated StopGame must not show an error banner: {banners:?}"
        );
        assert!(
            banners.iter().any(|b| b.text.contains("Stopped")),
            "expected neutral Stopped banner, got: {banners:?}"
        );

        tx.send(UiCommand::RequestQuit { force_stop: true })
            .unwrap();
        wait_until(&sink, || *sink.quit_ready.lock().unwrap()).await;
        let _ = std::fs::remove_dir_all(&cfg_dir);
    }

    #[tokio::test]
    async fn test_update_scheduler_priority_promotion_concurrency_limit_and_express_slot() {
        let mut sched = UpdateScheduler::default();
        sched.enqueue("g1".into(), UpdatePriority::Low, false);
        sched.enqueue("g2".into(), UpdatePriority::Low, false);
        sched.enqueue("g3".into(), UpdatePriority::Low, false);

        // Max parallel = 2 -> only g1 and g2 can start
        let (i1, p1) = sched.pop_next_runnable(2).unwrap();
        let id1 = sched.alloc_check_id();
        assert_eq!((i1.slug.as_str(), p1), ("g1", UpdatePriority::Low));
        sched.mark_started(id1, i1.slug, p1, i1.manual, tokio::spawn(async {}));

        let (i2, p2) = sched.pop_next_runnable(2).unwrap();
        let id2 = sched.alloc_check_id();
        assert_eq!((i2.slug.as_str(), p2), ("g2", UpdatePriority::Low));
        sched.mark_started(id2, i2.slug, p2, i2.manual, tokio::spawn(async {}));

        // 3rd low-priority item must wait while 2 slots are full
        assert!(sched.pop_next_runnable(2).is_none());

        // Manually requesting g3 promotes it from low_queue to high_queue and grants 1 express slot
        sched.enqueue("g3".into(), UpdatePriority::High, true);
        let (i3, p3) = sched.pop_next_runnable(2).unwrap();
        let id3 = sched.alloc_check_id();
        assert_eq!(
            (i3.slug.as_str(), p3, i3.manual),
            ("g3", UpdatePriority::High, true)
        );
        sched.mark_started(id3, i3.slug, p3, i3.manual, tokio::spawn(async {}));

        // Stale check_id must be ignored and must not decrement active count
        assert_eq!(sched.complete("g1", id1 + 999), None);
        assert!(sched.in_flight.contains_key("g1"));

        // Clicking manual on already in-flight g1 upgrades its manual flag without duplicating
        sched.enqueue("g1".into(), UpdatePriority::High, true);
        assert_eq!(sched.complete("g1", id1), Some(true));
        assert_eq!(sched.complete("g2", id2), Some(false));
        assert_eq!(sched.complete("g3", id3), Some(true));
        assert!(!sched.is_busy());
    }

    #[tokio::test]
    async fn test_play_online_while_signed_out_shows_no_cli_hint() {
        let cfg_dir = temp_dir("play_signed_out");
        let cache_dir = cfg_dir.join("cache");
        let script = cfg_dir.join("game.sh");
        std::fs::write(&script, "#!/bin/sh\nexit 0\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        let mut cfg = AppConfig::default_for_host();
        cfg.games.clear();
        cfg.updates.auto_check_updates = false;
        cfg.add_game(
            "g1".into(),
            GameConfig {
                name: "Game One".into(),
                gog_id: Some("1207658924".into()),
                os: GameOs::Linux,
                exe: script,
                prefix: PathBuf::new(),
                install_dir: Some(cfg_dir.clone()),
                working_dir: None,
                args: vec![],
                env: BTreeMap::new(),
            },
        );
        cfg.save_atomic(&config_file_path(&cfg_dir)).unwrap();

        // No auth.json: Play (online) needs a GOG sign-in.
        let sink = Arc::new(MockSink::default());
        let tx = spawn_worker(cfg_dir.clone(), cache_dir, sink.clone());
        tx.send(UiCommand::Init).unwrap();
        tx.send(UiCommand::LaunchGame {
            slug: "g1".into(),
            offline: false,
        })
        .unwrap();
        wait_until(&sink, || {
            sink.banners
                .lock()
                .unwrap()
                .iter()
                .any(|b| b.is_error && b.text.contains("failed"))
        })
        .await;
        let banner = sink
            .banners
            .lock()
            .unwrap()
            .iter()
            .find(|b| b.is_error && b.text.contains("failed"))
            .cloned()
            .unwrap();
        assert!(!banner.text.contains("gog-nebula"), "{}", banner.text);
        assert!(banner.text.contains("not signed in"), "{}", banner.text);

        tx.send(UiCommand::RequestQuit { force_stop: true })
            .unwrap();
        wait_until(&sink, || *sink.quit_ready.lock().unwrap()).await;
        let _ = std::fs::remove_dir_all(&cfg_dir);
    }

    #[tokio::test]
    async fn test_update_check_failure_shows_no_gog_id_or_cli_hint() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let cfg_dir = temp_dir("update_fail_text");
        let cache_dir = cfg_dir.join("cache");
        let exe = cfg_dir.join("game.exe");
        std::fs::write(&exe, b"pe").unwrap();
        let mut cfg = AppConfig::default_for_host();
        cfg.games.clear();
        cfg.updates.auto_check_updates = false;
        cfg.add_game(
            "g1".into(),
            GameConfig {
                name: "Game One".into(),
                gog_id: Some("1207658924".into()),
                os: GameOs::Windows,
                exe,
                prefix: cfg_dir.clone(),
                install_dir: Some(cfg_dir.clone()),
                working_dir: None,
                args: vec![],
                env: BTreeMap::new(),
            },
        );
        cfg.save_atomic(&config_file_path(&cfg_dir)).unwrap();

        // GOG has no public Gen 2 build for the game: BuildNotFound.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mock_srv = tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut buf = [0u8; 2048];
                    let _ = stream.read(&mut buf).await;
                    let body = r#"{"items":[]}"#;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                });
            }
        });
        let base = format!("http://{addr}");
        let sink = Arc::new(MockSink::default());
        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
        let worker_task = tokio::spawn(run_worker_loop_with_clients(
            cfg_dir.clone(),
            cache_dir,
            sink.clone(),
            cmd_rx,
            AuthClient::with_base_urls(base.clone(), base.clone()).unwrap(),
            LibraryClient::with_base_urls(base.clone(), base.clone(), base.clone()).unwrap(),
            Duration::from_secs(3600),
        ));
        cmd_tx.send(UiCommand::Init).unwrap();
        cmd_tx
            .send(UiCommand::SelectGame(GameKey::Installed("g1".into())))
            .unwrap();
        cmd_tx
            .send(UiCommand::CheckUpdatesOne("g1".into()))
            .unwrap();
        wait_until(&sink, || {
            sink.snapshots
                .lock()
                .unwrap()
                .last()
                .is_some_and(|s| s.detail.as_ref().is_some_and(|d| d.update_failed))
        })
        .await;

        let label = sink
            .snapshots
            .lock()
            .unwrap()
            .last()
            .unwrap()
            .detail
            .clone()
            .unwrap()
            .update_label;
        let banners: Vec<String> = sink
            .banners
            .lock()
            .unwrap()
            .iter()
            .map(|b| b.text.clone())
            .collect();
        for text in std::iter::once(&label).chain(&banners) {
            assert!(!text.contains("1207658924"), "shows the GOG ID: {text}");
            assert!(!text.contains("gog-nebula"), "shows a CLI hint: {text}");
        }
        assert!(label.starts_with("Update check failed: "), "{label}");

        cmd_tx
            .send(UiCommand::RequestQuit { force_stop: true })
            .unwrap();
        wait_until(&sink, || *sink.quit_ready.lock().unwrap()).await;
        let _ = worker_task.await;
        mock_srv.abort();
        let _ = std::fs::remove_dir_all(&cfg_dir);
    }

    #[tokio::test]
    async fn test_worker_auto_updates_respect_max_parallel_prioritize_manual_and_fail_silently() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;
        use tokio::sync::Notify;

        let cfg_dir = temp_dir("auto_updates_priority");
        let cache_dir = cfg_dir.join("cache");
        let exe = cfg_dir.join("game.exe");
        std::fs::write(&exe, b"pe").unwrap();

        let mut cfg = AppConfig::default_for_host();
        cfg.games.clear();
        cfg.updates.auto_check_updates = true;
        cfg.updates.max_parallel_checks = 1;
        for (slug, id) in [("g1", "1001"), ("g2", "1002"), ("g3", "1003")] {
            cfg.add_game(
                slug.into(),
                GameConfig {
                    name: format!("Game {slug}"),
                    gog_id: Some(id.into()),
                    os: GameOs::Windows,
                    exe: exe.clone(),
                    prefix: cfg_dir.clone(),
                    install_dir: Some(cfg_dir.clone()),
                    working_dir: None,
                    args: vec![],
                    env: BTreeMap::new(),
                },
            );
        }
        cfg.save_atomic(&config_file_path(&cfg_dir)).unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let g1_started = Arc::new(Notify::new());
        let g1_release = Arc::new(Notify::new());
        let request_order: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));

        let g1_started_srv = g1_started.clone();
        let g1_release_srv = g1_release.clone();
        let order_srv = request_order.clone();
        let mock_srv = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let g1_started_c = g1_started_srv.clone();
                let g1_release_c = g1_release_srv.clone();
                let order_c = order_srv.clone();
                tokio::spawn(async move {
                    let mut buf = [0u8; 2048];
                    let n = stream.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]).to_string();
                    let path_id = if req.contains("/1001/") {
                        "1001"
                    } else if req.contains("/1002/") {
                        "1002"
                    } else if req.contains("/1003/") {
                        "1003"
                    } else {
                        "other"
                    };
                    order_c.lock().unwrap().push(path_id.to_string());

                    if path_id == "1001" {
                        g1_started_c.notify_one();
                        g1_release_c.notified().await;
                    }

                    let (status, body) = if path_id == "1002" {
                        (
                            "500 Internal Server Error",
                            r#"{"error":"boom"}"#.to_string(),
                        )
                    } else {
                        (
                            "200 OK",
                            format!(
                                r#"{{"items":[{{"build_id":"b99","product_id":"{path_id}","version_name":"v2.0","os":"windows","public":true,"generation":2,"link":"https://cdn/meta"}}]}}"#
                            ),
                        )
                    };
                    let resp = format!(
                        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                });
            }
        });

        let base = format!("http://{addr}");
        let auth_client = AuthClient::with_base_urls(base.clone(), base.clone()).unwrap();
        let lib_client =
            LibraryClient::with_base_urls(base.clone(), base.clone(), base.clone()).unwrap();
        let sink = Arc::new(MockSink::default());
        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
        let worker_task = tokio::spawn(run_worker_loop_with_clients(
            cfg_dir.clone(),
            cache_dir,
            sink.clone(),
            cmd_rx,
            auth_client,
            lib_client,
            Duration::from_secs(3600),
        ));

        cmd_tx.send(UiCommand::Init).unwrap();
        // Wait for g1 (first auto-check) to occupy the single background slot
        tokio::time::timeout(Duration::from_secs(3), g1_started.notified())
            .await
            .expect("g1 auto-check did not start");

        // Confirm max_parallel_checks = 1 prevented g2/g3 from starting yet
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(*request_order.lock().unwrap(), vec!["1001".to_string()]);

        // Manually click Check Update on g3: must jump ahead of queued g2 and run immediately
        // even while g1 is still blocked!
        cmd_tx
            .send(UiCommand::CheckUpdatesOne("g3".into()))
            .unwrap();
        wait_until(&sink, || {
            sink.snapshots.lock().unwrap().iter().any(|s| {
                s.rows
                    .iter()
                    .any(|r| r.slug == "g3" && r.status_label != "Installed")
            }) || sink
                .banners
                .lock()
                .unwrap()
                .iter()
                .any(|b| b.text.contains("Game g3"))
        })
        .await;

        // Release g1 so g2 runs afterwards and fails with HTTP 500
        g1_release.notify_one();
        wait_until(&sink, || {
            sink.snapshots.lock().unwrap().last().is_some_and(|s| {
                s.rows.iter().any(|r| {
                    r.slug == "g2" && r.update_failed && r.status_label == "Update check failed"
                })
            })
        })
        .await;

        // Verify g3 ran BEFORE g2
        let order = request_order.lock().unwrap().clone();
        let pos_g3 = order.iter().position(|id| id == "1003").unwrap();
        let pos_g2 = order.iter().position(|id| id == "1002").unwrap();
        assert!(
            pos_g3 < pos_g2,
            "manual g3 check must overtake queued background g2: {order:?}"
        );

        // Verify failed automatic check on g2 produced NO error banner
        let banners = sink.banners.lock().unwrap().clone();
        assert!(
            !banners.iter().any(|b| b.is_error),
            "automatic update failure must not show an error banner: {banners:?}"
        );

        cmd_tx
            .send(UiCommand::RequestQuit { force_stop: true })
            .unwrap();
        wait_until(&sink, || *sink.quit_ready.lock().unwrap()).await;
        let _ = worker_task.await;
        mock_srv.abort();
        let _ = std::fs::remove_dir_all(&cfg_dir);
    }

    #[tokio::test]
    async fn test_worker_corrupt_config_refuses_save_without_wiping_and_preserves_cli_edits() {
        // Part A: Corrupt config.toml must NEVER be overwritten with defaults on save
        let corrupt_dir = temp_dir("corrupt_config_no_wipe");
        let corrupt_path = config_file_path(&corrupt_dir);
        let broken_toml = "[runner]\numu_path = \"/usr/bin/true\"\n[games.mygame\nbroken syntax";
        std::fs::write(&corrupt_path, broken_toml).unwrap();

        let sink = Arc::new(MockSink::default());
        let tx = spawn_worker(corrupt_dir.clone(), corrupt_dir.join("cache"), sink.clone());
        tx.send(UiCommand::Init).unwrap();
        wait_until(&sink, || {
            sink.banners.lock().unwrap().iter().any(|b| b.is_error)
        })
        .await;

        tx.send(UiCommand::SaveRunnerSettings(RunnerSettingsDraft {
            umu_path: "/usr/bin/true".into(),
            proton_path: "GE-Proton".into(),
            install_root: corrupt_dir.to_string_lossy().into_owned(),
            env: String::new(),
            auto_check_updates: true,
            max_parallel_update_checks: "4".into(),
        }))
        .unwrap();
        wait_until(&sink, || {
            sink.modal_errors
                .lock()
                .unwrap()
                .iter()
                .any(|(m, _)| *m == ModalKind::RunnerSettings)
        })
        .await;
        assert_eq!(
            std::fs::read_to_string(&corrupt_path).unwrap(),
            broken_toml,
            "corrupt config.toml must remain untouched when save fails"
        );
        tx.send(UiCommand::RequestQuit { force_stop: true })
            .unwrap();
        wait_until(&sink, || *sink.quit_ready.lock().unwrap()).await;
        let _ = std::fs::remove_dir_all(&corrupt_dir);

        // Part B: GUI save reloads disk config first, preserving external CLI additions
        let cli_dir = temp_dir("preserve_cli_config_edits");
        let cfg_path = config_file_path(&cli_dir);
        let mut initial_cfg = AppConfig::default_for_host();
        initial_cfg.games.clear();
        initial_cfg.updates.auto_check_updates = false;
        initial_cfg.save_atomic(&cfg_path).unwrap();

        let sink2 = Arc::new(MockSink::default());
        let tx2 = spawn_worker(cli_dir.clone(), cli_dir.join("cache"), sink2.clone());
        tx2.send(UiCommand::Init).unwrap();
        wait_until(&sink2, || !sink2.snapshots.lock().unwrap().is_empty()).await;

        // Simulate CLI installing a new game into config.toml while GUI is running
        let exe = cli_dir.join("cli_game.sh");
        std::fs::write(&exe, "#!/bin/sh\n").unwrap();
        let mut disk_cfg = AppConfig::load_or_init(&cfg_path).unwrap();
        disk_cfg.add_game(
            "cli-game".into(),
            GameConfig {
                name: "CLI Installed Game".into(),
                gog_id: Some("9999".into()),
                os: GameOs::Linux,
                exe,
                prefix: PathBuf::new(),
                install_dir: Some(cli_dir.clone()),
                working_dir: None,
                args: vec![],
                env: BTreeMap::new(),
            },
        );
        disk_cfg.save_atomic(&cfg_path).unwrap();

        // Save Runner Settings from the GUI
        tx2.send(UiCommand::SaveRunnerSettings(RunnerSettingsDraft {
            umu_path: "/usr/bin/true".into(),
            proton_path: "GE-Proton-Custom".into(),
            install_root: cli_dir.to_string_lossy().into_owned(),
            env: String::new(),
            auto_check_updates: false,
            max_parallel_update_checks: "6".into(),
        }))
        .unwrap();
        wait_until(&sink2, || {
            sink2
                .modals_closed
                .lock()
                .unwrap()
                .contains(&ModalKind::RunnerSettings)
        })
        .await;

        let reloaded = AppConfig::load_or_init(&cfg_path).unwrap();
        assert_eq!(reloaded.runner.proton_path, "GE-Proton-Custom");
        assert_eq!(reloaded.updates.max_parallel_checks, 6);
        assert!(
            reloaded.get_game("cli-game").is_ok(),
            "GUI save must preserve games added externally via CLI"
        );

        tx2.send(UiCommand::RequestQuit { force_stop: true })
            .unwrap();
        wait_until(&sink2, || *sink2.quit_ready.lock().unwrap()).await;
        let _ = std::fs::remove_dir_all(&cli_dir);
    }

    /// A `WorkerState` with default config and no tasks, for driving
    /// `handle_internal` directly.
    fn bare_state(cfg_dir: &std::path::Path, sink: Arc<MockSink>) -> WorkerState {
        let (ev_tx, _ev_rx) = mpsc::unbounded_channel();
        WorkerState {
            covers_dir: covers_cache_dir(cfg_dir),
            config_dir: cfg_dir.to_path_buf(),
            config: AppConfig::default_for_host(),
            library_cache: None,
            updates: HashMap::new(),
            local_builds: HashMap::new(),
            tab: TabKind::Installed,
            search: String::new(),
            selected_key: None,
            auth_view: AuthView::default(),
            login_in_flight: false,
            syncing_library: false,
            sync_gen: 0,
            sync_task: None,
            update_scheduler: UpdateScheduler::default(),
            manual_update_batch: None,
            running_games: HashMap::new(),
            active_job: None,
            next_job_id: 1,
            token_warm_task: None,
            cover_gen: 0,
            cover_task: None,
            last_cover_key: None,
            auth_client: AuthClient::new().unwrap(),
            library_client: LibraryClient::new().unwrap(),
            cover_http: nebula_core::http::client_builder().build().unwrap(),
            sink,
            ev_tx,
        }
    }

    #[tokio::test]
    async fn test_is_job_on_game_matches_slug_or_same_non_empty_gog_id() {
        let cfg_dir = temp_dir("job_on_game");
        let mut state = bare_state(&cfg_dir, Arc::new(MockSink::default()));
        assert!(!state.is_job_on_game("bg3", Some("1456460669")));
        state.active_job = Some(ActiveJobHandle {
            id: 1,
            slug: "bg3".into(),
            gog_id: Some("1456460669".into()),
            kind: JobKind::Update,
            cancel_tx: None,
            progress_task: tokio::spawn(async {}),
            join: tokio::spawn(async {}),
            latest_view: JobView::from_progress(
                "bg3".into(),
                Some("1456460669".into()),
                "Baldur's Gate 3".into(),
                JobKind::Update,
                &DownloadProgress::default(),
                0,
            ),
        });
        assert!(state.is_job_on_game("bg3", None));
        assert!(state.is_job_on_game("bg3-copy", Some("1456460669")));
        assert!(!state.is_job_on_game("other", Some("42")));
        assert!(!state.is_job_on_game("other", None));
        let _ = std::fs::remove_dir_all(&cfg_dir);
    }

    #[tokio::test]
    async fn test_job_failure_mentioning_cancelled_shows_error_banner() {
        let cfg_dir = temp_dir("job_outcome_banner");
        let sink = Arc::new(MockSink::default());
        let mut state = bare_state(&cfg_dir, sink.clone());

        state.handle_internal(InternalEvent::JobFinished {
            job_id: 1,
            kind: JobKind::Verify,
            slug: "bg3".into(),
            outcome: JobOutcome::Failed("blocking task failed: task 12 was cancelled".into()),
        });
        let last = sink.banners.lock().unwrap().last().cloned().unwrap();
        assert!(
            last.is_error,
            "a failure must show an error banner: {last:?}"
        );
        assert!(last.text.contains("failed"), "{last:?}");

        state.handle_internal(InternalEvent::JobFinished {
            job_id: 2,
            kind: JobKind::Verify,
            slug: "bg3".into(),
            outcome: JobOutcome::from(Err(NebulaError::Cancelled)),
        });
        let last = sink.banners.lock().unwrap().last().cloned().unwrap();
        assert!(!last.is_error, "{last:?}");
        assert_eq!(last.text, "Verifying `bg3` cancelled.");
        let _ = std::fs::remove_dir_all(&cfg_dir);
    }

    #[tokio::test]
    async fn test_worker_drops_late_job_progress_after_job_finished() {
        let cfg_dir = temp_dir("late_job_progress");
        let sink = Arc::new(MockSink::default());
        let (ev_tx, _ev_rx) = mpsc::unbounded_channel();
        let mut state = WorkerState {
            covers_dir: covers_cache_dir(&cfg_dir),
            config_dir: cfg_dir.clone(),
            config: AppConfig::default_for_host(),
            library_cache: None,
            updates: HashMap::new(),
            local_builds: HashMap::new(),
            tab: TabKind::Installed,
            search: String::new(),
            selected_key: None,
            auth_view: AuthView::default(),
            login_in_flight: false,
            syncing_library: false,
            sync_gen: 0,
            sync_task: None,
            update_scheduler: UpdateScheduler::default(),
            manual_update_batch: None,
            running_games: HashMap::new(),
            active_job: None,
            next_job_id: 1,
            token_warm_task: None,
            cover_gen: 0,
            cover_task: None,
            last_cover_key: None,
            auth_client: AuthClient::new().unwrap(),
            library_client: LibraryClient::new().unwrap(),
            cover_http: nebula_core::http::client_builder().build().unwrap(),
            sink: sink.clone(),
            ev_tx,
        };

        let view_done = JobView::from_progress(
            "bg3".into(),
            Some("1456460669".into()),
            "Baldur's Gate 3".into(),
            JobKind::Update,
            &DownloadProgress {
                phase: DownloadPhase::Completed,
                bytes_downloaded: 100,
                bytes_to_download: 100,
                ..DownloadProgress::default()
            },
            0,
        );
        state.active_job = Some(ActiveJobHandle {
            id: 1,
            slug: "bg3".into(),
            gog_id: None,
            kind: JobKind::Update,
            cancel_tx: None,
            progress_task: tokio::spawn(async {}),
            join: tokio::spawn(async {}),
            latest_view: view_done.clone(),
        });

        // Job finishes -> clears panel (push_job(None))
        state.handle_internal(InternalEvent::JobFinished {
            job_id: 1,
            kind: JobKind::Update,
            slug: "bg3".into(),
            outcome: JobOutcome::Cancelled,
        });
        assert!(sink.jobs.lock().unwrap().last().unwrap().is_none());

        // Late 100% progress event arrives afterwards -> must be ignored!
        state.handle_internal(InternalEvent::JobProgress {
            job_id: 1,
            view: view_done,
            update_snapshot: true,
        });
        assert!(
            sink.jobs.lock().unwrap().last().unwrap().is_none(),
            "late JobProgress after JobFinished must not re-open progress panel"
        );
        let _ = std::fs::remove_dir_all(&cfg_dir);
    }

    #[tokio::test]
    async fn test_worker_removing_queued_game_during_update_all_still_emits_summary() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;
        use tokio::sync::Notify;

        let cfg_dir = temp_dir("remove_during_update_all");
        let cache_dir = cfg_dir.join("cache");
        let exe = cfg_dir.join("game.exe");
        std::fs::write(&exe, b"pe").unwrap();

        let mut cfg = AppConfig::default_for_host();
        cfg.games.clear();
        cfg.updates.auto_check_updates = false;
        cfg.updates.max_parallel_checks = 1;
        for (slug, id) in [("g1", "2001"), ("g2", "2002")] {
            cfg.add_game(
                slug.into(),
                GameConfig {
                    name: format!("Game {slug}"),
                    gog_id: Some(id.into()),
                    os: GameOs::Windows,
                    exe: exe.clone(),
                    prefix: cfg_dir.clone(),
                    install_dir: Some(cfg_dir.clone()),
                    working_dir: None,
                    args: vec![],
                    env: BTreeMap::new(),
                },
            );
        }
        cfg.save_atomic(&config_file_path(&cfg_dir)).unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let g1_started = Arc::new(Notify::new());
        let g1_release = Arc::new(Notify::new());
        let g1_started_srv = g1_started.clone();
        let g1_release_srv = g1_release.clone();

        let mock_srv = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let started_c = g1_started_srv.clone();
                let release_c = g1_release_srv.clone();
                tokio::spawn(async move {
                    let mut buf = [0u8; 2048];
                    let n = stream.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]).to_string();
                    let pid = if req.contains("/2001/") {
                        started_c.notify_one();
                        release_c.notified().await;
                        "2001"
                    } else {
                        "2002"
                    };
                    let body = format!(
                        r#"{{"items":[{{"build_id":"b1","product_id":"{pid}","version_name":"v1.0","os":"windows","public":true,"generation":2,"link":"https://cdn/meta"}}]}}"#
                    );
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                });
            }
        });

        let base = format!("http://{addr}");
        let auth_client = AuthClient::with_base_urls(base.clone(), base.clone()).unwrap();
        let lib_client =
            LibraryClient::with_base_urls(base.clone(), base.clone(), base.clone()).unwrap();
        let sink = Arc::new(MockSink::default());
        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
        let worker_task = tokio::spawn(run_worker_loop_with_clients(
            cfg_dir.clone(),
            cache_dir,
            sink.clone(),
            cmd_rx,
            auth_client,
            lib_client,
            Duration::from_secs(3600),
        ));

        cmd_tx.send(UiCommand::Init).unwrap();
        wait_until(&sink, || !sink.snapshots.lock().unwrap().is_empty()).await;

        // Start bulk CheckUpdatesAll -> g1 runs, g2 sits queued
        cmd_tx.send(UiCommand::CheckUpdatesAll).unwrap();
        tokio::time::timeout(Duration::from_secs(3), g1_started.notified())
            .await
            .expect("g1 update check did not start");

        // Remove g2 while it is still queued in the batch
        cmd_tx
            .send(UiCommand::RemoveGame { slug: "g2".into() })
            .unwrap();
        wait_until(&sink, || {
            sink.banners
                .lock()
                .unwrap()
                .iter()
                .any(|b| b.text.contains("Removed"))
        })
        .await;

        // Release g1 -> batch summary must still appear!
        g1_release.notify_one();
        wait_until(&sink, || {
            sink.banners
                .lock()
                .unwrap()
                .iter()
                .any(|b| b.text.contains("All checked games are up to date."))
        })
        .await;

        cmd_tx
            .send(UiCommand::RequestQuit { force_stop: true })
            .unwrap();
        wait_until(&sink, || *sink.quit_ready.lock().unwrap()).await;
        let _ = worker_task.await;
        mock_srv.abort();
        let _ = std::fs::remove_dir_all(&cfg_dir);
    }

    #[tokio::test]
    async fn test_worker_request_quit_waits_for_startup_token_warm_before_quit_ready() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;
        use tokio::sync::Notify;

        let cfg_dir = temp_dir("quit_waits_token_warm");
        let cache_dir = cfg_dir.join("cache");
        let mut cfg = AppConfig::default_for_host();
        cfg.games.clear();
        cfg.updates.auto_check_updates = false;
        cfg.save_atomic(&config_file_path(&cfg_dir)).unwrap();

        let auth_path = auth_file_path(&cfg_dir);
        save_tokens_atomic(
            &auth_path,
            &AuthTokens {
                user_id: "42".into(),
                username: "cantfind".into(),
                access_token: "acc_old".into(),
                refresh_token: "ref_old".into(),
                expires_at: 1,
            },
        )
        .unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let req_started = Arc::new(Notify::new());
        let release_resp = Arc::new(Notify::new());
        let started_srv = req_started.clone();
        let release_srv = release_resp.clone();
        let mock_srv = tokio::spawn(async move {
            if let Ok((mut stream, _)) = listener.accept().await {
                let mut buf = [0u8; 2048];
                let _ = stream.read(&mut buf).await;
                started_srv.notify_one();
                release_srv.notified().await;
                let body = r#"{"access_token":"acc_warm","refresh_token":"ref_warm","expires_in":3600,"user_id":"42"}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            }
        });

        let base = format!("http://{addr}");
        let auth_client = AuthClient::with_base_urls(base.clone(), base.clone()).unwrap();
        let lib_client =
            LibraryClient::with_base_urls(base.clone(), base.clone(), base.clone()).unwrap();
        let sink = Arc::new(MockSink::default());
        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
        let worker_task = tokio::spawn(run_worker_loop_with_clients(
            cfg_dir.clone(),
            cache_dir,
            sink.clone(),
            cmd_rx,
            auth_client,
            lib_client,
            Duration::from_secs(3600),
        ));

        cmd_tx.send(UiCommand::Init).unwrap();
        tokio::time::timeout(Duration::from_secs(3), req_started.notified())
            .await
            .expect("startup token warm refresh did not start");

        // User closes window while startup token refresh is still in flight
        cmd_tx
            .send(UiCommand::RequestQuit { force_stop: false })
            .unwrap();
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert!(
            !*sink.quit_ready.lock().unwrap(),
            "worker must not signal quit_ready while startup token refresh is in flight"
        );

        // Once GOG responds, rotated token is saved and THEN quit_ready fires
        release_resp.notify_one();
        wait_until(&sink, || *sink.quit_ready.lock().unwrap()).await;
        let _ = worker_task.await;
        mock_srv.abort();

        let saved = load_tokens(&auth_path).unwrap();
        assert_eq!(saved.refresh_token, "ref_warm");
        let _ = std::fs::remove_dir_all(&cfg_dir);
    }

    #[tokio::test]
    async fn test_worker_request_quit_waits_for_sync_token_refresh_before_quit_ready() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;
        use tokio::sync::Notify;

        let cfg_dir = temp_dir("quit_waits_sync_refresh");
        let cache_dir = cfg_dir.join("cache");
        let mut cfg = AppConfig::default_for_host();
        cfg.games.clear();
        cfg.updates.auto_check_updates = false;
        cfg.save_atomic(&config_file_path(&cfg_dir)).unwrap();

        let auth_path = auth_file_path(&cfg_dir);
        // Start with a valid token so Init does NOT start token_warm_task
        save_tokens_atomic(
            &auth_path,
            &AuthTokens {
                user_id: "42".into(),
                username: "cantfind".into(),
                access_token: "acc_valid".into(),
                refresh_token: "ref_valid".into(),
                expires_at: current_unix_secs() + 3600,
            },
        )
        .unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let req_started = Arc::new(Notify::new());
        let release_resp = Arc::new(Notify::new());
        let started_srv = req_started.clone();
        let release_srv = release_resp.clone();
        let mock_srv = tokio::spawn(async move {
            if let Ok((mut stream, _)) = listener.accept().await {
                let mut buf = [0u8; 2048];
                let _ = stream.read(&mut buf).await;
                started_srv.notify_one();
                release_srv.notified().await;
                let body = r#"{"access_token":"acc_from_sync","refresh_token":"ref_from_sync","expires_in":3600,"user_id":"42"}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            }
        });

        let base = format!("http://{addr}");
        let auth_client = AuthClient::with_base_urls(base.clone(), base.clone()).unwrap();
        let lib_client =
            LibraryClient::with_base_urls(base.clone(), base.clone(), base.clone()).unwrap();
        let sink = Arc::new(MockSink::default());
        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
        let worker_task = tokio::spawn(run_worker_loop_with_clients(
            cfg_dir.clone(),
            cache_dir,
            sink.clone(),
            cmd_rx,
            auth_client,
            lib_client,
            Duration::from_secs(3600),
        ));

        cmd_tx.send(UiCommand::Init).unwrap();
        wait_until(&sink, || !sink.snapshots.lock().unwrap().is_empty()).await;

        // Now expire auth.json and trigger SyncLibrary (not startup warm-up!)
        save_tokens_atomic(
            &auth_path,
            &AuthTokens {
                user_id: "42".into(),
                username: "cantfind".into(),
                access_token: "acc_exp".into(),
                refresh_token: "ref_exp".into(),
                expires_at: 1,
            },
        )
        .unwrap();
        cmd_tx.send(UiCommand::SyncLibrary).unwrap();
        tokio::time::timeout(Duration::from_secs(3), req_started.notified())
            .await
            .expect("sync token refresh did not start");

        // User quits while SyncLibrary's token refresh is still in flight
        cmd_tx
            .send(UiCommand::RequestQuit { force_stop: false })
            .unwrap();
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert!(
            !*sink.quit_ready.lock().unwrap(),
            "RequestQuit must wait for in-flight SyncLibrary token refresh"
        );

        release_resp.notify_one();
        wait_until(&sink, || *sink.quit_ready.lock().unwrap()).await;
        let _ = worker_task.await;
        mock_srv.abort();

        let saved = load_tokens(&auth_path).unwrap();
        assert_eq!(saved.refresh_token, "ref_from_sync");
        let _ = std::fs::remove_dir_all(&cfg_dir);
    }

    #[tokio::test]
    async fn test_worker_stale_update_result_after_remove_does_not_resurrect_badge_or_slot() {
        let cfg_dir = temp_dir("stale_update_after_remove");
        let sink = Arc::new(MockSink::default());
        let (ev_tx, _ev_rx) = mpsc::unbounded_channel();
        let mut cfg = AppConfig::default_for_host();
        cfg.games.clear();
        let mut state = WorkerState {
            covers_dir: covers_cache_dir(&cfg_dir),
            config_dir: cfg_dir.clone(),
            config: cfg,
            library_cache: None,
            updates: HashMap::new(),
            local_builds: HashMap::new(),
            tab: TabKind::Installed,
            search: String::new(),
            selected_key: None,
            auth_view: AuthView::default(),
            login_in_flight: false,
            syncing_library: false,
            sync_gen: 0,
            sync_task: None,
            update_scheduler: UpdateScheduler::default(),
            manual_update_batch: None,
            running_games: HashMap::new(),
            active_job: None,
            next_job_id: 0,
            token_warm_task: None,
            cover_gen: 0,
            cover_task: None,
            last_cover_key: None,
            auth_client: AuthClient::new().unwrap(),
            library_client: LibraryClient::new().unwrap(),
            cover_http: nebula_core::http::client_builder().build().unwrap(),
            sink,
            ev_tx,
        };

        // Simulate check_id=1 started, then cancelled by RemoveGame
        let id1 = state.update_scheduler.alloc_check_id();
        state.update_scheduler.mark_started(
            id1,
            "removed_game".into(),
            UpdatePriority::Low,
            false,
            tokio::spawn(async {}),
        );
        state.update_scheduler.cancel_slug("removed_game");

        // Late result from check_id=1 arrives -> must NOT resurrect updates map entry
        state.handle_internal(InternalEvent::UpdateCheckFinished {
            check_id: id1,
            slug: "removed_game".into(),
            result: Ok(UpdateCheckStatus::UpdateAvailable {
                installed_build_id: "1".into(),
                latest_build_id: "2".into(),
                latest_version_name: "v2".into(),
            }),
        });
        assert!(
            !state.updates.contains_key("removed_game"),
            "late UpdateCheckFinished for removed game must not resurrect update badge"
        );
        let _ = std::fs::remove_dir_all(&cfg_dir);
    }

    #[tokio::test]
    async fn test_worker_request_quit_while_busy_pushes_confirm_close() {
        let cfg_dir = temp_dir("confirm_close_race");
        let cache_dir = cfg_dir.join("cache");
        let script = cfg_dir.join("sleep_game.sh");
        std::fs::write(&script, "#!/bin/sh\nsleep 30\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        }

        let mut cfg = AppConfig::default_for_host();
        cfg.games.clear();
        cfg.add_game(
            "g1".into(),
            GameConfig {
                name: "Game One".into(),
                gog_id: None,
                os: GameOs::Linux,
                exe: script,
                prefix: PathBuf::new(),
                install_dir: Some(cfg_dir.clone()),
                working_dir: None,
                args: vec![],
                env: BTreeMap::new(),
            },
        );
        cfg.save_atomic(&config_file_path(&cfg_dir)).unwrap();

        let sink = Arc::new(MockSink::default());
        let tx = spawn_worker(cfg_dir.clone(), cache_dir, sink.clone());
        tx.send(UiCommand::Init).unwrap();
        wait_until(&sink, || !sink.snapshots.lock().unwrap().is_empty()).await;

        // Simulate clicking Close right after Play before the UI observes `has_active_work = true`.
        tx.send(UiCommand::LaunchGame {
            slug: "g1".into(),
            offline: true,
        })
        .unwrap();
        tx.send(UiCommand::RequestQuit { force_stop: false })
            .unwrap();

        wait_until(&sink, || *sink.confirm_close_count.lock().unwrap() >= 1).await;
        assert!(
            !*sink.quit_ready.lock().unwrap(),
            "RequestQuit {{ force_stop: false }} must ask UI to confirm instead of quitting"
        );

        // User confirms Stop & Quit -> shuts down cleanly
        tx.send(UiCommand::RequestQuit { force_stop: true })
            .unwrap();
        wait_until(&sink, || *sink.quit_ready.lock().unwrap()).await;
        let _ = std::fs::remove_dir_all(&cfg_dir);
    }

    #[tokio::test]
    async fn test_worker_sign_out_clears_library_cache_and_cancels_inflight_sync() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let cfg_dir = temp_dir("signout_clears_cache");
        let cache_dir = cfg_dir.join("cache");
        let auth_path = auth_file_path(&cfg_dir);
        let cache_path = library_cache_path(&cfg_dir);

        let mut cfg = AppConfig::default_for_host();
        cfg.games.clear();
        cfg.save_atomic(&config_file_path(&cfg_dir)).unwrap();
        save_tokens_atomic(
            &auth_path,
            &AuthTokens {
                user_id: "42".into(),
                username: "acct_a".into(),
                access_token: "tok_a".into(),
                refresh_token: "ref_a".into(),
                expires_at: current_unix_secs() + 3600,
            },
        )
        .unwrap();
        save_library_cache_atomic(
            &cache_path,
            &LibraryCache {
                synced_at: 1,
                user_id: None,
                games: vec![nebula_core::library::OwnedGame {
                    id: 9001,
                    title: "Account A Game".into(),
                    slug: "acct_a_game".into(),
                    image: None,
                    works_on: nebula_core::library::WorksOn {
                        windows: true,
                        mac: false,
                        linux: false,
                    },
                    dlc_count: 0,
                }],
                owned_ids: vec![9001],
            },
        )
        .unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let sync_started = Arc::new(Notify::new());
        let (release_tx, release_rx) = watch::channel(false);
        let started_srv = sync_started.clone();
        let srv = tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let mut buf = [0u8; 4096];
                let n = stream.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]);
                started_srv.notify_one();
                let mut rx = release_rx.clone();
                let _ = rx.wait_for(|&go| go).await;
                let body = if req.contains("/user/data/games") {
                    r#"{"owned":[9001]}"#
                } else {
                    r#"{"totalPages":1,"products":[{"id":9001,"title":"Account A Game","slug":"acct_a_game","worksOn":{"Windows":true}}]}"#
                };
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            }
        });

        let base = format!("http://{addr}");
        let auth_client = AuthClient::with_base_urls(base.clone(), base.clone()).unwrap();
        let lib_client = LibraryClient::with_base_urls(base.clone(), base.clone(), base).unwrap();
        let sink = Arc::new(MockSink::default());
        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
        let worker_task = tokio::spawn(run_worker_loop_with_clients(
            cfg_dir.clone(),
            cache_dir,
            sink.clone(),
            cmd_rx,
            auth_client,
            lib_client,
            Duration::from_secs(3600),
        ));

        cmd_tx.send(UiCommand::Init).unwrap();
        wait_until(&sink, || {
            sink.snapshots
                .lock()
                .unwrap()
                .last()
                .is_some_and(|s| s.library_count == 1)
        })
        .await;

        // Start SyncLibrary, then SignOut while it is in flight.
        cmd_tx.send(UiCommand::SyncLibrary).unwrap();
        tokio::time::timeout(Duration::from_secs(3), sync_started.notified())
            .await
            .expect("sync request did not start");
        cmd_tx
            .send(UiCommand::SignOut {
                remove_library: true,
            })
            .unwrap();
        wait_until(&sink, || {
            sink.snapshots
                .lock()
                .unwrap()
                .last()
                .is_some_and(|s| !s.auth.logged_in && s.library_count == 0 && !s.syncing_library)
        })
        .await;
        assert!(
            !cache_path.exists(),
            "SignOut must delete previous account's library_cache.json"
        );

        // Even after the old server responses are released, cache stays empty.
        let _ = release_tx.send(true);
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert!(!cache_path.exists());
        assert_eq!(
            sink.snapshots.lock().unwrap().last().unwrap().library_count,
            0
        );

        cmd_tx
            .send(UiCommand::RequestQuit { force_stop: true })
            .unwrap();
        wait_until(&sink, || *sink.quit_ready.lock().unwrap()).await;
        let _ = worker_task.await;
        srv.abort();
        let _ = std::fs::remove_dir_all(&cfg_dir);
    }

    #[tokio::test]
    async fn test_worker_save_launch_options_clears_stale_update_badge() {
        let cfg_dir = temp_dir("edit_clears_update_badge");
        let exe = cfg_dir.join("start.sh");
        std::fs::write(&exe, "#!/bin/sh\nexit 0\n").unwrap();

        let mut cfg = AppConfig::default_for_host();
        cfg.games.clear();
        cfg.updates.auto_check_updates = false;
        cfg.add_game(
            "g1".into(),
            GameConfig {
                name: "Game One".into(),
                gog_id: Some("1001".into()),
                os: GameOs::Linux,
                exe: exe.clone(),
                prefix: PathBuf::new(),
                install_dir: Some(cfg_dir.clone()),
                working_dir: None,
                args: vec![],
                env: BTreeMap::new(),
            },
        );
        cfg.save_atomic(&config_file_path(&cfg_dir)).unwrap();

        let sink = Arc::new(MockSink::default());
        let (ev_tx, _ev_rx) = mpsc::unbounded_channel();
        let mut state = WorkerState {
            covers_dir: covers_cache_dir(&cfg_dir),
            config_dir: cfg_dir.clone(),
            config: cfg,
            library_cache: None,
            updates: HashMap::new(),
            local_builds: HashMap::new(),
            tab: TabKind::Installed,
            search: String::new(),
            selected_key: Some(GameKey::Installed("g1".into())),
            auth_view: AuthView::default(),
            login_in_flight: false,
            syncing_library: false,
            sync_gen: 0,
            sync_task: None,
            update_scheduler: UpdateScheduler::default(),
            manual_update_batch: None,
            running_games: HashMap::new(),
            active_job: None,
            next_job_id: 0,
            token_warm_task: None,
            cover_gen: 0,
            cover_task: None,
            last_cover_key: None,
            auth_client: AuthClient::new().unwrap(),
            library_client: LibraryClient::new().unwrap(),
            cover_http: nebula_core::http::client_builder().build().unwrap(),
            sink,
            ev_tx,
        };

        // Seed an update badge and an in-flight check for g1
        state.updates.insert(
            "g1".into(),
            UpdateCheckRecord::Checked(UpdateCheckStatus::UpdateAvailable {
                installed_build_id: "1".into(),
                latest_build_id: "2".into(),
                latest_version_name: "v2".into(),
            }),
        );
        let id1 = state.update_scheduler.alloc_check_id();
        state.update_scheduler.mark_started(
            id1,
            "g1".into(),
            UpdatePriority::Low,
            false,
            tokio::spawn(async {}),
        );

        // Saving Launch Options (exe, dirs, ... may have changed) -> must clear badge and cancel check id1
        state
            .handle_command(UiCommand::SaveLaunchOptions(LaunchOptionsDraft {
                slug: "g1".into(),
                name: "Game One".into(),
                os: GameOs::Linux,
                exe: exe.to_string_lossy().into_owned(),
                prefix: String::new(),
                install_dir: cfg_dir.to_string_lossy().into_owned(),
                working_dir: String::new(),
                args: String::new(),
                env: String::new(),
            }))
            .await;
        assert!(!state.updates.contains_key("g1"));

        // Late result from cancelled check id1 must NOT stamp badge back
        state.handle_internal(InternalEvent::UpdateCheckFinished {
            check_id: id1,
            slug: "g1".into(),
            result: Ok(UpdateCheckStatus::UpdateAvailable {
                installed_build_id: "1".into(),
                latest_build_id: "2".into(),
                latest_version_name: "v2".into(),
            }),
        });
        assert!(!state.updates.contains_key("g1"));

        let _ = std::fs::remove_dir_all(&cfg_dir);
    }

    #[tokio::test]
    async fn test_worker_save_added_game_refuses_a_game_without_gog_metadata() {
        let cfg_dir = temp_dir("add_not_gog");
        let indie = cfg_dir.join("indie");
        std::fs::create_dir_all(&indie).unwrap();
        let indie_exe = indie.join("run.sh");
        std::fs::write(&indie_exe, "#!/bin/sh\n").unwrap();
        let hk = cfg_dir.join("hk");
        std::fs::create_dir_all(&hk).unwrap();
        std::fs::write(
            hk.join("goggame-1207658924.info"),
            r#"{"gameId":"1207658924","rootGameId":"1207658924","name":"Hollow Knight"}"#,
        )
        .unwrap();
        let wrapper = cfg_dir.join("hk.sh");
        std::fs::write(&wrapper, "#!/bin/sh\n").unwrap();
        sign_in_owning(&cfg_dir, &[1207658924]);

        let mut cfg = AppConfig::default_for_host();
        cfg.games.clear();
        cfg.updates.auto_check_updates = false;
        cfg.save_atomic(&config_file_path(&cfg_dir)).unwrap();
        let before = std::fs::read_to_string(config_file_path(&cfg_dir)).unwrap();

        let sink = Arc::new(MockSink::default());
        let tx = spawn_worker(cfg_dir.clone(), cfg_dir.join("cache"), sink.clone());
        tx.send(UiCommand::Init).unwrap();
        wait_until(&sink, || !sink.snapshots.lock().unwrap().is_empty()).await;

        // A typed gog_id doesn't make a folder without metadata a GOG game.
        tx.send(UiCommand::SaveAddedGame(AddExistingDraft {
            dir: indie.to_string_lossy().into_owned(),
            exe: indie_exe.to_string_lossy().into_owned(),
            name: "Indie".into(),
            os: GameOs::Linux,
            ..AddExistingDraft::default()
        }))
        .unwrap();
        wait_until(&sink, || {
            sink.modal_errors.lock().unwrap().iter().any(|(m, msg)| {
                *m == ModalKind::AddExisting
                    && msg.starts_with("This isn't a GOG game: no GOG metadata found")
            })
        })
        .await;
        assert_eq!(
            std::fs::read_to_string(config_file_path(&cfg_dir)).unwrap(),
            before
        );

        // A GOG folder with a wrapper script outside it is a GOG game.
        tx.send(UiCommand::SaveAddedGame(AddExistingDraft {
            dir: hk.to_string_lossy().into_owned(),
            exe: wrapper.to_string_lossy().into_owned(),
            slug: "hollow-knight".into(),
            name: "Hollow Knight".into(),
            os: GameOs::Linux,
            ..AddExistingDraft::default()
        }))
        .unwrap();
        wait_until(&sink, || {
            AppConfig::load_or_init(&config_file_path(&cfg_dir))
                .ok()
                .is_some_and(|c| c.games.contains_key("hollow-knight"))
        })
        .await;

        tx.send(UiCommand::RequestQuit { force_stop: true })
            .unwrap();
        wait_until(&sink, || *sink.quit_ready.lock().unwrap()).await;
        let _ = std::fs::remove_dir_all(&cfg_dir);
    }

    #[tokio::test]
    async fn test_worker_save_added_game_needs_an_owned_game_and_stores_its_detected_gog_id() {
        let cfg_dir = temp_dir("add_owned");
        let game = cfg_dir.join("unreal");
        std::fs::create_dir_all(&game).unwrap();
        std::fs::write(
            game.join("goggame-1207658924.info"),
            r#"{"gameId":"1207658924","rootGameId":"1207658924","name":"Unreal Gold"}"#,
        )
        .unwrap();
        let exe = game.join("start.sh");
        std::fs::write(&exe, "#!/bin/sh\n").unwrap();

        let mut cfg = AppConfig::default_for_host();
        cfg.games.clear();
        cfg.updates.auto_check_updates = false;
        cfg.save_atomic(&config_file_path(&cfg_dir)).unwrap();
        let before = std::fs::read_to_string(config_file_path(&cfg_dir)).unwrap();

        let sink = Arc::new(MockSink::default());
        let tx = spawn_worker(cfg_dir.clone(), cfg_dir.join("cache"), sink.clone());
        tx.send(UiCommand::Init).unwrap();
        wait_until(&sink, || !sink.snapshots.lock().unwrap().is_empty()).await;

        // The form has no GOG ID: Save stores the one its own check finds.
        let draft = AddExistingDraft {
            dir: game.to_string_lossy().into_owned(),
            exe: exe.to_string_lossy().into_owned(),
            slug: "unreal-gold".into(),
            name: "Unreal Gold".into(),
            os: GameOs::Linux,
            ..AddExistingDraft::default()
        };
        let refused = |expected: &'static str| {
            let sink = sink.clone();
            async move {
                wait_until(&sink, || {
                    sink.modal_errors
                        .lock()
                        .unwrap()
                        .iter()
                        .any(|(m, msg)| *m == ModalKind::AddExisting && msg == expected)
                })
                .await;
            }
        };

        tx.send(UiCommand::SaveAddedGame(draft.clone())).unwrap();
        refused("Sign in and sync your GOG library first: use Sign In, then Sync Library.").await;
        sign_in_owning(&cfg_dir, &[1456460669]);
        tx.send(UiCommand::SaveAddedGame(draft.clone())).unwrap();
        refused(
            "`Unreal Gold` isn't in your GOG library. If you bought it recently, use Sync Library and try again.",
        )
        .await;
        assert_eq!(
            std::fs::read_to_string(config_file_path(&cfg_dir)).unwrap(),
            before
        );

        sign_in_owning(&cfg_dir, &[1207658924]);
        tx.send(UiCommand::SaveAddedGame(draft)).unwrap();
        wait_until(&sink, || {
            AppConfig::load_or_init(&config_file_path(&cfg_dir))
                .ok()
                .is_some_and(|c| c.games.contains_key("unreal-gold"))
        })
        .await;
        let saved = AppConfig::load_or_init(&config_file_path(&cfg_dir)).unwrap();
        assert_eq!(
            saved.get_game("unreal-gold").unwrap().gog_id.as_deref(),
            Some("1207658924")
        );

        tx.send(UiCommand::RequestQuit { force_stop: true })
            .unwrap();
        wait_until(&sink, || *sink.quit_ready.lock().unwrap()).await;
        let _ = std::fs::remove_dir_all(&cfg_dir);
    }

    #[tokio::test]
    async fn test_worker_save_added_game_refuses_existing_slug_without_overwriting() {
        let cfg_dir = temp_dir("add_no_overwrite");
        let exe1 = cfg_dir.join("bg3_dx11.exe");
        let exe2 = cfg_dir.join("other.exe");
        std::fs::write(&exe1, b"stub1").unwrap();
        std::fs::write(&exe2, b"stub2").unwrap();
        std::fs::write(
            cfg_dir.join("goggame-1456460669.info"),
            r#"{"gameId":"1456460669","rootGameId":"1456460669","name":"Baldur's Gate 3"}"#,
        )
        .unwrap();
        sign_in_owning(&cfg_dir, &[1456460669]);

        let mut cfg = AppConfig::default_for_host();
        cfg.games.clear();
        cfg.updates.auto_check_updates = false;
        cfg.add_game(
            "bg3".into(),
            GameConfig {
                name: "Baldur's Gate 3".into(),
                gog_id: Some("1456460669".into()),
                os: GameOs::Linux,
                exe: exe1.clone(),
                prefix: PathBuf::new(),
                install_dir: Some(cfg_dir.clone()),
                working_dir: None,
                args: vec!["--skip-launcher".into()],
                env: BTreeMap::new(),
            },
        );
        cfg.save_atomic(&config_file_path(&cfg_dir)).unwrap();

        let sink = Arc::new(MockSink::default());
        let tx = spawn_worker(cfg_dir.clone(), cfg_dir.join("cache"), sink.clone());
        tx.send(UiCommand::Init).unwrap();
        wait_until(&sink, || !sink.snapshots.lock().unwrap().is_empty()).await;

        tx.send(UiCommand::SaveAddedGame(AddExistingDraft {
            dir: cfg_dir.to_string_lossy().into_owned(),
            exe: exe2.to_string_lossy().into_owned(),
            slug: "bg3".into(),
            name: "Overwritten Name".into(),
            os: GameOs::Linux,
            prefix: String::new(),
            working_dir: String::new(),
            args: String::new(),
            detected_summary: String::new(),
        }))
        .unwrap();

        wait_until(&sink, || {
            sink.modal_errors
                .lock()
                .unwrap()
                .iter()
                .any(|(m, msg)| *m == ModalKind::AddExisting && msg.contains("already exists"))
        })
        .await;

        let reloaded = AppConfig::load_or_init(&config_file_path(&cfg_dir)).unwrap();
        let bg3 = reloaded.get_game("bg3").unwrap();
        assert_eq!(bg3.exe, exe1);
        assert_eq!(bg3.args, vec!["--skip-launcher".to_string()]);

        tx.send(UiCommand::RequestQuit { force_stop: true })
            .unwrap();
        wait_until(&sink, || *sink.quit_ready.lock().unwrap()).await;
        let _ = std::fs::remove_dir_all(&cfg_dir);
    }

    #[tokio::test]
    async fn test_worker_open_launch_options_and_runner_settings_reload_fresh_config() {
        let cfg_dir = temp_dir("open_forms_fresh");
        let exe = cfg_dir.join("start.sh");
        std::fs::write(&exe, "#!/bin/sh\nexit 0\n").unwrap();

        let mut cfg = AppConfig::default_for_host();
        cfg.games.clear();
        cfg.updates.auto_check_updates = false;
        cfg.runner.proton_path = "GE-Proton-Old".into();
        cfg.add_game(
            "g1".into(),
            GameConfig {
                name: "Old Name".into(),
                gog_id: Some("1001".into()),
                os: GameOs::Linux,
                exe: exe.clone(),
                prefix: PathBuf::new(),
                install_dir: Some(cfg_dir.clone()),
                working_dir: None,
                args: vec![],
                env: BTreeMap::new(),
            },
        );
        cfg.save_atomic(&config_file_path(&cfg_dir)).unwrap();

        let sink = Arc::new(MockSink::default());
        let tx = spawn_worker(cfg_dir.clone(), cfg_dir.join("cache"), sink.clone());
        tx.send(UiCommand::Init).unwrap();
        wait_until(&sink, || !sink.snapshots.lock().unwrap().is_empty()).await;

        // Modify config.toml externally (e.g. CLI or hand edit) after Init
        cfg.runner.proton_path = "GE-Proton-New".into();
        cfg.games.get_mut("g1").unwrap().name = "Updated Outside GUI".into();
        cfg.games.get_mut("g1").unwrap().args = vec!["--fast".into()];
        cfg.save_atomic(&config_file_path(&cfg_dir)).unwrap();

        tx.send(UiCommand::OpenLaunchOptions("g1".into())).unwrap();
        wait_until(&sink, || !sink.launch_options.lock().unwrap().is_empty()).await;
        let launch_draft = sink.launch_options.lock().unwrap().last().unwrap().clone();
        assert_eq!(launch_draft.name, "Updated Outside GUI");
        assert_eq!(launch_draft.args, "--fast");

        tx.send(UiCommand::OpenRunnerSettings).unwrap();
        wait_until(&sink, || !sink.runner_settings.lock().unwrap().is_empty()).await;
        let runner_draft = sink.runner_settings.lock().unwrap().last().unwrap().clone();
        assert_eq!(runner_draft.proton_path, "GE-Proton-New");

        // Externally remove g1 -> OpenLaunchOptions reports error and refreshes snapshot
        let launch_count_before = sink.launch_options.lock().unwrap().len();
        cfg.remove_game("g1");
        cfg.save_atomic(&config_file_path(&cfg_dir)).unwrap();
        tx.send(UiCommand::OpenLaunchOptions("g1".into())).unwrap();
        wait_until(&sink, || {
            sink.banners
                .lock()
                .unwrap()
                .iter()
                .any(|b| b.is_error && b.text.contains("no longer"))
        })
        .await;
        assert_eq!(
            sink.launch_options.lock().unwrap().len(),
            launch_count_before
        );
        assert_eq!(
            sink.snapshots
                .lock()
                .unwrap()
                .last()
                .unwrap()
                .installed_count,
            0
        );

        // Corrupt config.toml -> OpenRunnerSettings shows neutral read error without opening modal
        let runner_count_before = sink.runner_settings.lock().unwrap().len();
        std::fs::write(config_file_path(&cfg_dir), "[runner\nbroken toml").unwrap();
        tx.send(UiCommand::OpenRunnerSettings).unwrap();
        wait_until(&sink, || {
            sink.banners.lock().unwrap().iter().any(|b| {
                b.is_error && b.text.contains("config.toml") && !b.text.contains("Cannot save")
            })
        })
        .await;
        assert_eq!(
            sink.runner_settings.lock().unwrap().len(),
            runner_count_before
        );

        tx.send(UiCommand::RequestQuit { force_stop: true })
            .unwrap();
        wait_until(&sink, || *sink.quit_ready.lock().unwrap()).await;
        let _ = std::fs::remove_dir_all(&cfg_dir);
    }

    #[tokio::test]
    async fn test_worker_job_finished_keeps_up_to_date_against_late_update_check() {
        let cfg_dir = temp_dir("job_finished_late_check");
        let exe = cfg_dir.join("start.sh");
        std::fs::write(&exe, "#!/bin/sh\nexit 0\n").unwrap();

        let mut cfg = AppConfig::default_for_host();
        cfg.games.clear();
        cfg.add_game(
            "bg3".into(),
            GameConfig {
                name: "Baldur's Gate 3".into(),
                gog_id: Some("1456460669".into()),
                os: GameOs::Linux,
                exe: exe.clone(),
                prefix: PathBuf::new(),
                install_dir: Some(cfg_dir.clone()),
                working_dir: None,
                args: vec![],
                env: BTreeMap::new(),
            },
        );
        cfg.save_atomic(&config_file_path(&cfg_dir)).unwrap();

        let sink = Arc::new(MockSink::default());
        let (ev_tx, _ev_rx) = mpsc::unbounded_channel();
        let mut state = WorkerState {
            covers_dir: covers_cache_dir(&cfg_dir),
            config_dir: cfg_dir.clone(),
            config: cfg,
            library_cache: None,
            updates: HashMap::new(),
            local_builds: HashMap::new(),
            tab: TabKind::Installed,
            search: String::new(),
            selected_key: Some(GameKey::Installed("bg3".into())),
            auth_view: AuthView::default(),
            login_in_flight: false,
            syncing_library: false,
            sync_gen: 0,
            sync_task: None,
            update_scheduler: UpdateScheduler::default(),
            manual_update_batch: None,
            running_games: HashMap::new(),
            active_job: None,
            next_job_id: 0,
            token_warm_task: None,
            cover_gen: 0,
            cover_task: None,
            last_cover_key: None,
            auth_client: AuthClient::new().unwrap(),
            library_client: LibraryClient::new().unwrap(),
            cover_http: nebula_core::http::client_builder().build().unwrap(),
            sink,
            ev_tx,
        };

        // Start an update check before the Update job completes
        let check_id = state.update_scheduler.alloc_check_id();
        state.update_scheduler.mark_started(
            check_id,
            "bg3".into(),
            UpdatePriority::Low,
            false,
            tokio::spawn(async {}),
        );

        // Update job completes with build 200
        state.handle_internal(InternalEvent::JobFinished {
            job_id: 1,
            kind: JobKind::Update,
            slug: "bg3".into(),
            outcome: JobOutcome::Done(InstallSummary {
                slug: "bg3".into(),
                name: "Baldur's Gate 3".into(),
                build_id: "200".into(),
                version_name: "v2.0".into(),
                install_dir: cfg_dir.clone(),
                exe,
                bytes_downloaded: 100,
                bytes_reused: 0,
                files_removed: 0,
            }),
        });

        // Late check started before Update finished reports stale UpdateAvailable
        state.handle_internal(InternalEvent::UpdateCheckFinished {
            check_id,
            slug: "bg3".into(),
            result: Ok(UpdateCheckStatus::UpdateAvailable {
                installed_build_id: "100".into(),
                latest_build_id: "200".into(),
                latest_version_name: "v2.0".into(),
            }),
        });

        assert_eq!(
            state.updates.get("bg3"),
            Some(&UpdateCheckRecord::Checked(UpdateCheckStatus::UpToDate {
                build_id: "200".into(),
                version_name: "v2.0".into(),
            })),
            "late update check must not overwrite UpToDate after Update job finished"
        );
        let _ = std::fs::remove_dir_all(&cfg_dir);
    }

    #[tokio::test]
    async fn test_worker_job_guard_blocks_same_gog_id_under_different_slug() {
        let cfg_dir = temp_dir("job_guard_gog_id");
        let exe = cfg_dir.join("start.sh");
        std::fs::write(&exe, "#!/bin/sh\nexit 0\n").unwrap();

        let mut cfg = AppConfig::default_for_host();
        cfg.games.clear();
        cfg.add_game(
            "slug_b".into(),
            GameConfig {
                name: "Game Under Custom Slug".into(),
                gog_id: Some("9999".into()),
                os: GameOs::Linux,
                exe,
                prefix: PathBuf::new(),
                install_dir: Some(cfg_dir.clone()),
                working_dir: None,
                args: vec![],
                env: BTreeMap::new(),
            },
        );
        cfg.save_atomic(&config_file_path(&cfg_dir)).unwrap();

        let sink = Arc::new(MockSink::default());
        let (ev_tx, _ev_rx) = mpsc::unbounded_channel();
        let mut state = WorkerState {
            covers_dir: covers_cache_dir(&cfg_dir),
            config_dir: cfg_dir.clone(),
            config: cfg,
            library_cache: None,
            updates: HashMap::new(),
            local_builds: HashMap::new(),
            tab: TabKind::Installed,
            search: String::new(),
            selected_key: Some(GameKey::Installed("slug_b".into())),
            auth_view: AuthView::default(),
            login_in_flight: false,
            syncing_library: false,
            sync_gen: 0,
            sync_task: None,
            update_scheduler: UpdateScheduler::default(),
            manual_update_batch: None,
            running_games: HashMap::new(),
            active_job: Some(ActiveJobHandle {
                id: 1,
                slug: "slug_a".into(),
                gog_id: Some("9999".into()),
                kind: JobKind::Install,
                cancel_tx: None,
                progress_task: tokio::spawn(async {}),
                join: tokio::spawn(async {}),
                latest_view: JobView::from_progress(
                    "slug_a".into(),
                    Some("9999".into()),
                    "Game Under Library Slug".into(),
                    JobKind::Install,
                    &DownloadProgress::default(),
                    0,
                ),
            }),
            next_job_id: 1,
            token_warm_task: None,
            cover_gen: 0,
            cover_task: None,
            last_cover_key: None,
            auth_client: AuthClient::new().unwrap(),
            library_client: LibraryClient::new().unwrap(),
            cover_http: nebula_core::http::client_builder().build().unwrap(),
            sink: sink.clone(),
            ev_tx,
        };

        // Launching slug_b (same gog_id "9999" as active install under slug_a) must be refused
        state
            .handle_command(UiCommand::LaunchGame {
                slug: "slug_b".into(),
                offline: true,
            })
            .await;
        assert!(
            !state.running_games.contains_key("slug_b"),
            "LaunchGame must refuse a game sharing gog_id with the active job"
        );
        assert!(
            sink.banners
                .lock()
                .unwrap()
                .iter()
                .any(|b| b.is_error && b.text.contains("job")),
            "expected error banner blocking launch during job"
        );

        let _ = std::fs::remove_dir_all(&cfg_dir);
    }

    #[tokio::test(start_paused = true)]
    async fn test_progress_forwarder_decays_speed_to_zero_during_stall() {
        let (prog_tx, prog_rx) = watch::channel(DownloadProgress::default());
        let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();

        let _handle = spawn_progress_forwarder(
            9,
            "bg3".into(),
            Some("1456460669".into()),
            "Baldur's Gate 3".into(),
            JobKind::Update,
            prog_rx,
            ev_tx,
        );
        tokio::task::yield_now().await;

        // Send realistic updates every 100ms for 900ms so trailing bytes arrive
        // < 500ms after the last speed anchor update, then stall completely.
        for i in 0..=9u64 {
            prog_tx
                .send(DownloadProgress {
                    phase: DownloadPhase::Downloading,
                    bytes_downloaded: i * 200_000,
                    bytes_to_download: 10_000_000,
                    ..DownloadProgress::default()
                })
                .unwrap();
            tokio::task::yield_now().await;
            tokio::time::advance(Duration::from_millis(100)).await;
            tokio::task::yield_now().await;
        }

        // Stall for 2.5s in 500ms steps so each 1s stall tick wakes on schedule
        // (first tick at 1.5s decays trailing bytes; second tick at 2.5s hits 0 B/s).
        for _ in 0..5 {
            tokio::time::advance(Duration::from_millis(500)).await;
            tokio::task::yield_now().await;
        }

        let mut last_speed = None;
        let mut saw_nonzero = false;
        while let Ok(ev) = ev_rx.try_recv() {
            if let InternalEvent::JobProgress { view, .. } = ev {
                if !view.speed_label.is_empty() && view.speed_label != "0 B/s" {
                    saw_nonzero = true;
                }
                last_speed = Some((view.speed_label, view.eta_label));
            }
        }
        assert!(saw_nonzero, "expected non-zero speed before stall");
        let (speed, eta) = last_speed.expect("expected progress events");
        assert!(
            speed.is_empty() || speed == "0 B/s",
            "expected speed to decay to 0 during stall, got speed={speed:?} eta={eta:?}"
        );
        assert!(
            eta.is_empty(),
            "expected ETA to clear when speed is 0 during stall, got eta={eta:?}"
        );

        // Also verify transitioning out of Downloading clears stale speed immediately.
        prog_tx
            .send(DownloadProgress {
                phase: DownloadPhase::Downloading,
                bytes_downloaded: 3_000_000,
                bytes_to_download: 10_000_000,
                ..DownloadProgress::default()
            })
            .unwrap();
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_millis(550)).await;
        tokio::task::yield_now().await;
        prog_tx
            .send(DownloadProgress {
                phase: DownloadPhase::Downloading,
                bytes_downloaded: 4_000_000,
                bytes_to_download: 10_000_000,
                ..DownloadProgress::default()
            })
            .unwrap();
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_millis(50)).await;
        tokio::task::yield_now().await;
        prog_tx
            .send(DownloadProgress {
                phase: DownloadPhase::ExtractingSmallFiles,
                bytes_downloaded: 4_000_000,
                bytes_to_download: 10_000_000,
                ..DownloadProgress::default()
            })
            .unwrap();
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_millis(50)).await;
        tokio::task::yield_now().await;
        drop(prog_tx);

        let mut last_extract_speed = None;
        let expected_phase = crate::state::phase_label(DownloadPhase::ExtractingSmallFiles);
        while let Ok(ev) = ev_rx.try_recv() {
            if let InternalEvent::JobProgress { view, .. } = ev {
                if view.phase_label == expected_phase {
                    last_extract_speed = Some(view.speed_label);
                }
            }
        }
        let extract_speed = last_extract_speed.expect("expected ExtractingSmallFiles event");
        assert!(
            extract_speed.is_empty() || extract_speed == "0 B/s",
            "non-Downloading phase must not keep stale download speed, got {extract_speed:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn test_progress_forwarder_throttles_burst_within_100ms() {
        let (prog_tx, prog_rx) = watch::channel(DownloadProgress::default());
        let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();

        let _handle = spawn_progress_forwarder(
            11,
            "bg3".into(),
            Some("1456460669".into()),
            "Baldur's Gate 3".into(),
            JobKind::Update,
            prog_rx,
            ev_tx,
        );
        tokio::task::yield_now().await;

        // First enter Downloading phase so phase-change doesn't bypass the 100ms throttle
        prog_tx
            .send(DownloadProgress {
                phase: DownloadPhase::Downloading,
                bytes_downloaded: 10,
                bytes_to_download: 10_000,
                ..DownloadProgress::default()
            })
            .unwrap();
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_millis(10)).await;
        tokio::task::yield_now().await;
        while ev_rx.try_recv().is_ok() {}

        // Send a deterministic burst of 10 updates spaced 5ms apart (50ms < 100ms throttle)
        for i in 1..=10u64 {
            prog_tx
                .send(DownloadProgress {
                    phase: DownloadPhase::Downloading,
                    bytes_downloaded: 100 * i,
                    bytes_to_download: 10_000,
                    ..DownloadProgress::default()
                })
                .unwrap();
            tokio::task::yield_now().await;
            tokio::time::advance(Duration::from_millis(5)).await;
            tokio::task::yield_now().await;
        }
        drop(prog_tx);

        let mut emitted = 0usize;
        while let Ok(ev) = ev_rx.try_recv() {
            if matches!(ev, InternalEvent::JobProgress { .. }) {
                emitted += 1;
            }
        }
        assert!(
            emitted <= 1,
            "burst within 100ms must emit at most 1 JobProgress update, got {emitted}"
        );
    }

    #[tokio::test]
    async fn test_worker_sign_out_kept_preserves_library_and_disables_install_update_verify() {
        let cfg_dir = temp_dir("signout_keep_lib");
        let cache_dir = cfg_dir.join("cache");
        let auth_path = auth_file_path(&cfg_dir);
        let cache_path = library_cache_path(&cfg_dir);
        let exe = cfg_dir.join("start.sh");
        std::fs::write(&exe, "#!/bin/sh\nexit 0\n").unwrap();

        let mut cfg = AppConfig::default_for_host();
        cfg.games.clear();
        cfg.updates.auto_check_updates = false;
        cfg.add_game(
            "inst".into(),
            GameConfig {
                name: "Installed Game".into(),
                gog_id: Some("1001".into()),
                os: GameOs::Linux,
                exe,
                prefix: PathBuf::new(),
                install_dir: Some(cfg_dir.clone()),
                working_dir: None,
                args: vec![],
                env: BTreeMap::new(),
            },
        );
        cfg.save_atomic(&config_file_path(&cfg_dir)).unwrap();
        save_tokens_atomic(
            &auth_path,
            &AuthTokens {
                user_id: "42".into(),
                username: "acct_a".into(),
                access_token: "tok_a".into(),
                refresh_token: "ref_a".into(),
                expires_at: current_unix_secs() + 3600,
            },
        )
        .unwrap();
        save_library_cache_atomic(
            &cache_path,
            &LibraryCache {
                synced_at: 1,
                user_id: Some("42".into()),
                games: vec![nebula_core::library::OwnedGame {
                    id: 9001,
                    title: "Kept Library Game".into(),
                    slug: "kept_game".into(),
                    image: None,
                    works_on: nebula_core::library::WorksOn {
                        windows: true,
                        mac: false,
                        linux: false,
                    },
                    dlc_count: 0,
                }],
                owned_ids: vec![9001],
            },
        )
        .unwrap();

        let sink = Arc::new(MockSink::default());
        let tx = spawn_worker(cfg_dir.clone(), cache_dir, sink.clone());
        tx.send(UiCommand::Init).unwrap();
        wait_until(&sink, || {
            sink.snapshots
                .lock()
                .unwrap()
                .last()
                .is_some_and(|s| s.auth.logged_in && s.library_count == 1)
        })
        .await;

        // Sign out keeping cached library (default)
        tx.send(UiCommand::SignOut {
            remove_library: false,
        })
        .unwrap();
        wait_until(&sink, || {
            sink.snapshots
                .lock()
                .unwrap()
                .last()
                .is_some_and(|s| !s.auth.logged_in)
        })
        .await;

        assert!(!auth_path.exists());
        assert!(
            cache_path.exists(),
            "kept library_cache.json must remain on disk"
        );
        let snap = sink.snapshots.lock().unwrap().last().unwrap().clone();
        assert_eq!(snap.library_count, 1);
        let inst_detail = snap.detail.expect("installed game still selected");
        assert!(!inst_detail.guards.can_update);
        assert!(!inst_detail.guards.can_verify);
        assert!(inst_detail.guards.can_play_offline);

        // Switching to Library tab stays browsable with Install disabled
        tx.send(UiCommand::SetTab(TabKind::Library)).unwrap();
        tx.send(UiCommand::SelectGame(GameKey::Library("9001".into())))
            .unwrap();
        wait_until(&sink, || {
            sink.snapshots
                .lock()
                .unwrap()
                .last()
                .and_then(|s| s.detail.as_ref())
                .is_some_and(|d| d.gog_id == "9001")
        })
        .await;
        let lib_detail = sink
            .snapshots
            .lock()
            .unwrap()
            .last()
            .unwrap()
            .detail
            .clone()
            .unwrap();
        assert!(!lib_detail.guards.can_install);

        tx.send(UiCommand::RequestQuit { force_stop: true })
            .unwrap();
        wait_until(&sink, || *sink.quit_ready.lock().unwrap()).await;
        let _ = std::fs::remove_dir_all(&cfg_dir);
    }

    #[tokio::test]
    async fn test_worker_login_account_switch_clears_library_while_same_or_unknown_keeps_it() {
        let cfg_dir = temp_dir("login_acct_switch");
        let cache_path = library_cache_path(&cfg_dir);
        let mut cfg = AppConfig::default_for_host();
        cfg.games.clear();
        cfg.save_atomic(&config_file_path(&cfg_dir)).unwrap();

        let make_cache = |uid: Option<&str>| LibraryCache {
            synced_at: 1,
            user_id: uid.map(str::to_string),
            games: vec![nebula_core::library::OwnedGame {
                id: 9001,
                title: "Cached Game".into(),
                slug: "cached_game".into(),
                image: None,
                works_on: nebula_core::library::WorksOn {
                    windows: true,
                    mac: false,
                    linux: false,
                },
                dlc_count: 0,
            }],
            owned_ids: vec![9001],
        };

        let sink = Arc::new(MockSink::default());
        let (ev_tx, _ev_rx) = mpsc::unbounded_channel();
        let mut state = WorkerState {
            covers_dir: covers_cache_dir(&cfg_dir),
            config_dir: cfg_dir.clone(),
            config: cfg,
            library_cache: Some(make_cache(Some("111"))),
            updates: HashMap::new(),
            local_builds: HashMap::new(),
            tab: TabKind::Library,
            search: String::new(),
            selected_key: Some(GameKey::Library("9001".into())),
            auth_view: AuthView::default(),
            login_in_flight: true,
            syncing_library: false,
            sync_gen: 0,
            sync_task: None,
            update_scheduler: UpdateScheduler::default(),
            manual_update_batch: None,
            running_games: HashMap::new(),
            active_job: None,
            next_job_id: 0,
            token_warm_task: None,
            cover_gen: 0,
            cover_task: None,
            last_cover_key: None,
            auth_client: AuthClient::with_base_urls(
                "http://127.0.0.1:1".into(),
                "http://127.0.0.1:1".into(),
            )
            .unwrap(),
            library_client: LibraryClient::with_base_urls(
                "http://127.0.0.1:1".into(),
                "http://127.0.0.1:1".into(),
                "http://127.0.0.1:1".into(),
            )
            .unwrap(),
            cover_http: nebula_core::http::client_builder().build().unwrap(),
            sink: sink.clone(),
            ev_tx,
        };
        save_library_cache_atomic(&cache_path, state.library_cache.as_ref().unwrap()).unwrap();

        // 1. Sign in as DIFFERENT user "222": clears cache & file BEFORE syncing, and starts sync
        state.handle_internal(InternalEvent::LoginFinished(Ok(AuthTokens {
            user_id: "222".into(),
            username: "acct_b".into(),
            access_token: "tok_b".into(),
            refresh_token: "ref_b".into(),
            expires_at: current_unix_secs() + 3600,
        })));
        assert!(state.library_cache.is_none());
        assert!(!cache_path.exists());
        assert!(state.syncing_library);
        if let Some(h) = state.sync_task.take() {
            h.abort();
        }
        state.syncing_library = false;

        // 2. Sign in as SAME user "222": keeps cache visible while STILL starting a sync
        state.library_cache = Some(make_cache(Some("222")));
        save_library_cache_atomic(&cache_path, state.library_cache.as_ref().unwrap()).unwrap();
        state.handle_internal(InternalEvent::LoginFinished(Ok(AuthTokens {
            user_id: "222".into(),
            username: "acct_b".into(),
            access_token: "tok_b2".into(),
            refresh_token: "ref_b2".into(),
            expires_at: current_unix_secs() + 3600,
        })));
        assert!(state.library_cache.is_some());
        assert!(cache_path.exists());
        assert!(state.syncing_library);
        if let Some(h) = state.sync_task.take() {
            h.abort();
        }
        state.syncing_library = false;

        // 3. Sign in with UNKNOWN owner (legacy cache with user_id = None): keeps cache and starts sync
        state.library_cache = Some(make_cache(None));
        save_library_cache_atomic(&cache_path, state.library_cache.as_ref().unwrap()).unwrap();
        state.handle_internal(InternalEvent::LoginFinished(Ok(AuthTokens {
            user_id: "333".into(),
            username: "acct_c".into(),
            access_token: "tok_c".into(),
            refresh_token: "ref_c".into(),
            expires_at: current_unix_secs() + 3600,
        })));
        assert!(state.library_cache.is_some());
        assert!(cache_path.exists());
        assert!(state.syncing_library);
        if let Some(h) = state.sync_task.take() {
            h.abort();
        }

        let _ = std::fs::remove_dir_all(&cfg_dir);
    }

    #[tokio::test]
    async fn test_worker_sign_out_resets_cover_and_discards_late_cover_for_local_game() {
        let cfg_dir = temp_dir("signout_cover_reset");
        let auth_path = auth_file_path(&cfg_dir);
        save_tokens_atomic(
            &auth_path,
            &AuthTokens {
                user_id: "42".into(),
                username: "acct_a".into(),
                access_token: "tok_a".into(),
                refresh_token: "ref_a".into(),
                expires_at: current_unix_secs() + 3600,
            },
        )
        .unwrap();

        let mut cfg = AppConfig::default_for_host();
        cfg.games.clear();
        let sink = Arc::new(MockSink::default());
        let (ev_tx, _ev_rx) = mpsc::unbounded_channel();
        let mut state = WorkerState {
            covers_dir: covers_cache_dir(&cfg_dir),
            config_dir: cfg_dir.clone(),
            config: cfg,
            library_cache: Some(LibraryCache {
                synced_at: 1,
                user_id: Some("42".into()),
                games: vec![nebula_core::library::OwnedGame {
                    id: 9001,
                    title: "Cover Game".into(),
                    slug: "cover_game".into(),
                    image: None,
                    works_on: nebula_core::library::WorksOn {
                        windows: true,
                        mac: false,
                        linux: false,
                    },
                    dlc_count: 0,
                }],
                owned_ids: vec![9001],
            }),
            updates: HashMap::new(),
            local_builds: HashMap::new(),
            tab: TabKind::Library,
            search: String::new(),
            selected_key: Some(GameKey::Library("9001".into())),
            auth_view: AuthView::default(),
            login_in_flight: false,
            syncing_library: false,
            sync_gen: 0,
            sync_task: None,
            update_scheduler: UpdateScheduler::default(),
            manual_update_batch: None,
            running_games: HashMap::new(),
            active_job: None,
            next_job_id: 0,
            token_warm_task: None,
            cover_gen: 5,
            cover_task: Some(tokio::spawn(std::future::pending())),
            last_cover_key: Some("9001".into()),
            auth_client: AuthClient::new().unwrap(),
            library_client: LibraryClient::new().unwrap(),
            cover_http: nebula_core::http::client_builder().build().unwrap(),
            sink: sink.clone(),
            ev_tx,
        };

        let gen_before = state.cover_gen;
        state
            .handle_command(UiCommand::SignOut {
                remove_library: true,
            })
            .await;
        assert!(state.cover_gen > gen_before, "SignOut must bump cover_gen");

        // Late CoverReady from pre-signout generation must be ignored
        state.handle_internal(InternalEvent::CoverReady {
            generation: gen_before,
            cover: Some(DecodedCover {
                width: 1,
                height: 1,
                rgba: vec![255, 0, 0, 255],
            }),
        });
        assert!(
            sink.covers
                .lock()
                .unwrap()
                .iter()
                .all(|(g, has_img)| *g != gen_before || !*has_img),
            "stale pre-signout cover must never be pushed to UI"
        );
        let _ = std::fs::remove_dir_all(&cfg_dir);
    }

    #[tokio::test]
    async fn test_worker_rapid_selection_discards_late_cover_from_slow_server() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let mut jpeg = Vec::new();
        {
            let img = image::RgbImage::from_pixel(16, 16, image::Rgb([10, 20, 30]));
            let mut cursor = std::io::Cursor::new(&mut jpeg);
            img.write_to(&mut cursor, image::ImageFormat::Jpeg).unwrap();
        }
        let jpeg = Arc::new(jpeg);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let slow_started = Arc::new(Notify::new());
        let release_slow = Arc::new(Notify::new());
        let slow_started_srv = slow_started.clone();
        let release_slow_srv = release_slow.clone();
        let jpeg_srv = jpeg.clone();
        let srv = tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let slow_started = slow_started_srv.clone();
                let release_slow = release_slow_srv.clone();
                let bytes = jpeg_srv.clone();
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let n = stream.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    if req.contains("/slow_cover") {
                        slow_started.notify_one();
                        release_slow.notified().await;
                    }
                    let hdr = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: image/jpeg\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        bytes.len()
                    );
                    let _ = stream.write_all(hdr.as_bytes()).await;
                    let _ = stream.write_all(&bytes).await;
                });
            }
        });

        let cfg_dir = temp_dir("slow_cover_gen");
        let cache_dir = cfg_dir.join("cache");
        let mut cfg = AppConfig::default_for_host();
        cfg.games.clear();
        cfg.save_atomic(&config_file_path(&cfg_dir)).unwrap();

        let base = format!("http://{addr}");
        save_library_cache_atomic(
            &library_cache_path(&cfg_dir),
            &LibraryCache {
                synced_at: 1,
                user_id: Some("1".into()),
                games: vec![
                    nebula_core::library::OwnedGame {
                        id: 1001,
                        title: "Alpha Slow".into(),
                        slug: "alpha_slow".into(),
                        image: Some(format!("{base}/slow_cover.jpg")),
                        works_on: nebula_core::library::WorksOn {
                            windows: true,
                            mac: false,
                            linux: false,
                        },
                        dlc_count: 0,
                    },
                    nebula_core::library::OwnedGame {
                        id: 1002,
                        title: "Beta Fast".into(),
                        slug: "beta_fast".into(),
                        image: Some(format!("{base}/fast_cover.jpg")),
                        works_on: nebula_core::library::WorksOn {
                            windows: true,
                            mac: false,
                            linux: false,
                        },
                        dlc_count: 0,
                    },
                ],
                owned_ids: vec![1001, 1002],
            },
        )
        .unwrap();

        let sink = Arc::new(MockSink::default());
        let tx = spawn_worker(cfg_dir.clone(), cache_dir, sink.clone());
        tx.send(UiCommand::Init).unwrap();
        // Wait until Alpha Slow's cover HTTP request is in flight
        tokio::time::timeout(Duration::from_secs(3), slow_started.notified())
            .await
            .expect("slow cover request did not start");
        let alpha_gen = sink
            .covers
            .lock()
            .unwrap()
            .last()
            .map(|(g, _)| *g)
            .expect("expected initial cover placeholder push");

        // Switch selection to Beta Fast while Alpha Slow is still blocked
        tx.send(UiCommand::SelectGame(GameKey::Library("1002".into())))
            .unwrap();
        wait_until(&sink, || {
            sink.covers
                .lock()
                .unwrap()
                .iter()
                .any(|(g, has_img)| *g > alpha_gen && *has_img)
        })
        .await;

        // Release Alpha Slow -> its stale cover must never be pushed to UI
        release_slow.notify_waiters();
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert!(
            sink.covers
                .lock()
                .unwrap()
                .iter()
                .all(|(g, has_img)| *g != alpha_gen || !*has_img),
            "late cover from stale generation {alpha_gen} must not be pushed"
        );

        tx.send(UiCommand::RequestQuit { force_stop: true })
            .unwrap();
        wait_until(&sink, || *sink.quit_ready.lock().unwrap()).await;
        srv.abort();
        let _ = std::fs::remove_dir_all(&cfg_dir);
    }

    #[tokio::test]
    async fn test_worker_init_clears_mismatched_account_library_cache_and_syncs() {
        let cfg_dir = temp_dir("init_mismatched_cache");
        let auth_path = auth_file_path(&cfg_dir);
        let cache_path = library_cache_path(&cfg_dir);

        let mut cfg = AppConfig::default_for_host();
        cfg.games.clear();
        cfg.save_atomic(&config_file_path(&cfg_dir)).unwrap();
        // Auth belongs to user 222, but library_cache.json belongs to user 111
        save_tokens_atomic(
            &auth_path,
            &AuthTokens {
                user_id: "222".into(),
                username: "acct_b".into(),
                access_token: "tok_b".into(),
                refresh_token: "ref_b".into(),
                expires_at: current_unix_secs() + 3600,
            },
        )
        .unwrap();
        save_library_cache_atomic(
            &cache_path,
            &LibraryCache {
                synced_at: 1,
                user_id: Some("111".into()),
                games: vec![nebula_core::library::OwnedGame {
                    id: 9001,
                    title: "Account A Game".into(),
                    slug: "acct_a_game".into(),
                    image: None,
                    works_on: nebula_core::library::WorksOn {
                        windows: true,
                        mac: false,
                        linux: false,
                    },
                    dlc_count: 0,
                }],
                owned_ids: vec![9001],
            },
        )
        .unwrap();

        let sink = Arc::new(MockSink::default());
        let (ev_tx, _ev_rx) = mpsc::unbounded_channel();
        let mut state = WorkerState {
            covers_dir: covers_cache_dir(&cfg_dir),
            config_dir: cfg_dir.clone(),
            config: cfg,
            library_cache: None,
            updates: HashMap::new(),
            local_builds: HashMap::new(),
            tab: TabKind::Installed,
            search: String::new(),
            selected_key: None,
            auth_view: AuthView::default(),
            login_in_flight: false,
            syncing_library: false,
            sync_gen: 0,
            sync_task: None,
            update_scheduler: UpdateScheduler::default(),
            manual_update_batch: None,
            running_games: HashMap::new(),
            active_job: None,
            next_job_id: 0,
            token_warm_task: None,
            cover_gen: 0,
            cover_task: None,
            last_cover_key: None,
            auth_client: AuthClient::with_base_urls(
                "http://127.0.0.1:1".into(),
                "http://127.0.0.1:1".into(),
            )
            .unwrap(),
            library_client: LibraryClient::with_base_urls(
                "http://127.0.0.1:1".into(),
                "http://127.0.0.1:1".into(),
                "http://127.0.0.1:1".into(),
            )
            .unwrap(),
            cover_http: nebula_core::http::client_builder().build().unwrap(),
            sink,
            ev_tx,
        };

        state.handle_command(UiCommand::Init).await;
        assert!(
            state.library_cache.is_none(),
            "Init must clear library_cache belonging to a different user"
        );
        assert!(
            !cache_path.exists(),
            "Init must remove mismatched library_cache.json from disk"
        );
        assert!(
            state.syncing_library,
            "Init must trigger a fresh library sync after clearing mismatched cache"
        );
        if let Some(h) = state.sync_task.take() {
            h.abort();
        }
        let _ = std::fs::remove_dir_all(&cfg_dir);
    }

    #[tokio::test]
    async fn test_worker_check_updates_rejects_or_skips_game_with_active_job() {
        let cfg_dir = temp_dir("check_updates_active_job");
        let exe = cfg_dir.join("start.sh");
        std::fs::write(&exe, "#!/bin/sh\nexit 0\n").unwrap();

        let mut cfg = AppConfig::default_for_host();
        cfg.games.clear();
        cfg.add_game(
            "bg3".into(),
            GameConfig {
                name: "Baldur's Gate 3".into(),
                gog_id: Some("1456460669".into()),
                os: GameOs::Linux,
                exe,
                prefix: PathBuf::new(),
                install_dir: Some(cfg_dir.clone()),
                working_dir: None,
                args: vec![],
                env: BTreeMap::new(),
            },
        );
        cfg.save_atomic(&config_file_path(&cfg_dir)).unwrap();

        let sink = Arc::new(MockSink::default());
        let (ev_tx, _ev_rx) = mpsc::unbounded_channel();
        let mut state = WorkerState {
            covers_dir: covers_cache_dir(&cfg_dir),
            config_dir: cfg_dir.clone(),
            config: cfg,
            library_cache: None,
            updates: HashMap::new(),
            local_builds: HashMap::new(),
            tab: TabKind::Installed,
            search: String::new(),
            selected_key: Some(GameKey::Installed("bg3".into())),
            auth_view: AuthView::default(),
            login_in_flight: false,
            syncing_library: false,
            sync_gen: 0,
            sync_task: None,
            update_scheduler: UpdateScheduler::default(),
            manual_update_batch: None,
            running_games: HashMap::new(),
            active_job: Some(ActiveJobHandle {
                id: 1,
                slug: "bg3".into(),
                gog_id: Some("1456460669".into()),
                kind: JobKind::Update,
                cancel_tx: None,
                progress_task: tokio::spawn(async {}),
                join: tokio::spawn(async {}),
                latest_view: JobView::from_progress(
                    "bg3".into(),
                    Some("1456460669".into()),
                    "Baldur's Gate 3".into(),
                    JobKind::Update,
                    &DownloadProgress::default(),
                    0,
                ),
            }),
            next_job_id: 1,
            token_warm_task: None,
            cover_gen: 0,
            cover_task: None,
            last_cover_key: None,
            auth_client: AuthClient::new().unwrap(),
            library_client: LibraryClient::new().unwrap(),
            cover_http: nebula_core::http::client_builder().build().unwrap(),
            sink: sink.clone(),
            ev_tx,
        };

        state
            .handle_command(UiCommand::CheckUpdatesOne("bg3".into()))
            .await;
        assert!(!state.update_scheduler.is_busy());
        assert!(
            sink.banners
                .lock()
                .unwrap()
                .iter()
                .any(|b| b.is_error && b.text.contains("active job")),
            "CheckUpdatesOne must show an error banner when the game has an active job"
        );

        sink.banners.lock().unwrap().clear();
        state.handle_command(UiCommand::CheckUpdatesAll).await;
        assert!(!state.update_scheduler.is_busy());
        assert!(
            sink.banners
                .lock()
                .unwrap()
                .iter()
                .any(|b| b.text.contains("active job")),
            "CheckUpdatesAll must explain when all eligible games were skipped for an active job"
        );

        let _ = std::fs::remove_dir_all(&cfg_dir);
    }

    #[tokio::test]
    async fn test_worker_sync_finished_stale_generation_does_not_recreate_library_cache() {
        let cfg_dir = temp_dir("stale_sync_gen_guard");
        let auth_path = auth_file_path(&cfg_dir);
        let cache_path = library_cache_path(&cfg_dir);
        save_tokens_atomic(
            &auth_path,
            &AuthTokens {
                user_id: "42".into(),
                username: "acct_a".into(),
                access_token: "tok_a".into(),
                refresh_token: "ref_a".into(),
                expires_at: current_unix_secs() + 3600,
            },
        )
        .unwrap();
        let cache = LibraryCache {
            synced_at: 1,
            user_id: Some("42".into()),
            games: vec![nebula_core::library::OwnedGame {
                id: 9001,
                title: "Account A Game".into(),
                slug: "acct_a_game".into(),
                image: None,
                works_on: nebula_core::library::WorksOn {
                    windows: true,
                    mac: false,
                    linux: false,
                },
                dlc_count: 0,
            }],
            owned_ids: vec![9001],
        };
        save_library_cache_atomic(&cache_path, &cache).unwrap();

        let mut cfg = AppConfig::default_for_host();
        cfg.games.clear();
        let sink = Arc::new(MockSink::default());
        let (ev_tx, _ev_rx) = mpsc::unbounded_channel();
        let mut state = WorkerState {
            covers_dir: covers_cache_dir(&cfg_dir),
            config_dir: cfg_dir.clone(),
            config: cfg,
            library_cache: Some(cache.clone()),
            updates: HashMap::new(),
            local_builds: HashMap::new(),
            tab: TabKind::Library,
            search: String::new(),
            selected_key: None,
            auth_view: AuthView::default(),
            login_in_flight: false,
            syncing_library: true,
            sync_gen: 1,
            sync_task: None,
            update_scheduler: UpdateScheduler::default(),
            manual_update_batch: None,
            running_games: HashMap::new(),
            active_job: None,
            next_job_id: 0,
            token_warm_task: None,
            cover_gen: 0,
            cover_task: None,
            last_cover_key: None,
            auth_client: AuthClient::new().unwrap(),
            library_client: LibraryClient::new().unwrap(),
            cover_http: nebula_core::http::client_builder().build().unwrap(),
            sink,
            ev_tx,
        };

        let gen_before_signout = state.sync_gen;
        state
            .handle_command(UiCommand::SignOut {
                remove_library: true,
            })
            .await;
        assert!(!cache_path.exists());
        assert!(state.library_cache.is_none());

        // Simulate a SyncFinished event that had already been queued just before SignOut
        state.handle_internal(InternalEvent::SyncFinished {
            generation: gen_before_signout,
            result: Ok(cache),
        });
        assert!(
            !cache_path.exists(),
            "stale SyncFinished must not recreate library_cache.json after SignOut"
        );
        assert!(
            state.library_cache.is_none(),
            "stale SyncFinished must not repopulate in-memory library after SignOut"
        );

        let _ = std::fs::remove_dir_all(&cfg_dir);
    }

    #[tokio::test]
    async fn test_worker_save_launch_options_preserves_unchanged_args_and_env_verbatim() {
        let cfg_dir = temp_dir("launch_opts_roundtrip");
        let exe = cfg_dir.join("start.sh");
        std::fs::write(&exe, "#!/bin/sh\nexit 0\n").unwrap();

        let mut env = BTreeMap::new();
        env.insert("TRAIL".into(), "val_with_space  ".into());
        let args = vec!["--flag".into(), String::new(), " spaced ".into()];

        let mut cfg = AppConfig::default_for_host();
        cfg.games.clear();
        cfg.updates.auto_check_updates = false;
        cfg.add_game(
            "g1".into(),
            GameConfig {
                name: "Old Name".into(),
                gog_id: None,
                os: GameOs::Linux,
                exe: exe.clone(),
                prefix: PathBuf::new(),
                install_dir: Some(cfg_dir.clone()),
                working_dir: None,
                args: args.clone(),
                env: env.clone(),
            },
        );
        cfg.save_atomic(&config_file_path(&cfg_dir)).unwrap();

        let sink = Arc::new(MockSink::default());
        let (ev_tx, _ev_rx) = mpsc::unbounded_channel();
        let mut state = WorkerState {
            covers_dir: covers_cache_dir(&cfg_dir),
            config_dir: cfg_dir.clone(),
            config: cfg.clone(),
            library_cache: None,
            updates: HashMap::new(),
            local_builds: HashMap::new(),
            tab: TabKind::Installed,
            search: String::new(),
            selected_key: Some(GameKey::Installed("g1".into())),
            auth_view: AuthView::default(),
            login_in_flight: false,
            syncing_library: false,
            sync_gen: 0,
            sync_task: None,
            update_scheduler: UpdateScheduler::default(),
            manual_update_batch: None,
            running_games: HashMap::new(),
            active_job: None,
            next_job_id: 0,
            token_warm_task: None,
            cover_gen: 0,
            cover_task: None,
            last_cover_key: None,
            auth_client: AuthClient::new().unwrap(),
            library_client: LibraryClient::new().unwrap(),
            cover_http: nebula_core::http::client_builder().build().unwrap(),
            sink,
            ev_tx,
        };

        // Open form -> change ONLY display name, leave formatted args & env untouched
        let mut draft = LaunchOptionsDraft::from_game("g1", cfg.get_game("g1").unwrap());
        draft.name = "Renamed Game".into();
        state
            .handle_command(UiCommand::SaveLaunchOptions(draft))
            .await;

        let reloaded = AppConfig::load_or_init(&config_file_path(&cfg_dir)).unwrap();
        let saved = reloaded.get_game("g1").unwrap();
        assert_eq!(saved.name, "Renamed Game");
        assert_eq!(saved.args, args, "unchanged args must round-trip verbatim");
        assert_eq!(saved.env, env, "unchanged env must round-trip verbatim");

        let _ = std::fs::remove_dir_all(&cfg_dir);
    }

    #[tokio::test]
    async fn test_install_of_a_game_gone_from_the_library_names_no_gog_id() {
        let cfg_dir = temp_dir("install_gone");
        let sink = Arc::new(MockSink::default());
        let mut state = bare_state(&cfg_dir, sink.clone());
        state.library_cache = Some(LibraryCache::default());
        // The UI sends the selected game's GOG ID; the cache changed meanwhile.
        state
            .handle_command(UiCommand::InstallGame {
                id_or_slug: "1207658924".into(),
                os: GameOs::Linux,
                lang: "en-US".into(),
                include_dlcs: false,
                dir_override: None,
            })
            .await;
        let banner = sink.banners.lock().unwrap().last().cloned().unwrap();
        assert!(banner.is_error);
        assert!(!banner.text.contains("1207658924"), "{}", banner.text);
        let _ = std::fs::remove_dir_all(&cfg_dir);
    }

    #[tokio::test]
    async fn test_save_launch_options_keeps_the_stored_gog_id() {
        let cfg_dir = temp_dir("launch_keeps_gog_id");
        let exe = cfg_dir.join("start.sh");
        std::fs::write(&exe, "#!/bin/sh\n").unwrap();
        let mut cfg = AppConfig::default_for_host();
        cfg.games.clear();
        cfg.updates.auto_check_updates = false;
        cfg.add_game(
            "g1".into(),
            GameConfig {
                name: "Game One".into(),
                gog_id: Some("1207658924".into()),
                os: GameOs::Linux,
                exe,
                prefix: PathBuf::new(),
                install_dir: Some(cfg_dir.clone()),
                working_dir: None,
                args: Vec::new(),
                env: BTreeMap::new(),
            },
        );
        cfg.save_atomic(&config_file_path(&cfg_dir)).unwrap();
        let mut state = bare_state(&cfg_dir, Arc::new(MockSink::default()));
        state.config = cfg.clone();

        // The GOG ID isn't shown, so the form has none to send back: open the
        // form, change the args, save.
        let mut draft = LaunchOptionsDraft::from_game("g1", cfg.get_game("g1").unwrap());
        draft.args = "--windowed".into();
        state
            .handle_command(UiCommand::SaveLaunchOptions(draft))
            .await;

        let saved = AppConfig::load_or_init(&config_file_path(&cfg_dir)).unwrap();
        let g1 = saved.get_game("g1").unwrap();
        assert_eq!(g1.args, vec!["--windowed".to_string()]);
        assert_eq!(g1.gog_id.as_deref(), Some("1207658924"));

        let _ = std::fs::remove_dir_all(&cfg_dir);
    }

    #[tokio::test]
    async fn test_save_launch_options_of_a_removed_game_doesnt_re_add_it() {
        let cfg_dir = temp_dir("launch_save_removed");
        let exe = cfg_dir.join("start.sh");
        std::fs::write(&exe, "#!/bin/sh\n").unwrap();
        let mut cfg = AppConfig::default_for_host();
        cfg.games.clear();
        cfg.updates.auto_check_updates = false;
        cfg.add_game(
            "g1".into(),
            GameConfig {
                name: "Game One".into(),
                gog_id: Some("1207658924".into()),
                os: GameOs::Linux,
                exe,
                prefix: PathBuf::new(),
                install_dir: Some(cfg_dir.clone()),
                working_dir: None,
                args: Vec::new(),
                env: BTreeMap::new(),
            },
        );
        cfg.save_atomic(&config_file_path(&cfg_dir)).unwrap();
        let sink = Arc::new(MockSink::default());
        let mut state = bare_state(&cfg_dir, sink.clone());
        state.config = cfg.clone();
        let draft = LaunchOptionsDraft::from_game("g1", cfg.get_game("g1").unwrap());

        // The game is removed from config.toml (by hand, or another window)
        // while its Launch Options are open.
        let mut on_disk = cfg.clone();
        on_disk.remove_game("g1");
        on_disk.save_atomic(&config_file_path(&cfg_dir)).unwrap();
        let before = std::fs::read_to_string(config_file_path(&cfg_dir)).unwrap();
        state
            .handle_command(UiCommand::SaveLaunchOptions(draft))
            .await;

        let errors = sink.modal_errors.lock().unwrap().clone();
        assert!(
            errors.iter().any(|(m, msg)| *m == ModalKind::LaunchOptions
                && msg == "Game `g1` is no longer in config.toml."),
            "{errors:?}"
        );
        assert!(!sink
            .modals_closed
            .lock()
            .unwrap()
            .contains(&ModalKind::LaunchOptions));
        assert_eq!(
            std::fs::read_to_string(config_file_path(&cfg_dir)).unwrap(),
            before
        );

        let _ = std::fs::remove_dir_all(&cfg_dir);
    }

    // Checks the game process through /proc.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn test_worker_shutdown_signal_stops_running_game_and_exits() {
        let cfg_dir = temp_dir("os_shutdown_signal");
        let cache_dir = cfg_dir.join("cache");
        let script = cfg_dir.join("sleep_game.sh");
        let pid_file = cfg_dir.join("game.pid");
        std::fs::write(
            &script,
            format!(
                "#!/bin/sh\necho $$ > '{}'\nexec sleep 30\n",
                pid_file.display()
            ),
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        }

        let mut cfg = AppConfig::default_for_host();
        cfg.games.clear();
        cfg.updates.auto_check_updates = false;
        cfg.add_game(
            "g1".into(),
            GameConfig {
                name: "Game One".into(),
                gog_id: None,
                os: GameOs::Linux,
                exe: script,
                prefix: PathBuf::new(),
                install_dir: Some(cfg_dir.clone()),
                working_dir: None,
                args: vec![],
                env: BTreeMap::new(),
            },
        );
        cfg.save_atomic(&config_file_path(&cfg_dir)).unwrap();

        let sink = Arc::new(MockSink::default());
        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
        let (sig_tx, sig_rx) = oneshot::channel::<()>();
        let auth_client =
            AuthClient::with_base_urls("http://127.0.0.1:1".into(), "http://127.0.0.1:1".into())
                .unwrap();
        let lib_client = LibraryClient::with_base_urls(
            "http://127.0.0.1:1".into(),
            "http://127.0.0.1:1".into(),
            "http://127.0.0.1:1".into(),
        )
        .unwrap();

        let worker_task = tokio::spawn(run_worker_loop_with_shutdown(
            cfg_dir.clone(),
            cache_dir,
            sink.clone(),
            cmd_rx,
            auth_client,
            lib_client,
            Duration::from_secs(3600),
            async move {
                let _ = sig_rx.await;
            },
        ));

        cmd_tx.send(UiCommand::Init).unwrap();
        wait_until(&sink, || !sink.snapshots.lock().unwrap().is_empty()).await;
        cmd_tx
            .send(UiCommand::LaunchGame {
                slug: "g1".into(),
                offline: true,
            })
            .unwrap();
        wait_until(&sink, || {
            sink.snapshots
                .lock()
                .unwrap()
                .last()
                .is_some_and(|s| s.has_active_work)
        })
        .await;

        let read_pid = || {
            std::fs::read_to_string(&pid_file)
                .ok()
                .and_then(|t| t.trim().parse::<u32>().ok())
        };
        wait_until(&sink, || read_pid().is_some()).await;
        let pid = read_pid().unwrap();
        let proc_dir = PathBuf::from(format!("/proc/{pid}"));
        assert!(proc_dir.exists(), "game process should be running");

        // Fire injected SIGTERM/SIGINT signal -> worker shows shutting down, stops game, and exits.
        // Quit must finish well before QUIT_SHUTDOWN_TIMEOUT_SECS (5 s): it may not just
        // wait out the timeout with the game still running.
        sig_tx.send(()).unwrap();
        tokio::time::timeout(
            Duration::from_secs(2),
            wait_until(&sink, || *sink.quit_ready.lock().unwrap()),
        )
        .await
        .expect("quit did not finish promptly: was the game stopped?");
        assert!(*sink.shutting_down.lock().unwrap());
        assert!(
            !proc_dir.exists(),
            "the running game must be stopped on a shutdown signal"
        );
        tokio::time::timeout(Duration::from_secs(3), worker_task)
            .await
            .expect("worker loop did not exit on shutdown signal")
            .unwrap();

        let _ = std::fs::remove_dir_all(&cfg_dir);
    }

    #[test]
    fn test_add_pickers_use_the_same_detection_as_detect() {
        assert_eq!(
            PickerTarget::AddDir.add_detect_source(),
            Some(DetectSource::Dir)
        );
        assert_eq!(
            PickerTarget::AddExe.add_detect_source(),
            Some(DetectSource::Exe)
        );
        for other in [
            PickerTarget::InstallDir,
            PickerTarget::AddPrefix,
            PickerTarget::LaunchExe,
            PickerTarget::LaunchWorkingDir,
            PickerTarget::LaunchPrefix,
            PickerTarget::RunnerUmuPath,
            PickerTarget::RunnerInstallRoot,
        ] {
            assert_eq!(other.add_detect_source(), None, "{other:?}");
        }
    }

    /// What the form shows for a detection: its draft, or a refusal's message.
    fn detection_draft(detection: AddDetection) -> AddExistingDraft {
        match detection {
            AddDetection::Found { draft } => draft,
            AddDetection::Refused { message, .. } => AddExistingDraft {
                detected_summary: message,
                ..AddExistingDraft::default()
            },
        }
    }

    /// Signs the config in `dir` in (offline: expired tokens) with a library
    /// cache of the same account owning `owned`.
    fn sign_in_owning(dir: &Path, owned: &[u64]) {
        std::fs::write(
            auth_file_path(dir),
            r#"{"user_id":"111","username":"u","access_token":"a","refresh_token":"r","expires_at":0}"#,
        )
        .unwrap();
        let cache = LibraryCache {
            synced_at: 1,
            user_id: Some("111".into()),
            games: Vec::new(),
            owned_ids: owned.to_vec(),
        };
        save_library_cache_atomic(&library_cache_path(dir), &cache).unwrap();
    }

    #[test]
    fn test_detect_add_existing_shows_ownership_refusals_and_fills_nothing() {
        let cfg_dir = temp_dir("detect_owned");
        let game = cfg_dir.join("unreal");
        std::fs::create_dir_all(&game).unwrap();
        std::fs::write(
            game.join("goggame-1207658924.info"),
            r#"{"gameId":"1207658924","rootGameId":"1207658924","name":"Unreal Gold"}"#,
        )
        .unwrap();
        let refused = |summary: &str| {
            assert_eq!(
                detect_add_existing(&cfg_dir, DetectSource::Dir, &game),
                AddDetection::Refused {
                    message: summary.into(),
                    exe_without_metadata: false,
                }
            );
        };

        refused("Sign in and sync your GOG library first: use Sign In, then Sync Library.");
        sign_in_owning(&cfg_dir, &[1456460669]);
        refused(
            "`Unreal Gold` isn't in your GOG library. If you bought it recently, use Sync Library and try again.",
        );
        sign_in_owning(&cfg_dir, &[1207658924]);
        let detection = detect_add_existing(&cfg_dir, DetectSource::Dir, &game);
        assert!(
            matches!(&detection, AddDetection::Found { draft } if draft.name == "Unreal Gold"),
            "{detection:?}"
        );

        let _ = std::fs::remove_dir_all(&cfg_dir);
    }

    #[test]
    fn test_detect_add_existing_marks_only_an_exe_without_gog_metadata_as_a_possible_wrapper() {
        // After an owned folder, an exe without GOG metadata may be a wrapper
        // script; the exe of another GOG game the account doesn't own is not.
        let cfg_dir = temp_dir("detect_wrapper_flag");
        let game_b = cfg_dir.join("bg3");
        std::fs::create_dir_all(&game_b).unwrap();
        std::fs::write(
            game_b.join("goggame-1456460669.info"),
            r#"{"gameId":"1456460669","rootGameId":"1456460669","name":"Baldur's Gate 3"}"#,
        )
        .unwrap();
        let exe_b = game_b.join("bg3.sh");
        std::fs::write(&exe_b, "#!/bin/sh\n").unwrap();
        let wrapper_dir = cfg_dir.join("scripts");
        std::fs::create_dir_all(&wrapper_dir).unwrap();
        let wrapper = wrapper_dir.join("run.sh");
        std::fs::write(&wrapper, "#!/bin/sh\n").unwrap();
        sign_in_owning(&cfg_dir, &[1207658924]);

        let unowned = detect_add_existing(&cfg_dir, DetectSource::Exe, &exe_b);
        assert!(
            matches!(
                unowned,
                AddDetection::Refused {
                    exe_without_metadata: false,
                    ..
                }
            ),
            "{unowned:?}"
        );
        let no_metadata = detect_add_existing(&cfg_dir, DetectSource::Exe, &wrapper);
        assert!(
            matches!(
                no_metadata,
                AddDetection::Refused {
                    exe_without_metadata: true,
                    ..
                }
            ),
            "{no_metadata:?}"
        );

        let _ = std::fs::remove_dir_all(&cfg_dir);
    }

    #[tokio::test]
    async fn test_no_metadata_exe_detect_sends_not_a_gog_game_message_and_fills_nothing() {
        let cfg_dir = temp_dir("detect_no_meta_exe");
        let cache_dir = cfg_dir.join("cache");
        let prefix = cfg_dir.join("pfx");
        let game_dir = prefix.join("drive_c/indie");
        std::fs::create_dir_all(&game_dir).unwrap();
        let exe = game_dir.join("indie.exe");
        std::fs::write(&exe, b"MZ").unwrap();

        // GOG games only: Browse (picker) and Detect both go through
        // `detect_add_existing`; without GOG metadata it fills nothing (no OS or
        // prefix guess) and says the game isn't a GOG game.
        let detection = detect_add_existing(&cfg_dir, DetectSource::Exe, &exe);
        assert!(
            matches!(
                detection,
                AddDetection::Refused {
                    exe_without_metadata: true,
                    ..
                }
            ),
            "{detection:?}"
        );
        let expected = detection_draft(detection);
        assert_eq!(
            expected,
            AddExistingDraft {
                detected_summary: expected.detected_summary.clone(),
                ..AddExistingDraft::default()
            }
        );
        assert!(
            expected
                .detected_summary
                .starts_with("This isn't a GOG game: no GOG metadata found"),
            "{}",
            expected.detected_summary
        );

        let mut init_cfg = AppConfig::default_for_host();
        init_cfg.games.clear();
        init_cfg.updates.auto_check_updates = false;
        init_cfg.save_atomic(&config_file_path(&cfg_dir)).unwrap();
        let sink = Arc::new(MockSink::default());
        let tx = spawn_worker(cfg_dir.clone(), cache_dir, sink.clone());
        tx.send(UiCommand::Init).unwrap();
        wait_until(&sink, || !sink.snapshots.lock().unwrap().is_empty()).await;
        tx.send(UiCommand::DetectExistingExe {
            generation: 7,
            path: exe.clone(),
        })
        .unwrap();
        wait_until(&sink, || !sink.drafts.lock().unwrap().is_empty()).await;
        let draft = sink.drafts.lock().unwrap().last().unwrap().clone();
        assert_eq!(draft, expected);

        tx.send(UiCommand::RequestQuit { force_stop: true })
            .unwrap();
        wait_until(&sink, || *sink.quit_ready.lock().unwrap()).await;
        let _ = std::fs::remove_dir_all(&cfg_dir);
    }

    #[tokio::test]
    async fn test_update_and_verify_refuse_without_library_cache() {
        let cfg_dir = temp_dir("update_needs_library");
        let cache_dir = cfg_dir.join("cache");
        let install_dir = cfg_dir.join("game");
        std::fs::create_dir_all(&install_dir).unwrap();
        let mut cfg = AppConfig::default_for_host();
        cfg.games.clear();
        cfg.updates.auto_check_updates = false;
        cfg.add_game(
            "bg3".into(),
            GameConfig {
                name: "Baldur's Gate 3".into(),
                gog_id: Some("1456460669".into()),
                os: GameOs::Linux,
                exe: install_dir.join("start.sh"),
                prefix: PathBuf::new(),
                install_dir: Some(install_dir.clone()),
                working_dir: None,
                args: vec![],
                env: BTreeMap::new(),
            },
        );
        cfg.save_atomic(&config_file_path(&cfg_dir)).unwrap();

        let sink = Arc::new(MockSink::default());
        let tx = spawn_worker(cfg_dir.clone(), cache_dir, sink.clone());
        tx.send(UiCommand::Init).unwrap();
        wait_until(&sink, || !sink.snapshots.lock().unwrap().is_empty()).await;

        for (cmd, verb) in [
            (UiCommand::UpdateGame { slug: "bg3".into() }, "updating"),
            (UiCommand::VerifyGame { slug: "bg3".into() }, "verifying"),
        ] {
            sink.banners.lock().unwrap().clear();
            tx.send(cmd).unwrap();
            wait_until(&sink, || !sink.banners.lock().unwrap().is_empty()).await;
            let banner = sink.banners.lock().unwrap()[0].clone();
            assert!(banner.is_error, "{banner:?}");
            assert_eq!(
                banner.text,
                format!("Sync your GOG library first before {verb}.")
            );
            assert!(
                sink.jobs.lock().unwrap().iter().all(Option::is_none),
                "no job may start without the library cache"
            );
        }

        tx.send(UiCommand::RequestQuit { force_stop: true })
            .unwrap();
        wait_until(&sink, || *sink.quit_ready.lock().unwrap()).await;
        let _ = std::fs::remove_dir_all(&cfg_dir);
    }
}
