mod auth;
mod commands;
mod events;
mod jobs;
mod play;
mod proton;
mod social;
mod updates;

#[cfg(test)]
mod tests;

use std::collections::HashMap;
use std::future::Future;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use nebula_core::auth::AuthClient;
use nebula_core::comm::{CommHandle, DEFAULT_COMM_ADDR};
use nebula_core::config::{
    auth_file_path, config_file_path, covers_cache_dir, library_cache_path, AppConfig, GameOs,
};
use nebula_core::downloader::DownloadPhase;
use nebula_core::error::NebulaError;
use nebula_core::launcher::{LaunchOptions, LaunchPhase};
use nebula_core::library::{LibraryCache, LibraryClient};
use nebula_core::manifest::{read_local_build_info, read_local_client_id, LocalBuildInfo};
use nebula_core::notify::{DesktopNotifier, NotifySendNotifier};
use nebula_core::proton::ProtonClient;
use nebula_core::pusher::transport::PUSHER_URL;
use nebula_core::social::SocialClient;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

use crate::covers::{load_or_fetch_cover, DecodedCover};
use crate::join_state::GameRun;
use crate::play_state::{PlayAction, PlayView};
use crate::program::own_program;
use crate::social_state::{SocialSnapshot, SocialState};
use crate::state::{
    compute_action_guards, launch_percent_label, launch_phase_label, project_detail, project_rows,
    ActionGuards, AddDetection, AddExistingDraft, AuthView, BannerMessage, DetectSource,
    GameDetailView, GameKey, GameRowView, GameTab, JobView, LaunchOptionsDraft, ProjectionContext,
    ProtonBannerView, RunnerSettingsDraft, RunningGameStatus, TabKind, UpdateCheckRecord,
};

use self::events::InternalEvent;
use self::jobs::ActiveJobHandle;
#[cfg(test)]
use self::jobs::{spawn_progress_forwarder, JobOutcome};
use self::play::PlayFlow;
use self::proton::ProtonState;
pub use self::social::SocialCommand;
use self::social::{Lobby, SocialRuntime};
#[cfg(test)]
use self::updates::UpdatePriority;
use self::updates::UpdateScheduler;

const QUIT_SHUTDOWN_TIMEOUT_SECS: u64 = 5;
const AUTO_UPDATE_INTERVAL_SECS: u64 = 3600;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ModalKind {
    Login,
    Account,
    SignOut,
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
    /// The one game of [`UiCommand::InitPlay`]. Sent only when it changed.
    fn push_play(&self, view: PlayView);
    /// Friends. Sent only when something about them changed.
    fn push_social(&self, snapshot: SocialSnapshot);
    /// Whether this desktop can show [`SocialSnapshot::over_game`].
    fn shows_over_games(&self) -> bool;
    /// Empties the search field of the game tabs.
    fn clear_search(&self);
    fn push_cover(&self, generation: u64, cover: Option<DecodedCover>);
    fn push_job(&self, job: Option<JobView>);
    /// The offer to download a newer Proton. Sent only when it changed.
    fn push_proton(&self, banner: Option<ProtonBannerView>);
    fn push_banner(&self, banner: BannerMessage);
    fn push_add_draft(&self, generation: u64, detection: AddDetection);
    fn push_launch_options(&self, draft: LaunchOptionsDraft);
    fn push_runner_settings(&self, draft: RunnerSettingsDraft);
    fn push_picked_path(&self, target: PickerTarget, context: PickContext, path: String);
    fn push_modal_error(&self, modal: ModalKind, message: String);
    fn push_modal_closed(&self, modal: ModalKind);
    fn push_login_busy(&self, busy: bool);
    /// An update found too little room to be downloaded first.
    fn push_in_place_question(&self, question: InPlaceQuestion);
    fn push_confirm_close(&self);
    fn push_shutting_down(&self);
    fn push_quit_ready(&self);
}

/// Whether to update a game by changing its files directly.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InPlaceQuestion {
    pub slug: String,
    pub title: String,
    /// Bytes, as it is downloaded.
    pub download: u64,
    pub available: u64,
}

/// What the player clicked in the window for one game.
#[cfg_attr(not(test), expect(dead_code, reason = "its window comes next"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlayCommand {
    /// Not to wait for GOG any longer.
    Skip,
    Update,
    /// Update by changing the game's files directly.
    UpdateInPlace,
    /// Stop the update and start the installed version.
    CancelAndPlay,
    Action(PlayAction),
}

#[derive(Debug, Clone)]
pub enum UiCommand {
    Init,
    /// Instead of `Init`, to start this game only.
    #[cfg_attr(not(test), expect(dead_code, reason = "its window comes next"))]
    InitPlay {
        slug: String,
        /// How long the player waits for GOG at most.
        check_limit: Duration,
    },
    #[cfg_attr(not(test), expect(dead_code, reason = "its window comes next"))]
    Play(PlayCommand),
    SetTab(TabKind),
    SetSearch(String),
    SelectGame(GameKey),
    OpenBrowserLogin,
    SubmitLoginCode(String),
    SignOut {
        /// The account the dialog was opened for.
        expected_user_id: String,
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
    /// Downloads the newer Proton that the banner offers.
    DownloadProton,
    CancelProton,
    /// Not to offer this version again.
    DismissProton,
    InstallGame {
        id_or_slug: String,
        os: GameOs,
        lang: String,
        include_dlcs: bool,
        dir_override: Option<PathBuf>,
    },
    UpdateGame {
        slug: String,
        /// The user agreed to change the files directly if there is too little room.
        in_place: bool,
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
    Social(SocialCommand),
}

#[derive(Default)]
struct TaskSlot {
    generation: u64,
    task: Option<JoinHandle<()>>,
}

impl TaskSlot {
    fn is_running(&self) -> bool {
        self.task.is_some()
    }

    #[cfg(test)]
    fn generation(&self) -> u64 {
        self.generation
    }

    fn start<F>(&mut self, spawn: F) -> u64
    where
        F: FnOnce(u64) -> JoinHandle<()>,
    {
        self.cancel();
        let generation = self.generation;
        self.task = Some(spawn(generation));
        generation
    }

    fn cancel(&mut self) -> u64 {
        if let Some(handle) = self.task.take() {
            handle.abort();
        }
        self.generation = self.generation.wrapping_add(1);
        self.generation
    }

    fn finish_if_current(&mut self, generation: u64) -> bool {
        if generation != self.generation {
            return false;
        }
        self.task.take().is_some()
    }
}

struct RunningGameHandle {
    /// The account it was launched for, if it is online and someone was signed in.
    user_id: Option<String>,
    social_generation: u64,
    online: bool,
    name: String,
    launch_phase: LaunchPhase,
    /// What an online game talks to, once that is up.
    comm: Option<CommHandle>,
    /// The last one it reported. Whether it still exists is not known.
    lobby: Option<Lobby>,
    stop_requested: bool,
    stop_tx: Option<oneshot::Sender<()>>,
    join: JoinHandle<()>,
}

impl RunningGameHandle {
    /// How the account `user_id` can reach it in the session `social_generation`.
    fn run(&self, social_generation: u64, user_id: &str) -> GameRun {
        let this_session =
            self.social_generation == social_generation && self.user_id.as_deref() == Some(user_id);
        if self.stop_requested {
            GameRun::Closing
        } else if !self.online || !this_session {
            GameRun::Offline
        } else if self
            .comm
            .as_ref()
            .is_some_and(CommHandle::has_signed_in_game)
        {
            GameRun::Online
        } else {
            GameRun::NotConnected
        }
    }
}

pub fn spawn_worker(
    config_dir: PathBuf,
    cache_dir: PathBuf,
    sink: Arc<dyn UiSink>,
    cmd_rx: mpsc::UnboundedReceiver<UiCommand>,
) {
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
}

/// Everything outside this program that the worker talks to.
struct WorkerServices {
    auth_client: AuthClient,
    library_client: LibraryClient,
    cover_http: reqwest::Client,
    social_client: SocialClient,
    pusher_url: String,
    proton_client: ProtonClient,
    /// Where games find us.
    comm_addr: SocketAddr,
    notifier: Arc<dyn DesktopNotifier>,
    /// This program, to open the main window.
    program: Option<PathBuf>,
}

impl WorkerServices {
    fn new() -> Result<Self, NebulaError> {
        #[allow(unused_mut)]
        let (mut auth_client, mut social_client, mut pusher_url, mut proton_client) = (
            AuthClient::new()?,
            SocialClient::new()?,
            PUSHER_URL.to_string(),
            ProtonClient::new()?,
        );
        // Made-up friends and Proton releases for looking at the window during development.
        #[cfg(debug_assertions)]
        if let Ok(port) = std::env::var("NEBULA_DEBUG_SOCIAL_PORT") {
            let base = format!("http://127.0.0.1:{port}");
            auth_client = AuthClient::with_base_urls(base.clone(), base.clone())?;
            social_client = SocialClient::with_base_urls(&base, &base, &base, &base)?;
            pusher_url = format!("ws://127.0.0.1:{port}/");
            proton_client = ProtonClient::with_api_url(base)?;
        }
        Ok(Self {
            auth_client,
            library_client: LibraryClient::new()?,
            cover_http: nebula_core::http::client_builder()
                .connect_timeout(Duration::from_secs(10))
                .timeout(Duration::from_secs(15))
                .user_agent(concat!("gog-nebula-gui/", env!("CARGO_PKG_VERSION")))
                .build()?,
            social_client,
            pusher_url,
            proton_client,
            comm_addr: LaunchOptions::default().comm_addr,
            notifier: Arc::new(NotifySendNotifier::new()),
            program: own_program().ok(),
        })
    }
}

struct WorkerState {
    config_dir: PathBuf,
    cache_dir: PathBuf,
    config: AppConfig,
    library_cache: Option<LibraryCache>,
    updates: HashMap<String, UpdateCheckRecord>,
    local_builds: HashMap<String, LocalBuildInfo>,
    /// What the installed games sign in to GOG with, by slug.
    local_client_ids: HashMap<String, String>,
    /// The games on screen, or behind the Friends tab.
    tab: GameTab,
    friends_open: bool,
    search: String,
    selected_key: Option<GameKey>,
    auth_view: AuthView,
    /// Goes up whenever a GOG session ends or starts, so that late results of an
    /// earlier one can be told apart.
    social_generation: u64,
    login_in_flight: bool,
    sync_slot: TaskSlot,
    update_scheduler: UpdateScheduler,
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
    social_client: SocialClient,
    pusher_url: String,
    proton: ProtonState,
    comm_addr: SocketAddr,
    notifier: Arc<dyn DesktopNotifier>,
    program: Option<PathBuf>,
    /// Only in the window for one game.
    play: Option<PlayFlow>,
    social: SocialState,
    /// Runs while an account is signed in that GOG accepts.
    social_runtime: Option<SocialRuntime>,
    last_social: Option<SocialSnapshot>,
    sink: Arc<dyn UiSink>,
    ev_tx: mpsc::UnboundedSender<InternalEvent>,
}

impl WorkerState {
    fn new(
        config_dir: PathBuf,
        cache_dir: PathBuf,
        services: WorkerServices,
        sink: Arc<dyn UiSink>,
        ev_tx: mpsc::UnboundedSender<InternalEvent>,
    ) -> Self {
        Self {
            config_dir,
            cache_dir,
            config: AppConfig::default_for_host(),
            library_cache: None,
            updates: HashMap::new(),
            local_builds: HashMap::new(),
            local_client_ids: HashMap::new(),
            tab: GameTab::Installed,
            friends_open: false,
            search: String::new(),
            selected_key: None,
            auth_view: AuthView::default(),
            social_generation: 0,
            login_in_flight: false,
            sync_slot: TaskSlot::default(),
            update_scheduler: UpdateScheduler::default(),
            running_games: HashMap::new(),
            active_job: None,
            next_job_id: 0,
            token_warm_task: None,
            cover_gen: 0,
            cover_task: None,
            last_cover_key: None,
            auth_client: services.auth_client,
            library_client: services.library_client,
            cover_http: services.cover_http,
            social_client: services.social_client,
            pusher_url: services.pusher_url,
            proton: ProtonState::new(services.proton_client),
            comm_addr: services.comm_addr,
            notifier: services.notifier,
            program: services.program,
            play: None,
            social: SocialState::default(),
            social_runtime: None,
            last_social: None,
            sink,
            ev_tx,
        }
    }

    fn cfg_path(&self) -> PathBuf {
        config_file_path(&self.config_dir)
    }

    fn auth_path(&self) -> PathBuf {
        auth_file_path(&self.config_dir)
    }

    fn cache_path(&self) -> PathBuf {
        library_cache_path(&self.config_dir)
    }

    fn set_config(&mut self, config: AppConfig) {
        if let Some(runtime) = &self.social_runtime {
            runtime.set_appear_online(config.social.appear_online);
        }
        self.config = config;
    }

    /// Reads what the files of the installed games say about them.
    pub(super) async fn refresh_local_info(&mut self) {
        let games: Vec<(String, nebula_core::config::GameConfig)> = self
            .config
            .games
            .iter()
            .filter(|(slug, game)| game.gog_id.is_some() && self.shows_game(slug))
            .map(|(slug, game)| (slug.clone(), game.clone()))
            .collect();
        let info = tokio::task::spawn_blocking(move || {
            let (mut builds, mut client_ids) = (HashMap::new(), HashMap::new());
            for (slug, game) in games {
                if let (Some(gog_id), Some(dir)) =
                    (game.gog_id.as_deref(), game.resolve_install_dir())
                {
                    if let Some(client_id) = read_local_client_id(&dir, gog_id) {
                        client_ids.insert(slug.clone(), client_id);
                    }
                    if let Ok(Some(info)) = read_local_build_info(&dir, gog_id) {
                        builds.insert(slug, info);
                    }
                }
            }
            (builds, client_ids)
        });
        (self.local_builds, self.local_client_ids) = info.await.unwrap_or_default();
    }

    fn running_status_map(&self) -> HashMap<String, RunningGameStatus> {
        self.running_games
            .iter()
            .map(|(slug, h)| {
                (
                    slug.clone(),
                    RunningGameStatus {
                        online: h.online,
                        launch_phase: h.launch_phase.clone(),
                    },
                )
            })
            .collect()
    }

    pub(super) fn session_guards(
        &self,
        slug: Option<&str>,
        gog_id: Option<&str>,
        is_installed: bool,
    ) -> ActionGuards {
        let running = self.running_status_map();
        let job_ref = self.active_job.as_ref().map(ActiveJobHandle::as_job_ref);
        compute_action_guards(slug, gog_id, is_installed, true, &running, job_ref.as_ref())
    }

    pub(super) fn session_guards_for_configured_slug(&self, slug: &str) -> ActionGuards {
        let gog_id = self
            .config
            .games
            .get(slug)
            .and_then(|g| g.gog_id.as_deref());
        self.session_guards(Some(slug), gog_id, true)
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
                if !h.launch_phase.is_running() {
                    let phase =
                        launch_phase_label(&h.launch_phase, &self.config.runner.proton_path);
                    let mut launching = format!("Launching {}: {phase}", h.name);
                    let percent = launch_percent_label(&h.launch_phase);
                    if !percent.is_empty() {
                        launching.push_str(&format!(" ({percent})"));
                    }
                    parts.push(launching);
                } else if h.online {
                    parts.push(format!("{DEFAULT_COMM_ADDR} active for {}", h.name));
                } else {
                    parts.push(format!("Running {} (offline)", h.name));
                }
            }
        } else if running_count > 1 {
            if let Some((_, online_h)) = self.running_games.iter().find(|(_, h)| h.online) {
                parts.push(format!(
                    "{running_count} games running ({DEFAULT_COMM_ADDR} active for {})",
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
        // The window for one game has no list.
        if self.play.is_some() {
            self.push_play();
            return self.push_social();
        }
        let running = self.running_status_map();
        let job_view = self.active_job.as_ref().map(|j| j.latest_view.clone());
        let rows = {
            let ctx = ProjectionContext {
                config: &self.config,
                cache: self.library_cache.as_ref(),
                updates: &self.updates,
                running: &running,
                active_job: job_view.as_ref(),
                logged_in: self.auth_view.logged_in,
            };
            project_rows(self.tab, &self.search, &ctx)
        };
        self.ensure_valid_selection(&rows);

        let local_build = self.selected_key.as_ref().and_then(|k| match k {
            GameKey::Installed(slug) => self.local_builds.get(slug),
            GameKey::Library(_) => None,
        });
        let ctx = ProjectionContext {
            config: &self.config,
            cache: self.library_cache.as_ref(),
            updates: &self.updates,
            running: &running,
            active_job: job_view.as_ref(),
            logged_in: self.auth_view.logged_in,
        };
        let detail = project_detail(self.selected_key.as_ref(), local_build, &ctx);

        let cover_target = detail
            .as_ref()
            .filter(|d| !d.gog_id.is_empty())
            .map(|d| (d.gog_id.clone(), d.image_prefix.clone()));

        let snapshot = UiSnapshot {
            tab: if self.friends_open {
                TabKind::Friends
            } else {
                self.tab.into()
            },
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
            syncing_library: self.sync_slot.is_running(),
            checking_updates: self.update_scheduler.has_manual_pending(),
            has_active_work: !self.running_games.is_empty() || self.active_job.is_some(),
            footer_status: self.footer_status(),
        };
        self.sink.push_snapshot(snapshot);
        self.push_proton();
        // Friends show the titles of games we know.
        self.push_social();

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
                let covers_dir = covers_cache_dir(&self.cache_dir);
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

    // The log does not repeat the text, because it may name friends.
    fn banner_ok(&self, text: impl Into<String>) {
        debug!(is_error = false, "showing a banner");
        self.sink.push_banner(BannerMessage {
            is_error: false,
            text: text.into(),
        });
    }

    fn banner_err(&self, text: impl Into<String>) {
        debug!(is_error = true, "showing a banner");
        self.sink.push_banner(BannerMessage {
            is_error: true,
            text: text.into(),
        });
    }

    async fn perform_quit(&mut self) {
        self.perform_quit_with_timeout(Duration::from_secs(QUIT_SHUTDOWN_TIMEOUT_SECS))
            .await;
    }

    async fn perform_quit_with_timeout(&mut self, shutdown_timeout: Duration) {
        // Prevent any new refreshes (including ones from dying games/jobs
        // during teardown) from starting, while still waiting for any already
        // in-flight refresh to persist its rotated token. An update in place
        // still downloads in its critical phase, so it may need one.
        let job = self.active_job.as_ref();
        if !job.is_some_and(ActiveJobHandle::is_in_critical_phase) {
            self.auth_client.begin_shutdown();
        }
        if let Some(h) = self.cover_task.take() {
            h.abort();
        }
        self.sync_slot.cancel();
        self.update_scheduler.abort_all();
        let mut joins: Vec<JoinHandle<()>> = Vec::new();
        for (_, mut g) in self.running_games.drain() {
            if let Some(tx) = g.stop_tx.take() {
                let _ = tx.send(());
            }
            joins.push(g.join);
        }
        joins.extend(self.proton.stop());
        // Takes the panel off the screen: nobody listens to its buttons now.
        self.push_social();

        // Handle active job separately so critical-phase extraction / Gen 2
        // finalization is never cancelled and never cut short by the quit
        // timeout (which would exit the process mid-write).
        let (mut remaining_job_join, job_progress_rx, job_was_critical, _held_cancel_tx) =
            if let Some(mut job) = self.active_job.take() {
                job.progress_task.abort();
                let was_critical = job.is_in_critical_phase();
                let held_cancel_tx = if was_critical {
                    // Keep `cancel_tx` alive (unsent) until `job.join` finishes
                    // so `cancel_rx` does not resolve via sender drop.
                    job.cancel_tx.take()
                } else {
                    if let Some(tx) = job.cancel_tx.take() {
                        let _ = tx.send(());
                    }
                    None
                };
                (
                    Some(job.join),
                    job.progress_rx,
                    was_critical,
                    held_cancel_tx,
                )
            } else {
                (None, None, false, None)
            };

        let social = self.social_runtime.take();
        let social_fut = async {
            if let Some(social) = social {
                social.shutdown().await;
            }
        };
        let work_fut = tokio::time::timeout(shutdown_timeout, async {
            let games_fut = async {
                for j in joins {
                    let _ = j.await;
                }
            };
            let job_fut = async {
                if !job_was_critical {
                    if let Some(j) = remaining_job_join.as_mut() {
                        let _ = j.await;
                        remaining_job_join = None;
                    }
                }
            };
            tokio::join!(games_fut, job_fut);
        });
        let _ = tokio::join!(work_fut, social_fut);

        // If the active job was already in a critical phase, or raced into one
        // while we were cancelling/waiting, wait for it to finish cleanly
        // instead of exiting the process mid-write.
        if let Some(j) = remaining_job_join {
            let now_critical = job_was_critical
                || job_progress_rx.as_ref().is_some_and(|rx| {
                    let p = rx.borrow();
                    p.in_critical_phase || p.phase == DownloadPhase::Completed
                });
            if now_critical {
                let _ = j.await;
            }
        }
        self.auth_client.begin_shutdown();
        let warm_task = self.token_warm_task.take();
        let auth_client = self.auth_client.clone();
        let _ = tokio::time::timeout(AuthClient::SHUTDOWN_WAIT_TIMEOUT, async {
            if let Some(warm) = warm_task {
                let _ = warm.await;
            }
            auth_client.wait_for_inflight_refresh().await;
        })
        .await;
        self.sink.push_quit_ready();
    }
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
    let services = match WorkerServices::new() {
        Ok(services) => services,
        Err(e) => {
            warn!("failed to set up the connections to GOG: {e}");
            return;
        }
    };
    run_worker_loop_with_shutdown(
        config_dir,
        cache_dir,
        sink,
        cmd_rx,
        services,
        Duration::from_secs(AUTO_UPDATE_INTERVAL_SECS),
        os_shutdown_signal(),
    )
    .await;
}

async fn run_worker_loop_with_shutdown<F: Future<Output = ()>>(
    config_dir: PathBuf,
    cache_dir: PathBuf,
    sink: Arc<dyn UiSink>,
    mut cmd_rx: mpsc::UnboundedReceiver<UiCommand>,
    services: WorkerServices,
    auto_update_interval: Duration,
    shutdown_signal: F,
) {
    tokio::pin!(shutdown_signal);
    let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();
    let mut state = WorkerState::new(config_dir, cache_dir, services, sink, ev_tx);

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
                    state.handle_internal(ev).await;
                }
            }
            _ = auto_update_tick.tick() => {
                if state.config.updates.auto_check_updates && state.play.is_none() {
                    state.enqueue_auto_update_checks();
                }
            }
        }
        if state.play_is_over() {
            state.perform_quit().await;
            break;
        }
    }
}
