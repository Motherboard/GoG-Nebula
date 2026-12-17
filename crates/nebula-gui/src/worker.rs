use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use nebula_core::auth::{
    authorization_url, current_unix_secs, extract_auth_code, load_tokens, save_tokens_atomic,
    AuthClient, AuthTokens,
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
    detect_gog_install_from_exe, detect_gog_install_in_dir, detect_wine_prefix,
    read_local_build_info, slugify_game_name, LocalBuildInfo,
};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

use crate::covers::{load_or_fetch_cover, DecodedCover};
use crate::state::{
    default_tab, draft_from_detected, format_bytes, parse_args_lines, parse_env_lines,
    project_detail, project_rows, AddExistingDraft, AuthView, BannerMessage, GameDetailView,
    GameKey, GameRowView, JobKind, JobView, LaunchOptionsDraft, RunnerSettingsDraft, TabKind,
};

const PROGRESS_THROTTLE_MS: u64 = 100;
const QUIT_SHUTDOWN_TIMEOUT_SECS: u64 = 5;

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
    fn push_add_draft(&self, draft: AddExistingDraft);
    fn push_launch_options(&self, draft: LaunchOptionsDraft);
    fn push_runner_settings(&self, draft: RunnerSettingsDraft);
    fn push_picked_path(&self, target: PickerTarget, path: String);
    fn push_modal_error(&self, modal: ModalKind, message: String);
    fn push_modal_closed(&self, modal: ModalKind);
    fn push_login_busy(&self, busy: bool);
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
    SignOut,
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
    DetectExistingDir(PathBuf),
    DetectExistingExe(PathBuf),
    SaveAddedGame(AddExistingDraft),
    OpenLaunchOptions(String),
    SaveLaunchOptions(LaunchOptionsDraft),
    RemoveGame {
        slug: String,
    },
    OpenRunnerSettings,
    SaveRunnerSettings(RunnerSettingsDraft),
    PickPath(PickerTarget),
    RequestQuit {
        force_stop: bool,
    },
}

struct RunningGameHandle {
    online: bool,
    name: String,
    launch_progress: LaunchProgress,
    stop_tx: Option<oneshot::Sender<()>>,
    join: JoinHandle<()>,
}

struct ActiveJobHandle {
    slug: String,
    kind: JobKind,
    cancel_tx: Option<oneshot::Sender<()>>,
    join: JoinHandle<()>,
    latest_view: JobView,
}

enum InternalEvent {
    LoginFinished(Result<AuthTokens, String>),
    TokenWarmed,
    SyncFinished(Result<LibraryCache, String>),
    UpdatesFinished(Vec<(String, Result<UpdateCheckStatus, String>)>),
    LaunchProgress {
        slug: String,
        progress: LaunchProgress,
    },
    GameExited {
        slug: String,
        result: Result<i32, String>,
    },
    JobProgress(JobView),
    JobFinished {
        kind: JobKind,
        slug: String,
        result: Result<InstallSummary, String>,
    },
    CoverReady {
        generation: u64,
        cover: Option<DecodedCover>,
    },
    AutoDetectReady(Result<AddExistingDraft, String>),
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
    updates: HashMap<String, UpdateCheckStatus>,
    local_builds: HashMap<String, LocalBuildInfo>,
    tab: TabKind,
    search: String,
    selected_key: Option<GameKey>,
    auth_view: AuthView,
    login_in_flight: bool,
    syncing_library: bool,
    checking_updates: bool,
    running_games: HashMap<String, RunningGameHandle>,
    active_job: Option<ActiveJobHandle>,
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

    fn is_job_on_slug(&self, slug: &str) -> bool {
        self.active_job.as_ref().is_some_and(|j| j.slug == slug)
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
                    .and_then(|c| id.parse::<u64>().ok().map(|n| c.games.iter().any(|g| g.id == n)))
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
            checking_updates: self.checking_updates,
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
                    Err(e) => self.banner_err(format!("Failed to load config.toml: {e}")),
                }
                self.library_cache = load_library_cache(&self.cache_path()).ok().flatten();
                self.reload_auth_view();
                self.refresh_local_builds();
                self.tab = default_tab(&self.config);
                self.push_snapshot_and_maybe_cover();
                // Quietly refresh an expired/near-expiry token in the background on GUI startup
                // so the token is already valid before the user clicks Play or Sync.
                if let Ok(tokens) = load_tokens(&self.auth_path()) {
                    if tokens.is_expired_or_near(current_unix_secs()) {
                        let auth_client = self.auth_client.clone();
                        let auth_path = self.auth_path();
                        let ev_tx = self.ev_tx.clone();
                        tokio::spawn(async move {
                            if auth_client.ensure_fresh_tokens(&auth_path).await.is_ok() {
                                let _ = ev_tx.send(InternalEvent::TokenWarmed);
                            }
                        });
                    }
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
                match std::process::Command::new("xdg-open").arg(&url).spawn() {
                    Ok(_) => self.sink.push_modal_error(ModalKind::Login, String::new()),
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
                        save_tokens_atomic(&auth_path, &tokens)?;
                        Ok::<AuthTokens, NebulaError>(tokens)
                    }
                    .await
                    .map_err(|e| e.to_string());
                    let _ = ev_tx.send(InternalEvent::LoginFinished(res));
                });
            }
            UiCommand::SignOut => {
                let path = self.auth_path();
                if let Err(e) = std::fs::remove_file(&path) {
                    if e.kind() != std::io::ErrorKind::NotFound {
                        self.banner_err(format!("Failed to remove auth.json: {e}"));
                        return true;
                    }
                }
                self.reload_auth_view();
                self.banner_ok("Signed out of GOG.");
                self.push_snapshot_and_maybe_cover();
            }
            UiCommand::SyncLibrary => {
                if self.syncing_library {
                    return true;
                }
                self.syncing_library = true;
                self.push_snapshot_and_maybe_cover();
                let auth_client = self.auth_client.clone();
                let lib_client = self.library_client.clone();
                let auth_path = self.auth_path();
                let cache_path = self.cache_path();
                let ev_tx = self.ev_tx.clone();
                tokio::spawn(async move {
                    let res = async {
                        let tokens = auth_client.ensure_fresh_tokens(&auth_path).await?;
                        let cache = lib_client.sync_library(&tokens.access_token).await?;
                        save_library_cache_atomic(&cache_path, &cache)?;
                        Ok::<LibraryCache, NebulaError>(cache)
                    }
                    .await
                    .map_err(|e| e.to_string());
                    let _ = ev_tx.send(InternalEvent::SyncFinished(res));
                });
            }
            UiCommand::CheckUpdatesAll => {
                let slugs: Vec<String> = self
                    .config
                    .games
                    .iter()
                    .filter(|(_, g)| g.gog_id.is_some())
                    .map(|(s, _)| s.clone())
                    .collect();
                self.spawn_update_checks(slugs);
            }
            UiCommand::CheckUpdatesOne(slug) => {
                self.spawn_update_checks(vec![slug]);
            }
            UiCommand::LaunchGame { slug, offline } => {
                if self.running_games.contains_key(&slug) {
                    self.banner_err(format!("Game `{slug}` is already running."));
                    return true;
                }
                if self.is_job_on_slug(&slug) {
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
                        stop_tx: Some(stop_tx),
                        join,
                    },
                );
                info!(slug = %slug, offline, "launched game from GUI");
                self.push_snapshot_and_maybe_cover();
            }
            UiCommand::StopGame { slug } => {
                if let Some((tx, name)) = self
                    .running_games
                    .get_mut(&slug)
                    .and_then(|h| h.stop_tx.take().map(|tx| (tx, h.name.clone())))
                {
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
                    self.banner_err(format!("Game `{id_or_slug}` not found in library cache."));
                    return true;
                };
                let id_str = owned.id.to_string();
                let conflicting_running = self.running_games.contains_key(&owned.slug)
                    || self.config.games.iter().any(|(s, g)| {
                        g.gog_id.as_deref() == Some(&id_str) && self.running_games.contains_key(s)
                    });
                if conflicting_running {
                    self.banner_err(format!("Cannot install `{}` while it is running.", owned.title));
                    return true;
                }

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
                spawn_progress_forwarder(
                    owned.slug.clone(),
                    Some(id_str.clone()),
                    owned.title.clone(),
                    JobKind::Install,
                    prog_rx,
                    self.sink.clone(),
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
                    let res = async {
                        let tokens = auth_client.ensure_fresh_tokens(&auth_path).await?;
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
                    .await
                    .map_err(|e| e.to_string());
                    let _ = ev_tx.send(InternalEvent::JobFinished {
                        kind: JobKind::Install,
                        slug: slug_for_ev,
                        result: res,
                    });
                });

                self.sink.push_job(Some(initial_view.clone()));
                self.active_job = Some(ActiveJobHandle {
                    slug: owned.slug,
                    kind: JobKind::Install,
                    cancel_tx: Some(cancel_tx),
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
            UiCommand::DetectExistingDir(dir) => {
                let ev_tx = self.ev_tx.clone();
                tokio::spawn(async move {
                    let res = tokio::task::spawn_blocking(move || {
                        let prefix = detect_wine_prefix(&dir);
                        match detect_gog_install_in_dir(&dir) {
                            Some(det) => Ok(draft_from_detected(&det, prefix, None)),
                            None => Ok(AddExistingDraft {
                                dir: dir.to_string_lossy().into_owned(),
                                prefix: prefix
                                    .as_ref()
                                    .map(|p| p.to_string_lossy().into_owned())
                                    .unwrap_or_default(),
                                os: if prefix.is_some() {
                                    GameOs::Windows
                                } else {
                                    GameOs::Linux
                                },
                                detected_summary:
                                    "No GOG metadata found in folder — fill in name & executable manually."
                                        .into(),
                                ..AddExistingDraft::default()
                            }),
                        }
                    })
                    .await
                    .unwrap_or_else(|e| Err(format!("auto-detect task failed: {e}")));
                    let _ = ev_tx.send(InternalEvent::AutoDetectReady(res));
                });
            }
            UiCommand::DetectExistingExe(exe) => {
                let ev_tx = self.ev_tx.clone();
                tokio::spawn(async move {
                    let res = tokio::task::spawn_blocking(move || {
                        let prefix = detect_wine_prefix(&exe);
                        match detect_gog_install_from_exe(&exe) {
                            Some(mut det) => {
                                det.primary_exe = Some(exe.clone());
                                Ok(draft_from_detected(&det, prefix, Some(exe)))
                            }
                            None => {
                                let looks_win = prefix.is_some()
                                    || exe
                                        .extension()
                                        .and_then(|e| e.to_str())
                                        .is_some_and(|e| e.eq_ignore_ascii_case("exe"));
                                Ok(AddExistingDraft {
                                    exe: exe.to_string_lossy().into_owned(),
                                    prefix: prefix
                                        .map(|p| p.to_string_lossy().into_owned())
                                        .unwrap_or_default(),
                                    os: if looks_win {
                                        GameOs::Windows
                                    } else {
                                        GameOs::Linux
                                    },
                                    detected_summary:
                                        "No GOG metadata found near executable — fill in name manually."
                                            .into(),
                                    ..AddExistingDraft::default()
                                })
                            }
                        }
                    })
                    .await
                    .unwrap_or_else(|e| Err(format!("auto-detect task failed: {e}")));
                    let _ = ev_tx.send(InternalEvent::AutoDetectReady(res));
                });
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
                if self.running_games.contains_key(&slug) || self.is_job_on_slug(&slug) {
                    self.sink.push_modal_error(
                        ModalKind::AddExisting,
                        format!(
                            "Cannot modify `{slug}` while it is running or has an active job."
                        ),
                    );
                    return true;
                }
                let exe = PathBuf::from(draft.exe.trim());
                let prefix = PathBuf::from(draft.prefix.trim());
                let gog_id =
                    (!draft.gog_id.trim().is_empty()).then(|| draft.gog_id.trim().to_string());
                let install_dir =
                    (!draft.dir.trim().is_empty()).then(|| PathBuf::from(draft.dir.trim()));
                let working_dir = (!draft.working_dir.trim().is_empty())
                    .then(|| PathBuf::from(draft.working_dir.trim()));
                let args = parse_args_lines(&draft.args);

                let mut candidate = self.config.clone();
                let existing_env = candidate
                    .games
                    .get(&slug)
                    .map(|g| g.env.clone())
                    .unwrap_or_default();
                candidate.add_game(
                    slug.clone(),
                    GameConfig {
                        name: name.clone(),
                        gog_id,
                        os: draft.os,
                        exe,
                        prefix,
                        install_dir,
                        working_dir,
                        args,
                        env: existing_env,
                    },
                );
                if let Err(e) = candidate.validate_game(&slug) {
                    self.sink
                        .push_modal_error(ModalKind::AddExisting, e.to_string());
                    return true;
                }
                if let Err(e) = candidate.save_atomic(&self.cfg_path()) {
                    self.sink.push_modal_error(
                        ModalKind::AddExisting,
                        format!("Failed to save config.toml: {e}"),
                    );
                    return true;
                }
                self.config = candidate;
                self.refresh_local_builds();
                self.tab = TabKind::Installed;
                self.selected_key = Some(GameKey::Installed(slug.clone()));
                self.sink.push_modal_closed(ModalKind::AddExisting);
                self.banner_ok(format!("Added `{name}` ({slug}) to GoG-Nebula."));
                self.push_snapshot_and_maybe_cover();
            }
            UiCommand::OpenLaunchOptions(slug) => {
                if self.running_games.contains_key(&slug) || self.is_job_on_slug(&slug) {
                    self.banner_err(format!(
                        "Cannot edit Launch Options for `{slug}` while it is running or has an active job."
                    ));
                    return true;
                }
                if let Some(game) = self.config.games.get(&slug) {
                    self.sink
                        .push_launch_options(LaunchOptionsDraft::from_game(&slug, game));
                }
            }
            UiCommand::SaveLaunchOptions(draft) => {
                let slug = draft.slug.trim().to_string();
                if self.running_games.contains_key(&slug) || self.is_job_on_slug(&slug) {
                    self.sink.push_modal_error(
                        ModalKind::LaunchOptions,
                        format!(
                            "Cannot save Launch Options for `{slug}` while it is running or has an active job."
                        ),
                    );
                    return true;
                }
                let env = match parse_env_lines(&draft.env) {
                    Ok(e) => e,
                    Err(msg) => {
                        self.sink.push_modal_error(ModalKind::LaunchOptions, msg);
                        return true;
                    }
                };
                let name = draft.name.trim().to_string();
                if name.is_empty() {
                    self.sink.push_modal_error(
                        ModalKind::LaunchOptions,
                        "Game name cannot be empty.".into(),
                    );
                    return true;
                }
                let mut candidate = self.config.clone();
                candidate.add_game(
                    slug.clone(),
                    GameConfig {
                        name: name.clone(),
                        gog_id: (!draft.gog_id.trim().is_empty())
                            .then(|| draft.gog_id.trim().to_string()),
                        os: draft.os,
                        exe: PathBuf::from(draft.exe.trim()),
                        prefix: PathBuf::from(draft.prefix.trim()),
                        install_dir: (!draft.install_dir.trim().is_empty())
                            .then(|| PathBuf::from(draft.install_dir.trim())),
                        working_dir: (!draft.working_dir.trim().is_empty())
                            .then(|| PathBuf::from(draft.working_dir.trim())),
                        args: parse_args_lines(&draft.args),
                        env,
                    },
                );
                if let Err(e) = candidate.validate_game(&slug) {
                    self.sink
                        .push_modal_error(ModalKind::LaunchOptions, e.to_string());
                    return true;
                }
                if let Err(e) = candidate.save_atomic(&self.cfg_path()) {
                    self.sink.push_modal_error(
                        ModalKind::LaunchOptions,
                        format!("Failed to save config.toml: {e}"),
                    );
                    return true;
                }
                self.config = candidate;
                self.refresh_local_builds();
                self.sink.push_modal_closed(ModalKind::LaunchOptions);
                self.banner_ok(format!("Saved launch options for `{name}`."));
                self.push_snapshot_and_maybe_cover();
            }
            UiCommand::RemoveGame { slug } => {
                if self.running_games.contains_key(&slug) {
                    self.banner_err(format!("Cannot remove `{slug}` while it is running."));
                    return true;
                }
                if self.is_job_on_slug(&slug) {
                    self.banner_err(format!(
                        "Cannot remove `{slug}` while an active job is running on it."
                    ));
                    return true;
                }
                let mut candidate = self.config.clone();
                let Some(removed) = candidate.remove_game(&slug) else {
                    self.banner_err(format!("Game `{slug}` not found in config."));
                    return true;
                };
                if let Err(e) = candidate.save_atomic(&self.cfg_path()) {
                    self.banner_err(format!("Failed to save config.toml: {e}"));
                    return true;
                }
                self.config = candidate;
                self.updates.remove(&slug);
                self.local_builds.remove(&slug);
                self.sink.push_modal_closed(ModalKind::LaunchOptions);
                self.banner_ok(format!(
                    "Removed `{}` from Nebula (game files on disk were not deleted).",
                    removed.name
                ));
                self.push_snapshot_and_maybe_cover();
            }
            UiCommand::OpenRunnerSettings => {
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
                let mut candidate = self.config.clone();
                candidate.runner.umu_path = PathBuf::from(draft.umu_path.trim());
                candidate.runner.proton_path = draft.proton_path.trim().to_string();
                candidate.runner.install_root = PathBuf::from(draft.install_root.trim());
                candidate.runner.env = env;
                if let Err(e) = candidate.save_atomic(&self.cfg_path()) {
                    self.sink.push_modal_error(
                        ModalKind::RunnerSettings,
                        format!("Failed to save runner settings: {e}"),
                    );
                    return true;
                }
                self.config = candidate;
                self.sink.push_modal_closed(ModalKind::RunnerSettings);
                self.banner_ok("Saved runner settings.");
                self.push_snapshot_and_maybe_cover();
            }
            UiCommand::PickPath(target) => {
                let sink = self.sink.clone();
                let ev_tx = self.ev_tx.clone();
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
                        let s = path.to_string_lossy().into_owned();
                        sink.push_picked_path(target, s);
                        if target == PickerTarget::AddDir {
                            let prefix = detect_wine_prefix(&path);
                            if let Some(det) = detect_gog_install_in_dir(&path) {
                                let _ = ev_tx.send(InternalEvent::AutoDetectReady(Ok(
                                    draft_from_detected(&det, prefix, None),
                                )));
                            }
                        } else if target == PickerTarget::AddExe {
                            let prefix = detect_wine_prefix(&path);
                            if let Some(mut det) = detect_gog_install_from_exe(&path) {
                                det.primary_exe = Some(path.clone());
                                let _ = ev_tx.send(InternalEvent::AutoDetectReady(Ok(
                                    draft_from_detected(&det, prefix, Some(path)),
                                )));
                            }
                        }
                    }
                });
            }
            UiCommand::RequestQuit { force_stop } => {
                if !force_stop && (!self.running_games.is_empty() || self.active_job.is_some()) {
                    return true;
                }
                if let Some(h) = self.cover_task.take() {
                    h.abort();
                }
                let mut joins: Vec<JoinHandle<()>> = Vec::new();
                for (_, mut g) in self.running_games.drain() {
                    if let Some(tx) = g.stop_tx.take() {
                        let _ = tx.send(());
                    }
                    joins.push(g.join);
                }
                if let Some(mut job) = self.active_job.take() {
                    if let Some(tx) = job.cancel_tx.take() {
                        let _ = tx.send(());
                    }
                    joins.push(job.join);
                }
                if !joins.is_empty() {
                    let _ = tokio::time::timeout(
                        Duration::from_secs(QUIT_SHUTDOWN_TIMEOUT_SECS),
                        async {
                            for j in joins {
                                let _ = j.await;
                            }
                        },
                    )
                    .await;
                }
                self.sink.push_quit_ready();
                return false;
            }
        }
        true
    }

    fn spawn_update_checks(&mut self, slugs: Vec<String>) {
        if slugs.is_empty() {
            self.banner_ok("No configured games with a GOG ID to check.");
            return;
        }
        if self.checking_updates {
            return;
        }
        self.checking_updates = true;
        self.push_snapshot_and_maybe_cover();

        let games: Vec<(String, GameConfig)> = slugs
            .into_iter()
            .filter_map(|s| self.config.games.get(&s).cloned().map(|g| (s, g)))
            .collect();
        let lib_client = self.library_client.clone();
        let auth_client = self.auth_client.clone();
        let auth_path = self.auth_path();
        let ev_tx = self.ev_tx.clone();
        tokio::spawn(async move {
            let has_linux = games.iter().any(|(_, g)| g.os == GameOs::Linux);
            let token = if has_linux {
                auth_client
                    .ensure_fresh_tokens(&auth_path)
                    .await
                    .ok()
                    .map(|t| t.access_token)
            } else {
                None
            };
            let mut results = Vec::with_capacity(games.len());
            for (slug, game) in games {
                let r = lib_client
                    .check_update_with_token(&game, token.as_deref())
                    .await
                    .map_err(|e| e.to_string());
                results.push((slug, r));
            }
            let _ = ev_tx.send(InternalEvent::UpdatesFinished(results));
        });
    }

    fn start_existing_game_job(&mut self, slug: String, kind: JobKind) {
        if self.active_job.is_some() {
            self.banner_err("Another download/verify job is already running.");
            return;
        }
        if self.running_games.contains_key(&slug) {
            self.banner_err(format!("Cannot {} `{slug}` while it is running.", kind.verb().to_ascii_lowercase()));
            return;
        }
        let Some(game) = self.config.games.get(&slug).cloned() else {
            self.banner_err(format!("Game `{slug}` not found."));
            return;
        };
        let owned_ids: HashSet<u64> = self
            .library_cache
            .as_ref()
            .map(LibraryCache::owned_id_set)
            .unwrap_or_default();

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
        spawn_progress_forwarder(
            slug.clone(),
            game.gog_id.clone(),
            game.name.clone(),
            kind,
            prog_rx,
            self.sink.clone(),
            self.ev_tx.clone(),
        );

        let cfg_clone = self.config.clone();
        let lib_client = self.library_client.clone();
        let auth_client = self.auth_client.clone();
        let auth_path = self.auth_path();
        let slug_clone = slug.clone();
        let ev_tx = self.ev_tx.clone();
        let join = tokio::spawn(async move {
            let res = async {
                let tokens = auth_client.ensure_fresh_tokens(&auth_path).await?;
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
            .await
            .map_err(|e| e.to_string());
            let _ = ev_tx.send(InternalEvent::JobFinished {
                kind,
                slug: slug_clone,
                result: res,
            });
        });

        self.sink.push_job(Some(initial_view.clone()));
        self.active_job = Some(ActiveJobHandle {
            slug,
            kind,
            cancel_tx: Some(cancel_tx),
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
                self.reload_auth_view();
                self.sink.push_modal_closed(ModalKind::Login);
                self.banner_ok(format!("Signed in as {}.", tokens.username));
                self.push_snapshot_and_maybe_cover();
                if self.library_cache.is_none() {
                    let _ = self.handle_sync_after_login();
                }
            }
            InternalEvent::LoginFinished(Err(msg)) => {
                self.login_in_flight = false;
                self.sink.push_login_busy(false);
                self.sink
                    .push_modal_error(ModalKind::Login, format!("Sign-in failed: {msg}"));
            }
            InternalEvent::TokenWarmed => {
                self.reload_auth_view();
                self.push_snapshot_and_maybe_cover();
            }
            InternalEvent::SyncFinished(Ok(cache)) => {
                let count = cache.games.len();
                self.library_cache = Some(cache);
                self.syncing_library = false;
                self.last_cover_key = None; // refresh cover if selected game gained an image URL
                self.banner_ok(format!("Synced {count} owned GOG games."));
                self.push_snapshot_and_maybe_cover();
            }
            InternalEvent::SyncFinished(Err(msg)) => {
                self.syncing_library = false;
                self.banner_err(format!("Library sync failed: {msg}"));
                self.push_snapshot_and_maybe_cover();
            }
            InternalEvent::UpdatesFinished(results) => {
                self.checking_updates = false;
                let mut avail = 0usize;
                let mut errs = Vec::new();
                for (slug, res) in results {
                    match res {
                        Ok(status) => {
                            if matches!(status, UpdateCheckStatus::UpdateAvailable { .. }) {
                                avail += 1;
                            }
                            self.updates.insert(slug, status);
                        }
                        Err(e) => errs.push(format!("{slug}: {e}")),
                    }
                }
                if !errs.is_empty() {
                    self.banner_err(format!("Update check error: {}", errs.join("; ")));
                } else if avail > 0 {
                    self.banner_ok(format!("{avail} game update(s) available."));
                } else {
                    self.banner_ok("All checked games are up to date.");
                }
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
                self.running_games.remove(&slug);
                match result {
                    Ok(0) => debug!(slug = %slug, "game exited cleanly"),
                    Ok(code) => self.banner_err(format!("Game `{slug}` exited with status {code}.")),
                    Err(e) => self.banner_err(format!("Game `{slug}` failed: {e}")),
                }
                self.push_snapshot_and_maybe_cover();
            }
            InternalEvent::JobProgress(view) => {
                if let Some(ref mut job) = self.active_job {
                    job.latest_view = view;
                    self.push_snapshot_and_maybe_cover();
                }
            }
            InternalEvent::JobFinished { kind, slug, result } => {
                self.active_job = None;
                self.sink.push_job(None);
                match result {
                    Ok(summary) => {
                        if let Ok(reloaded) = AppConfig::load_or_init(&self.cfg_path()) {
                            self.config = reloaded;
                        }
                        self.refresh_local_builds();
                        if kind == JobKind::Install {
                            self.tab = TabKind::Installed;
                            self.selected_key = Some(GameKey::Installed(summary.slug.clone()));
                            self.last_cover_key = None;
                        }
                        if matches!(kind, JobKind::Install | JobKind::Update) {
                            self.updates.insert(
                                summary.slug.clone(),
                                UpdateCheckStatus::UpToDate {
                                    build_id: summary.build_id.clone(),
                                    version_name: summary.version_name.clone(),
                                },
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
                    Err(msg) => {
                        if msg.to_ascii_lowercase().contains("cancelled") {
                            self.banner_ok(format!("{} `{slug}` cancelled.", kind.verb()));
                        } else {
                            self.banner_err(format!("{} `{slug}` failed: {msg}", kind.verb()));
                        }
                    }
                }
                self.push_snapshot_and_maybe_cover();
            }
            InternalEvent::CoverReady { generation, cover } => {
                if generation == self.cover_gen {
                    self.sink.push_cover(generation, cover);
                }
            }
            InternalEvent::AutoDetectReady(Ok(draft)) => {
                self.sink.push_add_draft(draft);
            }
            InternalEvent::AutoDetectReady(Err(msg)) => {
                self.banner_err(msg);
            }
        }
    }

    fn handle_sync_after_login(&mut self) -> bool {
        if self.syncing_library {
            return false;
        }
        self.syncing_library = true;
        self.push_snapshot_and_maybe_cover();
        let auth_client = self.auth_client.clone();
        let lib_client = self.library_client.clone();
        let auth_path = self.auth_path();
        let cache_path = self.cache_path();
        let ev_tx = self.ev_tx.clone();
        tokio::spawn(async move {
            let res = async {
                let tokens = auth_client.ensure_fresh_tokens(&auth_path).await?;
                let cache = lib_client.sync_library(&tokens.access_token).await?;
                save_library_cache_atomic(&cache_path, &cache)?;
                Ok::<LibraryCache, NebulaError>(cache)
            }
            .await
            .map_err(|e| e.to_string());
            let _ = ev_tx.send(InternalEvent::SyncFinished(res));
        });
        true
    }
}

fn spawn_progress_forwarder(
    slug: String,
    gog_id: Option<String>,
    title: String,
    kind: JobKind,
    mut rx: watch::Receiver<DownloadProgress>,
    sink: Arc<dyn UiSink>,
    ev_tx: mpsc::UnboundedSender<InternalEvent>,
) {
    tokio::spawn(async move {
        let mut last_emit = Instant::now()
            .checked_sub(Duration::from_millis(PROGRESS_THROTTLE_MS))
            .unwrap_or_else(Instant::now);
        let mut last_phase = DownloadPhase::FetchingManifest;
        let mut last_emitted_pct: i32 = -1;
        let mut speed_anchor_time = Instant::now();
        let mut speed_anchor_bytes = 0u64;
        let mut current_bps = 0u64;

        while rx.changed().await.is_ok() {
            let snap = rx.borrow_and_update().clone();
            let now = Instant::now();
            let dt = now.duration_since(speed_anchor_time).as_secs_f64();
            if dt >= 0.5 {
                let delta = snap.bytes_downloaded.saturating_sub(speed_anchor_bytes);
                current_bps = (delta as f64 / dt) as u64;
                speed_anchor_time = now;
                speed_anchor_bytes = snap.bytes_downloaded;
            }
            let phase_changed = snap.phase != last_phase;
            let throttle_ok =
                now.duration_since(last_emit) >= Duration::from_millis(PROGRESS_THROTTLE_MS);
            if phase_changed || throttle_ok || snap.phase == DownloadPhase::Completed {
                last_phase = snap.phase;
                last_emit = now;
                let view = JobView::from_progress(
                    slug.clone(),
                    gog_id.clone(),
                    title.clone(),
                    kind,
                    &snap,
                    current_bps,
                );
                let pct = view.progress_fraction_milli / 10;
                sink.push_job(Some(view.clone()));
                if phase_changed || pct != last_emitted_pct || snap.phase == DownloadPhase::Completed
                {
                    last_emitted_pct = pct;
                    let _ = ev_tx.send(InternalEvent::JobProgress(view));
                }
            }
        }
    });
}

async fn run_worker_loop(
    config_dir: PathBuf,
    cache_dir: PathBuf,
    sink: Arc<dyn UiSink>,
    mut cmd_rx: mpsc::UnboundedReceiver<UiCommand>,
) {
    let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();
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
    let cover_http = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(10))
        .timeout(Duration::from_secs(15))
        .user_agent(concat!("gog-nebula-gui/", env!("CARGO_PKG_VERSION")))
        .build()
        .unwrap_or_else(|_| reqwest::Client::new());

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
        checking_updates: false,
        running_games: HashMap::new(),
        active_job: None,
        cover_gen: 0,
        cover_task: None,
        last_cover_key: None,
        auth_client,
        library_client,
        cover_http,
        sink,
        ev_tx,
    };

    loop {
        tokio::select! {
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
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::PathBuf;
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
        banners: Mutex<Vec<BannerMessage>>,
        drafts: Mutex<Vec<AddExistingDraft>>,
        covers: Mutex<Vec<(u64, bool)>>,
        modal_errors: Mutex<Vec<(ModalKind, String)>>,
        modals_closed: Mutex<Vec<ModalKind>>,
        quit_ready: Mutex<bool>,
        notify: Notify,
    }

    impl UiSink for MockSink {
        fn push_snapshot(&self, snapshot: UiSnapshot) {
            self.snapshots.lock().unwrap().push(snapshot);
            self.notify.notify_waiters();
        }
        fn push_cover(&self, generation: u64, cover: Option<DecodedCover>) {
            self.covers.lock().unwrap().push((generation, cover.is_some()));
            self.notify.notify_waiters();
        }
        fn push_job(&self, _job: Option<JobView>) {
            self.notify.notify_waiters();
        }
        fn push_banner(&self, banner: BannerMessage) {
            self.banners.lock().unwrap().push(banner);
            self.notify.notify_waiters();
        }
        fn push_add_draft(&self, draft: AddExistingDraft) {
            self.drafts.lock().unwrap().push(draft);
            self.notify.notify_waiters();
        }
        fn push_launch_options(&self, _draft: LaunchOptionsDraft) {
            self.notify.notify_waiters();
        }
        fn push_runner_settings(&self, _draft: RunnerSettingsDraft) {
            self.notify.notify_waiters();
        }
        fn push_picked_path(&self, _target: PickerTarget, _path: String) {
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
        fn push_quit_ready(&self) {
            *self.quit_ready.lock().unwrap() = true;
            self.notify.notify_waiters();
        }
    }

    async fn wait_until<F: Fn() -> bool>(sink: &MockSink, pred: F) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while !pred() {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            assert!(!remaining.is_zero(), "timed out waiting for worker condition");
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

        let sink = Arc::new(MockSink::default());
        let tx = spawn_worker(cfg_dir.clone(), cache_dir, sink.clone());
        tx.send(UiCommand::Init).unwrap();
        wait_until(&sink, || !sink.snapshots.lock().unwrap().is_empty()).await;

        tx.send(UiCommand::DetectExistingDir(install_dir.clone()))
            .unwrap();
        wait_until(&sink, || !sink.drafts.lock().unwrap().is_empty()).await;
        let draft = sink.drafts.lock().unwrap().last().unwrap().clone();
        assert_eq!(draft.gog_id, "1456460669");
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
        assert!(exe.is_file(), "Remove from Nebula must never delete game files");

        tx.send(UiCommand::RequestQuit { force_stop: true }).unwrap();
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

        tx.send(UiCommand::RemoveGame { slug: "g1".into() }).unwrap();
        wait_until(&sink, || {
            sink.banners
                .lock()
                .unwrap()
                .iter()
                .any(|b| b.is_error && b.text.contains("running"))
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
        let gens: Vec<u64> = sink.covers.lock().unwrap().iter().map(|(g, _)| *g).collect();
        assert!(gens.windows(2).all(|w| w[1] >= w[0]), "stale cover gen pushed: {gens:?}");

        tx.send(UiCommand::RequestQuit { force_stop: true }).unwrap();
        wait_until(&sink, || *sink.quit_ready.lock().unwrap()).await;
        let _ = std::fs::remove_dir_all(&cfg_dir);
    }

    #[tokio::test]
    async fn test_worker_modal_errors_stay_inline_and_only_close_on_valid_save() {
        let cfg_dir = temp_dir("modal_errors");
        let cache_dir = cfg_dir.join("cache");
        let exe = cfg_dir.join("game.sh");
        std::fs::write(&exe, "#!/bin/sh\n").unwrap();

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
        assert!(!sink.modals_closed.lock().unwrap().contains(&ModalKind::Login));

        // 2. Malformed env line in RunnerSettings -> emits inline RunnerSettings error, does NOT close modal
        tx.send(UiCommand::SaveRunnerSettings(RunnerSettingsDraft {
            umu_path: "/usr/bin/true".into(),
            proton_path: "GE-Proton".into(),
            install_root: cfg_dir.to_string_lossy().into_owned(),
            env: "BAD_LINE_WITHOUT_EQUALS".into(),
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
        }))
        .unwrap();
        wait_until(&sink, || {
            sink.modals_closed
                .lock()
                .unwrap()
                .contains(&ModalKind::RunnerSettings)
        })
        .await;

        // 4. Invalid AddExisting (missing exe) -> emits inline AddExisting error, does NOT close modal
        tx.send(UiCommand::SaveAddedGame(AddExistingDraft {
            slug: "bad".into(),
            name: "Bad".into(),
            os: GameOs::Linux,
            exe: "/nonexistent/nope.sh".into(),
            ..AddExistingDraft::default()
        }))
        .unwrap();
        wait_until(&sink, || {
            sink.modal_errors
                .lock()
                .unwrap()
                .iter()
                .any(|(m, _)| *m == ModalKind::AddExisting)
        })
        .await;
        assert!(!sink
            .modals_closed
            .lock()
            .unwrap()
            .contains(&ModalKind::AddExisting));

        tx.send(UiCommand::RequestQuit { force_stop: true }).unwrap();
        wait_until(&sink, || *sink.quit_ready.lock().unwrap()).await;
        let _ = std::fs::remove_dir_all(&cfg_dir);
    }

    #[tokio::test]
    async fn test_progress_forwarder_throttles_internal_events_to_integer_percent_changes() {
        let (prog_tx, prog_rx) = watch::channel(DownloadProgress::default());
        let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();
        let sink = Arc::new(MockSink::default());

        spawn_progress_forwarder(
            "bg3".into(),
            Some("1456460669".into()),
            "Baldur's Gate 3".into(),
            JobKind::Update,
            prog_rx,
            sink,
            ev_tx,
        );

        // Send 5 updates all within 10% (100..104 out of 1000) spaced >100ms apart:
        // only ONE InternalEvent::JobProgress should be emitted for 10%!
        for bytes in [100u64, 101, 102, 103, 104] {
            prog_tx
                .send(DownloadProgress {
                    phase: DownloadPhase::Downloading,
                    bytes_downloaded: bytes,
                    bytes_to_download: 1000,
                    ..DownloadProgress::default()
                })
                .unwrap();
            tokio::time::sleep(Duration::from_millis(115)).await;
        }
        // Now advance to 11% (112/1000) -> emits a second InternalEvent::JobProgress
        prog_tx
            .send(DownloadProgress {
                phase: DownloadPhase::Downloading,
                bytes_downloaded: 112,
                bytes_to_download: 1000,
                ..DownloadProgress::default()
            })
            .unwrap();
        tokio::time::sleep(Duration::from_millis(150)).await;
        drop(prog_tx);

        let mut events = Vec::new();
        while let Ok(ev) = ev_rx.try_recv() {
            if let InternalEvent::JobProgress(v) = ev {
                events.push(v.progress_fraction_milli / 10);
            }
        }
        assert_eq!(
            events,
            vec![10, 11],
            "expected one JobProgress snapshot event per integer percent, got: {events:?}"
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
        assert!(saw_launching, "expected at least one launching snapshot before Running");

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

        tx.send(UiCommand::RequestQuit { force_stop: true }).unwrap();
        wait_until(&sink, || *sink.quit_ready.lock().unwrap()).await;
        let _ = std::fs::remove_dir_all(&cfg_dir);
    }
}
