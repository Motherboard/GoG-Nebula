use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use nebula_core::auth::{current_unix_secs, load_tokens, save_tokens_atomic, AuthTokens};
use nebula_core::config::{config_file_path, AppConfig, GameConfig, GameOs};
use nebula_core::downloader::{DownloadPhase, DownloadProgress, InstallSummary};
use nebula_core::error::NebulaError;
use nebula_core::library::{save_library_cache_atomic, UpdateCheckStatus};
use tokio::sync::{watch, Notify};

use crate::covers::DecodedCover;
use crate::state::{
    detect_add_existing, sample_game, sample_job, AddExistingDraft, BannerMessage, GameKey,
    JobKind, JobRef, JobView, LaunchOptionsDraft, RunnerSettingsDraft,
};

use super::*;

static TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

pub(crate) fn temp_dir(tag: &str) -> PathBuf {
    let id = TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "nebula_gui_worker_{tag}_{}_{id}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[derive(Default)]
pub(super) struct MockSink {
    pub(super) snapshots: Mutex<Vec<UiSnapshot>>,
    pub(super) plays: Mutex<Vec<PlayView>>,
    pub(super) proton: Mutex<Vec<Option<ProtonBannerView>>>,
    pub(super) social: Mutex<Vec<SocialSnapshot>>,
    jobs: Mutex<Vec<Option<JobView>>>,
    pub(super) banners: Mutex<Vec<BannerMessage>>,
    drafts: Mutex<Vec<AddExistingDraft>>,
    launch_options: Mutex<Vec<LaunchOptionsDraft>>,
    pub(super) runner_settings: Mutex<Vec<RunnerSettingsDraft>>,
    pub(super) covers: Mutex<Vec<(u64, bool)>>,
    modal_errors: Mutex<Vec<(ModalKind, String)>>,
    modals_closed: Mutex<Vec<ModalKind>>,
    in_place_questions: Mutex<Vec<InPlaceQuestion>>,
    confirm_close_count: Mutex<usize>,
    shutting_down: Mutex<bool>,
    pub(super) quit_ready: Mutex<bool>,
    pub(super) search_cleared: Mutex<usize>,
    pub(super) shows_over_games: AtomicBool,
    notify: Notify,
}

impl UiSink for MockSink {
    fn push_social(&self, snapshot: SocialSnapshot) {
        self.social.lock().unwrap().push(snapshot);
        self.notify.notify_waiters();
    }
    fn push_proton(&self, banner: Option<ProtonBannerView>) {
        self.proton.lock().unwrap().push(banner);
        self.notify.notify_waiters();
    }
    fn push_snapshot(&self, snapshot: UiSnapshot) {
        self.snapshots.lock().unwrap().push(snapshot);
        self.notify.notify_waiters();
    }
    fn push_play(&self, view: PlayView) {
        self.plays.lock().unwrap().push(view);
        self.notify.notify_waiters();
    }
    fn shows_over_games(&self) -> bool {
        self.shows_over_games.load(Ordering::Relaxed)
    }
    fn clear_search(&self) {
        *self.search_cleared.lock().unwrap() += 1;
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
    fn push_in_place_question(&self, question: InPlaceQuestion) {
        self.in_place_questions.lock().unwrap().push(question);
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

pub(super) async fn wait_until<F: Fn() -> bool>(sink: &MockSink, pred: F) {
    // Linux games count as running after 5 seconds.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    while !pred() {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        assert!(
            !remaining.is_zero(),
            "timed out waiting for worker condition"
        );
        let _ = tokio::time::timeout(Duration::from_millis(50), sink.notify.notified()).await;
    }
}

/// Services at an address where nothing listens, so that no test reaches GOG.
pub(super) fn services_nowhere() -> WorkerServices {
    let nowhere = "http://127.0.0.1:1";
    let url = || nowhere.to_string();
    WorkerServices {
        auth_client: AuthClient::with_base_urls(url(), url()).unwrap(),
        library_client: LibraryClient::with_base_urls(url(), url(), url()).unwrap(),
        cover_http: nebula_core::http::client_builder().build().unwrap(),
        social_client: SocialClient::with_base_urls(nowhere, nowhere, nowhere, nowhere).unwrap(),
        pusher_url: "ws://127.0.0.1:1/".into(),
        proton_client: ProtonClient::with_api_url(nowhere).unwrap(),
        comm_addr: "127.0.0.1:0".parse().unwrap(),
        notifier: Arc::new(NoNotifier),
        program: None,
        data_home: "/nonexistent/data".into(),
        default_config_dir: "/nonexistent/config".into(),
    }
}

struct NoNotifier;

impl DesktopNotifier for NoNotifier {
    fn notify(&self, _title: String, _body: String) {}
}

/// Like the real one, but never talks to GOG.
fn spawn_worker(
    config_dir: PathBuf,
    cache_dir: PathBuf,
    sink: Arc<dyn UiSink>,
) -> mpsc::UnboundedSender<UiCommand> {
    spawn_worker_with(config_dir, cache_dir, sink, services_nowhere())
}

pub(super) fn spawn_worker_with(
    config_dir: PathBuf,
    cache_dir: PathBuf,
    sink: Arc<dyn UiSink>,
    services: WorkerServices,
) -> mpsc::UnboundedSender<UiCommand> {
    let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
    tokio::spawn(run_worker_loop_with_shutdown(
        config_dir,
        cache_dir,
        sink,
        cmd_rx,
        services,
        Duration::from_secs(AUTO_UPDATE_INTERVAL_SECS),
        std::future::pending(),
    ));
    cmd_tx
}

async fn run_worker_loop_with_clients(
    config_dir: PathBuf,
    cache_dir: PathBuf,
    sink: Arc<dyn UiSink>,
    cmd_rx: mpsc::UnboundedReceiver<UiCommand>,
    auth_client: AuthClient,
    library_client: LibraryClient,
    auto_update_interval: Duration,
) {
    let services = WorkerServices {
        auth_client,
        library_client,
        ..services_nowhere()
    };
    run_worker_loop_with_shutdown(
        config_dir,
        cache_dir,
        sink,
        cmd_rx,
        services,
        auto_update_interval,
        std::future::pending(),
    )
    .await;
}

/// A `WorkerState` with default config and no tasks, for driving
/// `handle_command` / `handle_internal` directly.
pub(super) fn test_state(cfg_dir: &Path, sink: Arc<MockSink>) -> WorkerState {
    let (ev_tx, _ev_rx) = mpsc::unbounded_channel();
    WorkerState::new(
        cfg_dir.to_path_buf(),
        cfg_dir.to_path_buf(),
        services_nowhere(),
        sink,
        ev_tx,
    )
}

pub(super) async fn write_http(stream: &mut tokio::net::TcpStream, status: &str, body: &str) {
    let resp = format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = tokio::io::AsyncWriteExt::write_all(stream, resp.as_bytes()).await;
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

    let other_dir = cfg_dir.join("g2");
    std::fs::create_dir(&other_dir).unwrap();

    let mut cfg = AppConfig::default_for_host();
    cfg.runner.performance_mode = false;
    cfg.games.clear();
    cfg.updates.auto_check_updates = false;
    cfg.add_game(
        "g1".into(),
        GameConfig {
            install_dir: Some(cfg_dir.clone()),
            ..sample_game("Game One", Some("1001"), GameOs::Linux, script.clone())
        },
    );
    cfg.add_game(
        "g2".into(),
        GameConfig {
            install_dir: Some(other_dir),
            ..sample_game("Game Two", Some("1002"), GameOs::Linux, script)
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
        use_wayland: true,
        env: "BAD_LINE_WITHOUT_EQUALS".into(),
        auto_check_updates: true,
        max_parallel_update_checks: "4".into(),
        appear_online: true,
        desktop_notifications: true,
        prefer_ipv4: true,
        ipv4_timeout_ms: "1000".into(),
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
        use_wayland: true,
        env: "DXVK_HUD=fps".into(),
        auto_check_updates: false,
        max_parallel_update_checks: "6".into(),
        appear_online: true,
        desktop_notifications: true,
        prefer_ipv4: true,
        ipv4_timeout_ms: "1000".into(),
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
        sink.modal_errors
            .lock()
            .unwrap()
            .iter()
            .any(|(m, msg)| *m == ModalKind::AddExisting && msg.contains("invalid path for exe"))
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
async fn test_the_list_of_games_is_shown_again_once_per_percent() {
    let cfg_dir = temp_dir("percent_snapshots");
    let sink = Arc::new(MockSink::default());
    let mut state = test_state(&cfg_dir, sink.clone());
    state.active_job = Some(active_job(7, sample_job("bg3", JobKind::Update)));
    let (prog_tx, prog_rx) = watch::channel(DownloadProgress::default());
    let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();
    let job = sample_job("bg3", JobKind::Update);
    let _handle = spawn_progress_forwarder(7, job, prog_rx, ev_tx);
    tokio::task::yield_now().await;

    let bytes = [100, 101, 102, 103, 104, 112];
    for bytes_downloaded in bytes {
        prog_tx.send_modify(|progress| {
            progress.phase = DownloadPhase::Downloading;
            progress.bytes_downloaded = bytes_downloaded;
            progress.bytes_to_download = 1000;
        });
        tokio::time::sleep(Duration::from_millis(115)).await;
        while let Ok(event) = ev_rx.try_recv() {
            state.handle_internal(event).await;
        }
    }

    let snapshots = sink.snapshots.lock().unwrap();
    let footers: Vec<_> = snapshots.iter().map(|s| s.footer_status.as_str()).collect();
    let expected = [10, 11].map(|percent| format!("Updating Baldur's Gate 3: {percent}%"));
    assert_eq!(footers, expected);
    assert_eq!(sink.jobs.lock().unwrap().len(), bytes.len());
    let _ = std::fs::remove_dir_all(&cfg_dir);
}

/// An update that goes on after a cancel starts with bytes it already has.
#[tokio::test(start_paused = true)]
async fn test_bytes_from_an_earlier_download_do_not_count_as_speed() {
    let (prog_tx, prog_rx) = watch::channel(DownloadProgress::default());
    let (ev_tx, mut ev_rx) = mpsc::unbounded_channel();
    let _handle = spawn_progress_forwarder(7, sample_job("bg3", JobKind::Update), prog_rx, ev_tx);
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_millis(900)).await;

    prog_tx
        .send(DownloadProgress {
            phase: DownloadPhase::Downloading,
            bytes_downloaded: 500_000_000,
            bytes_to_download: 1_000_000_000,
            ..DownloadProgress::default()
        })
        .unwrap();
    let Some(InternalEvent::JobProgress { view, .. }) = ev_rx.recv().await else {
        panic!("no progress");
    };

    assert_eq!(view.progress_fraction_milli, 500);
    assert_eq!(view.speed_label, "");
}

#[tokio::test]
async fn test_worker_launch_emits_launch_progress_and_transitions_to_running() {
    use std::os::unix::fs::PermissionsExt;

    let cfg_dir = temp_dir("launch_progress_worker");
    let cache_dir = cfg_dir.join("cache");
    let script = cfg_dir.join("slow_linux_game.sh");
    std::fs::write(&script, "#!/bin/sh\nexec sleep 30\n").unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();

    let mut cfg = AppConfig::default_for_host();
    cfg.runner.performance_mode = false;
    cfg.games.clear();
    cfg.add_game(
        "demo".into(),
        GameConfig {
            install_dir: Some(cfg_dir.clone()),
            working_dir: Some(cfg_dir.clone()),
            ..sample_game("Demo Linux Game", None, GameOs::Linux, script)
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

/// Launches a Windows game with a stand-in for umu and returns its sink, the
/// commands of the window and the folder to delete.
async fn launch_with_mock_umu(
    name: &str,
    umu_script: &str,
) -> (Arc<MockSink>, mpsc::UnboundedSender<UiCommand>, PathBuf) {
    let cfg_dir = config_with_mock_umu(name, umu_script);
    let sink = Arc::new(MockSink::default());
    let tx = spawn_worker(cfg_dir.clone(), cfg_dir.join("cache"), sink.clone());
    tx.send(UiCommand::Init).unwrap();
    wait_until(&sink, || !sink.snapshots.lock().unwrap().is_empty()).await;
    tx.send(launch_demo()).unwrap();
    (sink, tx, cfg_dir)
}

pub(super) fn launch_demo() -> UiCommand {
    UiCommand::LaunchGame {
        slug: "demo".into(),
        offline: true,
    }
}

/// A folder with the settings for a Windows game, "demo". umu's own data folder
/// is in it too.
pub(super) fn config_with_mock_umu(name: &str, umu_script: &str) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;

    let cfg_dir = temp_dir(name);
    let umu = cfg_dir.join("umu-run");
    std::fs::write(&umu, umu_script).unwrap();
    std::fs::set_permissions(&umu, std::fs::Permissions::from_mode(0o755)).unwrap();
    let exe = cfg_dir.join("game.exe");
    std::fs::write(&exe, "").unwrap();

    let mut cfg = AppConfig::default_for_host();
    cfg.runner.performance_mode = false;
    cfg.runner.umu_path = umu;
    cfg.runner.env = [("UMU_FOLDERS_PATH".into(), cfg_dir.display().to_string())].into();
    cfg.games.clear();
    cfg.add_game(
        "demo".into(),
        GameConfig {
            prefix: cfg_dir.clone(),
            install_dir: Some(cfg_dir.clone()),
            working_dir: Some(cfg_dir.clone()),
            ..sample_game("Demo Game", None, GameOs::Windows, exe)
        },
    );
    cfg.save_atomic(&config_file_path(&cfg_dir)).unwrap();
    cfg_dir
}

#[tokio::test]
async fn test_worker_shows_the_proton_download_and_can_stop_it() {
    let (sink, tx, cfg_dir) = launch_with_mock_umu(
        "launch_proton_download",
        "#!/bin/sh\n\
         echo 'INFO: umu-launcher version 1.4.4 (3.14.10)' >&2\n\
         echo 'INFO: Downloading GE-Proton11-20.tar.gz...' >&2\n\
         exec sleep 30\n",
    )
    .await;
    wait_until(&sink, || {
        sink.snapshots.lock().unwrap().last().is_some_and(|s| {
            s.footer_status == "Launching Demo Game: Downloading GE-Proton11-20..."
        })
    })
    .await;

    tx.send(UiCommand::StopGame {
        slug: "demo".into(),
    })
    .unwrap();
    wait_until(&sink, || {
        let banners = sink.banners.lock().unwrap();
        banners.iter().any(|b| b.text == "Stopped Demo Game.")
    })
    .await;
    assert!(!sink.banners.lock().unwrap().iter().any(|b| b.is_error));

    tx.send(UiCommand::RequestQuit { force_stop: true })
        .unwrap();
    wait_until(&sink, || *sink.quit_ready.lock().unwrap()).await;
    let _ = std::fs::remove_dir_all(&cfg_dir);
}

#[tokio::test]
async fn test_worker_says_when_proton_could_not_be_downloaded() {
    let (sink, tx, cfg_dir) = launch_with_mock_umu(
        "launch_proton_download_failed",
        "#!/bin/sh\n\
         echo 'INFO: umu-launcher version 1.4.4 (3.14.10)' >&2\n\
         echo 'INFO: Downloading GE-Proton11-20.tar.gz...' >&2\n\
         echo 'ERROR: Aborting Proton install due to network error' >&2\n",
    )
    .await;
    wait_until(&sink, || {
        sink.banners.lock().unwrap().iter().any(|b| {
            b.is_error
                && b.text.starts_with(
                    "Game Demo Game failed: GE-Proton11-20 could not be downloaded or installed.",
                )
        })
    })
    .await;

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
    // An automatic check does not make the running one automatic.
    sched.enqueue("g3".into(), UpdatePriority::Low, false);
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
    cfg.runner.performance_mode = false;
    cfg.games.clear();
    cfg.updates.auto_check_updates = false;
    cfg.add_game(
        "g1".into(),
        GameConfig {
            install_dir: Some(cfg_dir.clone()),
            ..sample_game("Game One", Some("1207658924"), GameOs::Linux, script)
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
    use tokio::io::AsyncReadExt;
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
            prefix: cfg_dir.clone(),
            install_dir: Some(cfg_dir.clone()),
            ..sample_game("Game One", Some("1207658924"), GameOs::Windows, exe)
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
                write_http(&mut stream, "200 OK", body).await;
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
    use tokio::io::AsyncReadExt;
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
                prefix: cfg_dir.clone(),
                install_dir: Some(cfg_dir.clone()),
                ..sample_game(
                    &format!("Game {slug}"),
                    Some(id),
                    GameOs::Windows,
                    exe.clone(),
                )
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
                write_http(&mut stream, status, &body).await;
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
        use_wayland: true,
        env: String::new(),
        auto_check_updates: true,
        max_parallel_update_checks: "4".into(),
        appear_online: true,
        desktop_notifications: true,
        prefer_ipv4: true,
        ipv4_timeout_ms: "1000".into(),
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
            install_dir: Some(cli_dir.clone()),
            ..sample_game("CLI Installed Game", Some("9999"), GameOs::Linux, exe)
        },
    );
    disk_cfg.save_atomic(&cfg_path).unwrap();

    // Save Runner Settings from the GUI
    tx2.send(UiCommand::SaveRunnerSettings(RunnerSettingsDraft {
        umu_path: "/usr/bin/true".into(),
        proton_path: "GE-Proton-Custom".into(),
        install_root: cli_dir.to_string_lossy().into_owned(),
        use_wayland: true,
        env: String::new(),
        auto_check_updates: false,
        max_parallel_update_checks: "6".into(),
        appear_online: true,
        desktop_notifications: true,
        prefer_ipv4: true,
        ipv4_timeout_ms: "1000".into(),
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

#[tokio::test]
async fn test_settings_show_and_save_the_network_section() {
    let dir = temp_dir("network_settings");
    let path = config_file_path(&dir);
    let mut cfg = AppConfig::default_for_host();
    cfg.games.clear();
    cfg.updates.auto_check_updates = false;
    cfg.network.prefer_ipv4 = false;
    cfg.network.ipv4_timeout_ms = 60_000;
    cfg.save_atomic(&path).unwrap();
    let sink = Arc::new(MockSink::default());
    let mut state = test_state(&dir, sink.clone());

    state.handle_command(UiCommand::OpenRunnerSettings).await;
    let shown = sink.runner_settings.lock().unwrap().last().unwrap().clone();
    assert!(!shown.prefer_ipv4);
    // What is used, as saving anything else would be refused.
    assert_eq!(shown.ipv4_timeout_ms, "5000");

    let save = |ipv4_timeout_ms: &str| {
        UiCommand::SaveRunnerSettings(RunnerSettingsDraft {
            prefer_ipv4: true,
            ipv4_timeout_ms: ipv4_timeout_ms.into(),
            ..shown.clone()
        })
    };
    let before = std::fs::read(&path).unwrap();
    state.handle_command(save("50")).await;
    let errors = sink.modal_errors.lock().unwrap().clone();
    assert!(matches!(&errors[..], [(ModalKind::RunnerSettings, _)]));
    assert_eq!(std::fs::read(&path).unwrap(), before);

    state.handle_command(save("300")).await;
    let saved = AppConfig::load_or_init(&path).unwrap().network;
    assert!(saved.prefer_ipv4);
    assert_eq!(saved.ipv4_timeout_ms, 300);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_settings_show_and_save_global_and_per_game_wayland() {
    let dir = temp_dir("wayland_settings");
    let path = config_file_path(&dir);
    let exe = dir.join("game.exe");
    std::fs::write(&exe, b"stub").unwrap();

    let mut cfg = AppConfig::default_for_host();
    cfg.games.clear();
    cfg.updates.auto_check_updates = false;
    cfg.add_game(
        "g1".into(),
        GameConfig {
            prefix: dir.clone(),
            install_dir: Some(dir.clone()),
            ..sample_game("Game One", Some("1001"), GameOs::Windows, exe)
        },
    );
    cfg.save_atomic(&path).unwrap();

    let sink = Arc::new(MockSink::default());
    let mut state = test_state(&dir, sink.clone());

    // Wayland is off by default; turning it on persists to config.toml.
    state.handle_command(UiCommand::OpenRunnerSettings).await;
    let runner_shown = sink.runner_settings.lock().unwrap().last().unwrap().clone();
    assert!(!runner_shown.use_wayland);

    state
        .handle_command(UiCommand::SaveRunnerSettings(RunnerSettingsDraft {
            use_wayland: true,
            ..runner_shown
        }))
        .await;
    assert!(AppConfig::load_or_init(&path).unwrap().runner.use_wayland);

    // Per-game Launch Options reflects global_use_wayland=true and starts on inherit (None).
    state
        .handle_command(UiCommand::OpenLaunchOptions("g1".into()))
        .await;
    let launch_shown = sink.launch_options.lock().unwrap().last().unwrap().clone();
    assert_eq!(launch_shown.use_wayland, None);
    assert!(launch_shown.global_use_wayland);

    // Save per-game override to Wayland (Some(true)).
    state
        .handle_command(UiCommand::SaveLaunchOptions(LaunchOptionsDraft {
            use_wayland: Some(true),
            ..launch_shown.clone()
        }))
        .await;
    assert_eq!(
        AppConfig::load_or_init(&path)
            .unwrap()
            .get_game("g1")
            .unwrap()
            .use_wayland,
        Some(true)
    );

    // Save per-game override to XWayland (Some(false)).
    state
        .handle_command(UiCommand::SaveLaunchOptions(LaunchOptionsDraft {
            use_wayland: Some(false),
            ..launch_shown.clone()
        }))
        .await;
    assert_eq!(
        AppConfig::load_or_init(&path)
            .unwrap()
            .get_game("g1")
            .unwrap()
            .use_wayland,
        Some(false)
    );

    // Reset per-game override back to Global (None).
    state
        .handle_command(UiCommand::SaveLaunchOptions(LaunchOptionsDraft {
            use_wayland: None,
            ..launch_shown
        }))
        .await;
    assert_eq!(
        AppConfig::load_or_init(&path)
            .unwrap()
            .get_game("g1")
            .unwrap()
            .use_wayland,
        None
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_is_job_on_game_matches_slug_or_same_non_empty_gog_id() {
    let cfg_dir = temp_dir("job_on_game");
    let mut state = test_state(&cfg_dir, Arc::new(MockSink::default()));
    assert!(!state.is_job_on_game("bg3", Some("1456460669")));
    state.active_job = Some(active_job(1, sample_job("bg3", JobKind::Update)));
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
    let mut state = test_state(&cfg_dir, sink.clone());

    state.active_job = Some(active_job(1, sample_job("bg3", JobKind::Verify)));
    state
        .handle_internal(InternalEvent::JobFinished {
            job_id: 1,
            outcome: JobOutcome::Failed(NebulaError::Download(
                "blocking task failed: task 12 was cancelled".into(),
            )),
        })
        .await;
    let last = sink.banners.lock().unwrap().last().cloned().unwrap();
    assert!(
        last.is_error,
        "a failure must show an error banner: {last:?}"
    );
    assert!(last.text.contains("failed"), "{last:?}");

    state.active_job = Some(active_job(2, sample_job("bg3", JobKind::Verify)));
    state
        .handle_internal(InternalEvent::JobFinished {
            job_id: 2,
            outcome: JobOutcome::from(Err(NebulaError::Cancelled)),
        })
        .await;
    let last = sink.banners.lock().unwrap().last().cloned().unwrap();
    assert!(!last.is_error, "{last:?}");
    assert_eq!(last.text, "Verifying bg3 cancelled.");
    let _ = std::fs::remove_dir_all(&cfg_dir);
}

/// The player can have selected another game or other options meanwhile.
#[tokio::test]
async fn test_no_room_asks_and_a_yes_repeats_the_same_job() {
    let cfg_dir = temp_dir("in_place_yes");
    let sink = Arc::new(MockSink::default());
    let mut state = test_state(&cfg_dir, sink.clone());
    let mut config = AppConfig::default_for_host();
    config.games.clear();
    let exe = cfg_dir.join("bg3.exe");
    let bg3 = sample_game("Baldur's Gate 3", Some("7"), GameOs::Linux, exe);
    config.add_game("bg3".into(), bg3);
    state.set_config(config);
    state.library_cache = Some(LibraryCache {
        owned_ids: vec![7, 8],
        games: vec![nebula_core::library::OwnedGame {
            id: 8,
            slug: "stub".into(),
            title: "Stub Game".into(),
            image: None,
            works_on: Default::default(),
            dlc_count: 0,
        }],
        ..LibraryCache::default()
    });
    let install = |in_place| UiCommand::InstallGame {
        id_or_slug: "8".into(),
        os: GameOs::Linux,
        lang: "de-DE".into(),
        include_dlcs: false,
        dir_override: Some(cfg_dir.join("elsewhere")),
        in_place,
    };
    let update = |in_place| UiCommand::UpdateGame {
        slug: "bg3".into(),
        in_place,
    };
    let cases = [
        (install(false), install(true), JobKind::Install, "Stub Game"),
        (
            update(false),
            update(true),
            JobKind::Update,
            "Baldur's Gate 3",
        ),
    ];
    for (command, in_place, kind, title) in cases {
        state.handle_command(command).await;
        let job_id = state.active_job.as_ref().unwrap().id;
        let job = state.job().unwrap().clone();
        let no_room = NebulaError::NoRoomToDownloadFirst {
            download: 30,
            available: 20,
        };
        state
            .handle_internal(InternalEvent::JobFinished {
                job_id,
                outcome: JobOutcome::from(Err(no_room)),
            })
            .await;
        let question = sink.in_place_questions.lock().unwrap().pop().unwrap();
        let expected = InPlaceQuestion {
            title: title.into(),
            is_install: kind == JobKind::Install,
            download: 30,
            available: 20,
        };
        assert_eq!(question, expected);
        assert_eq!(job.kind, kind);
        assert!(sink.in_place_questions.lock().unwrap().is_empty());
        assert!(sink.banners.lock().unwrap().is_empty());
        assert!(state.active_job.is_none(), "nothing starts without a yes");
        let repeated = format!("{:?}", state.in_place_job);
        assert_eq!(repeated, format!("{:?}", Some(in_place)));

        state.handle_command(UiCommand::ChangeInPlace).await;

        let again = state.active_job.take().expect("the job starts again");
        assert_eq!(again.latest_view.job, job);
        assert_ne!(again.id, job_id);
    }
    let _ = std::fs::remove_dir_all(&cfg_dir);
}

#[tokio::test]
async fn test_events_of_a_job_that_is_not_active_are_ignored() {
    let cfg_dir = temp_dir("late_job_progress");
    let sink = Arc::new(MockSink::default());
    let mut state = test_state(&cfg_dir, sink.clone());

    let view_done = JobView::from_progress(
        sample_job("bg3", JobKind::Update),
        &DownloadProgress {
            phase: DownloadPhase::Completed,
            bytes_downloaded: 100,
            bytes_to_download: 100,
            ..DownloadProgress::default()
        },
        0,
    );
    state.active_job = Some(active_job(1, sample_job("bg3", JobKind::Update)));

    // Events of another job change nothing.
    state
        .handle_internal(InternalEvent::JobProgress {
            job_id: 2,
            view: view_done.clone(),
        })
        .await;
    state
        .handle_internal(InternalEvent::JobFinished {
            job_id: 2,
            outcome: JobOutcome::Cancelled,
        })
        .await;
    assert!(state.active_job.is_some());
    assert!(sink.jobs.lock().unwrap().is_empty());

    // Job finishes -> clears panel (push_job(None))
    state
        .handle_internal(InternalEvent::JobFinished {
            job_id: 1,
            outcome: JobOutcome::Cancelled,
        })
        .await;
    assert!(sink.jobs.lock().unwrap().last().unwrap().is_none());

    // Late 100% progress event arrives afterwards -> must be ignored!
    state
        .handle_internal(InternalEvent::JobProgress {
            job_id: 1,
            view: view_done,
        })
        .await;
    assert!(
        sink.jobs.lock().unwrap().last().unwrap().is_none(),
        "late JobProgress after JobFinished must not re-open progress panel"
    );
    let _ = std::fs::remove_dir_all(&cfg_dir);
}

#[tokio::test]
async fn test_worker_removing_queued_game_during_update_all_still_emits_summary() {
    use tokio::io::AsyncReadExt;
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
                prefix: cfg_dir.clone(),
                install_dir: Some(cfg_dir.clone()),
                ..sample_game(
                    &format!("Game {slug}"),
                    Some(id),
                    GameOs::Windows,
                    exe.clone(),
                )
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
                write_http(&mut stream, "200 OK", &body).await;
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
    use tokio::io::AsyncReadExt;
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
            username: "test_user".into(),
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
            write_http(&mut stream, "200 OK", body).await;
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
    use tokio::io::AsyncReadExt;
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
            username: "test_user".into(),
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
            write_http(&mut stream, "200 OK", body).await;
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
            username: "test_user".into(),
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
    let mut cfg = AppConfig::default_for_host();
    cfg.games.clear();
    let mut state = WorkerState {
        config: cfg,
        ..test_state(&cfg_dir, sink)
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
    state
        .handle_internal(InternalEvent::UpdateCheckFinished {
            check_id: id1,
            slug: "removed_game".into(),
            result: Ok(UpdateCheckStatus::UpdateAvailable {
                installed_build_id: "1".into(),
                latest_build_id: "2".into(),
                latest_version_name: "v2".into(),
            }),
        })
        .await;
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
    cfg.runner.performance_mode = false;
    cfg.games.clear();
    cfg.add_game(
        "g1".into(),
        GameConfig {
            install_dir: Some(cfg_dir.clone()),
            ..sample_game("Game One", None, GameOs::Linux, script)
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
    use tokio::io::AsyncReadExt;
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
            write_http(&mut stream, "200 OK", body).await;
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
            expected_user_id: "42".into(),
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
            install_dir: Some(cfg_dir.clone()),
            ..sample_game("Game One", Some("1001"), GameOs::Linux, exe.clone())
        },
    );
    cfg.save_atomic(&config_file_path(&cfg_dir)).unwrap();

    let sink = Arc::new(MockSink::default());
    let mut state = WorkerState {
        config: cfg,
        selected_key: Some(GameKey::Installed("g1".into())),
        ..test_state(&cfg_dir, sink)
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
            working_dir: String::new(),
            use_wayland: None,
            global_use_wayland: true,
            args: String::new(),
            env: String::new(),
        }))
        .await;
    assert!(!state.updates.contains_key("g1"));

    // Late result from cancelled check id1 must NOT stamp badge back
    state
        .handle_internal(InternalEvent::UpdateCheckFinished {
            check_id: id1,
            slug: "g1".into(),
            result: Ok(UpdateCheckStatus::UpdateAvailable {
                installed_build_id: "1".into(),
                latest_build_id: "2".into(),
                latest_version_name: "v2".into(),
            }),
        })
        .await;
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
        "Unreal Gold isn't in your GOG library. If you bought it recently, use Sync Library and try again.",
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
            install_dir: Some(cfg_dir.clone()),
            args: vec!["--skip-launcher".into()],
            ..sample_game(
                "Baldur's Gate 3",
                Some("1456460669"),
                GameOs::Linux,
                exe1.clone(),
            )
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
            install_dir: Some(cfg_dir.clone()),
            ..sample_game("Old Name", Some("1001"), GameOs::Linux, exe.clone())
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
            install_dir: Some(cfg_dir.clone()),
            ..sample_game(
                "Baldur's Gate 3",
                Some("1456460669"),
                GameOs::Linux,
                exe.clone(),
            )
        },
    );
    cfg.save_atomic(&config_file_path(&cfg_dir)).unwrap();

    let sink = Arc::new(MockSink::default());
    let mut state = WorkerState {
        config: cfg,
        selected_key: Some(GameKey::Installed("bg3".into())),
        ..test_state(&cfg_dir, sink)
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
    state.active_job = Some(active_job(1, sample_job("bg3", JobKind::Update)));
    state
        .handle_internal(InternalEvent::JobFinished {
            job_id: 1,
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
        })
        .await;

    // Late check started before Update finished reports stale UpdateAvailable
    state
        .handle_internal(InternalEvent::UpdateCheckFinished {
            check_id,
            slug: "bg3".into(),
            result: Ok(UpdateCheckStatus::UpdateAvailable {
                installed_build_id: "100".into(),
                latest_build_id: "200".into(),
                latest_version_name: "v2.0".into(),
            }),
        })
        .await;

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
            install_dir: Some(cfg_dir.clone()),
            ..sample_game("Game Under Custom Slug", Some("9999"), GameOs::Linux, exe)
        },
    );
    cfg.save_atomic(&config_file_path(&cfg_dir)).unwrap();

    let sink = Arc::new(MockSink::default());
    let mut state = WorkerState {
        config: cfg,
        selected_key: Some(GameKey::Installed("slug_b".into())),
        active_job: Some(active_job(
            1,
            JobRef {
                gog_id: Some("9999".into()),
                ..sample_job("slug_a", JobKind::Install)
            },
        )),
        ..test_state(&cfg_dir, sink.clone())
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

    let _handle = spawn_progress_forwarder(9, sample_job("bg3", JobKind::Update), prog_rx, ev_tx);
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

    let _handle = spawn_progress_forwarder(11, sample_job("bg3", JobKind::Update), prog_rx, ev_tx);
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
            install_dir: Some(cfg_dir.clone()),
            ..sample_game("Installed Game", Some("1001"), GameOs::Linux, exe)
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
        expected_user_id: "42".into(),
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
    assert!(!inst_detail.guards.can_play_online);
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
    let mut state = WorkerState {
        config: cfg,
        library_cache: Some(make_cache(Some("111"))),
        tab: GameTab::Library,
        selected_key: Some(GameKey::Library("9001".into())),
        login_in_flight: true,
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
        ..test_state(&cfg_dir, sink.clone())
    };
    save_library_cache_atomic(&cache_path, state.library_cache.as_ref().unwrap()).unwrap();

    // 1. Sign in as DIFFERENT user "222": clears cache & file BEFORE syncing, and starts sync
    state
        .handle_internal(InternalEvent::LoginFinished(Ok(AuthTokens {
            user_id: "222".into(),
            username: "acct_b".into(),
            access_token: "tok_b".into(),
            refresh_token: "ref_b".into(),
            expires_at: current_unix_secs() + 3600,
        })))
        .await;
    assert!(state.library_cache.is_none());
    assert!(!cache_path.exists());
    assert!(state.sync_slot.is_running());
    state.sync_slot.cancel();

    // 2. Sign in as SAME user "222": keeps cache visible while STILL starting a sync
    state.library_cache = Some(make_cache(Some("222")));
    save_library_cache_atomic(&cache_path, state.library_cache.as_ref().unwrap()).unwrap();
    state
        .handle_internal(InternalEvent::LoginFinished(Ok(AuthTokens {
            user_id: "222".into(),
            username: "acct_b".into(),
            access_token: "tok_b2".into(),
            refresh_token: "ref_b2".into(),
            expires_at: current_unix_secs() + 3600,
        })))
        .await;
    assert!(state.library_cache.is_some());
    assert!(cache_path.exists());
    assert!(state.sync_slot.is_running());
    state.sync_slot.cancel();

    // 3. Sign in with UNKNOWN owner (legacy cache with user_id = None): keeps cache and starts sync
    state.library_cache = Some(make_cache(None));
    save_library_cache_atomic(&cache_path, state.library_cache.as_ref().unwrap()).unwrap();
    state
        .handle_internal(InternalEvent::LoginFinished(Ok(AuthTokens {
            user_id: "333".into(),
            username: "acct_c".into(),
            access_token: "tok_c".into(),
            refresh_token: "ref_c".into(),
            expires_at: current_unix_secs() + 3600,
        })))
        .await;
    assert!(state.library_cache.is_some());
    assert!(cache_path.exists());
    assert!(state.sync_slot.is_running());
    state.sync_slot.cancel();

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
    let mut cover_slot = TaskSlot::default();
    let gen_before = cover_slot.start(|_| tokio::spawn(std::future::pending()));
    let mut state = WorkerState {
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
        tab: GameTab::Library,
        selected_key: Some(GameKey::Library("9001".into())),
        cover_slot,
        last_cover_key: Some("9001".into()),
        auth_view: AuthView::of(&tokens_of("42", "acct_a")),
        ..test_state(&cfg_dir, sink.clone())
    };

    state
        .handle_command(UiCommand::SignOut {
            expected_user_id: "42".into(),
            remove_library: true,
        })
        .await;
    assert!(
        state.cover_slot.generation() > gen_before,
        "SignOut must end the cover task"
    );

    // Late CoverReady from pre-signout generation must be ignored
    state
        .handle_internal(InternalEvent::CoverReady {
            generation: gen_before,
            cover: Some(DecodedCover {
                width: 1,
                height: 1,
                rgba: vec![255, 0, 0, 255],
            }),
        })
        .await;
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
async fn test_a_cover_is_loaded_once_and_goes_with_its_game() {
    let cfg_dir = temp_dir("cover_once");
    let sink = Arc::new(MockSink::default());
    let mut state = test_state(&cfg_dir, sink.clone());
    let exe = cfg_dir.join("g1.sh");
    state.config.games = BTreeMap::from([("g1", Some("1001")), ("no_cover", None)].map(
        |(slug, gog_id)| {
            let game = sample_game(slug, gog_id, GameOs::Linux, exe.clone());
            (slug.to_string(), game)
        },
    ));
    state.selected_key = Some(GameKey::Installed("g1".into()));

    state.push_snapshot_and_maybe_cover();
    state.push_snapshot_and_maybe_cover();

    assert!(state.cover_slot.is_running());
    assert_eq!(*sink.covers.lock().unwrap(), [(1, false)]);

    state.selected_key = Some(GameKey::Installed("no_cover".into()));
    state.push_snapshot_and_maybe_cover();

    assert!(!state.cover_slot.is_running());
    assert_eq!(*sink.covers.lock().unwrap(), [(1, false), (2, false)]);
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
    let mut state = WorkerState {
        config: cfg,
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
        ..test_state(&cfg_dir, sink)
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
        state.sync_slot.is_running(),
        "Init must trigger a fresh library sync after clearing mismatched cache"
    );
    state.sync_slot.cancel();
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
            install_dir: Some(cfg_dir.clone()),
            ..sample_game("Baldur's Gate 3", Some("1456460669"), GameOs::Linux, exe)
        },
    );
    cfg.save_atomic(&config_file_path(&cfg_dir)).unwrap();

    let sink = Arc::new(MockSink::default());
    let mut state = WorkerState {
        config: cfg,
        selected_key: Some(GameKey::Installed("bg3".into())),
        active_job: Some(active_job(1, sample_job("bg3", JobKind::Update))),
        ..test_state(&cfg_dir, sink.clone())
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
    let mut state = WorkerState {
        config: cfg,
        library_cache: Some(cache.clone()),
        tab: GameTab::Library,
        auth_view: AuthView::of(&tokens_of("42", "acct_a")),
        ..test_state(&cfg_dir, sink)
    };
    let gen_before_signout = state
        .sync_slot
        .start(|_| tokio::spawn(std::future::pending()));
    assert_eq!(gen_before_signout, state.sync_slot.generation());
    state
        .handle_command(UiCommand::SignOut {
            expected_user_id: "42".into(),
            remove_library: true,
        })
        .await;
    assert!(!cache_path.exists());
    assert!(state.library_cache.is_none());

    // Simulate a SyncFinished event that had already been queued just before SignOut
    state
        .handle_internal(InternalEvent::SyncFinished {
            generation: gen_before_signout,
            result: Ok(cache),
        })
        .await;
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
            install_dir: Some(cfg_dir.clone()),
            args: args.clone(),
            env: env.clone(),
            ..sample_game("Old Name", None, GameOs::Linux, exe.clone())
        },
    );
    cfg.save_atomic(&config_file_path(&cfg_dir)).unwrap();

    let sink = Arc::new(MockSink::default());
    let mut state = WorkerState {
        config: cfg.clone(),
        selected_key: Some(GameKey::Installed("g1".into())),
        ..test_state(&cfg_dir, sink)
    };

    // Open form -> change ONLY display name, leave formatted args & env untouched
    let mut draft = LaunchOptionsDraft::from_game("g1", cfg.get_game("g1").unwrap(), true);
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
    let mut state = test_state(&cfg_dir, sink.clone());
    state.library_cache = Some(LibraryCache::default());
    // The UI sends the selected game's GOG ID; the cache changed meanwhile.
    state
        .handle_command(UiCommand::InstallGame {
            id_or_slug: "1207658924".into(),
            os: GameOs::Linux,
            lang: "en-US".into(),
            include_dlcs: false,
            dir_override: None,
            in_place: false,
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
            install_dir: Some(cfg_dir.clone()),
            ..sample_game("Game One", Some("1207658924"), GameOs::Linux, exe)
        },
    );
    cfg.save_atomic(&config_file_path(&cfg_dir)).unwrap();
    let mut state = test_state(&cfg_dir, Arc::new(MockSink::default()));
    state.config = cfg.clone();

    // The GOG ID isn't shown, so the form has none to send back: open the
    // form, change the args, save.
    let mut draft = LaunchOptionsDraft::from_game("g1", cfg.get_game("g1").unwrap(), true);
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
            install_dir: Some(cfg_dir.clone()),
            ..sample_game("Game One", Some("1207658924"), GameOs::Linux, exe)
        },
    );
    cfg.save_atomic(&config_file_path(&cfg_dir)).unwrap();
    let sink = Arc::new(MockSink::default());
    let mut state = test_state(&cfg_dir, sink.clone());
    state.config = cfg.clone();
    let draft = LaunchOptionsDraft::from_game("g1", cfg.get_game("g1").unwrap(), true);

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
            && msg == "Game g1 is no longer in config.toml."),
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
    cfg.runner.performance_mode = false;
    cfg.games.clear();
    cfg.updates.auto_check_updates = false;
    cfg.add_game(
        "g1".into(),
        GameConfig {
            install_dir: Some(cfg_dir.clone()),
            ..sample_game("Game One", None, GameOs::Linux, script)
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
        WorkerServices {
            auth_client,
            library_client: lib_client,
            ..services_nowhere()
        },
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
pub(super) fn sign_in_owning(dir: &Path, owned: &[u64]) {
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
        "Unreal Gold isn't in your GOG library. If you bought it recently, use Sync Library and try again.",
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
            install_dir: Some(install_dir.clone()),
            ..sample_game(
                "Baldur's Gate 3",
                Some("1456460669"),
                GameOs::Linux,
                install_dir.join("start.sh"),
            )
        },
    );
    cfg.save_atomic(&config_file_path(&cfg_dir)).unwrap();

    let sink = Arc::new(MockSink::default());
    let tx = spawn_worker(cfg_dir.clone(), cache_dir, sink.clone());
    tx.send(UiCommand::Init).unwrap();
    wait_until(&sink, || !sink.snapshots.lock().unwrap().is_empty()).await;

    for (cmd, verb) in [
        (
            UiCommand::UpdateGame {
                slug: "bg3".into(),
                in_place: false,
            },
            "updating",
        ),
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

#[tokio::test]
async fn test_worker_save_added_game_stores_detected_install_dir_when_dir_empty() {
    let cfg_dir = temp_dir("add_stores_detected_dir");
    let game = cfg_dir.join("game");
    let bin = game.join("bin");
    std::fs::create_dir_all(&bin).unwrap();
    let exe = bin.join("start.sh");
    std::fs::write(&exe, "#!/bin/sh\n").unwrap();
    std::fs::write(
        game.join("goggame-1207658924.info"),
        r#"{"gameId":"1207658924","rootGameId":"1207658924","name":"Unreal Gold"}"#,
    )
    .unwrap();
    sign_in_owning(&cfg_dir, &[1207658924]);

    let mut cfg = AppConfig::default_for_host();
    cfg.games.clear();
    cfg.save_atomic(&config_file_path(&cfg_dir)).unwrap();

    let sink = Arc::new(MockSink::default());
    let mut state = WorkerState {
        config: cfg,
        ..test_state(&cfg_dir, sink)
    };
    let draft = AddExistingDraft {
        dir: String::new(),
        exe: exe.to_string_lossy().into_owned(),
        slug: "unreal-gold".into(),
        name: "Unreal Gold".into(),
        os: GameOs::Linux,
        ..AddExistingDraft::default()
    };
    state.handle_command(UiCommand::SaveAddedGame(draft)).await;

    let saved = AppConfig::load_or_init(&config_file_path(&cfg_dir)).unwrap();
    let stored = saved.get_game("unreal-gold").unwrap();
    assert_eq!(stored.install_dir.as_deref(), Some(game.as_path()));
    assert_eq!(stored.gog_id.as_deref(), Some("1207658924"));

    let _ = std::fs::remove_dir_all(&cfg_dir);
}

#[tokio::test]
async fn test_a_search_does_not_hide_a_new_game() {
    let cfg_dir = temp_dir("search_new_game");
    let exe = cfg_dir.join("start.sh");
    std::fs::write(&exe, "#!/bin/sh\n").unwrap();
    let info = r#"{"gameId":"7","rootGameId":"7","name":"Unreal Gold"}"#;
    std::fs::write(cfg_dir.join("goggame-7.info"), info).unwrap();
    sign_in_owning(&cfg_dir, &[7]);
    let mut config = AppConfig::default_for_host();
    config.games.clear();
    config.save_atomic(&config_file_path(&cfg_dir)).unwrap();
    let sink = Arc::new(MockSink::default());
    let mut state = WorkerState {
        config,
        ..test_state(&cfg_dir, sink.clone())
    };
    // How many games the list shows, and how often the search field was cleared.
    let shown = || {
        let rows = sink.snapshots.lock().unwrap().last().unwrap().rows.len();
        (rows, *sink.search_cleared.lock().unwrap())
    };
    let search = || UiCommand::SetSearch("other".into());
    let done = || InstallSummary {
        slug: "unreal-gold".into(),
        name: "Unreal Gold".into(),
        build_id: "1".into(),
        version_name: "1".into(),
        install_dir: cfg_dir.clone(),
        exe: exe.clone(),
        bytes_downloaded: 1,
        bytes_reused: 0,
        files_removed: 0,
    };

    state.handle_command(search()).await;
    let draft = AddExistingDraft {
        exe: exe.to_string_lossy().into_owned(),
        slug: "unreal-gold".into(),
        name: "Unreal Gold".into(),
        os: GameOs::Linux,
        ..AddExistingDraft::default()
    };
    state.handle_command(UiCommand::SaveAddedGame(draft)).await;
    assert_eq!(shown(), (1, 1), "added");

    for (kind, expected) in [(JobKind::Install, (1, 2)), (JobKind::Update, (0, 2))] {
        state.handle_command(search()).await;
        assert_eq!(shown().0, 0);
        state.active_job = Some(active_job(1, sample_job("unreal-gold", kind)));
        let outcome = JobOutcome::Done(done());
        let finished = InternalEvent::JobFinished { job_id: 1, outcome };
        state.handle_internal(finished).await;
        assert_eq!(shown(), expected, "{kind:?}");
    }
    let _ = std::fs::remove_dir_all(&cfg_dir);
}

#[tokio::test]
async fn test_worker_update_or_verify_cancels_inflight_update_check_for_same_game() {
    for (kind, footer) in [
        (
            jobs::ExistingJobKind::Update { in_place: false },
            "Updating Baldur's Gate 3: 0%",
        ),
        (
            jobs::ExistingJobKind::Verify,
            "Verifying Baldur's Gate 3: 0%",
        ),
    ] {
        let cfg_dir = temp_dir("job_cancels_update_check");
        let exe = cfg_dir.join("start.sh");
        std::fs::write(&exe, "#!/bin/sh\n").unwrap();

        let mut cfg = AppConfig::default_for_host();
        cfg.games.clear();
        cfg.add_game(
            "bg3".into(),
            GameConfig {
                install_dir: Some(cfg_dir.clone()),
                ..sample_game("Baldur's Gate 3", Some("1456460669"), GameOs::Linux, exe)
            },
        );
        let cache = LibraryCache {
            synced_at: 1,
            user_id: Some("111".into()),
            games: Vec::new(),
            owned_ids: vec![1456460669],
        };

        let sink = Arc::new(MockSink::default());
        let mut state = WorkerState {
            config: cfg,
            library_cache: Some(cache),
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
            ..test_state(&cfg_dir, sink.clone())
        };

        let check_id = state.update_scheduler.alloc_check_id();
        state.update_scheduler.mark_started(
            check_id,
            "bg3".into(),
            UpdatePriority::High,
            true,
            tokio::spawn(std::future::pending()),
        );
        assert!(state.update_scheduler.in_flight.contains_key("bg3"));

        state.start_existing_game_job("bg3".into(), kind);

        assert!(
            !state.update_scheduler.in_flight.contains_key("bg3"),
            "{kind:?} must cancel the in-flight update check for the same game"
        );
        let snapshot = sink.snapshots.lock().unwrap().last().cloned();
        assert_eq!(snapshot.unwrap().footer_status, footer);

        // Even if an UpdateCheckFinished event was already queued before abort, it must be ignored.
        sink.banners.lock().unwrap().clear();
        state
            .handle_internal(InternalEvent::UpdateCheckFinished {
                check_id,
                slug: "bg3".into(),
                result: Ok(UpdateCheckStatus::UpdateAvailable {
                    installed_build_id: "b1".into(),
                    latest_build_id: "b2".into(),
                    latest_version_name: "v2.0".into(),
                }),
            })
            .await;
        assert!(
            !state.updates.contains_key("bg3"),
            "cancelled update check must not overwrite badge mid-{kind:?}"
        );
        assert!(
            sink.banners.lock().unwrap().is_empty(),
            "cancelled update check must not emit banner mid-{kind:?}"
        );

        if let Some(job) = state.active_job.take() {
            job.progress_task.abort();
            job.join.abort();
        }
        let _ = std::fs::remove_dir_all(&cfg_dir);
    }
}

#[tokio::test]
async fn test_worker_cancel_active_job_is_ignored_during_critical_phase() {
    let cfg_dir = temp_dir("cancel_ignored_critical");
    let sink = Arc::new(MockSink::default());
    let mut state = test_state(&cfg_dir, sink.clone());

    let (cancel_tx, mut cancel_rx) = oneshot::channel();
    state.active_job = Some(ActiveJobHandle {
        cancel_tx: Some(cancel_tx),
        ..active_job(1, sample_job("bg3", JobKind::Update))
    });

    // Critical phase progress update must make cancel_active_job a no-op.
    let critical_view = JobView::from_progress(
        sample_job("bg3", JobKind::Update),
        &DownloadProgress {
            phase: DownloadPhase::Finalizing,
            in_critical_phase: true,
            ..DownloadProgress::default()
        },
        0,
    );
    assert!(!critical_view.can_cancel);
    state
        .handle_internal(InternalEvent::JobProgress {
            job_id: 1,
            view: critical_view,
        })
        .await;

    state.handle_command(UiCommand::CancelActiveJob).await;
    assert!(
        cancel_rx.try_recv().is_err(),
        "CancelActiveJob must not fire cancel_tx during a critical phase"
    );
    assert!(
        sink.banners.lock().unwrap().is_empty(),
        "CancelActiveJob must not emit 'Cancelling active job...' during a critical phase"
    );

    let _ = std::fs::remove_dir_all(&cfg_dir);
}

/// The view of a job may be a little late.
#[tokio::test]
async fn test_cancelling_looks_at_the_newest_progress() {
    let cfg_dir = temp_dir("cancel_newest_progress");
    let mut state = test_state(&cfg_dir, Arc::new(MockSink::default()));
    for (phase, in_critical_phase, can_cancel) in [
        (DownloadPhase::Downloading, false, true),
        (DownloadPhase::Finalizing, true, false),
        (DownloadPhase::Completed, false, false),
    ] {
        let (cancel_tx, _cancel_rx) = oneshot::channel();
        let (_progress_tx, progress_rx) = watch::channel(DownloadProgress {
            phase,
            in_critical_phase,
            ..DownloadProgress::default()
        });
        state.active_job = Some(update_job(cancel_tx, progress_rx, tokio::spawn(async {})));
        assert_eq!(state.cancel_active_job(), can_cancel, "{phase:?}");
    }
    let _ = std::fs::remove_dir_all(&cfg_dir);
}

#[tokio::test]
async fn test_cancelled_update_says_whether_the_game_can_be_played() {
    let cfg_dir = temp_dir("cancelled_update");
    let game_dir = cfg_dir.join("bg3");
    std::fs::create_dir(&game_dir).unwrap();
    let sink = Arc::new(MockSink::default());
    let mut state = test_state(&cfg_dir, sink.clone());
    let mut config = AppConfig::default_for_host();
    config.games.clear();
    config.add_game(
        "bg3".into(),
        GameConfig {
            install_dir: Some(game_dir.clone()),
            ..sample_game(
                "Baldur's Gate 3",
                Some("1456460669"),
                GameOs::Windows,
                game_dir.join("bg3.exe"),
            )
        },
    );
    state.set_config(config);

    let mut banner_after_cancel = async |job_id| {
        state.active_job = Some(active_job(job_id, sample_job("bg3", JobKind::Update)));
        state
            .handle_internal(InternalEvent::JobFinished {
                job_id,
                outcome: JobOutcome::Cancelled,
            })
            .await;
        sink.banners.lock().unwrap().last().cloned().unwrap()
    };

    let playable = banner_after_cancel(1).await;
    assert!(!playable.is_error, "{playable:?}");
    assert_eq!(
        playable.text,
        "Updating Baldur's Gate 3 cancelled. You can still play the installed version."
    );

    // An earlier update was interrupted while it changed the game.
    std::fs::write(game_dir.join(".nebula-update-unfinished"), b"").unwrap();
    let unplayable = banner_after_cancel(2).await;
    assert!(unplayable.is_error, "{unplayable:?}");
    assert_eq!(
        unplayable.text,
        "Updating Baldur's Gate 3 cancelled. Update it before you play."
    );

    let _ = std::fs::remove_dir_all(&cfg_dir);
}

/// An update in place still downloads while it cannot be cancelled.
#[tokio::test]
async fn test_quitting_lets_a_critical_job_renew_the_sign_in() {
    let cfg_dir = temp_dir("quit_critical_sign_in");
    sign_in_owning(&cfg_dir, &[]);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let gog = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let _ = tokio::io::AsyncReadExt::read(&mut stream, &mut [0; 2048]).await;
        let body =
            r#"{"access_token":"new","refresh_token":"r2","expires_in":3600,"user_id":"111"}"#;
        write_http(&mut stream, "200 OK", body).await;
    });
    let auth_client = AuthClient::with_base_urls(url.clone(), url).unwrap();
    let sink = Arc::new(MockSink::default());
    let mut state = WorkerState {
        auth_client: auth_client.clone(),
        ..test_state(&cfg_dir, sink.clone())
    };

    let progress = DownloadProgress {
        phase: DownloadPhase::Downloading,
        in_critical_phase: true,
        ..DownloadProgress::default()
    };
    let (_progress_tx, progress_rx) = watch::channel(progress);
    let (renewed_tx, renewed) = oneshot::channel();
    let (job_auth, auth_path) = (auth_client.clone(), auth_file_path(&cfg_dir));
    let quit_sink = sink.clone();
    let join = tokio::spawn(async move {
        // Sent while quitting, after new sign-ins would have been stopped.
        wait_until(&quit_sink, || !quit_sink.social.lock().unwrap().is_empty()).await;
        let _ = renewed_tx.send(job_auth.ensure_fresh_tokens(&auth_path).await);
    });
    state.active_job = Some(ActiveJobHandle {
        progress_rx,
        join,
        ..active_job(1, sample_job("bg3", JobKind::Update))
    });

    state.perform_quit().await;

    assert_eq!(renewed.await.unwrap().unwrap().access_token, "new");
    assert!(*sink.quit_ready.lock().unwrap());
    sign_in_owning(&cfg_dir, &[]);
    let auth_path = auth_file_path(&cfg_dir);
    let refused = auth_client.ensure_fresh_tokens(&auth_path).await;
    assert!(refused.is_err(), "nothing is renewed after quitting");
    gog.await.unwrap();
    let _ = std::fs::remove_dir_all(&cfg_dir);
}

#[tokio::test]
async fn test_worker_perform_quit_waits_for_critical_phase_job_without_cancelling_or_timing_out() {
    use std::sync::atomic::AtomicBool;

    let cfg_dir = temp_dir("quit_critical_phase");
    let sink = Arc::new(MockSink::default());
    let mut state = test_state(&cfg_dir, sink.clone());

    let (cancel_tx, mut cancel_rx) = oneshot::channel();
    let critical_progress = DownloadProgress {
        phase: DownloadPhase::Finalizing,
        in_critical_phase: true,
        ..DownloadProgress::default()
    };
    let (_prog_tx, prog_rx) = watch::channel(critical_progress);
    let cancel_resolved = Arc::new(AtomicBool::new(false));
    let job_completed = Arc::new(AtomicBool::new(false));

    let cancel_resolved_task = cancel_resolved.clone();
    let job_completed_task = job_completed.clone();
    let join = tokio::spawn(async move {
        let timer = tokio::time::sleep(Duration::from_millis(150));
        tokio::pin!(timer);
        tokio::select! {
            _ = &mut timer => {
                job_completed_task.store(true, Ordering::SeqCst);
            }
            _ = &mut cancel_rx => {
                // Record that cancel_tx was sent OR dropped during critical phase,
                // then continue finishing the critical work.
                cancel_resolved_task.store(true, Ordering::SeqCst);
                timer.as_mut().await;
                job_completed_task.store(true, Ordering::SeqCst);
            }
        }
    });

    state.active_job = Some(update_job(cancel_tx, prog_rx, join));

    // Timeout is much shorter than the 150ms critical step: quit MUST wait for
    // completion without firing cancel_tx and without exiting at the 40ms timeout.
    state
        .perform_quit_with_timeout(Duration::from_millis(40))
        .await;

    assert!(
        !cancel_resolved.load(Ordering::SeqCst),
        "perform_quit must neither send nor drop cancel_tx while a critical phase is running"
    );
    assert!(
        job_completed.load(Ordering::SeqCst),
        "perform_quit must wait for an in-progress critical phase to finish instead of exiting on timeout"
    );
    assert!(*sink.quit_ready.lock().unwrap());

    let _ = std::fs::remove_dir_all(&cfg_dir);
}

#[tokio::test]
async fn test_worker_perform_quit_waits_when_job_enters_critical_phase_during_quit() {
    use std::sync::atomic::AtomicBool;

    let cfg_dir = temp_dir("quit_enters_critical_phase");
    let sink = Arc::new(MockSink::default());
    let mut state = test_state(&cfg_dir, sink.clone());

    let (cancel_tx, cancel_rx) = oneshot::channel();
    let initial_progress = DownloadProgress {
        phase: DownloadPhase::Downloading,
        in_critical_phase: false,
        ..DownloadProgress::default()
    };
    let (prog_tx, prog_rx) = watch::channel(initial_progress);
    let job_completed = Arc::new(AtomicBool::new(false));

    let job_completed_task = job_completed.clone();
    let join = tokio::spawn(async move {
        // Simulate racing into a critical phase just as quit sends cancel_tx.
        let _ = cancel_rx.await;
        prog_tx.send_modify(|p| {
            p.phase = DownloadPhase::Finalizing;
            p.in_critical_phase = true;
        });
        tokio::time::sleep(Duration::from_millis(150)).await;
        job_completed_task.store(true, Ordering::SeqCst);
    });

    state.active_job = Some(update_job(cancel_tx, prog_rx, join));

    state
        .perform_quit_with_timeout(Duration::from_millis(40))
        .await;

    assert!(
        job_completed.load(Ordering::SeqCst),
        "perform_quit must keep waiting if the job entered a critical phase before exiting"
    );
    assert!(*sink.quit_ready.lock().unwrap());

    let _ = std::fs::remove_dir_all(&cfg_dir);
}

/// An update that can be cancelled.
fn update_job(
    cancel_tx: oneshot::Sender<()>,
    progress_rx: watch::Receiver<DownloadProgress>,
    join: JoinHandle<()>,
) -> ActiveJobHandle {
    ActiveJobHandle {
        cancel_tx: Some(cancel_tx),
        progress_rx,
        join,
        ..active_job(1, sample_job("bg3", JobKind::Update))
    }
}

#[tokio::test]
async fn test_quitting_gives_up_on_a_stuck_game_and_a_stuck_job_that_writes_no_files() {
    let cfg_dir = temp_dir("quit_stuck");
    let sink = Arc::new(MockSink::default());
    let mut state = test_state(&cfg_dir, sink.clone());
    let (cancel_tx, _cancel_rx) = oneshot::channel();
    let (_progress_tx, progress_rx) = watch::channel(DownloadProgress::default());
    let stuck = || tokio::spawn(std::future::pending());
    state.active_job = Some(update_job(cancel_tx, progress_rx, stuck()));
    let game = RunningGameHandle {
        join: stuck(),
        ..running_game(None, 0)
    };
    state.running_games.insert("g1".into(), game);

    let quit = state.perform_quit_with_timeout(Duration::from_millis(40));
    let quit = tokio::time::timeout(Duration::from_secs(5), quit).await;

    assert!(quit.is_ok(), "quitting waits for what is stuck");
    assert!(*sink.quit_ready.lock().unwrap());
    let _ = std::fs::remove_dir_all(&cfg_dir);
}

/// The cancellation may come when all files are written.
#[tokio::test]
async fn test_quitting_while_a_job_completes() {
    let cfg_dir = temp_dir("quit_completing_job");
    let sink = Arc::new(MockSink::default());
    let mut state = test_state(&cfg_dir, sink.clone());
    let (cancel_tx, cancel_rx) = oneshot::channel();
    let (progress_tx, progress_rx) = watch::channel(DownloadProgress::default());
    let completing = tokio::spawn(async move {
        let _ = cancel_rx.await;
        progress_tx.send_modify(|p| p.phase = DownloadPhase::Completed);
    });
    state.active_job = Some(update_job(cancel_tx, progress_rx, completing));

    state.perform_quit().await;

    assert!(*sink.quit_ready.lock().unwrap());
    let _ = std::fs::remove_dir_all(&cfg_dir);
}

/// The process might end before a new token is saved.
#[tokio::test]
async fn test_quitting_stops_new_renewals_of_the_sign_in() {
    let refused = |renewed: Result<AuthTokens, NebulaError>| {
        let error = renewed.unwrap_err().to_string();
        assert!(error.contains("shutting down"), "{error}");
    };
    let cfg_dir = temp_dir("quit_no_renewal");
    sign_in_owning(&cfg_dir, &[]);
    let auth_path = auth_file_path(&cfg_dir);

    // While a job that was cancelled ends.
    let mut state = test_state(&cfg_dir, Arc::new(MockSink::default()));
    let (cancel_tx, cancel_rx) = oneshot::channel();
    let (_progress_tx, progress_rx) = watch::channel(DownloadProgress::default());
    let (renewed_tx, renewed) = oneshot::channel();
    let (job_auth, job_auth_path) = (state.auth_client.clone(), auth_path.clone());
    let join = tokio::spawn(async move {
        let _ = cancel_rx.await;
        let _ = renewed_tx.send(job_auth.ensure_fresh_tokens(&job_auth_path).await);
    });
    state.active_job = Some(update_job(cancel_tx, progress_rx, join));
    state.perform_quit().await;
    refused(renewed.await.unwrap());

    // After a critical job, which may renew it itself.
    let mut state = test_state(&cfg_dir, Arc::new(MockSink::default()));
    let (cancel_tx, _cancel_rx) = oneshot::channel();
    let (_progress_tx, progress_rx) = watch::channel(DownloadProgress {
        in_critical_phase: true,
        ..DownloadProgress::default()
    });
    let join = tokio::spawn(async {});
    state.active_job = Some(update_job(cancel_tx, progress_rx, join));
    state.perform_quit().await;
    refused(state.auth_client.ensure_fresh_tokens(&auth_path).await);
    let _ = std::fs::remove_dir_all(&cfg_dir);
}

/// Two games whose updates the user checks at once.
fn state_with_two_games(cfg_dir: &Path, sink: Arc<MockSink>) -> WorkerState {
    let mut config = AppConfig::default_for_host();
    config.games.clear();
    for (slug, gog_id) in [("g1", "901"), ("g2", "902")] {
        let game = sample_game(slug, Some(gog_id), GameOs::Linux, "/none".into());
        config.add_game(slug.into(), game);
    }
    let mut state = test_state(cfg_dir, sink);
    state.set_config(config);
    state
}

#[tokio::test]
async fn test_checking_all_games_is_reported_when_the_last_one_drops_out() {
    type DropOut = fn(&mut WorkerState);
    let drop_outs: [(&str, DropOut); 3] = [
        ("a job starts on it", |state| {
            state.active_job = Some(active_job(1, sample_job("g2", JobKind::Update)));
            state.cancel_update_checks_for_active_job();
        }),
        ("what is known about it is dropped", |state| {
            state.invalidate_update_state_for_slug("g2");
        }),
        ("it was removed", |state| {
            state.config.games.remove("g2");
            state.drain_update_queue();
        }),
    ];
    let cfg_dir = temp_dir("batch_drop_out");
    let up_to_date = Ok(UpdateCheckStatus::UpToDate {
        build_id: "1".into(),
        version_name: "1".into(),
    });
    for (reason, drop_out) in drop_outs {
        for first_was_checked in [true, false] {
            let sink = Arc::new(MockSink::default());
            let mut state = state_with_two_games(&cfg_dir, sink.clone());
            let scheduler = &mut state.update_scheduler;
            if first_was_checked {
                scheduler.start_manual_batch(vec!["g1".into(), "g2".into()]);
                scheduler.pop_next_runnable(1).unwrap();
                scheduler.record_batch_result("g1", &up_to_date);
            } else {
                scheduler.start_manual_batch(vec!["g2".into()]);
            }

            drop_out(&mut state);

            let reports = sink.banners.lock().unwrap().len();
            assert_eq!(reports, usize::from(first_was_checked), "{reason}");
            assert!(!state.update_scheduler.is_busy(), "{reason}");
        }
    }
    let _ = std::fs::remove_dir_all(&cfg_dir);
}

#[tokio::test]
async fn test_first_game_is_selected_only_when_the_selected_one_is_gone() {
    let cfg_dir = temp_dir("selection");
    let mut state = state_with_two_games(&cfg_dir, Arc::new(MockSink::default()));
    let owned = nebula_core::library::OwnedGame {
        id: 903,
        title: "Not installed".into(),
        slug: "g3".into(),
        image: None,
        works_on: Default::default(),
        dlc_count: 0,
    };
    state.library_cache = Some(LibraryCache {
        games: vec![owned],
        ..cache_of("111")
    });
    let installed = |slug: &str| GameKey::Installed(slug.into());
    let library = |id: &str| GameKey::Library(id.into());

    for (selected, expected) in [
        (installed("g2"), installed("g2")),
        (library("903"), library("903")),
        (installed("removed"), installed("g1")),
        (library("904"), installed("g1")),
    ] {
        state.selected_key = Some(selected);
        state.push_snapshot_and_maybe_cover();
        assert_eq!(state.selected_key, Some(expected));
    }
    let _ = std::fs::remove_dir_all(&cfg_dir);
}

#[test]
fn test_update_scheduler_queues_a_game_once_and_remembers_that_it_was_asked_for() {
    use UpdatePriority::{High, Low};
    for (first, second, runs_as) in [
        (Low, High, High),
        (High, High, High),
        (High, Low, High),
        (Low, Low, Low),
    ] {
        for (first_manual, second_manual) in [(true, false), (false, true), (false, false)] {
            let mut sched = UpdateScheduler::default();
            sched.enqueue("g1".into(), first, first_manual);
            sched.enqueue("g1".into(), second, second_manual);

            let (check, priority) = sched.pop_next_runnable(1).unwrap();

            assert_eq!(priority, runs_as);
            assert_eq!(check.manual, first_manual || second_manual);
            assert!(!sched.is_busy());
        }
    }
}

#[tokio::test]
async fn test_update_scheduler_grants_express_slot_when_limit_lowered_below_active() {
    let mut sched = UpdateScheduler::default();
    for slug in ["g1", "g2", "g3"] {
        let id = sched.alloc_check_id();
        sched.mark_started(
            id,
            slug.into(),
            UpdatePriority::Low,
            false,
            tokio::spawn(async {}),
        );
    }

    // Limit lowered to 1 while 3 low-priority checks are already in flight (`active > limit`):
    // another low-priority check must wait, while a high-priority manual check still gets 1 express slot.
    sched.enqueue("g4".into(), UpdatePriority::Low, false);
    assert!(sched.pop_next_runnable(1).is_none());

    sched.enqueue("g5".into(), UpdatePriority::High, true);
    let (item, prio) = sched
        .pop_next_runnable(1)
        .expect("manual check must get express slot even when active > limit");
    assert_eq!((item.slug.as_str(), prio), ("g5", UpdatePriority::High));
    let id = sched.alloc_check_id();
    sched.mark_started(id, item.slug, prio, item.manual, tokio::spawn(async {}));

    // Only one high-priority express slot at a time while over limit.
    sched.enqueue("g6".into(), UpdatePriority::High, true);
    assert!(sched.pop_next_runnable(1).is_none());

    // With a free slot it does not have to wait.
    let (item, prio) = sched.pop_next_runnable(5).unwrap();
    assert_eq!((item.slug.as_str(), prio), ("g6", UpdatePriority::High));
}

/// A job that has only just begun, and that nothing ends.
pub(super) fn active_job(id: u64, job: JobRef) -> ActiveJobHandle {
    let progress = DownloadProgress::default();
    ActiveJobHandle {
        id,
        cancel_tx: None,
        latest_view: JobView::from_progress(job, &progress, 0),
        progress_rx: watch::channel(progress).1,
        progress_task: tokio::spawn(async {}),
        join: tokio::spawn(async {}),
    }
}

pub(super) fn tokens_of(user_id: &str, username: &str) -> AuthTokens {
    AuthTokens {
        user_id: user_id.into(),
        username: username.into(),
        access_token: format!("acc_{user_id}"),
        refresh_token: format!("ref_{user_id}"),
        expires_at: current_unix_secs() + 3600,
    }
}

pub(super) fn cache_of(user_id: &str) -> LibraryCache {
    LibraryCache {
        synced_at: 1,
        user_id: Some(user_id.into()),
        games: vec![],
        owned_ids: vec![],
    }
}

/// A worker that shows account `111` ("alice") as signed in, with their library
/// cached and `on_disk` in `auth.json`. No request it makes gets an answer.
pub(super) fn state_of_alice(
    dir: &Path,
    on_disk: Option<&AuthTokens>,
) -> (
    WorkerState,
    Arc<MockSink>,
    mpsc::UnboundedReceiver<InternalEvent>,
) {
    if let Some(tokens) = on_disk {
        save_tokens_atomic(&auth_file_path(dir), tokens).unwrap();
    }
    save_library_cache_atomic(&library_cache_path(dir), &cache_of("111")).unwrap();
    let sink = Arc::new(MockSink::default());
    let (ev_tx, ev_rx) = mpsc::unbounded_channel();
    let state = WorkerState {
        auth_view: AuthView::of(&tokens_of("111", "alice")),
        library_cache: Some(cache_of("111")),
        ev_tx,
        ..test_state(dir, sink.clone())
    };
    (state, sink, ev_rx)
}

pub(super) fn save_user(dir: &Path, tokens: &AuthTokens) {
    save_tokens_atomic(&auth_file_path(dir), tokens).unwrap();
}

fn saved_user(dir: &Path) -> Option<String> {
    load_tokens(&auth_file_path(dir)).ok().map(|t| t.user_id)
}

pub(super) fn banners(sink: &MockSink) -> Vec<(bool, String)> {
    let banners = sink.banners.lock().unwrap();
    banners
        .iter()
        .map(|b| (b.is_error, b.text.clone()))
        .collect()
}

fn closed_account_modals(sink: &MockSink) -> bool {
    let closed = sink.modals_closed.lock().unwrap();
    closed.contains(&ModalKind::Account) && closed.contains(&ModalKind::SignOut)
}

pub(super) fn sign_out(user_id: &str) -> UiCommand {
    UiCommand::SignOut {
        expected_user_id: user_id.into(),
        remove_library: false,
    }
}

fn assert_switched_to_bob(state: &WorkerState, sink: &MockSink, dir: &Path) {
    assert_eq!(saved_user(dir).as_deref(), Some("222"));
    assert_eq!(state.auth_view.user_id, "222");
    assert_eq!(state.auth_view.username, "bob");
    assert_eq!(state.social_generation, 1);
    assert!(!state.auth_view.expired);
    assert!(state.library_cache.is_none());
    assert!(!library_cache_path(dir).exists());
    assert!(state.sync_slot.is_running(), "bob's library is synced");
    assert!(closed_account_modals(sink));
    assert_eq!(
        banners(sink),
        [(false, "Switched GOG account to bob.".to_string())]
    );
    assert_eq!(
        sink.snapshots.lock().unwrap().last().unwrap().auth.user_id,
        "222"
    );
}

#[tokio::test]
async fn test_sign_out_for_stale_user_is_ignored() {
    let dir = temp_dir("sign_out_stale");
    let bob = tokens_of("222", "bob");
    let (state, sink, _ev_rx) = state_of_alice(&dir, Some(&bob));
    let mut state = WorkerState {
        auth_view: AuthView::of(&bob),
        ..state
    };

    state.handle_command(sign_out("111")).await;

    assert_eq!(saved_user(&dir).as_deref(), Some("222"));
    assert_eq!(state.auth_view.user_id, "222");
    assert_eq!(state.social_generation, 0);
    assert!(banners(&sink).is_empty());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_sign_out_ends_the_session() {
    let dir = temp_dir("sign_out_ends");
    let (mut state, sink, _ev_rx) = state_of_alice(&dir, Some(&tokens_of("111", "alice")));
    state
        .sync_slot
        .start(|_| tokio::spawn(std::future::pending()));

    state.handle_command(sign_out("111")).await;

    assert_eq!(saved_user(&dir), None);
    assert!(!state.auth_view.logged_in);
    assert_eq!(state.social_generation, 1);
    assert!(!state.sync_slot.is_running());
    assert!(state.library_cache.is_some(), "the library was to be kept");
    assert!(closed_account_modals(&sink));
    assert_eq!(banners(&sink), [(false, "Signed out of GOG.".to_string())]);
    assert!(!state.start_library_sync(), "nobody's library to sync");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_sign_out_when_another_account_took_over_switches() {
    let dir = temp_dir("sign_out_switched");
    let (mut state, sink, _ev_rx) = state_of_alice(&dir, Some(&tokens_of("222", "bob")));

    state.handle_command(sign_out("111")).await;

    assert_switched_to_bob(&state, &sink, &dir);
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(unix)]
#[tokio::test]
async fn test_failed_sign_out_changes_nothing() {
    use std::os::unix::fs::PermissionsExt;
    let dir = temp_dir("sign_out_fails");
    let (mut state, sink, _ev_rx) = state_of_alice(&dir, Some(&tokens_of("111", "alice")));
    state
        .sync_slot
        .start(|_| tokio::spawn(std::future::pending()));
    let mode = |m| std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(m)).unwrap();

    mode(0o555);
    state.handle_command(sign_out("111")).await;
    mode(0o755);

    assert_eq!(saved_user(&dir).as_deref(), Some("111"));
    assert_eq!(state.auth_view.user_id, "111");
    assert_eq!(state.social_generation, 0);
    assert!(state.sync_slot.is_running());
    let shown = banners(&sink);
    assert_eq!(shown.len(), 1);
    assert!(shown[0].0 && shown[0].1.starts_with("Could not sign out:"));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_reconcile_three_cases() {
    // `auth.json` is gone.
    let dir = temp_dir("reconcile_missing");
    let (mut state, sink, _ev_rx) = state_of_alice(&dir, None);
    assert!(state.reconcile_external_auth_change("111").await);
    assert!(!state.auth_view.logged_in);
    assert_eq!(state.social_generation, 1);
    assert!(!state.auth_view.expired);
    assert!(!state.sync_slot.is_running());
    assert!(closed_account_modals(&sink));
    assert!(
        !sink
            .snapshots
            .lock()
            .unwrap()
            .last()
            .unwrap()
            .auth
            .logged_in
    );
    assert_eq!(
        banners(&sink),
        [(true, "You are no longer signed in to GOG.".to_string())]
    );
    let _ = std::fs::remove_dir_all(&dir);

    // Someone else signed in, with the CLI for example.
    let dir = temp_dir("reconcile_switched");
    let (mut state, sink, _ev_rx) = state_of_alice(&dir, Some(&tokens_of("222", "bob")));
    assert!(state.reconcile_external_auth_change("111").await);
    assert_switched_to_bob(&state, &sink, &dir);
    // A second failure of the old account changes nothing more.
    assert!(!state.reconcile_external_auth_change("111").await);
    assert_switched_to_bob(&state, &sink, &dir);
    let _ = std::fs::remove_dir_all(&dir);

    // GOG refuses the account that is still in `auth.json`.
    let dir = temp_dir("reconcile_expired");
    let (mut state, sink, _ev_rx) = state_of_alice(&dir, Some(&tokens_of("111", "alice")));
    assert!(state.reconcile_external_auth_change("111").await);
    assert_eq!(saved_user(&dir).as_deref(), Some("111"));
    assert!(state.auth_view.expired);
    assert!(state.auth_view.logged_in);
    assert_eq!(state.auth_view.token_status, "Session expired");
    assert_eq!(state.social_generation, 1);
    assert!(state.library_cache.is_some());
    assert!(closed_account_modals(&sink));
    assert_eq!(
        banners(&sink),
        [(
            true,
            "Your GOG session has expired. Sign in again.".to_string()
        )]
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_login_after_expiry_starts_a_new_generation() {
    let dir = temp_dir("login_after_expiry");
    let alice = tokens_of("111", "alice");
    let (mut state, sink, _ev_rx) = state_of_alice(&dir, Some(&alice));
    state.reconcile_external_auth_change("111").await;
    let old_sync = state
        .sync_slot
        .start(|_| tokio::spawn(std::future::pending()));

    state
        .handle_internal(InternalEvent::LoginFinished(Ok(alice)))
        .await;

    assert!(!state.auth_view.expired);
    assert_eq!(state.social_generation, 2);
    assert_eq!(state.auth_view.user_id, "111");
    assert_eq!(state.auth_view.token_status, "Valid");
    assert!(state.library_cache.is_some());
    assert!(state.sync_slot.is_running());
    assert_eq!(state.sync_slot.generation(), old_sync + 2, "one new sync");
    assert_eq!(
        banners(&sink).last().unwrap().1,
        "Signed in as alice.".to_string()
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_background_token_checks_notice_an_account_change() {
    // The library sync asks for alice's tokens only, and finds bob's.
    let dir = temp_dir("sync_switched");
    let (mut state, sink, mut ev_rx) = state_of_alice(&dir, Some(&tokens_of("222", "bob")));
    assert!(state.start_library_sync());
    let ev = ev_rx.recv().await.unwrap();
    state.handle_internal(ev).await;
    assert_switched_to_bob(&state, &sink, &dir);
    let _ = std::fs::remove_dir_all(&dir);

    // GOG's library refusing us says nothing about the sign-in.
    let dir = temp_dir("sync_fails");
    let (mut state, sink, mut ev_rx) = state_of_alice(&dir, Some(&tokens_of("111", "alice")));
    let base = answer_all("403 Forbidden", "{}").await;
    state.library_client = LibraryClient::with_base_urls(base.clone(), base.clone(), base).unwrap();
    assert!(state.start_library_sync());
    while state.sync_slot.is_running() {
        let ev = ev_rx.recv().await.unwrap();
        state.handle_internal(ev).await;
    }
    assert_eq!(state.social_generation, 0);
    assert!(!state.auth_view.expired);
    let shown = banners(&sink);
    let failed = shown
        .iter()
        .filter(|b| b.1.starts_with("Library sync failed:"));
    assert_eq!(failed.count(), 1);

    // The token refresh at startup.
    let warmed = |social_generation, result| InternalEvent::TokensChecked {
        social_generation,
        result,
    };
    state.auth_view.token_status = "old".into();
    state
        .handle_internal(warmed(0, Ok(tokens_of("111", "alice"))))
        .await;
    assert_eq!(state.auth_view.token_status, "Valid");
    state
        .handle_internal(warmed(0, Err(NebulaError::SocialHttp { status: 503 })))
        .await;
    assert!(!state.auth_view.expired);
    state
        .handle_internal(warmed(0, Err(NebulaError::NotLoggedIn)))
        .await;
    assert!(state.auth_view.expired);
    assert_eq!(state.social_generation, 1);
    // One that was already queued when the session ended.
    state
        .handle_internal(warmed(0, Ok(tokens_of("111", "alice"))))
        .await;
    assert_eq!(state.auth_view.token_status, "Session expired");
    let _ = std::fs::remove_dir_all(&dir);
}

/// The base URL of a server that gives every request the same answer.
async fn answer_all(status: &'static str, body: &'static str) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let mut buf = [0u8; 4096];
            let _ = tokio::io::AsyncReadExt::read(&mut stream, &mut buf).await;
            write_http(&mut stream, status, body).await;
        }
    });
    base
}

#[tokio::test]
async fn test_a_sign_in_that_works_again_ends_the_expiry() {
    let dir = temp_dir("sync_recovers");
    let (mut state, sink, mut ev_rx) = state_of_alice(&dir, Some(&tokens_of("111", "alice")));
    state.reconcile_external_auth_change("111").await;
    assert!(state.auth_view.expired);
    sink.modals_closed.lock().unwrap().clear();

    // Alice signed in again with the CLI. That the library fails is no matter.
    for (status, body) in [
        ("503 Service Unavailable", ""),
        ("200 OK", r#"{"owned":[],"totalPages":1,"products":[]}"#),
    ] {
        let base = answer_all(status, body).await;
        state.library_client =
            LibraryClient::with_base_urls(base.clone(), base.clone(), base).unwrap();
        assert!(state.start_library_sync());
        while state.sync_slot.is_running() {
            let ev = ev_rx.recv().await.unwrap();
            state.handle_internal(ev).await;
        }
        assert!(!state.auth_view.expired);
        assert_eq!(state.auth_view.token_status, "Valid");
        assert_eq!(state.social_generation, 1, "a sync ends no session");
        assert!(!closed_account_modals(&sink));
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_startup_notices_a_refused_sign_in() {
    let expired = AuthTokens {
        expires_at: 1,
        ..tokens_of("111", "alice")
    };
    let start = async |tag| {
        let dir = temp_dir(tag);
        let (mut state, sink, ev_rx) = state_of_alice(&dir, Some(&expired));
        let mut cfg = AppConfig::default_for_host();
        cfg.games.clear();
        cfg.save_atomic(&config_file_path(&dir)).unwrap();
        let base = answer_all("400 Bad Request", r#"{"error":"invalid_grant"}"#).await;
        state.auth_client = AuthClient::with_base_urls(base.clone(), base).unwrap();
        state.handle_command(UiCommand::Init).await;
        (dir, state, sink, ev_rx)
    };

    let (dir, mut state, _sink, mut ev_rx) = start("startup_refused").await;
    // Not one of the friends services, which would notice it, too.
    let checked = async |ev_rx: &mut mpsc::UnboundedReceiver<InternalEvent>| loop {
        let ev = ev_rx.recv().await.unwrap();
        if matches!(ev, InternalEvent::TokensChecked { .. }) {
            return ev;
        }
    };
    state.handle_internal(checked(&mut ev_rx).await).await;
    assert!(state.auth_view.expired);
    let _ = std::fs::remove_dir_all(&dir);

    // Bob signs in just after the window opened.
    let (dir, mut state, sink, mut ev_rx) = start("startup_switched").await;
    save_user(&dir, &tokens_of("222", "bob"));
    state.handle_internal(checked(&mut ev_rx).await).await;
    assert_switched_to_bob(&state, &sink, &dir);
    let _ = std::fs::remove_dir_all(&dir);
}

pub(super) fn running_game(user_id: Option<&str>, social_generation: u64) -> RunningGameHandle {
    RunningGameHandle {
        user_id: user_id.map(str::to_string),
        social_generation,
        online: true,
        name: "Game One".into(),
        launch_phase: LaunchPhase::Running,
        comm: None,
        lobby: None,
        stop_requested: false,
        stop_tx: None,
        join: tokio::spawn(async {}),
    }
}

fn not_started() -> (bool, String) {
    let text = "Game One was not started, because the GOG account changed to bob.";
    (true, text.to_string())
}

#[tokio::test]
async fn test_game_exit_with_lost_auth_reconciles_and_other_failures_do_not() {
    let failed = |auth_lost| InternalEvent::GameExited {
        slug: "g1".into(),
        result: Err(if auth_lost {
            NebulaError::NotLoggedIn
        } else {
            NebulaError::ProtonLocked
        }),
        was_running: false,
    };
    let game_failed = [(
        true,
        "Game Game One failed: Proton is already being installed".to_string(),
    )];

    let dir = temp_dir("game_exit_auth");
    let (mut state, sink, _ev_rx) = state_of_alice(&dir, Some(&tokens_of("222", "bob")));
    state
        .running_games
        .insert("g1".into(), running_game(Some("111"), 0));
    state.handle_internal(failed(false)).await;
    assert_eq!(state.auth_view.user_id, "111");
    assert_eq!(state.social_generation, 0);
    assert_eq!(banners(&sink), game_failed);

    // Started in an earlier session of the same account.
    state
        .running_games
        .insert("g1".into(), running_game(Some("111"), 7));
    state.handle_internal(failed(true)).await;
    assert_eq!(state.social_generation, 0);

    sink.banners.lock().unwrap().clear();
    state
        .running_games
        .insert("g1".into(), running_game(Some("111"), 0));
    state.handle_internal(failed(true)).await;
    assert_eq!(banners(&sink).last().unwrap(), &not_started());
    sink.banners.lock().unwrap().pop();
    assert_switched_to_bob(&state, &sink, &dir);
    assert!(state.running_games.is_empty());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_online_launch_is_for_the_account_on_screen() {
    let dir = temp_dir("launch_pinned");
    let exe = dir.join("game.sh");
    std::fs::write(&exe, "#!/bin/sh\n").unwrap();
    let (mut state, sink, mut ev_rx) = state_of_alice(&dir, Some(&tokens_of("222", "bob")));
    let game = sample_game("Game One", Some("1001"), GameOs::Linux, exe);
    state.config.add_game("g1".into(), game);

    state.start_game_launch("missing", false, None);
    assert!(state.running_games.is_empty());
    state.start_game_launch("g1", false, None);
    let handle = &state.running_games["g1"];
    assert_eq!(handle.user_id.as_deref(), Some("111"));
    assert_eq!(handle.social_generation, 0);
    state.start_game_launch("g1", false, None);
    let banner = banners(&sink).pop().unwrap();
    assert_eq!(banner, (true, "Game g1 is already running.".into()));

    sink.banners.lock().unwrap().clear();
    while !state.running_games.is_empty() {
        let ev = ev_rx.recv().await.unwrap();
        state.handle_internal(ev).await;
    }
    assert_eq!(banners(&sink).last().unwrap(), &not_started());
    sink.banners.lock().unwrap().pop();
    assert_switched_to_bob(&state, &sink, &dir);

    // An offline game is nobody's.
    state.start_game_launch("g1", true, None);
    assert_eq!(state.running_games["g1"].user_id, None);
    assert_eq!(state.running_games["g1"].social_generation, 1);
    let _ = std::fs::remove_dir_all(&dir);

    // A launch that fails for another reason says nothing about the account.
    let dir = temp_dir("launch_fails");
    let exe = dir.join("game.sh");
    std::fs::write(&exe, "#!/bin/sh\n").unwrap();
    let (mut state, sink, mut ev_rx) = state_of_alice(&dir, Some(&tokens_of("111", "alice")));
    let game = sample_game("Game One", Some("1001"), GameOs::Linux, exe.clone());
    state.config.add_game("g1".into(), game);
    state.start_game_launch("g1", false, None);
    // The launch itself runs only once we wait for it.
    std::fs::remove_file(&exe).unwrap();
    while !state.running_games.is_empty() {
        let ev = ev_rx.recv().await.unwrap();
        state.handle_internal(ev).await;
    }
    assert_eq!(state.social_generation, 0);
    let shown = banners(&sink);
    assert!(shown[0].1.starts_with("Game Game One failed:"), "{shown:?}");
    let _ = std::fs::remove_dir_all(&dir);
}
