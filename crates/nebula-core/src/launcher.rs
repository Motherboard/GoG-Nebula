use std::collections::BTreeMap;
use std::future::Future;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, AsyncRead, BufReader};
use tokio::process::Command;
use tokio::sync::{broadcast, oneshot, watch};
use tokio::task::{JoinHandle, JoinSet};
use tracing::{debug, info, warn};

use crate::auth::AuthClient;
use crate::comm::{CommEvent, CommHandle, CommServer, DEFAULT_COMM_ADDR};
use crate::config::{AppConfig, GameConfig, GameOs, RunnerConfig};
use crate::error::NebulaError;
use crate::game_lock::GameLock;
use crate::power::hold_performance;
use crate::redacted::RedactedString;
use crate::umu::{find_umu, RunnerOutput, UmuTooOld};
use crate::update_marker::update_is_unfinished;

pub const CANCELLED_EXIT_CODE: i32 = 130;

/// What umu does before it starts Proton.
#[derive(Debug, Default, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum RuntimeStep {
    /// The runner has not said that it is umu. If it is not, nothing tells when
    /// the game starts.
    #[default]
    Unknown,
    /// umu is at work, and will say when it starts the game.
    Checking,
    /// Proton or the Steam Runtime, by name. umu does not say how much is done.
    Downloading(String),
    Installing(String),
}

#[derive(Debug, Default, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum LaunchPhase {
    #[default]
    Validating,
    Authenticating,
    StartingGalaxyService,
    PreparingRuntime(RuntimeStep),
    StartingProton,
    LaunchingExecutable,
    ConnectingGalaxy,
    Running,
}

impl LaunchPhase {
    pub fn is_running(&self) -> bool {
        matches!(self, Self::Running)
    }

    /// The name of what is being downloaded or installed.
    pub fn fetching(&self) -> Option<&str> {
        match self {
            Self::PreparingRuntime(
                RuntimeStep::Downloading(name) | RuntimeStep::Installing(name),
            ) => Some(name),
            _ => None,
        }
    }

    /// The game has certainly not been started yet. That takes as long as it
    /// takes, so no time limit applies, and a runner that exits now has failed.
    fn before_game(&self) -> bool {
        matches!(self, Self::PreparingRuntime(step) if *step != RuntimeStep::Unknown)
    }
}

struct CommTask {
    shutdown_tx: oneshot::Sender<()>,
    handle: JoinHandle<()>,
}

impl CommTask {
    async fn stop(self) {
        let _ = self.shutdown_tx.send(());
        let _ = self.handle.await;
    }
}

async fn teardown(background: &mut JoinSet<()>, comm: Option<CommTask>) {
    // Abort monitors before stopping comm so `monitor_launch_completion` cannot
    // observe the comm broadcast channel closing and report `Running` after exit.
    background.abort_all();
    while background.join_next().await.is_some() {}
    if let Some(comm) = comm {
        comm.stop().await;
    }
}

#[derive(Debug, Clone, Copy)]
struct LaunchSettleTimings {
    linux_offline_settle: Duration,
    linux_online_fallback: Duration,
    windows_offline_after_exec: Duration,
    windows_offline_max: Duration,
    windows_online_after_exec: Duration,
    windows_online_max: Duration,
}

impl Default for LaunchSettleTimings {
    fn default() -> Self {
        Self {
            linux_offline_settle: Duration::from_millis(300),
            linux_online_fallback: Duration::from_secs(5),
            windows_offline_after_exec: Duration::from_millis(1500),
            windows_offline_max: Duration::from_secs(10),
            windows_online_after_exec: Duration::from_secs(12),
            windows_online_max: Duration::from_secs(25),
        }
    }
}

/// Phases only go forward, but umu may install one thing and then download another.
fn advance_phase(tx: Option<&watch::Sender<LaunchPhase>>, phase: LaunchPhase) {
    if let Some(tx) = tx {
        tx.send_if_modified(|cur| {
            let next_step = matches!(
                (&*cur, &phase),
                (LaunchPhase::PreparingRuntime(old), LaunchPhase::PreparingRuntime(new)) if old != new
            );
            if phase > *cur || next_step {
                *cur = phase;
                true
            } else {
                false
            }
        });
    }
}

#[derive(Debug, Clone)]
pub struct LaunchOptions {
    pub offline: bool,
    pub comm_addr: SocketAddr,
    /// Fail with `NotLoggedIn` unless this is the signed-in GOG account.
    /// Offline launches ignore it.
    pub expected_user_id: Option<String>,
    /// The connection string of a friend's session for the game to join, from
    /// an invite or their status.
    pub join: Option<RedactedString>,
    /// Start with the Proton in this folder, whatever is configured.
    pub proton: Option<PathBuf>,
}

/// The arguments a game gets for a friend's session. Anything that checks or
/// shows them must take them from here.
pub fn join_arguments(join: &RedactedString) -> impl Iterator<Item = &str> {
    join.expose().split_whitespace()
}

impl Default for LaunchOptions {
    fn default() -> Self {
        Self {
            offline: false,
            comm_addr: DEFAULT_COMM_ADDR.parse().expect("valid DEFAULT_COMM_ADDR"),
            expected_user_id: None,
            join: None,
            proton: None,
        }
    }
}

pub type CommReadyHook = Box<dyn FnOnce(CommHandle) + Send>;

/// What a caller can follow or join in on during a launch.
#[derive(Default)]
pub struct LaunchHooks {
    /// Without it the runner's output is not read, so a runner that gives up
    /// before the game starts is not noticed: its exit code is returned.
    pub progress_tx: Option<watch::Sender<LaunchPhase>>,
    /// Called once the comm server is up and before the game starts, so that
    /// nothing the game does is missed. Not called for offline launches. It runs
    /// on the async runtime and must not block.
    pub on_comm_ready: Option<CommReadyHook>,
    /// Called once the game's process runs, also for offline launches. It must
    /// not block.
    pub on_game_started: Option<Box<dyn FnOnce() + Send>>,
}

/// Whether this runs on a Wayland desktop, where Proton can use it.
pub fn is_wayland_session() -> bool {
    std::env::var_os("WAYLAND_DISPLAY").is_some_and(|display| !display.is_empty())
}

/// Outside a `wayland_session`, settings that ask for Wayland are ignored.
pub fn build_launch_env(
    runner: &RunnerConfig,
    game: &GameConfig,
    wayland_session: bool,
) -> BTreeMap<String, String> {
    let mut env = BTreeMap::new();
    env.insert(
        "WINEPREFIX".to_string(),
        game.prefix.to_string_lossy().into_owned(),
    );
    env.insert("PROTONPATH".to_string(), runner.proton_path.clone());
    env.insert("STORE".to_string(), "gog".to_string());
    env.insert("GAMEID".to_string(), "umu-default".to_string());
    env.insert("DXVK_LOG_LEVEL".to_string(), "error".to_string());
    env.insert("WINEESYNC".to_string(), "1".to_string());
    env.insert("WINEFSYNC".to_string(), "1".to_string());
    env.insert("DXVK_ENABLE_NVAPI".to_string(), "1".to_string());
    env.insert("DXVK_NVAPIHACK".to_string(), "0".to_string());
    if runner.use_wayland && wayland_session {
        env.insert("PROTON_ENABLE_WAYLAND".to_string(), "1".to_string());
    }

    for (k, v) in &runner.env {
        env.insert(k.clone(), v.clone());
    }
    if let Some(use_wayland) = game.use_wayland.filter(|on| wayland_session || !on) {
        env.insert(
            "PROTON_ENABLE_WAYLAND".to_string(),
            if use_wayland { "1" } else { "0" }.to_string(),
        );
    }
    for (k, v) in &game.env {
        env.insert(k.clone(), v.clone());
    }
    env
}

/// Without upscaler upgrades, GE-Proton still downloads the list of them at
/// each start, which takes a second or two, and longer if the server is slow.
/// This turns that step off, unless the user sets something about upscalers in
/// `env` or outside of it, in the variables named `inherited`.
fn skip_unused_upscalers(
    env: &mut BTreeMap<String, String>,
    inherited: impl Iterator<Item = String>,
) {
    let is_about_upscalers = |name: &str| {
        name.ends_with("_UPGRADE")
            || [
                "PROTON_USE_OPTISCALER",
                "STEAM_COMPAT_CONFIG",
                "PROTONFIXES_DISABLE_UPSCALERS",
            ]
            .contains(&name)
    };
    if env
        .keys()
        .cloned()
        .chain(inherited)
        .any(|name| is_about_upscalers(&name))
    {
        return;
    }
    env.insert("PROTONFIXES_DISABLE_UPSCALERS".into(), "1".into());
    // The step that is turned off would set these. Without them, some AMD
    // cards upgrade to FSR 4 on their own.
    env.insert("FSR4_UPGRADE".into(), "0".into());
    env.insert("MLFG_UPGRADE".into(), "0".into());
}

pub fn build_launch_command(runner: &RunnerConfig, game: &GameConfig) -> Command {
    let resolved_exe = if game.exe.is_relative() {
        std::path::absolute(&game.exe).unwrap_or_else(|_| game.exe.clone())
    } else {
        game.exe.clone()
    };

    let mut cmd = match game.os {
        GameOs::Windows => {
            let mut c = Command::new(&runner.umu_path);
            c.arg(&resolved_exe);
            c.args(&game.args);
            let mut env = build_launch_env(runner, game, is_wayland_session());
            let inherited = std::env::vars_os().filter_map(|(name, _)| name.into_string().ok());
            skip_unused_upscalers(&mut env, inherited);
            c.envs(env);
            c
        }
        GameOs::Linux => {
            let mut c = Command::new(&resolved_exe);
            c.args(&game.args);
            c.envs(&game.env);
            c
        }
    };
    cmd.kill_on_drop(true);

    if let Some(ref workdir) = game.working_dir {
        cmd.current_dir(workdir);
    } else if let Some(parent) = resolved_exe.parent() {
        if !parent.as_os_str().is_empty() {
            cmd.current_dir(parent);
        }
    }

    cmd
}

#[cfg(test)]
async fn launch_game<F: Future<Output = ()>>(
    config: &AppConfig,
    slug: &str,
    auth_client: &AuthClient,
    auth_path: &Path,
    options: LaunchOptions,
    shutdown: F,
) -> Result<i32, NebulaError> {
    launch_game_with_hooks(
        config,
        slug,
        auth_client,
        auth_path,
        options,
        LaunchHooks::default(),
        shutdown,
    )
    .await
}

pub async fn launch_game_with_hooks<F: Future<Output = ()>>(
    config: &AppConfig,
    slug: &str,
    auth_client: &AuthClient,
    auth_path: &Path,
    options: LaunchOptions,
    hooks: LaunchHooks,
    shutdown: F,
) -> Result<i32, NebulaError> {
    launch_game_inner(
        config,
        slug,
        auth_client,
        auth_path,
        options,
        hooks,
        LaunchSettleTimings::default(),
        shutdown,
    )
    .await
}

/// Makes sure that no update runs or was left half done, and keeps others from
/// starting one. Nothing to lock if the game's folder is not known or missing.
async fn lock_game(slug: &str, game: &GameConfig) -> Result<Option<GameLock>, NebulaError> {
    let (slug, game) = (slug.to_string(), game.clone());
    tokio::task::spawn_blocking(move || {
        let Some(dir) = game.resolve_install_dir().filter(|dir| dir.is_dir()) else {
            return Ok(None);
        };
        let lock = GameLock::acquire(&dir, &game.name)?;
        if update_is_unfinished(&dir) {
            return Err(NebulaError::UpdateUnfinished {
                slug,
                name: game.name,
            });
        }
        Ok(Some(lock))
    })
    .await
    .map_err(|e| NebulaError::Config(format!("game lock task failed: {e}")))?
}

#[allow(clippy::too_many_arguments)]
async fn launch_game_inner<F: Future<Output = ()>>(
    config: &AppConfig,
    slug: &str,
    auth_client: &AuthClient,
    auth_path: &Path,
    options: LaunchOptions,
    hooks: LaunchHooks,
    settle: LaunchSettleTimings,
    shutdown: F,
) -> Result<i32, NebulaError> {
    let LaunchHooks {
        progress_tx,
        on_comm_ready,
        on_game_started,
    } = hooks;
    if let Some(ref tx) = progress_tx {
        let _ = tx.send(LaunchPhase::Validating);
    }

    let game = config.validate_game(slug)?;
    let mut runner = config.runner.clone();
    if game.os == GameOs::Windows {
        runner.umu_path = find_umu(&runner.umu_path)?;
    }

    let _lock = lock_game(slug, game).await?;

    let mut comm_task = None;
    let mut comm_events_rx = None;
    let mut background: JoinSet<()> = JoinSet::new();
    tokio::pin!(shutdown);

    if !options.offline {
        // Refresh expired tokens and bind the Galaxy comm server under one
        // shutdown race so online launches fail fast on revoked tokens or
        // cancellation; in-flight refreshes remain shielded inside AuthClient.
        let server = tokio::select! {
            biased;
            _ = &mut shutdown => {
                info!("launch cancelled during online setup");
                return Ok(CANCELLED_EXIT_CODE);
            }
            res = async {
                advance_phase(progress_tx.as_ref(), LaunchPhase::Authenticating);
                let tokens = match &options.expected_user_id {
                    Some(user_id) => {
                        auth_client
                            .ensure_fresh_tokens_for_user(auth_path, user_id)
                            .await?
                    }
                    None => auth_client.ensure_fresh_tokens(auth_path).await?,
                };
                advance_phase(progress_tx.as_ref(), LaunchPhase::StartingGalaxyService);
                CommServer::bind(
                    options.comm_addr,
                    auth_client.clone(),
                    tokens,
                    Some(auth_path.to_path_buf()),
                )
                .await
            } => res?,
        };
        if progress_tx.is_some() {
            comm_events_rx = Some(server.handle().subscribe_events());
        }
        if let Some(on_comm_ready) = on_comm_ready {
            on_comm_ready(server.handle());
        }
        let (tx, rx) = oneshot::channel::<()>();
        let handle = tokio::spawn(async move {
            if let Err(e) = server
                .run_until(async {
                    let _ = rx.await;
                })
                .await
            {
                warn!("Galaxy comm server exited with error: {e}");
            }
        });
        comm_task = Some(CommTask {
            shutdown_tx: tx,
            handle,
        });
    } else {
        info!(game = %game.name, "launching in offline mode (skipping GOG auth and comm server)");
    }

    // Abort cleanly before spawning if shutdown already fired during setup (including offline).
    tokio::select! {
        biased;
        _ = &mut shutdown => {
            info!("launch cancelled before spawning game process");
            teardown(&mut background, comm_task).await;
            return Ok(CANCELLED_EXIT_CODE);
        }
        _ = std::future::ready(()) => {}
    }

    let mut cmd = build_launch_command(&runner, game);
    if let Some(join) = &options.join {
        // As GOG documents it for a game that does not run yet. Telling the
        // game after its sign-in is too early while it still loads.
        cmd.args(join_arguments(join));
        debug!("passing a friend's session to the game");
    }
    if let (Some(proton), GameOs::Windows) = (&options.proton, game.os) {
        cmd.env("PROTONPATH", proton);
    }
    let pipe_runtime_output = progress_tx.is_some() && game.os == GameOs::Windows;
    if pipe_runtime_output {
        cmd.stdout(Stdio::piped());
        cmd.stderr(Stdio::piped());
    }

    if game.os == GameOs::Windows {
        advance_phase(
            progress_tx.as_ref(),
            LaunchPhase::PreparingRuntime(RuntimeStep::Unknown),
        );
    } else {
        advance_phase(progress_tx.as_ref(), LaunchPhase::LaunchingExecutable);
    }

    debug!(
        runner = %runner.umu_path.display(),
        exe = %game.exe.display(),
        prefix = %game.prefix.display(),
        "spawning game process"
    );

    if config.runner.performance_mode {
        background.spawn(hold_performance(zbus::Connection::system()));
    }
    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(e) => {
            teardown(&mut background, comm_task).await;
            return Err(NebulaError::Io(e));
        }
    };
    if let Some(on_game_started) = on_game_started {
        on_game_started();
    }

    let progress_rx = progress_tx.as_ref().map(watch::Sender::subscribe);
    let mut output_readers = JoinSet::new();
    if let Some(tx) = progress_tx {
        if pipe_runtime_output {
            // umu may print its command line, which has the session in it.
            let log_output = options.join.is_none();
            if let Some(stdout) = child.stdout.take() {
                output_readers.spawn(monitor_runtime_stream(stdout, tx.clone(), log_output));
            }
            if let Some(stderr) = child.stderr.take() {
                output_readers.spawn(monitor_runtime_stream(stderr, tx.clone(), log_output));
            }
        }
        background.spawn(monitor_launch_completion(
            tx,
            comm_events_rx,
            game.os == GameOs::Windows,
            options.offline,
            settle,
        ));
    }

    let wait_res = tokio::select! {
        res = child.wait() => {
            match failed_start(&runner.umu_path, progress_rx.as_ref(), &mut output_readers).await {
                Some(failure) => Err(failure),
                None => res.map(|status| status.code().unwrap_or(1)).map_err(NebulaError::Io),
            }
        }
        Some(too_old) = too_old_umu(&runner.umu_path, &mut output_readers) => {
            terminate_child_gracefully(&mut child).await;
            Err(too_old)
        }
        _ = &mut shutdown => {
            info!("received shutdown signal; stopping child process and Galaxy comm server");
            terminate_child_gracefully(&mut child).await;
            Ok(CANCELLED_EXIT_CODE)
        }
    };

    output_readers.shutdown().await;
    teardown(&mut background, comm_task).await;
    wait_res
}

/// Reads the runner's output to its end, or until umu gives its version and it
/// is too old.
async fn too_old_umu(
    umu_path: &Path,
    output_readers: &mut JoinSet<Result<(), UmuTooOld>>,
) -> Option<NebulaError> {
    while let Some(reader) = output_readers.join_next().await {
        if let Ok(Err(UmuTooOld(version))) = reader {
            let path = umu_path.to_path_buf();
            return Some(NebulaError::UmuTooOld { path, version });
        }
    }
    None
}

/// Why the runner exited without starting the game. umu exits with 0 then, so
/// only its output tells.
async fn failed_start(
    umu_path: &Path,
    progress_rx: Option<&watch::Receiver<LaunchPhase>>,
    output_readers: &mut JoinSet<Result<(), UmuTooOld>>,
) -> Option<NebulaError> {
    let progress_rx = progress_rx?;
    if matches!(*progress_rx.borrow(), LaunchPhase::PreparingRuntime(_)) {
        // Its last lines may not have been read yet. The limit is for processes
        // it left behind, which keep the output open.
        let rest = tokio::time::timeout(
            Duration::from_millis(500),
            too_old_umu(umu_path, output_readers),
        );
        if let Ok(Some(too_old)) = rest.await {
            return Some(too_old);
        }
    }
    let phase = progress_rx.borrow();
    if !phase.before_game() {
        return None;
    }
    Some(match phase.fetching() {
        Some(name) => NebulaError::RuntimeNotInstalled {
            name: name.to_string(),
        },
        None => NebulaError::RunnerGaveUp,
    })
}

async fn read_bounded_line<R: AsyncRead + Unpin>(
    reader: &mut BufReader<R>,
    buf: &mut Vec<u8>,
    max_bytes: usize,
) -> std::io::Result<usize> {
    let mut total_read = 0usize;
    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            return Ok(total_read);
        }
        let newline_pos = available.iter().position(|&b| b == b'\n');
        let to_consume = match newline_pos {
            Some(pos) => pos + 1,
            None => available.len(),
        };
        let remaining_cap = max_bytes.saturating_sub(buf.len());
        let to_copy = to_consume.min(remaining_cap);
        if to_copy > 0 {
            buf.extend_from_slice(&available[..to_copy]);
        }
        reader.consume(to_consume);
        total_read += to_consume;
        if newline_pos.is_some() {
            return Ok(total_read);
        }
    }
}

async fn monitor_runtime_stream<R: AsyncRead + Unpin>(
    reader: R,
    progress_tx: watch::Sender<LaunchPhase>,
    log_output: bool,
) -> Result<(), UmuTooOld> {
    let mut buf_reader = BufReader::new(reader);
    let mut line = Vec::with_capacity(256);
    let mut output = RunnerOutput::default();
    loop {
        if *progress_tx.borrow() >= LaunchPhase::Running {
            let _ = tokio::io::copy(&mut buf_reader, &mut tokio::io::sink()).await;
            break;
        }
        line.clear();
        match read_bounded_line(&mut buf_reader, &mut line, 4096).await {
            Ok(0) => break,
            Ok(_) => {
                let text = String::from_utf8_lossy(&line);
                let trimmed = text.trim();
                if !trimmed.is_empty() {
                    if log_output {
                        debug!(target: "nebula_core::game_output", "{trimmed}");
                    }
                    if let Some(phase) = output.phase_of(trimmed)? {
                        advance_phase(Some(&progress_tx), phase);
                    }
                }
            }
            Err(_) => break,
        }
    }
    Ok(())
}

async fn monitor_launch_completion(
    progress_tx: watch::Sender<LaunchPhase>,
    mut comm_events_rx: Option<broadcast::Receiver<CommEvent>>,
    is_windows: bool,
    offline: bool,
    settle: LaunchSettleTimings,
) {
    let (max_timeout, after_exec_delay) = match (is_windows, offline) {
        (false, true) => {
            tokio::time::sleep(settle.linux_offline_settle).await;
            advance_phase(Some(&progress_tx), LaunchPhase::Running);
            return;
        }
        (false, false) => (settle.linux_online_fallback, None),
        (true, true) => (
            settle.windows_offline_max,
            Some(settle.windows_offline_after_exec),
        ),
        (true, false) => (
            settle.windows_online_max,
            Some(settle.windows_online_after_exec),
        ),
    };

    // `None` while the game has certainly not been started.
    let mut max_deadline = Some(tokio::time::Instant::now() + max_timeout);
    let mut post_exec_deadline: Option<tokio::time::Instant> = None;
    let mut progress_rx = progress_tx.subscribe();

    // Whatever was reported before this task ran is looked at first.
    progress_rx.mark_changed();

    loop {
        if *progress_tx.borrow() >= LaunchPhase::Running {
            break;
        }
        let next_deadline = max_deadline.into_iter().chain(post_exec_deadline).min();

        tokio::select! {
            _ = async {
                match next_deadline {
                    Some(deadline) => tokio::time::sleep_until(deadline).await,
                    None => std::future::pending().await,
                }
            } => {
                advance_phase(Some(&progress_tx), LaunchPhase::Running);
                break;
            }
            changed = progress_rx.changed() => {
                if changed.is_err() {
                    break;
                }
                let phase = progress_rx.borrow_and_update().clone();
                if phase >= LaunchPhase::Running {
                    break;
                }
                if phase.before_game() {
                    max_deadline = None;
                } else if max_deadline.is_none() {
                    max_deadline = Some(tokio::time::Instant::now() + max_timeout);
                }
                if let Some(delay) = after_exec_delay {
                    if phase >= LaunchPhase::LaunchingExecutable && post_exec_deadline.is_none() {
                        post_exec_deadline = Some(tokio::time::Instant::now() + delay);
                    }
                }
            }
            ev = async {
                match comm_events_rx.as_mut() {
                    Some(rx) => rx.recv().await,
                    None => std::future::pending().await,
                }
            } => {
                match ev {
                    Ok(CommEvent::ClientConnected) => {
                        advance_phase(Some(&progress_tx), LaunchPhase::ConnectingGalaxy);
                    }
                    Ok(CommEvent::ClientAuthenticated { .. } | CommEvent::GameSessionStarted { .. }) => {
                        advance_phase(Some(&progress_tx), LaunchPhase::Running);
                        break;
                    }
                    Ok(_) => {}
                    Err(broadcast::error::RecvError::Lagged(_)) => {}
                    Err(broadcast::error::RecvError::Closed) => {
                        comm_events_rx = None;
                    }
                }
            }
        }
    }
}

async fn terminate_child_gracefully(child: &mut tokio::process::Child) {
    #[cfg(unix)]
    if let Some(pid) = child.id() {
        // SAFETY: sending SIGTERM to a live child PID owned by this process is safe.
        unsafe {
            libc::kill(pid as libc::pid_t, libc::SIGTERM);
        }
        if matches!(
            tokio::time::timeout(Duration::from_secs(3), child.wait()).await,
            Ok(Ok(_))
        ) {
            return;
        }
        warn!(
            pid,
            "child did not exit after SIGTERM; escalating to SIGKILL"
        );
    }
    let _ = child.kill().await;
    let _ = child.wait().await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::{current_unix_secs, save_tokens_atomic, AuthTokens};
    use crate::test_support::{
        capture_log, free_local_addr, spawn_gated_token_server, spawn_mock_token_server,
        unique_test_dir,
    };
    use std::path::PathBuf;
    use tokio::net::TcpListener;

    fn make_stub_config(script_path: PathBuf, prefix: PathBuf) -> AppConfig {
        let mut games = BTreeMap::new();
        games.insert(
            "stub".into(),
            GameConfig {
                name: "Stub Game".into(),
                gog_id: None,
                os: GameOs::Windows,
                exe: script_path,
                prefix: prefix.clone(),
                install_dir: None,
                working_dir: Some(prefix),
                use_wayland: None,
                args: Vec::new(),
                env: BTreeMap::new(),
            },
        );
        AppConfig {
            runner: RunnerConfig {
                umu_path: PathBuf::from("/bin/sh"),
                proton_path: "GE-Proton".into(),
                install_root: PathBuf::from("/tmp"),
                use_wayland: false,
                performance_mode: false,
                env: BTreeMap::new(),
            },
            updates: crate::config::UpdateConfig::default(),
            social: crate::config::SocialConfig::default(),
            network: crate::config::NetworkConfig::default(),
            games,
        }
    }

    fn valid_tokens() -> AuthTokens {
        AuthTokens {
            user_id: "12345678901234567".into(),
            username: "test_user".into(),
            access_token: "acc".into(),
            refresh_token: "ref".into(),
            expires_at: current_unix_secs() + 3600,
        }
    }

    #[test]
    fn test_build_launch_env_sets_proton_defaults_and_override_precedence() {
        let mut runner_env = BTreeMap::new();
        runner_env.insert("DXVK_LOG_LEVEL".into(), "warn".into());
        runner_env.insert("UMU_RUNTIME_UPDATE".into(), "0".into());

        let mut game_env = BTreeMap::new();
        game_env.insert("DXVK_LOG_LEVEL".into(), "debug".into());
        game_env.insert("CUSTOM_GAME_VAR".into(), "yes".into());

        let runner = RunnerConfig {
            umu_path: PathBuf::from("/usr/bin/umu-run"),
            proton_path: "GE-Proton".into(),
            install_root: PathBuf::from("/games"),
            use_wayland: false,
            performance_mode: false,
            env: runner_env,
        };
        let game = GameConfig {
            name: "BG3".into(),
            gog_id: Some("1456460669".into()),
            os: GameOs::Windows,
            exe: PathBuf::from("/games/bg3/bin/bg3_dx11.exe"),
            prefix: PathBuf::from("/games/bg3"),
            install_dir: None,
            working_dir: None,
            use_wayland: None,
            args: vec![],
            env: game_env,
        };

        let env = build_launch_env(&runner, &game, true);
        assert_eq!(
            env.get("WINEPREFIX").map(String::as_str),
            Some("/games/bg3")
        );
        assert_eq!(env.get("PROTONPATH").map(String::as_str), Some("GE-Proton"));
        assert_eq!(env.get("STORE").map(String::as_str), Some("gog"));
        assert_eq!(env.get("GAMEID").map(String::as_str), Some("umu-default"));
        assert_eq!(env.get("WINEESYNC").map(String::as_str), Some("1"));
        assert_eq!(env.get("WINEFSYNC").map(String::as_str), Some("1"));
        assert_eq!(env.get("DXVK_ENABLE_NVAPI").map(String::as_str), Some("1"));
        assert_eq!(env.get("DXVK_NVAPIHACK").map(String::as_str), Some("0"));
        assert_eq!(env.get("UMU_RUNTIME_UPDATE").map(String::as_str), Some("0"));
        // Game env overrides runner env, which overrides defaults
        assert_eq!(env.get("DXVK_LOG_LEVEL").map(String::as_str), Some("debug"));
        assert_eq!(env.get("CUSTOM_GAME_VAR").map(String::as_str), Some("yes"));
    }

    #[test]
    fn test_build_launch_env_sets_proton_wayland_from_global_and_per_game_overrides() {
        let base_runner = RunnerConfig {
            umu_path: PathBuf::from("/usr/bin/umu-run"),
            proton_path: "GE-Proton".into(),
            install_root: PathBuf::from("/games"),
            use_wayland: true,
            performance_mode: false,
            env: BTreeMap::new(),
        };
        let base_game = GameConfig {
            name: "BG3".into(),
            gog_id: Some("1456460669".into()),
            os: GameOs::Windows,
            exe: PathBuf::from("/games/bg3/bin/bg3_dx11.exe"),
            prefix: PathBuf::from("/games/bg3"),
            install_dir: None,
            working_dir: None,
            use_wayland: None,
            args: vec![],
            env: BTreeMap::new(),
        };

        // Inherit global Wayland enabled
        assert_eq!(
            build_launch_env(&base_runner, &base_game, true)
                .get("PROTON_ENABLE_WAYLAND")
                .map(String::as_str),
            Some("1")
        );

        // Off globally: Proton decides, and what the user exported still counts
        let mut runner_default = base_runner.clone();
        runner_default.use_wayland = false;
        assert_eq!(
            build_launch_env(&runner_default, &base_game, true)
                .get("PROTON_ENABLE_WAYLAND")
                .map(String::as_str),
            None
        );

        // runner.env overrides the global setting
        let mut runner_env_off = base_runner.clone();
        runner_env_off
            .env
            .insert("PROTON_ENABLE_WAYLAND".into(), "0".into());
        assert_eq!(
            build_launch_env(&runner_env_off, &base_game, true)
                .get("PROTON_ENABLE_WAYLAND")
                .map(String::as_str),
            Some("0")
        );

        // Per-game XWayland overrides global Wayland and runner.env
        let mut runner_with_env = base_runner.clone();
        runner_with_env
            .env
            .insert("PROTON_ENABLE_WAYLAND".into(), "1".into());
        let mut game_xwayland = base_game.clone();
        game_xwayland.use_wayland = Some(false);
        assert_eq!(
            build_launch_env(&runner_with_env, &game_xwayland, true)
                .get("PROTON_ENABLE_WAYLAND")
                .map(String::as_str),
            Some("0")
        );

        // Per-game Wayland overrides the global default and runner.env
        let mut runner_default_with_env = runner_default.clone();
        runner_default_with_env
            .env
            .insert("PROTON_ENABLE_WAYLAND".into(), "0".into());
        let mut game_wayland = base_game.clone();
        game_wayland.use_wayland = Some(true);
        assert_eq!(
            build_launch_env(&runner_default_with_env, &game_wayland, true)
                .get("PROTON_ENABLE_WAYLAND")
                .map(String::as_str),
            Some("1")
        );

        // On X11 no setting asks for Wayland, but one for XWayland still counts
        for (game, expected) in [
            (&base_game, None),
            (&game_wayland, None),
            (&game_xwayland, Some("0")),
        ] {
            let env = build_launch_env(&base_runner, game, false);
            let set = env.get("PROTON_ENABLE_WAYLAND").map(String::as_str);
            assert_eq!(set, expected);
        }

        // Explicit per-game env still wins over per-game toggle
        let mut game_explicit_env = game_xwayland.clone();
        game_explicit_env
            .env
            .insert("PROTON_ENABLE_WAYLAND".into(), "1".into());
        assert_eq!(
            build_launch_env(&base_runner, &game_explicit_env, true)
                .get("PROTON_ENABLE_WAYLAND")
                .map(String::as_str),
            Some("1")
        );
    }

    const UPSCALERS_SKIPPED: [(&str, &str); 3] = [
        ("FSR4_UPGRADE", "0"),
        ("MLFG_UPGRADE", "0"),
        ("PROTONFIXES_DISABLE_UPSCALERS", "1"),
    ];

    fn added_to(set: &[(&str, &str)], inherited: &[&str]) -> Vec<(String, String)> {
        let set: BTreeMap<String, String> = set
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        let mut env = set.clone();
        skip_unused_upscalers(&mut env, inherited.iter().map(ToString::to_string));
        env.into_iter()
            .filter(|(k, v)| set.get(k) != Some(v))
            .collect()
    }

    #[test]
    fn test_upscalers_are_skipped_when_nothing_asks_for_them() {
        let added = added_to(&[("PROTON_ENABLE_WAYLAND", "1")], &["PATH", "PROTON_LOG"]);
        let expected = UPSCALERS_SKIPPED.map(|(k, v)| (k.to_string(), v.to_string()));
        assert_eq!(added, expected);
    }

    #[test]
    fn test_upscalers_are_left_to_proton_when_the_user_sets_one() {
        for name in [
            "PROTON_DLSS_UPGRADE",
            "PROTON_XESS_UPGRADE",
            "PROTON_FSR4_UPGRADE",
            "PROTON_FFX4_UPGRADE",
            "PROTON_STREAMLINE_UPGRADE",
            "PROTON_USE_OPTISCALER",
            "STEAM_COMPAT_CONFIG",
            "FSR4_UPGRADE",
            "MLFG_UPGRADE",
            "PROTONFIXES_DISABLE_UPSCALERS",
        ] {
            assert_eq!(added_to(&[(name, "1")], &[]), [], "{name} in the settings");
            assert_eq!(added_to(&[], &[name]), [], "{name} exported");
        }
    }

    #[test]
    fn test_build_launch_command_skips_upscalers_for_windows_games_only() {
        let mut config = make_stub_config(PathBuf::from("/usr/bin/umu-run"), "/games".into());
        let mut game = config.games.pop_first().unwrap().1;
        for (os, skipped) in [(GameOs::Windows, true), (GameOs::Linux, false)] {
            game.os = os;
            let cmd = build_launch_command(&config.runner, &game);
            let set = cmd
                .as_std()
                .get_envs()
                .any(|(k, v)| k == "PROTONFIXES_DISABLE_UPSCALERS" && v == Some("1".as_ref()));
            assert_eq!(set, skipped, "{os:?}");
        }
    }

    #[tokio::test]
    async fn test_launch_game_offline_skips_auth_and_propagates_exit_code() {
        let dir = unique_test_dir("offline");
        let script = dir.join("stub.sh");
        std::fs::write(&script, "exit 7\n").unwrap();
        let cfg = make_stub_config(script, dir.clone());
        let missing_auth = dir.join("missing_auth.json");
        let auth_client = AuthClient::new().unwrap();

        let code = launch_game(
            &cfg,
            "stub",
            &auth_client,
            &missing_auth,
            LaunchOptions {
                offline: true,
                comm_addr: "127.0.0.1:0".parse().unwrap(),
                ..LaunchOptions::default()
            },
            std::future::pending(),
        )
        .await
        .unwrap();
        assert_eq!(code, 7);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn test_launch_game_online_fails_fast_without_spawning_on_missing_auth_or_port_conflict()
    {
        let dir = unique_test_dir("failfast");
        let marker = dir.join("was_spawned");
        let script = dir.join("stub.sh");
        std::fs::write(&script, format!("touch \"{}\"\nexit 0\n", marker.display())).unwrap();
        let cfg = make_stub_config(script, dir.clone());
        let auth_client = AuthClient::new().unwrap();

        // (a) Missing auth.json
        let auth_path = dir.join("auth.json");
        let err = launch_game(
            &cfg,
            "stub",
            &auth_client,
            &auth_path,
            LaunchOptions {
                comm_addr: "127.0.0.1:0".parse().unwrap(),
                ..LaunchOptions::default()
            },
            std::future::pending(),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, NebulaError::NotLoggedIn));
        assert!(!marker.exists());

        // (b) Port conflict
        save_tokens_atomic(&auth_path, &valid_tokens()).unwrap();
        let occupied = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = occupied.local_addr().unwrap();
        let err = launch_game(
            &cfg,
            "stub",
            &auth_client,
            &auth_path,
            LaunchOptions {
                comm_addr: addr,
                ..LaunchOptions::default()
            },
            std::future::pending(),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, NebulaError::PortInUse(a) if a == addr));
        assert!(!marker.exists());

        drop(occupied);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn test_launch_game_online_serves_comm_while_running_and_shuts_down_on_exit() {
        let dir = unique_test_dir("online");
        let auth_path = dir.join("auth.json");
        save_tokens_atomic(&auth_path, &valid_tokens()).unwrap();

        // Pick a free ephemeral port
        let comm_addr = free_local_addr().await;

        let script = dir.join("check_port.sh");
        std::fs::write(
            &script,
            format!(
                "python3 -c \"import socket; s=socket.create_connection(('127.0.0.1', {}), 2); s.close()\"\n",
                comm_addr.port()
            ),
        )
        .unwrap();
        let cfg = make_stub_config(script, dir.clone());
        let auth_client = AuthClient::new().unwrap();

        let code = launch_game(
            &cfg,
            "stub",
            &auth_client,
            &auth_path,
            LaunchOptions {
                comm_addr,
                ..LaunchOptions::default()
            },
            std::future::pending(),
        )
        .await
        .unwrap();
        assert_eq!(code, 0);

        // The port must be released once launch_game returns. A program that
        // another test is starting can hold a copy of it for a few milliseconds.
        let released = async {
            while TcpListener::bind(comm_addr).await.is_err() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        let released = tokio::time::timeout(Duration::from_secs(5), released).await;
        assert!(released.is_ok(), "the port is still in use");

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Whether any process was started with `script`.
    fn is_running(script: &Path) -> bool {
        let processes = std::fs::read_dir("/proc").unwrap().flatten();
        let mut commands = processes.flat_map(|p| std::fs::read(p.path().join("cmdline")));
        commands.any(|c| String::from_utf8_lossy(&c).contains(script.to_str().unwrap()))
    }

    #[tokio::test]
    async fn test_on_comm_ready_runs_before_the_game_starts() {
        let dir = unique_test_dir("comm_ready");
        let auth_path = dir.join("auth.json");
        save_tokens_atomic(&auth_path, &valid_tokens()).unwrap();
        let comm_addr = free_local_addr().await;
        let marker = dir.join("was_spawned");
        let script = dir.join("game.sh");
        // The server hangs up on an empty header, so the game stays until it was
        // accepted.
        let connect = format!(
            "touch '{}'\npython3 -c \"import socket; s=socket.create_connection(('127.0.0.1', {}), 9); s.sendall(bytes(2)); s.recv(1)\"\n",
            marker.display(),
            comm_addr.port()
        );
        std::fs::write(&script, connect).unwrap();
        let game = script.clone();
        let cfg = make_stub_config(script, dir.clone());

        let (ready_tx, mut ready_rx) = oneshot::channel();
        let on_comm_ready: CommReadyHook = Box::new(move |comm| {
            assert!(!is_running(&game));
            let _ = ready_tx.send((comm.user_id().to_string(), comm.subscribe_events()));
        });
        let code = launch_game_with_hooks(
            &cfg,
            "stub",
            &AuthClient::new().unwrap(),
            &auth_path,
            LaunchOptions {
                comm_addr,
                ..LaunchOptions::default()
            },
            LaunchHooks {
                on_comm_ready: Some(on_comm_ready),
                ..LaunchHooks::default()
            },
            std::future::pending(),
        )
        .await
        .unwrap();
        assert_eq!(code, 0);
        assert!(marker.exists());
        let (user_id, mut events) = ready_rx.try_recv().unwrap();
        assert_eq!(user_id, valid_tokens().user_id);
        // Nothing the game did was missed.
        assert_eq!(events.try_recv().unwrap(), CommEvent::ClientConnected);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn test_offline_launch_never_calls_the_hook() {
        let dir = unique_test_dir("offline_hook");
        let script = dir.join("game.sh");
        std::fs::write(&script, "exit 0\n").unwrap();
        let cfg = make_stub_config(script, dir.clone());
        let code = launch_game_with_hooks(
            &cfg,
            "stub",
            &AuthClient::new().unwrap(),
            &dir.join("auth.json"),
            LaunchOptions {
                offline: true,
                ..LaunchOptions::default()
            },
            LaunchHooks {
                on_comm_ready: Some(Box::new(|_| panic!("called for an offline launch"))),
                ..LaunchHooks::default()
            },
            std::future::pending(),
        )
        .await
        .unwrap();
        assert_eq!(code, 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn test_expected_user_mismatch_fails_before_binding() {
        let dir = unique_test_dir("other_user");
        let auth_path = dir.join("auth.json");
        save_tokens_atomic(&auth_path, &valid_tokens()).unwrap();
        let marker = dir.join("was_spawned");
        let script = dir.join("game.sh");
        std::fs::write(&script, format!("touch '{}'\n", marker.display())).unwrap();
        let cfg = make_stub_config(script, dir.clone());
        // Binding this port would fail, and with another error.
        let occupied = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let launch_as = async |user_id: &str| {
            launch_game(
                &cfg,
                "stub",
                &AuthClient::new().unwrap(),
                &auth_path,
                LaunchOptions {
                    comm_addr: occupied.local_addr().unwrap(),
                    expected_user_id: Some(user_id.into()),
                    ..LaunchOptions::default()
                },
                std::future::pending(),
            )
            .await
            .unwrap_err()
        };
        let err = launch_as("111").await;
        assert!(matches!(err, NebulaError::NotLoggedIn), "{err}");
        let err = launch_as(&valid_tokens().user_id).await;
        assert!(matches!(err, NebulaError::PortInUse(_)), "{err}");
        assert!(!marker.exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn test_launch_game_shutdown_sends_sigterm_before_sigkill() {
        let dir = unique_test_dir("sigterm");
        let ready = dir.join("ready");
        let term_marker = dir.join("got_sigterm");
        let script = dir.join("trap_term.sh");
        std::fs::write(
            &script,
            format!(
                "trap 'touch \"{}\"; exit 0' TERM\ntouch \"{}\"\nwhile true; do sleep 0.05; done\n",
                term_marker.display(),
                ready.display()
            ),
        )
        .unwrap();

        let cfg = make_stub_config(script, dir.clone());
        let auth_client = AuthClient::new().unwrap();
        let (tx, rx) = oneshot::channel::<()>();

        let ready_clone = ready.clone();
        let trigger = tokio::spawn(async move {
            for _ in 0..100 {
                if ready_clone.exists() {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
            let _ = tx.send(());
        });

        let code = launch_game(
            &cfg,
            "stub",
            &auth_client,
            &dir.join("unused.json"),
            LaunchOptions {
                offline: true,
                comm_addr: "127.0.0.1:0".parse().unwrap(),
                ..LaunchOptions::default()
            },
            async {
                let _ = rx.await;
            },
        )
        .await
        .unwrap();
        trigger.await.unwrap();

        assert_eq!(code, 130);
        assert!(
            term_marker.exists(),
            "child process did not receive SIGTERM before SIGKILL"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn test_launch_game_linux_native_runs_exe_directly_without_umu_or_prefix() {
        use std::os::unix::fs::PermissionsExt;
        let dir = unique_test_dir("linux_native");
        let script = dir.join("run_native.sh");
        std::fs::write(&script, "#!/bin/sh\nexit 5\n").unwrap();
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();

        let mut games = BTreeMap::new();
        games.insert(
            "native".into(),
            GameConfig {
                name: "Native Linux Game".into(),
                gog_id: None,
                os: crate::config::GameOs::Linux,
                exe: script,
                prefix: dir.join("nonexistent_prefix"),
                install_dir: Some(dir.clone()),
                working_dir: Some(dir.clone()),
                use_wayland: None,
                args: Vec::new(),
                env: BTreeMap::new(),
            },
        );
        let cfg = AppConfig {
            runner: RunnerConfig {
                umu_path: PathBuf::from("/nonexistent/umu-run"),
                proton_path: "GE-Proton".into(),
                install_root: dir.clone(),
                use_wayland: false,
                performance_mode: false,
                env: BTreeMap::new(),
            },
            updates: crate::config::UpdateConfig::default(),
            social: crate::config::SocialConfig::default(),
            network: crate::config::NetworkConfig::default(),
            games,
        };
        let auth_client = AuthClient::new().unwrap();
        let code = launch_game(
            &cfg,
            "native",
            &auth_client,
            &dir.join("unused.json"),
            LaunchOptions {
                offline: true,
                comm_addr: "127.0.0.1:0".parse().unwrap(),
                ..LaunchOptions::default()
            },
            std::future::pending(),
        )
        .await
        .unwrap();
        assert_eq!(code, 5);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn test_launch_is_refused_while_the_game_is_locked() {
        let dir = unique_test_dir("launch_locked");
        let script = dir.join("stub.sh");
        std::fs::write(&script, format!("touch {}/started\n", dir.display())).unwrap();
        let mut cfg = make_stub_config(script, dir.clone());
        cfg.games.get_mut("stub").unwrap().install_dir = Some(dir.clone());
        let auth_client = AuthClient::new().unwrap();
        let launch = || {
            launch_game(
                &cfg,
                "stub",
                &auth_client,
                &dir,
                LaunchOptions {
                    offline: true,
                    ..LaunchOptions::default()
                },
                std::future::pending(),
            )
        };

        let update = GameLock::acquire(&dir, "Stub Game").unwrap();
        let refused = launch().await;
        assert!(
            matches!(&refused, Err(NebulaError::GameBusy { name }) if name == "Stub Game"),
            "{refused:?}"
        );
        assert!(!dir.join("started").exists());

        drop(update);
        assert_eq!(launch().await.unwrap(), 0);
        assert!(dir.join("started").exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn test_launch_is_refused_after_an_unfinished_update() {
        let dir = unique_test_dir("launch_unfinished");
        let script = dir.join("stub.sh");
        std::fs::write(&script, format!("touch {}/started\n", dir.display())).unwrap();
        let mut cfg = make_stub_config(script, dir.clone());
        cfg.games.get_mut("stub").unwrap().install_dir = Some(dir.clone());
        crate::update_marker::mark_update_unfinished(&dir).unwrap();

        let refused = launch_game(
            &cfg,
            "stub",
            &AuthClient::new().unwrap(),
            &dir,
            LaunchOptions {
                offline: true,
                ..LaunchOptions::default()
            },
            std::future::pending(),
        )
        .await;

        assert!(
            matches!(
                &refused,
                Err(NebulaError::UpdateUnfinished { slug, name })
                    if slug == "stub" && name == "Stub Game"
            ),
            "{refused:?}"
        );
        assert!(!dir.join("started").exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// When told to debug, umu prints its whole command line.
    #[tokio::test]
    async fn test_output_of_a_launch_that_joins_is_not_logged() {
        let (log, _capture) = capture_log(tracing::Level::DEBUG);

        let dir = unique_test_dir("launch_join_log");
        let umu = dir.join("mock_umu.sh");
        let script = "echo \"command: game $*\"\necho 'ntsync: up and running.'\nsleep 0.3\n";
        std::fs::write(&umu, script).unwrap();
        let cfg = make_stub_config(umu, dir.clone());
        let auth_client = AuthClient::new().unwrap();
        let auth_path = dir.join("unused.json");
        for (join, logged) in [(None, true), (Some("their-code"), false)] {
            log.clear();
            let (progress_tx, progress) = watch::channel(LaunchPhase::default());
            let options = LaunchOptions {
                offline: true,
                join: join.map(|code| code.to_string().into()),
                ..LaunchOptions::default()
            };
            let hooks = LaunchHooks {
                progress_tx: Some(progress_tx),
                ..LaunchHooks::default()
            };
            let never = std::future::pending();
            launch_game_with_hooks(
                &cfg,
                "stub",
                &auth_client,
                &auth_path,
                options,
                hooks,
                never,
            )
            .await
            .unwrap();
            assert_eq!(*progress.borrow(), LaunchPhase::LaunchingExecutable);
            let text = log.text();
            assert_eq!(text.contains("command: game"), logged, "{text}");
            assert!(!text.contains("their-code"));
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn test_session_to_join_follows_the_games_own_arguments() {
        use std::os::unix::fs::PermissionsExt;
        let dir = unique_test_dir("launch_join");
        let script = dir.join("start.sh");
        std::fs::write(&script, "#!/bin/sh\nprintf '%s\\n' \"$@\" > args\n").unwrap();
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        let mut cfg = make_stub_config(script, dir.clone());
        let game = cfg.games.get_mut("stub").unwrap();
        (game.os, game.args) = (GameOs::Linux, vec!["-windowed".into()]);
        let options = LaunchOptions {
            offline: true,
            join: Some("+connect 123;$HOME".to_string().into()),
            ..LaunchOptions::default()
        };
        assert!(!format!("{options:?}").contains("123"));
        let auth_client = AuthClient::new().unwrap();
        let auth_path = dir.join("unused.json");
        let never = std::future::pending();
        launch_game(&cfg, "stub", &auth_client, &auth_path, options, never)
            .await
            .unwrap();
        let args = std::fs::read_to_string(dir.join("args")).unwrap();
        assert_eq!(args, "-windowed\n+connect\n123;$HOME\n");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_build_launch_command_absolutizes_relative_exe_when_shifting_cwd() {
        let runner = RunnerConfig {
            umu_path: PathBuf::from("/usr/bin/umu-run"),
            proton_path: "GE-Proton".into(),
            install_root: PathBuf::from("/games"),
            use_wayland: false,
            performance_mode: false,
            env: BTreeMap::new(),
        };

        let win_game = GameConfig {
            name: "RelWin".into(),
            gog_id: None,
            os: GameOs::Windows,
            exe: PathBuf::from("bin/game.exe"),
            prefix: PathBuf::from("/games/prefix"),
            install_dir: None,
            working_dir: None,
            use_wayland: None,
            args: vec![],
            env: BTreeMap::new(),
        };
        let win_cmd = build_launch_command(&runner, &win_game);
        let win_std = win_cmd.as_std();
        let exe_arg = Path::new(win_std.get_args().next().expect("exe arg"));
        assert!(
            exe_arg.is_absolute(),
            "expected absolute exe arg when shifting cwd, got: {}",
            exe_arg.display()
        );
        assert_eq!(win_std.get_current_dir(), exe_arg.parent());

        let linux_game = GameConfig {
            name: "RelLinux".into(),
            gog_id: None,
            os: GameOs::Linux,
            exe: PathBuf::from("bin/start.sh"),
            prefix: PathBuf::new(),
            install_dir: None,
            working_dir: None,
            use_wayland: None,
            args: vec![],
            env: BTreeMap::new(),
        };
        let linux_cmd = build_launch_command(&runner, &linux_game);
        let linux_std = linux_cmd.as_std();
        let prog = Path::new(linux_std.get_program());
        assert!(
            prog.is_absolute(),
            "expected absolute program path when shifting cwd, got: {}",
            prog.display()
        );
        assert_eq!(linux_std.get_current_dir(), prog.parent());
    }

    #[tokio::test]
    async fn test_launch_game_with_progress_reports_proton_and_galaxy_phases() {
        let dir = unique_test_dir("launch_progress_online");
        let auth_path = dir.join("auth.json");
        save_tokens_atomic(&auth_path, &valid_tokens()).unwrap();

        let comm_addr = free_local_addr().await;

        let script = dir.join("mock_umu.sh");
        std::fs::write(
            &script,
            "echo \"INFO: Running 'GE-Proton11-19' using runtime 'steamrt4'\" >&2\n\
             sleep 0.05\n\
             echo \"ntsync: up and running.\" >&2\n\
             sleep 2\n",
        )
        .unwrap();

        let cfg = make_stub_config(script, dir.clone());
        let auth_client = AuthClient::new().unwrap();
        let (prog_tx, mut prog_rx) = watch::channel(LaunchPhase::default());
        let (stop_tx, stop_rx) = oneshot::channel::<()>();

        let observer = tokio::spawn(async move {
            let mut seen = vec![prog_rx.borrow().clone()];
            let mut connected = false;
            let mut held_stream = None;
            while prog_rx.changed().await.is_ok() {
                let p = prog_rx.borrow().clone();
                if seen.last() != Some(&p) {
                    seen.push(p.clone());
                }
                if p == LaunchPhase::LaunchingExecutable && !connected {
                    connected = true;
                    // Connect to the Galaxy comm service like Galaxy64.dll does
                    held_stream = Some(tokio::net::TcpStream::connect(comm_addr).await.unwrap());
                }
                if p == LaunchPhase::Running {
                    let _ = stop_tx.send(());
                    break;
                }
            }
            drop(held_stream);
            seen
        });

        let fast_settle = LaunchSettleTimings {
            linux_offline_settle: Duration::from_millis(20),
            linux_online_fallback: Duration::from_millis(80),
            windows_offline_after_exec: Duration::from_millis(40),
            windows_offline_max: Duration::from_millis(200),
            windows_online_after_exec: Duration::from_millis(120),
            windows_online_max: Duration::from_secs(2),
        };

        let code = launch_game_inner(
            &cfg,
            "stub",
            &auth_client,
            &auth_path,
            LaunchOptions {
                comm_addr,
                ..LaunchOptions::default()
            },
            LaunchHooks {
                progress_tx: Some(prog_tx),
                ..LaunchHooks::default()
            },
            fast_settle,
            async {
                let _ = stop_rx.await;
            },
        )
        .await
        .unwrap();
        assert_eq!(code, 130);

        let seen = observer.await.unwrap();
        // Verify strictly monotonic order and key milestones reached
        for pair in seen.windows(2) {
            assert!(pair[0] < pair[1], "phases must be monotonic: {seen:?}");
        }
        assert!(
            seen.contains(&LaunchPhase::LaunchingExecutable),
            "expected LaunchingExecutable in {seen:?}"
        );
        assert!(
            seen.contains(&LaunchPhase::ConnectingGalaxy),
            "expected ConnectingGalaxy in {seen:?}"
        );
        assert!(
            seen.contains(&LaunchPhase::Running),
            "expected Running in {seen:?}"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn test_launch_game_with_progress_offline_reaches_running() {
        let dir = unique_test_dir("launch_progress_offline");
        let script = dir.join("mock_umu_offline.sh");
        std::fs::write(
            &script,
            "echo \"ProtonFixes[1] INFO: ok\" >&2\n\
             echo \"ntsync: up and running.\" >&2\n\
             sleep 0.15\n",
        )
        .unwrap();

        let cfg = make_stub_config(script, dir.clone());
        let auth_client = AuthClient::new().unwrap();
        let (prog_tx, mut prog_rx) = watch::channel(LaunchPhase::default());

        let observer = tokio::spawn(async move {
            let mut seen = vec![prog_rx.borrow().clone()];
            while prog_rx.changed().await.is_ok() {
                let p = prog_rx.borrow().clone();
                if seen.last() != Some(&p) {
                    seen.push(p.clone());
                }
            }
            seen
        });

        let fast_settle = LaunchSettleTimings {
            linux_offline_settle: Duration::from_millis(20),
            linux_online_fallback: Duration::from_millis(80),
            windows_offline_after_exec: Duration::from_millis(40),
            windows_offline_max: Duration::from_millis(120),
            windows_online_after_exec: Duration::from_millis(120),
            windows_online_max: Duration::from_millis(400),
        };

        let code = launch_game_inner(
            &cfg,
            "stub",
            &auth_client,
            &dir.join("missing.json"),
            LaunchOptions {
                offline: true,
                comm_addr: "127.0.0.1:0".parse().unwrap(),
                ..LaunchOptions::default()
            },
            LaunchHooks {
                progress_tx: Some(prog_tx),
                ..LaunchHooks::default()
            },
            fast_settle,
            std::future::pending(),
        )
        .await
        .unwrap();
        assert_eq!(code, 0);

        let seen = observer.await.unwrap();
        assert!(
            seen.contains(&LaunchPhase::Running),
            "expected offline launch to settle to Running: {seen:?}"
        );
        assert!(
            !seen.contains(&LaunchPhase::Authenticating),
            "offline launch must skip Authenticating: {seen:?}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn test_a_launch_can_be_given_its_proton() {
        let dir = unique_test_dir("given_proton");
        let script = dir.join("mock_umu.sh");
        let seen = dir.join("seen");
        std::fs::write(
            &script,
            format!("echo \"$PROTONPATH\" > '{}'\n", seen.display()),
        )
        .unwrap();
        let mut cfg = make_stub_config(script, dir.clone());
        cfg.runner
            .env
            .insert("PROTONPATH".into(), "GE-Proton".into());
        launch_game(
            &cfg,
            "stub",
            &AuthClient::new().unwrap(),
            &dir.join("missing.json"),
            LaunchOptions {
                offline: true,
                proton: Some("/protons/GE-Proton11-19".into()),
                ..LaunchOptions::default()
            },
            std::future::pending(),
        )
        .await
        .unwrap();
        let proton = std::fs::read_to_string(&seen).unwrap();
        assert_eq!(proton.trim(), "/protons/GE-Proton11-19");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Launches a stand-in for umu offline. `say` in the script prints a line
    /// the way umu does, and `limit` is the time until a quiet game counts as
    /// running. Returns the result and the phases seen.
    async fn launch_mock_umu(
        name: &str,
        script: &str,
        limit: Duration,
        shutdown: impl Future<Output = ()>,
    ) -> (Result<i32, NebulaError>, Vec<LaunchPhase>) {
        let dir = unique_test_dir(name);
        let path = dir.join("mock_umu.sh");
        std::fs::write(&path, format!("say() {{ echo \"$1\" >&2; }}\n{script}")).unwrap();
        let cfg = make_stub_config(path, dir.clone());
        let (tx, mut rx) = watch::channel(LaunchPhase::default());
        let observer = tokio::spawn(async move {
            let mut seen = Vec::new();
            while rx.changed().await.is_ok() {
                seen.push(rx.borrow_and_update().clone());
            }
            seen
        });
        let settle = LaunchSettleTimings {
            windows_offline_after_exec: Duration::from_millis(20),
            windows_offline_max: limit,
            ..LaunchSettleTimings::default()
        };
        let result = launch_game_inner(
            &cfg,
            "stub",
            &AuthClient::new().unwrap(),
            &dir.join("missing.json"),
            LaunchOptions {
                offline: true,
                ..LaunchOptions::default()
            },
            LaunchHooks {
                progress_tx: Some(tx),
                ..LaunchHooks::default()
            },
            settle,
            shutdown,
        )
        .await;
        let _ = std::fs::remove_dir_all(&dir);
        (result, observer.await.unwrap())
    }

    /// For the tests in which the limit runs out: the scripts wait longer.
    const SHORT_LIMIT: Duration = Duration::from_secs(1);
    /// For the tests in which it must not.
    const LONG_LIMIT: Duration = Duration::from_secs(30);

    // Once `Running` is reported, later lines are ignored. So the phase of a
    // later line can only be seen if `Running` was not reported too early.

    #[tokio::test]
    async fn test_launch_is_not_running_while_proton_downloads() {
        let (result, seen) = launch_mock_umu(
            "proton_download",
            "say 'INFO: umu-launcher version 1.4.4 (3.14.10)'\n\
             say 'INFO: Downloading GE-Proton11-20.tar.gz...'\n\
             sleep 1.3\n\
             say 'INFO: GE-Proton11-20.tar.gz: SHA512 is OK'\n\
             say 'INFO: Extracting GE-Proton11-20.tar.gz...'\n\
             sleep 1.3\n\
             say 'INFO: Using GE-Proton11-20'\n\
             say \"INFO: Running 'GE-Proton11-20' using runtime 'steamrt4'\"\n\
             say 'ntsync: up and running.'\n\
             sleep 0.3\n",
            SHORT_LIMIT,
            std::future::pending(),
        )
        .await;
        assert_eq!(result.unwrap(), 0);
        assert!(
            seen.contains(&LaunchPhase::LaunchingExecutable),
            "reported as running before the download was over: {seen:?}"
        );
        assert_eq!(seen.last(), Some(&LaunchPhase::Running));
    }

    /// On a new system umu downloads Proton and then the Steam Runtime for it.
    #[tokio::test]
    async fn test_launch_shows_the_steam_runtime_download_after_that_of_proton() {
        let (result, seen) = launch_mock_umu(
            "runtime_download",
            "say 'INFO: umu-launcher version 1.4.4 (3.14.10)'\n\
             say 'INFO: Extracting GE-Proton11-20.tar.gz...'\n\
             sleep 0.05\n\
             say 'INFO: Using GE-Proton11-20'\n\
             say 'INFO: Downloading steamrt4 (4.0.20261201.1), please wait...'\n\
             sleep 1.3\n\
             say 'INFO: Using steamrt4 (latest)'\n\
             say \"INFO: Running 'GE-Proton11-20' using runtime 'steamrt4'\"\n\
             sleep 1.6\n",
            SHORT_LIMIT,
            std::future::pending(),
        )
        .await;
        assert_eq!(result.unwrap(), 0);
        let download = RuntimeStep::Downloading("Steam Runtime".into());
        assert!(
            seen.contains(&LaunchPhase::PreparingRuntime(download)),
            "{seen:?}"
        );
        assert!(seen.contains(&LaunchPhase::StartingProton), "{seen:?}");
        assert_eq!(seen.last(), Some(&LaunchPhase::Running));
    }

    /// umu exits with 0 when it could not download Proton and has no other.
    #[tokio::test]
    async fn test_launch_reports_a_failed_proton_download() {
        let (result, seen) = launch_mock_umu(
            "proton_download_failed",
            "say 'INFO: umu-launcher version 1.4.4 (3.14.10)'\n\
             say 'INFO: Downloading GE-Proton11-20.tar.gz...'\n\
             say 'ERROR: Aborting Proton install due to network error'\n\
             say '  File \"/opt/umu-launcher/umu/umu_proton.py\", line 434, in _fetch_proton'\n\
             say 'FileNotFoundError: Environment variable not set or is empty: PROTONPATH'\n\
             exit 0\n",
            LONG_LIMIT,
            std::future::pending(),
        )
        .await;
        let message = result.expect_err("the game did not start").to_string();
        assert!(message.contains("GE-Proton11-20"), "{message}");
        assert!(!seen.contains(&LaunchPhase::Running), "{seen:?}");
    }

    /// umu waits silently for a server that does not answer, or for another umu
    /// that is downloading. When it gives up it exits with 0.
    #[tokio::test]
    async fn test_launch_is_not_running_while_umu_waits_silently() {
        let (result, seen) = launch_mock_umu(
            "umu_waits",
            "say 'INFO: umu-launcher version 1.4.4 (3.14.10)'\n\
             sleep 1.5\n\
             say 'ERROR: Environment variable not set or is empty: PROTONPATH'\n\
             exit 0\n",
            SHORT_LIMIT,
            std::future::pending(),
        )
        .await;
        let message = result.expect_err("the game did not start").to_string();
        assert!(
            message.starts_with("umu-run stopped before the game started"),
            "{message}"
        );
        // umu 1.4.0 cannot download the current releases itself.
        assert!(message.contains("press Updates"), "{message}");
        assert!(!seen.contains(&LaunchPhase::Running), "{seen:?}");
    }

    /// The game's exit code counts from the moment umu starts it, even if it
    /// leaves a process behind that holds on to the output.
    #[tokio::test]
    async fn test_launch_of_a_game_that_exits_at_once_is_not_a_failed_start() {
        let started = std::time::Instant::now();
        let (result, _) = launch_mock_umu(
            "game_exits_at_once",
            "say 'INFO: umu-launcher version 1.4.4 (3.14.10)'\n\
             say \"INFO: Running 'GE-Proton11-20' using runtime 'steamrt4'\"\n\
             sleep 5 &\n\
             exit 0\n",
            LONG_LIMIT,
            std::future::pending(),
        )
        .await;
        assert_eq!(result.unwrap(), 0);
        assert!(started.elapsed() < Duration::from_secs(4));
    }

    /// umu before 1.4 does not say when it starts the game, among other things.
    #[tokio::test]
    async fn test_launch_refuses_a_umu_that_is_too_old() {
        for (name, then) in [("old_umu", "exec sleep 30"), ("old_umu_exits", "exit 0")] {
            let started = std::time::Instant::now();
            let (result, seen) = launch_mock_umu(
                name,
                &format!("say 'INFO: umu-launcher version 1.3.0 (3.13.1)'\n{then}\n"),
                LONG_LIMIT,
                std::future::pending(),
            )
            .await;
            let message = result.expect_err("the game must not start").to_string();
            assert_eq!(
                message,
                "/bin/sh is version 1.3.0, which is too old. Nebula needs umu-run 1.4 or newer: update it, or set the path of another one in the settings"
            );
            assert!(started.elapsed() < Duration::from_secs(10), "{name}");
            assert!(!seen.contains(&LaunchPhase::Running), "{seen:?}");
        }
    }

    /// The runner can be any script, and what it prints is its own business.
    #[tokio::test]
    async fn test_launch_with_a_runner_that_is_not_umu_passes_on_its_exit_code() {
        let (result, seen) = launch_mock_umu(
            "own_runner",
            "say 'Downloading my mods...'\n\
             exit 0\n",
            LONG_LIMIT,
            std::future::pending(),
        )
        .await;
        assert_eq!(result.unwrap(), 0, "{seen:?}");
    }

    /// umu then uses an older Proton that is installed.
    #[tokio::test]
    async fn test_launch_goes_on_with_an_older_proton_after_a_failed_download() {
        let (result, seen) = launch_mock_umu(
            "proton_download_fallback",
            "say 'INFO: umu-launcher version 1.4.4 (3.14.10)'\n\
             say 'INFO: Downloading GE-Proton11-20.tar.gz...'\n\
             say 'ERROR: Aborting Proton install due to network error'\n\
             say 'INFO: Using GE-Proton11-19'\n\
             say \"INFO: Running 'GE-Proton11-19' using runtime 'steamrt4'\"\n\
             say 'ntsync: up and running.'\n\
             sleep 0.3\n",
            LONG_LIMIT,
            std::future::pending(),
        )
        .await;
        assert_eq!(result.unwrap(), 0);
        assert_eq!(seen.last(), Some(&LaunchPhase::Running), "{seen:?}");
    }

    #[tokio::test]
    async fn test_launch_can_be_stopped_during_the_proton_download() {
        let started = std::time::Instant::now();
        let (result, seen) = launch_mock_umu(
            "proton_download_stop",
            "say 'INFO: umu-launcher version 1.4.4 (3.14.10)'\n\
             say 'INFO: Downloading GE-Proton11-20.tar.gz...'\n\
             exec sleep 30\n",
            SHORT_LIMIT,
            tokio::time::sleep(Duration::from_millis(1500)),
        )
        .await;
        assert_eq!(result.unwrap(), CANCELLED_EXIT_CODE);
        assert!(started.elapsed() < Duration::from_secs(10));
        assert!(!seen.contains(&LaunchPhase::Running), "{seen:?}");
    }

    #[test]
    fn test_build_launch_env_preserves_ge_proton_token_for_updates() {
        let game = GameConfig {
            name: "BG3".into(),
            gog_id: Some("1456460669".into()),
            os: GameOs::Windows,
            exe: PathBuf::from("/games/bg3.exe"),
            prefix: PathBuf::from("/games/pfx"),
            install_dir: None,
            working_dir: None,
            use_wayland: None,
            args: vec![],
            env: BTreeMap::new(),
        };
        let runner = RunnerConfig {
            umu_path: PathBuf::from("/usr/bin/umu-run"),
            proton_path: "GE-Proton".into(),
            install_root: PathBuf::from("/games"),
            use_wayland: false,
            performance_mode: false,
            env: BTreeMap::new(),
        };

        let env = build_launch_env(&runner, &game, true);
        assert_eq!(env.get("PROTONPATH").map(String::as_str), Some("GE-Proton"));
        assert!(!env.contains_key("UMU_RUNTIME_UPDATE"));
    }

    #[tokio::test]
    async fn test_launch_game_reuses_fresh_token_without_any_refresh_http_call() {
        use std::sync::atomic::Ordering;

        let dir = unique_test_dir("reuse_fresh_token");
        let auth_path = dir.join("auth.json");
        save_tokens_atomic(&auth_path, &valid_tokens()).unwrap();

        let mock = spawn_mock_token_server(500, "").await;
        let comm_addr = free_local_addr().await;

        let script = dir.join("quick.sh");
        std::fs::write(&script, "exit 0\n").unwrap();
        let cfg = make_stub_config(script, dir.clone());
        let auth_client =
            AuthClient::with_base_urls(mock.base_url.clone(), mock.base_url.clone()).unwrap();

        let code = launch_game(
            &cfg,
            "stub",
            &auth_client,
            &auth_path,
            LaunchOptions {
                comm_addr,
                ..LaunchOptions::default()
            },
            std::future::pending(),
        )
        .await
        .unwrap();

        assert_eq!(code, 0);
        assert_eq!(
            mock.hits.load(Ordering::SeqCst),
            0,
            "fresh token must be reused with zero HTTP calls"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn test_launch_game_online_fails_fast_without_spawning_on_failed_token_refresh() {
        let dir = unique_test_dir("failfast_revoked_token");
        let auth_path = dir.join("auth.json");
        let spawned_marker = dir.join("was_spawned");
        save_tokens_atomic(
            &auth_path,
            &AuthTokens {
                user_id: "12345678901234567".into(),
                username: "test_user".into(),
                access_token: "expired_acc".into(),
                refresh_token: "revoked_ref".into(),
                expires_at: 1000,
            },
        )
        .unwrap();

        let mock = spawn_mock_token_server(400, r#"{"error":"invalid_grant"}"#).await;

        let script = dir.join("stub.sh");
        std::fs::write(
            &script,
            format!("touch \"{}\"\nexit 0\n", spawned_marker.display()),
        )
        .unwrap();
        let cfg = make_stub_config(script, dir.clone());
        let auth_client =
            AuthClient::with_base_urls(mock.base_url.clone(), mock.base_url.clone()).unwrap();

        let err = launch_game(
            &cfg,
            "stub",
            &auth_client,
            &auth_path,
            LaunchOptions {
                comm_addr: "127.0.0.1:0".parse().unwrap(),
                ..LaunchOptions::default()
            },
            std::future::pending(),
        )
        .await
        .unwrap_err();

        assert!(
            matches!(err, NebulaError::AuthHttp { status: 400, .. }),
            "expected AuthHttp 400 error on revoked refresh token, got: {err:?}"
        );
        assert!(
            !spawned_marker.exists(),
            "online launch must fail fast without spawning the game when token refresh fails"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn test_launch_game_cancel_during_auth_aborts_without_spawning() {
        use tokio::sync::Notify;

        let dir = unique_test_dir("cancel_during_auth");
        let auth_path = dir.join("auth.json");
        let spawned_marker = dir.join("was_spawned");
        save_tokens_atomic(
            &auth_path,
            &AuthTokens {
                user_id: "12345678901234567".into(),
                username: "test_user".into(),
                access_token: "expired_acc".into(),
                refresh_token: "old_ref".into(),
                expires_at: 1000,
            },
        )
        .unwrap();

        let auth_started = std::sync::Arc::new(Notify::new());
        let release_auth = std::sync::Arc::new(Notify::new());
        let mock = spawn_gated_token_server(
            200,
            r#"{"access_token":"acc_new","refresh_token":"ref_new","expires_in":3600,"user_id":"12345678901234567"}"#,
            auth_started.clone(),
            release_auth.clone(),
        )
        .await;

        let script = dir.join("stub.sh");
        std::fs::write(
            &script,
            format!("touch \"{}\"\nexit 0\n", spawned_marker.display()),
        )
        .unwrap();
        let cfg = make_stub_config(script, dir.clone());
        let auth_client =
            AuthClient::with_base_urls(mock.base_url.clone(), mock.base_url.clone()).unwrap();

        let (stop_tx, stop_rx) = oneshot::channel::<()>();
        let auth_started_wait = auth_started.clone();
        let stopper = tokio::spawn(async move {
            auth_started_wait.notified().await;
            let _ = stop_tx.send(());
        });

        let code = tokio::time::timeout(
            Duration::from_secs(3),
            launch_game(
                &cfg,
                "stub",
                &auth_client,
                &auth_path,
                LaunchOptions {
                    comm_addr: "127.0.0.1:0".parse().unwrap(),
                    ..LaunchOptions::default()
                },
                async {
                    let _ = stop_rx.await;
                },
            ),
        )
        .await
        .expect("launch_game did not cancel promptly during auth")
        .unwrap();

        stopper.await.unwrap();
        assert_eq!(code, 130);
        assert!(
            !spawned_marker.exists(),
            "cancelling launch during authentication must not spawn the game process"
        );

        // Release mock GOG server and verify the shielded refresh still persisted the rotated token
        release_auth.notify_one();
        auth_client.wait_for_inflight_refresh().await;
        drop(mock);
        let saved = crate::auth::load_tokens(&auth_path).unwrap();
        assert_eq!(saved.refresh_token, "ref_new");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
