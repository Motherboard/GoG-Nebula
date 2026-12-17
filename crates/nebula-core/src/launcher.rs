use std::collections::BTreeMap;
use std::future::Future;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, AsyncRead, BufReader};
use tokio::process::Command;
use tokio::sync::{broadcast, oneshot, watch};
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

use crate::auth::{current_unix_secs, load_tokens, refresh_and_persist, AuthClient};
use crate::comm::{CommEvent, CommServer, DEFAULT_COMM_ADDR};
use crate::config::{AppConfig, GameConfig, GameOs, RunnerConfig};
use crate::error::NebulaError;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum LaunchPhase {
    Validating,
    Authenticating,
    StartingGalaxyService,
    PreparingRuntime,
    StartingProton,
    LaunchingExecutable,
    ConnectingGalaxy,
    Running,
}

impl LaunchPhase {
    pub fn progress_milli(self) -> i32 {
        match self {
            Self::Validating => 100,
            Self::Authenticating => 200,
            Self::StartingGalaxyService => 300,
            Self::PreparingRuntime => 450,
            Self::StartingProton => 600,
            Self::LaunchingExecutable => 750,
            Self::ConnectingGalaxy => 900,
            Self::Running => 1000,
        }
    }

    pub fn default_label(self) -> &'static str {
        match self {
            Self::Validating => "Validating game configuration...",
            Self::Authenticating => "Authenticating with GOG...",
            Self::StartingGalaxyService => "Starting Galaxy service...",
            Self::PreparingRuntime => "Preparing Proton runtime...",
            Self::StartingProton => "Starting Proton environment...",
            Self::LaunchingExecutable => "Launching game executable...",
            Self::ConnectingGalaxy => "Connecting to GOG Galaxy...",
            Self::Running => "Running",
        }
    }

    pub fn is_running(self) -> bool {
        matches!(self, Self::Running)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LaunchProgress {
    pub phase: LaunchPhase,
    pub detail: String,
}

impl LaunchProgress {
    pub fn new(phase: LaunchPhase) -> Self {
        Self {
            phase,
            detail: phase.default_label().to_string(),
        }
    }

    pub fn with_detail(phase: LaunchPhase, detail: impl Into<String>) -> Self {
        Self {
            phase,
            detail: detail.into(),
        }
    }
}

impl Default for LaunchProgress {
    fn default() -> Self {
        Self::new(LaunchPhase::Validating)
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

pub fn classify_runtime_line(line: &str) -> Option<LaunchPhase> {
    if line.contains("ntsync:")
        || line.contains("Proton: Executable is")
        || line.contains("launching with 'umu.exe'")
    {
        Some(LaunchPhase::LaunchingExecutable)
    } else if line.contains("ProtonFixes")
        || line.contains("Running '")
        || line.starts_with("Proton: ")
    {
        Some(LaunchPhase::StartingProton)
    } else if line.contains("umu-launcher")
        || line.contains("is up to date")
        || line.contains("Checking ")
        || line.contains("Downloading ")
    {
        Some(LaunchPhase::PreparingRuntime)
    } else {
        None
    }
}

fn advance_phase(tx: &watch::Sender<LaunchProgress>, phase: LaunchPhase, detail: Option<String>) {
    tx.send_if_modified(|cur| {
        if phase > cur.phase {
            cur.phase = phase;
            cur.detail = detail.unwrap_or_else(|| phase.default_label().to_string());
            true
        } else {
            false
        }
    });
}

#[derive(Debug, Clone)]
pub struct LaunchOptions {
    pub offline: bool,
    pub comm_addr: SocketAddr,
}

impl Default for LaunchOptions {
    fn default() -> Self {
        Self {
            offline: false,
            comm_addr: DEFAULT_COMM_ADDR.parse().expect("valid DEFAULT_COMM_ADDR"),
        }
    }
}

pub fn default_proton_search_dirs() -> Vec<PathBuf> {
    let mut dirs = Vec::new();
    let data_home = std::env::var_os("XDG_DATA_HOME")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .or_else(|| {
            std::env::var_os("HOME")
                .filter(|v| !v.is_empty())
                .map(|h| PathBuf::from(h).join(".local/share"))
        });
    if let Some(base) = data_home {
        dirs.push(base.join("Steam/compatibilitytools.d"));
        dirs.push(base.join("umu/compatibilitytools"));
    }
    dirs
}

fn parse_proton_version_key(name: &str) -> Vec<u32> {
    let mut nums = Vec::new();
    let mut cur: Option<u32> = None;
    for ch in name.chars() {
        if let Some(d) = ch.to_digit(10) {
            cur = Some(cur.unwrap_or(0).saturating_mul(10).saturating_add(d));
        } else if let Some(n) = cur.take() {
            nums.push(n);
        }
    }
    if let Some(n) = cur {
        nums.push(n);
    }
    nums
}

/// Resolve `"GE-Proton"` to the newest locally installed `GE-Proton*` directory
/// containing `toolmanifest.vdf` and `proton`, allowing `umu-run` to skip its
/// synchronous GitHub API release checks on every launch.
pub fn resolve_local_ge_proton(search_dirs: &[PathBuf]) -> Option<PathBuf> {
    let mut best: Option<(Vec<u32>, String, PathBuf)> = None;
    for dir in search_dirs {
        let Ok(entries) = std::fs::read_dir(dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if !path.is_dir() {
                continue;
            }
            let Some(name) = entry.file_name().to_str().map(ToString::to_string) else {
                continue;
            };
            if !name.starts_with("GE-Proton") {
                continue;
            }
            if !path.join("toolmanifest.vdf").is_file() || !path.join("proton").is_file() {
                continue;
            }
            let key = parse_proton_version_key(&name);
            let is_newer = match &best {
                None => true,
                Some((best_key, best_name, _)) => (&key, &name) > (best_key, best_name),
            };
            if is_newer {
                best = Some((key, name, path));
            }
        }
    }
    best.map(|(_, _, path)| path)
}

pub fn build_launch_env(runner: &RunnerConfig, game: &GameConfig) -> BTreeMap<String, String> {
    build_launch_env_with_proton_dirs(runner, game, &[])
}

pub fn build_launch_env_with_proton_dirs(
    runner: &RunnerConfig,
    game: &GameConfig,
    proton_search_dirs: &[PathBuf],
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
    // Skip redundant online steamrt update checks on every launch (still installs
    // automatically if missing; users can opt back in with UMU_RUNTIME_UPDATE=1).
    env.insert("UMU_RUNTIME_UPDATE".to_string(), "0".to_string());

    for (k, v) in &runner.env {
        env.insert(k.clone(), v.clone());
    }
    for (k, v) in &game.env {
        env.insert(k.clone(), v.clone());
    }

    if env.get("PROTONPATH").map(String::as_str) == Some("GE-Proton")
        && env.get("UMU_RUNTIME_UPDATE").map(String::as_str) != Some("1")
    {
        if let Some(local_proton) = resolve_local_ge_proton(proton_search_dirs) {
            debug!(
                proton = %local_proton.display(),
                "resolved local GE-Proton to skip GitHub update check"
            );
            env.insert(
                "PROTONPATH".to_string(),
                local_proton.to_string_lossy().into_owned(),
            );
        }
    }

    env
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
            c.envs(build_launch_env_with_proton_dirs(
                runner,
                game,
                &default_proton_search_dirs(),
            ));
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

pub async fn launch_game<F: Future<Output = ()>>(
    config: &AppConfig,
    slug: &str,
    auth_client: &AuthClient,
    auth_path: &Path,
    options: LaunchOptions,
    shutdown: F,
) -> Result<i32, NebulaError> {
    launch_game_with_progress(
        config,
        slug,
        auth_client,
        auth_path,
        options,
        None,
        shutdown,
    )
    .await
}

pub async fn launch_game_with_progress<F: Future<Output = ()>>(
    config: &AppConfig,
    slug: &str,
    auth_client: &AuthClient,
    auth_path: &Path,
    options: LaunchOptions,
    progress_tx: Option<watch::Sender<LaunchProgress>>,
    shutdown: F,
) -> Result<i32, NebulaError> {
    launch_game_inner(
        config,
        slug,
        auth_client,
        auth_path,
        options,
        progress_tx,
        LaunchSettleTimings::default(),
        shutdown,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn launch_game_inner<F: Future<Output = ()>>(
    config: &AppConfig,
    slug: &str,
    auth_client: &AuthClient,
    auth_path: &Path,
    options: LaunchOptions,
    progress_tx: Option<watch::Sender<LaunchProgress>>,
    settle: LaunchSettleTimings,
    shutdown: F,
) -> Result<i32, NebulaError> {
    if let Some(ref tx) = progress_tx {
        let _ = tx.send(LaunchProgress::new(LaunchPhase::Validating));
    }

    let game = config.validate_game(slug)?;
    if game.os == GameOs::Windows
        && config.runner.umu_path.components().count() > 1
        && !config.runner.umu_path.is_file()
    {
        return Err(NebulaError::InvalidPath {
            field: "runner.umu_path",
            path: config.runner.umu_path.clone(),
        });
    }

    let mut comm_handle = None;
    let mut comm_shutdown_tx = None;
    let mut comm_events_rx = None;
    let mut background_handles: Vec<JoinHandle<()>> = Vec::new();

    if !options.offline {
        if let Some(ref tx) = progress_tx {
            advance_phase(tx, LaunchPhase::Authenticating, None);
        }
        // Load stored tokens from disk immediately (fails fast with NotLoggedIn if missing).
        // If expired/near-expiry, refresh in parallel with game/Proton startup rather than
        // blocking child process spawn on a network round-trip.
        let tokens = load_tokens(auth_path)?;
        let needs_refresh = tokens.is_expired_or_near(current_unix_secs());

        if let Some(ref tx) = progress_tx {
            advance_phase(tx, LaunchPhase::StartingGalaxyService, None);
        }
        let server = CommServer::bind(
            options.comm_addr,
            auth_client.clone(),
            tokens.clone(),
            Some(auth_path.to_path_buf()),
        )
        .await?;
        let tokens_handle = server.tokens_handle();
        if progress_tx.is_some() {
            comm_events_rx = Some(server.event_sender().subscribe());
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
        comm_shutdown_tx = Some(tx);
        comm_handle = Some(handle);

        if needs_refresh {
            let bg_auth = auth_client.clone();
            let bg_auth_path = auth_path.to_path_buf();
            background_handles.push(tokio::spawn(async move {
                debug!("refreshing expired Galaxy token in parallel with game launch");
                match refresh_and_persist(&bg_auth, &tokens, Some(bg_auth_path.as_path())).await {
                    Ok(refreshed) => {
                        let mut guard = tokens_handle.lock().await;
                        *guard = refreshed;
                        debug!("background Galaxy token refresh succeeded");
                    }
                    Err(e) => {
                        warn!(
                            "background Galaxy token refresh failed (will retry on game auth): {e}"
                        );
                    }
                }
            }));
        }
    } else {
        info!(game = %game.name, "launching in offline mode (skipping GOG auth and comm server)");
    }

    let mut cmd = build_launch_command(&config.runner, game);
    let pipe_runtime_output = progress_tx.is_some() && game.os == GameOs::Windows;
    if pipe_runtime_output {
        cmd.stdout(Stdio::piped());
        cmd.stderr(Stdio::piped());
    }

    if let Some(ref tx) = progress_tx {
        if game.os == GameOs::Windows {
            advance_phase(
                tx,
                LaunchPhase::PreparingRuntime,
                Some(format!("Preparing {}...", config.runner.proton_path)),
            );
        } else {
            advance_phase(tx, LaunchPhase::LaunchingExecutable, None);
        }
    }

    debug!(
        runner = %config.runner.umu_path.display(),
        exe = %game.exe.display(),
        prefix = %game.prefix.display(),
        "spawning game process"
    );

    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(e) => {
            for h in background_handles {
                h.abort();
            }
            stop_comm(comm_shutdown_tx, comm_handle).await;
            return Err(NebulaError::Io(e));
        }
    };

    if let Some(tx) = progress_tx {
        if pipe_runtime_output {
            if let Some(stdout) = child.stdout.take() {
                background_handles.push(tokio::spawn(monitor_runtime_stream(stdout, tx.clone())));
            }
            if let Some(stderr) = child.stderr.take() {
                background_handles.push(tokio::spawn(monitor_runtime_stream(stderr, tx.clone())));
            }
        }
        background_handles.push(tokio::spawn(monitor_launch_completion(
            tx,
            comm_events_rx,
            game.os == GameOs::Windows,
            options.offline,
            settle,
        )));
    }

    tokio::pin!(shutdown);
    let exit_code = tokio::select! {
        wait_res = child.wait() => {
            match wait_res {
                Ok(status) => status.code().unwrap_or(1),
                Err(e) => {
                    for h in background_handles {
                        h.abort();
                    }
                    stop_comm(comm_shutdown_tx, comm_handle).await;
                    return Err(NebulaError::Io(e));
                }
            }
        }
        _ = &mut shutdown => {
            info!("received shutdown signal; stopping child process and Galaxy comm server");
            terminate_child_gracefully(&mut child).await;
            130
        }
    };

    for h in background_handles {
        h.abort();
    }
    stop_comm(comm_shutdown_tx, comm_handle).await;
    Ok(exit_code)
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
    progress_tx: watch::Sender<LaunchProgress>,
) {
    let mut buf_reader = BufReader::new(reader);
    let mut line = Vec::with_capacity(256);
    loop {
        if progress_tx.borrow().phase >= LaunchPhase::Running {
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
                    debug!(target: "nebula_core::game_output", "{trimmed}");
                    if let Some(phase) = classify_runtime_line(trimmed) {
                        advance_phase(&progress_tx, phase, None);
                    }
                }
            }
            Err(_) => break,
        }
    }
}

async fn monitor_launch_completion(
    progress_tx: watch::Sender<LaunchProgress>,
    mut comm_events_rx: Option<broadcast::Receiver<CommEvent>>,
    is_windows: bool,
    offline: bool,
    settle: LaunchSettleTimings,
) {
    if offline && !is_windows {
        tokio::time::sleep(settle.linux_offline_settle).await;
        advance_phase(&progress_tx, LaunchPhase::Running, None);
        return;
    }

    let now = tokio::time::Instant::now();
    let max_timeout = match (is_windows, offline) {
        (true, true) => settle.windows_offline_max,
        (true, false) => settle.windows_online_max,
        (false, false) => settle.linux_online_fallback,
        (false, true) => settle.linux_offline_settle,
    };
    let max_deadline = now + max_timeout;
    let mut post_exec_deadline: Option<tokio::time::Instant> = None;
    let mut progress_rx = progress_tx.subscribe();

    if is_windows && progress_rx.borrow().phase >= LaunchPhase::LaunchingExecutable {
        let delay = if offline {
            settle.windows_offline_after_exec
        } else {
            settle.windows_online_after_exec
        };
        post_exec_deadline = Some((tokio::time::Instant::now() + delay).min(max_deadline));
    }

    loop {
        if progress_tx.borrow().phase >= LaunchPhase::Running {
            break;
        }
        let next_deadline = post_exec_deadline
            .map(|d| d.min(max_deadline))
            .unwrap_or(max_deadline);

        tokio::select! {
            _ = tokio::time::sleep_until(next_deadline) => {
                advance_phase(&progress_tx, LaunchPhase::Running, None);
                break;
            }
            changed = progress_rx.changed() => {
                if changed.is_err() {
                    break;
                }
                let phase = progress_rx.borrow().phase;
                if phase >= LaunchPhase::Running {
                    break;
                }
                if is_windows && phase >= LaunchPhase::LaunchingExecutable && post_exec_deadline.is_none() {
                    let delay = if offline {
                        settle.windows_offline_after_exec
                    } else {
                        settle.windows_online_after_exec
                    };
                    post_exec_deadline = Some((tokio::time::Instant::now() + delay).min(max_deadline));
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
                        advance_phase(&progress_tx, LaunchPhase::ConnectingGalaxy, None);
                    }
                    Ok(CommEvent::ClientAuthenticated { .. } | CommEvent::GameSessionStarted { .. }) => {
                        advance_phase(&progress_tx, LaunchPhase::Running, None);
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
        if tokio::time::timeout(Duration::from_secs(3), child.wait())
            .await
            .is_ok()
        {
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

async fn stop_comm(tx: Option<oneshot::Sender<()>>, handle: Option<tokio::task::JoinHandle<()>>) {
    if let Some(tx) = tx {
        let _ = tx.send(());
    }
    if let Some(handle) = handle {
        let _ = handle.await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::{current_unix_secs, save_tokens_atomic, AuthTokens};
    use crate::test_support::unique_test_dir;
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
                args: Vec::new(),
                env: BTreeMap::new(),
            },
        );
        AppConfig {
            runner: RunnerConfig {
                umu_path: PathBuf::from("/bin/sh"),
                proton_path: "GE-Proton".into(),
                install_root: PathBuf::from("/tmp"),
                env: BTreeMap::new(),
            },
            updates: crate::config::UpdateConfig::default(),
            games,
        }
    }

    fn valid_tokens() -> AuthTokens {
        AuthTokens {
            user_id: "46988776515139971".into(),
            username: "cantfind".into(),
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
            args: vec![],
            env: game_env,
        };

        let env = build_launch_env(&runner, &game);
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
                offline: false,
                comm_addr: "127.0.0.1:0".parse().unwrap(),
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
                offline: false,
                comm_addr: addr,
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
        let probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let comm_addr = probe.local_addr().unwrap();
        drop(probe);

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
                offline: false,
                comm_addr,
            },
            std::future::pending(),
        )
        .await
        .unwrap();
        assert_eq!(code, 0);

        // Port must be released cleanly once launch_game returns
        let rebound = TcpListener::bind(comm_addr).await;
        assert!(rebound.is_ok());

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
                args: Vec::new(),
                env: BTreeMap::new(),
            },
        );
        let cfg = AppConfig {
            runner: RunnerConfig {
                umu_path: PathBuf::from("/nonexistent/umu-run"),
                proton_path: "GE-Proton".into(),
                install_root: dir.clone(),
                env: BTreeMap::new(),
            },
            updates: crate::config::UpdateConfig::default(),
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
            },
            std::future::pending(),
        )
        .await
        .unwrap();
        assert_eq!(code, 5);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_build_launch_command_absolutizes_relative_exe_when_shifting_cwd() {
        let runner = RunnerConfig {
            umu_path: PathBuf::from("/usr/bin/umu-run"),
            proton_path: "GE-Proton".into(),
            install_root: PathBuf::from("/games"),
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

    #[test]
    fn test_classify_runtime_line_recognizes_umu_and_proton_milestones() {
        assert_eq!(
            classify_runtime_line("INFO: umu-launcher version 1.4.4"),
            Some(LaunchPhase::PreparingRuntime)
        );
        assert_eq!(
            classify_runtime_line("INFO: GE-Proton is up to date"),
            Some(LaunchPhase::PreparingRuntime)
        );
        assert_eq!(
            classify_runtime_line("INFO: Running 'GE-Proton11-19-x86_64' using runtime 'steamrt4'"),
            Some(LaunchPhase::StartingProton)
        );
        assert_eq!(
            classify_runtime_line("ProtonFixes[123] INFO: Running checks"),
            Some(LaunchPhase::StartingProton)
        );
        assert_eq!(
            classify_runtime_line("Proton: Executable is a unix path, launching with 'umu.exe'."),
            Some(LaunchPhase::LaunchingExecutable)
        );
        assert_eq!(
            classify_runtime_line("ntsync: up and running."),
            Some(LaunchPhase::LaunchingExecutable)
        );
        assert_eq!(classify_runtime_line("unrelated noise line"), None);
    }

    #[tokio::test]
    async fn test_launch_game_with_progress_reports_proton_and_galaxy_phases() {
        let dir = unique_test_dir("launch_progress_online");
        let auth_path = dir.join("auth.json");
        save_tokens_atomic(&auth_path, &valid_tokens()).unwrap();

        let probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let comm_addr = probe.local_addr().unwrap();
        drop(probe);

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
        let (prog_tx, mut prog_rx) = watch::channel(LaunchProgress::default());
        let (stop_tx, stop_rx) = oneshot::channel::<()>();

        let observer = tokio::spawn(async move {
            let mut seen = vec![prog_rx.borrow().phase];
            let mut connected = false;
            let mut held_stream = None;
            while prog_rx.changed().await.is_ok() {
                let p = prog_rx.borrow().phase;
                if seen.last().copied() != Some(p) {
                    seen.push(p);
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
                offline: false,
                comm_addr,
            },
            Some(prog_tx),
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
        let (prog_tx, mut prog_rx) = watch::channel(LaunchProgress::default());

        let observer = tokio::spawn(async move {
            let mut seen = vec![prog_rx.borrow().phase];
            while prog_rx.changed().await.is_ok() {
                let p = prog_rx.borrow().phase;
                if seen.last().copied() != Some(p) {
                    seen.push(p);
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
            },
            Some(prog_tx),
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

    #[test]
    fn test_build_launch_env_skips_umu_network_checks_and_resolves_local_ge_proton() {
        let dir = unique_test_dir("local_ge_proton");
        let p_old = dir.join("GE-Proton11-9-x86_64");
        let p_new = dir.join("GE-Proton11-19-x86_64");
        let p_broken = dir.join("GE-Proton12-0-x86_64");
        for p in [&p_old, &p_new, &p_broken] {
            std::fs::create_dir_all(p).unwrap();
        }
        for p in [&p_old, &p_new] {
            std::fs::write(p.join("toolmanifest.vdf"), "ok").unwrap();
            std::fs::write(p.join("proton"), "#!/bin/sh\n").unwrap();
        }
        // p_broken intentionally lacks toolmanifest.vdf and proton

        let game = GameConfig {
            name: "BG3".into(),
            gog_id: Some("1456460669".into()),
            os: GameOs::Windows,
            exe: PathBuf::from("/games/bg3.exe"),
            prefix: PathBuf::from("/games/pfx"),
            install_dir: None,
            working_dir: None,
            args: vec![],
            env: BTreeMap::new(),
        };
        let mut runner = RunnerConfig {
            umu_path: PathBuf::from("/usr/bin/umu-run"),
            proton_path: "GE-Proton".into(),
            install_root: PathBuf::from("/games"),
            env: BTreeMap::new(),
        };

        // 1. Default skips umu runtime update and resolves newest valid local GE-Proton
        let env = build_launch_env_with_proton_dirs(&runner, &game, std::slice::from_ref(&dir));
        assert_eq!(env.get("UMU_RUNTIME_UPDATE").map(String::as_str), Some("0"));
        assert_eq!(
            env.get("PROTONPATH").map(String::as_str),
            Some(p_new.to_string_lossy().as_ref())
        );

        // 2. Empty search dirs keeps "GE-Proton" so umu-run downloads on first run
        let env_empty = build_launch_env_with_proton_dirs(&runner, &game, &[]);
        assert_eq!(
            env_empty.get("PROTONPATH").map(String::as_str),
            Some("GE-Proton")
        );

        // 3. Opting into UMU_RUNTIME_UPDATE=1 keeps "GE-Proton" for online update check
        runner.env.insert("UMU_RUNTIME_UPDATE".into(), "1".into());
        let env_opt_in =
            build_launch_env_with_proton_dirs(&runner, &game, std::slice::from_ref(&dir));
        assert_eq!(
            env_opt_in.get("UMU_RUNTIME_UPDATE").map(String::as_str),
            Some("1")
        );
        assert_eq!(
            env_opt_in.get("PROTONPATH").map(String::as_str),
            Some("GE-Proton")
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn test_launch_game_reuses_fresh_token_without_any_refresh_http_call() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let dir = unique_test_dir("reuse_fresh_token");
        let auth_path = dir.join("auth.json");
        save_tokens_atomic(&auth_path, &valid_tokens()).unwrap();

        let http_hits = Arc::new(AtomicUsize::new(0));
        let hits_clone = http_hits.clone();
        let mock_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mock_addr = mock_listener.local_addr().unwrap();
        let mock_task = tokio::spawn(async move {
            if let Ok((mut stream, _)) = mock_listener.accept().await {
                hits_clone.fetch_add(1, Ordering::SeqCst);
                let mut buf = [0u8; 1024];
                let _ = stream.read(&mut buf).await;
                let _ = stream
                    .write_all(b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\n\r\n")
                    .await;
            }
        });

        let probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let comm_addr = probe.local_addr().unwrap();
        drop(probe);

        let script = dir.join("quick.sh");
        std::fs::write(&script, "exit 0\n").unwrap();
        let cfg = make_stub_config(script, dir.clone());
        let auth_client = AuthClient::with_base_urls(
            format!("http://{mock_addr}"),
            format!("http://{mock_addr}"),
        )
        .unwrap();

        let code = launch_game(
            &cfg,
            "stub",
            &auth_client,
            &auth_path,
            LaunchOptions {
                offline: false,
                comm_addr,
            },
            std::future::pending(),
        )
        .await
        .unwrap();

        mock_task.abort();
        assert_eq!(code, 0);
        assert_eq!(
            http_hits.load(Ordering::SeqCst),
            0,
            "fresh token must be reused with zero HTTP calls"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn test_launch_game_runs_expired_token_refresh_in_parallel_with_game_spawn() {
        use crate::auth::GALAXY_CLIENT_ID;
        use crate::comm::framing::{read_frame, write_frame};
        use crate::proto::{comm_service, pb};
        use prost::Message;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let dir = unique_test_dir("parallel_refresh_and_spawn");
        let auth_path = dir.join("auth.json");
        let spawned_marker = dir.join("game_has_spawned");
        let expired = AuthTokens {
            user_id: "46988776515139971".into(),
            username: "cantfind".into(),
            access_token: "old_acc".into(),
            refresh_token: "old_ref".into(),
            expires_at: 1000, // expired
        };
        save_tokens_atomic(&auth_path, &expired).unwrap();

        let galaxy_refresh_hits = Arc::new(AtomicUsize::new(0));
        let game_exchange_hits = Arc::new(AtomicUsize::new(0));
        let refresh_saw_spawned_game = Arc::new(AtomicUsize::new(0));
        let game_exchange_used_fresh_token = Arc::new(AtomicUsize::new(0));

        let mock_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mock_addr = mock_listener.local_addr().unwrap();

        let marker_for_srv = spawned_marker.clone();
        let refresh_hits_srv = galaxy_refresh_hits.clone();
        let game_hits_srv = game_exchange_hits.clone();
        let saw_spawned_srv = refresh_saw_spawned_game.clone();
        let used_fresh_srv = game_exchange_used_fresh_token.clone();

        let mock_server = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = mock_listener.accept().await else {
                    break;
                };
                let mut buf = [0u8; 4096];
                let n = stream.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]).to_string();

                let body = if req.contains(&format!("client_id={GALAXY_CLIENT_ID}")) {
                    refresh_hits_srv.fetch_add(1, Ordering::SeqCst);
                    // Barrier: DO NOT finish refreshing until the game process proves it
                    // has already spawned! If launch_game waited serially for token refresh
                    // before spawning the child, this barrier would time out and fail.
                    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
                    while tokio::time::Instant::now() < deadline {
                        if marker_for_srv.exists() {
                            saw_spawned_srv.store(1, Ordering::SeqCst);
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                    r#"{"access_token":"fresh_acc","refresh_token":"fresh_ref","expires_in":3600,"user_id":"46988776515139971"}"#
                } else {
                    game_hits_srv.fetch_add(1, Ordering::SeqCst);
                    if req.contains("refresh_token=fresh_ref") {
                        used_fresh_srv.store(1, Ordering::SeqCst);
                    }
                    r#"{"access_token":"game_acc","refresh_token":"game_ref","expires_in":3600}"#
                };

                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            }
        });

        let probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let comm_addr = probe.local_addr().unwrap();
        drop(probe);

        // Game script immediately signals it spawned, then stays alive until stopped
        let script = dir.join("parallel_game.sh");
        std::fs::write(
            &script,
            format!("touch \"{}\"\nsleep 5\n", spawned_marker.display()),
        )
        .unwrap();
        let cfg = make_stub_config(script, dir.clone());
        let auth_client = AuthClient::with_base_urls(
            format!("http://{mock_addr}"),
            format!("http://{mock_addr}"),
        )
        .unwrap();

        let (stop_tx, stop_rx) = oneshot::channel::<()>();
        let marker_wait = spawned_marker.clone();
        let game_client_task = tokio::spawn(async move {
            // Wait until the game has spawned
            for _ in 0..200 {
                if marker_wait.exists() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert!(
                marker_wait.exists(),
                "game process did not spawn while token refresh was blocked"
            );

            // Connect to CommServer as Galaxy64.dll and send AuthInfoRequest
            let mut stream = tokio::net::TcpStream::connect(comm_addr).await.unwrap();
            let payload = comm_service::AuthInfoRequest {
                client_id: Some("52906781386098560".into()),
                client_secret: Some("game_secret".into()),
                game_pid: Some(4242),
                openid: Some(false),
                ..Default::default()
            }
            .encode_to_vec();
            let header = pb::Header {
                sort: 1,
                r#type: comm_service::MessageType::AuthInfoRequest as u32,
                size: Some(payload.len() as u32),
                oseq: Some(1),
                rseq: None,
                code: None,
                description: None,
                retry_after: None,
            };
            write_frame(&mut stream, &header, &payload).await.unwrap();
            let resp = read_frame(&mut stream).await.unwrap().unwrap();
            assert_eq!(resp.header.code, Some(pb::ResponseStatus::Ok as i32));
            let body = comm_service::AuthInfoResponse::decode(resp.payload.as_slice()).unwrap();
            assert_eq!(body.refresh_token.as_deref(), Some("game_ref"));

            let _ = stop_tx.send(());
        });

        let code = tokio::time::timeout(
            Duration::from_secs(6),
            launch_game(
                &cfg,
                "stub",
                &auth_client,
                &auth_path,
                LaunchOptions {
                    offline: false,
                    comm_addr,
                },
                async {
                    let _ = stop_rx.await;
                },
            ),
        )
        .await
        .expect("launch_game deadlocked instead of running refresh in parallel with spawn")
        .unwrap();

        game_client_task.await.unwrap();
        mock_server.abort();

        assert_eq!(code, 130);
        assert_eq!(
            refresh_saw_spawned_game.load(Ordering::SeqCst),
            1,
            "game must already be spawned before token refresh completes"
        );
        assert_eq!(
            galaxy_refresh_hits.load(Ordering::SeqCst),
            1,
            "expired Galaxy token must be refreshed exactly once (deduplicated)"
        );
        assert_eq!(game_exchange_hits.load(Ordering::SeqCst), 1);
        assert_eq!(
            game_exchange_used_fresh_token.load(Ordering::SeqCst),
            1,
            "game token exchange must use the background-refreshed Galaxy token"
        );

        let persisted = load_tokens(&auth_path).unwrap();
        assert_eq!(persisted.refresh_token, "fresh_ref");
        assert!(!persisted.is_expired_or_near(current_unix_secs()));

        let _ = std::fs::remove_dir_all(&dir);
    }
}
