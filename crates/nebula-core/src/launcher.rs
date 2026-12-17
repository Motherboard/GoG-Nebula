use std::collections::BTreeMap;
use std::future::Future;
use std::net::SocketAddr;
use std::path::Path;
use std::time::Duration;

use tokio::process::Command;
use tokio::sync::oneshot;
use tracing::{debug, info, warn};

use crate::auth::AuthClient;
use crate::comm::{CommServer, DEFAULT_COMM_ADDR};
use crate::config::{AppConfig, GameConfig, GameOs, RunnerConfig};
use crate::error::NebulaError;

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

pub fn build_launch_env(runner: &RunnerConfig, game: &GameConfig) -> BTreeMap<String, String> {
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

    for (k, v) in &runner.env {
        env.insert(k.clone(), v.clone());
    }
    for (k, v) in &game.env {
        env.insert(k.clone(), v.clone());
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
            c.envs(build_launch_env(runner, game));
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

    if !options.offline {
        let tokens = auth_client.ensure_fresh_tokens(auth_path).await?;
        let server = CommServer::bind(
            options.comm_addr,
            auth_client.clone(),
            tokens,
            Some(auth_path.to_path_buf()),
        )
        .await?;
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
    } else {
        info!(game = %game.name, "launching in offline mode (skipping GOG auth and comm server)");
    }

    let mut cmd = build_launch_command(&config.runner, game);
    debug!(
        runner = %config.runner.umu_path.display(),
        exe = %game.exe.display(),
        prefix = %game.prefix.display(),
        "spawning game process"
    );

    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(e) => {
            stop_comm(comm_shutdown_tx, comm_handle).await;
            return Err(NebulaError::Io(e));
        }
    };

    tokio::pin!(shutdown);
    let exit_code = tokio::select! {
        wait_res = child.wait() => {
            match wait_res {
                Ok(status) => status.code().unwrap_or(1),
                Err(e) => {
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

    stop_comm(comm_shutdown_tx, comm_handle).await;
    Ok(exit_code)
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
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};
    use tokio::net::TcpListener;

    static COUNTER: AtomicU64 = AtomicU64::new(0);

    fn unique_test_dir(prefix: &str) -> PathBuf {
        let id = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "gog_nebula_launch_{prefix}_{}_{id}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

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
}
