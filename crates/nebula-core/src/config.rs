use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::{de::DeserializeOwned, Deserialize, Serialize};

use crate::error::NebulaError;
use crate::fs_util::write_file_atomic;
#[cfg(unix)]
use crate::fs_util::{acquire_sibling_file_lock, LockWaitError, SiblingFileLock};

#[cfg(unix)]
const CONFIG_LOCK_TIMEOUT: Duration = Duration::from_secs(5);
#[cfg(unix)]
const CONFIG_LOCK_POLL_INTERVAL: Duration = Duration::from_millis(25);

#[cfg(unix)]
fn acquire_config_file_lock(config_path: &Path) -> Result<SiblingFileLock, NebulaError> {
    acquire_sibling_file_lock(
        config_path,
        "config.toml",
        "lock",
        CONFIG_LOCK_TIMEOUT,
        CONFIG_LOCK_POLL_INTERVAL,
        None,
        true,
    )
    .map_err(|err| match err {
        LockWaitError::MissingParent => {
            NebulaError::Config("config path has no parent directory".into())
        }
        LockWaitError::Timeout { lock_file } => NebulaError::Config(format!(
            "timed out waiting for another gog-nebula writer holding {lock_file}"
        )),
        LockWaitError::Aborted => NebulaError::Config("aborted waiting for config lock".into()),
        LockWaitError::Io(e) => NebulaError::Io(e),
    })
}

/// How many directory levels above a game's executable to search for GOG install markers
/// (`nebula-install.json`, `gameinfo`, `goggame-*.info`). Shared with exe-based auto-detection
/// so `add --exe` and `update`/`verify` agree on the install root.
pub const INSTALL_DIR_SEARCH_DEPTH: usize = 5;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum GameOs {
    #[default]
    Windows,
    Linux,
}

impl GameOs {
    pub fn as_gog_os(&self) -> &'static str {
        match self {
            GameOs::Windows => "windows",
            GameOs::Linux => "linux",
        }
    }
}

pub fn default_install_root() -> PathBuf {
    home_dir().join("Games").join("gog")
}

/// As `umu_path`, it means the installed one, wherever it is.
pub(crate) const UMU_RUN: &str = "umu-run";

pub const DEFAULT_AUTO_CHECK_UPDATES: bool = true;
pub const DEFAULT_MAX_PARALLEL_UPDATE_CHECKS: usize = 4;
pub const MIN_PARALLEL_UPDATE_CHECKS: usize = 1;
pub const MAX_PARALLEL_UPDATE_CHECKS: usize = 16;

fn default_auto_check_updates() -> bool {
    DEFAULT_AUTO_CHECK_UPDATES
}

fn default_max_parallel_update_checks() -> usize {
    DEFAULT_MAX_PARALLEL_UPDATE_CHECKS
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpdateConfig {
    #[serde(default = "default_auto_check_updates")]
    pub auto_check_updates: bool,
    #[serde(default = "default_max_parallel_update_checks")]
    pub max_parallel_checks: usize,
    /// The Proton release that the user dismissed. Later ones are offered.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dismissed_proton: Option<String>,
}

impl Default for UpdateConfig {
    fn default() -> Self {
        Self {
            auto_check_updates: DEFAULT_AUTO_CHECK_UPDATES,
            max_parallel_checks: DEFAULT_MAX_PARALLEL_UPDATE_CHECKS,
            dismissed_proton: None,
        }
    }
}

impl UpdateConfig {
    pub fn effective_max_parallel_checks(&self) -> usize {
        self.max_parallel_checks
            .clamp(MIN_PARALLEL_UPDATE_CHECKS, MAX_PARALLEL_UPDATE_CHECKS)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct SocialConfig {
    /// Show the user as online to GOG friends while Nebula runs.
    pub appear_online: bool,
    pub desktop_notifications: bool,
}

impl Default for SocialConfig {
    fn default() -> Self {
        Self {
            appear_online: true,
            desktop_notifications: true,
        }
    }
}

pub const MIN_IPV4_TIMEOUT_MS: u64 = 100;
/// Longer than a request may take to connect, the trial would never end.
pub const MAX_IPV4_TIMEOUT_MS: u64 = 5000;

/// How to connect to GOG. Read once when a program starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct NetworkConfig {
    /// Try IPv4 before IPv6. If off, the order is up to the operating system.
    pub prefer_ipv4: bool,
    /// How long IPv4 has to connect before IPv6 goes first. It is tried once per
    /// run.
    pub ipv4_timeout_ms: u64,
}

impl NetworkConfig {
    pub const DEFAULT: Self = Self {
        prefer_ipv4: true,
        ipv4_timeout_ms: 1000,
    };

    pub fn effective_ipv4_timeout(&self) -> Duration {
        Duration::from_millis(
            self.ipv4_timeout_ms
                .clamp(MIN_IPV4_TIMEOUT_MS, MAX_IPV4_TIMEOUT_MS),
        )
    }
}

impl Default for NetworkConfig {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// Reads only the `[network]` section, like [`load_social_config`].
pub fn load_network_config(path: &Path) -> Result<NetworkConfig, NebulaError> {
    load_section(path, "network")
}

/// Reads only the `[social]` section of the config file at `path`. A missing
/// file or section gives the defaults, and nothing is created.
pub fn load_social_config(path: &Path) -> Result<SocialConfig, NebulaError> {
    load_section(path, "social")
}

fn load_section<T: Default + DeserializeOwned>(path: &Path, name: &str) -> Result<T, NebulaError> {
    let raw = match fs::read_to_string(path) {
        Ok(raw) => raw,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(T::default()),
        Err(e) => return Err(NebulaError::Io(e)),
    };
    match raw.parse::<toml::Table>()?.remove(name) {
        Some(section) => Ok(section.try_into()?),
        None => Ok(T::default()),
    }
}

fn default_performance_mode() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunnerConfig {
    /// A path, a name to look for in `PATH`, or `UMU_RUN`.
    pub umu_path: PathBuf,
    pub proton_path: String,
    #[serde(default = "default_install_root")]
    pub install_root: PathBuf,
    /// Ask Proton for native Wayland. When off, Proton decides.
    #[serde(default)]
    pub use_wayland: bool,
    /// Ask the system for its performance power profile while a game runs.
    #[serde(default = "default_performance_mode")]
    pub performance_mode: bool,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GameConfig {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gog_id: Option<String>,
    #[serde(default)]
    pub os: GameOs,
    pub exe: PathBuf,
    #[serde(default)]
    pub prefix: PathBuf,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub install_dir: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub working_dir: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Native Wayland or XWayland for this game, whatever the runner says.
    pub use_wayland: Option<bool>,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
}

impl GameConfig {
    /// Resolve the game's install root: the explicit `install_dir`, or the nearest ancestor of
    /// `exe` (up to [`INSTALL_DIR_SEARCH_DEPTH`] levels) that holds GOG install markers.
    ///
    /// Returns `None` when no marker is found rather than guessing the exe's own directory:
    /// update/verify would otherwise download a full copy of the game into that directory.
    pub fn resolve_install_dir(&self) -> Option<PathBuf> {
        if let Some(ref dir) = self.install_dir {
            return Some(dir.clone());
        }
        let mut cursor = self.exe.parent();
        for _ in 0..INSTALL_DIR_SEARCH_DEPTH {
            let Some(dir) = cursor else { break };
            if dir.join("nebula-install.json").is_file() {
                return Some(dir.to_path_buf());
            }
            if dir.join("gameinfo").is_file() {
                return Some(dir.to_path_buf());
            }
            if let Some(ref gog_id) = self.gog_id {
                if dir.join(format!("goggame-{gog_id}.info")).is_file() {
                    return Some(dir.to_path_buf());
                }
            }
            if has_any_goggame_info(dir) {
                return Some(dir.to_path_buf());
            }
            cursor = dir.parent();
        }
        None
    }
}

fn has_any_goggame_info(dir: &Path) -> bool {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return false;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        if let Some(s) = name.to_str() {
            if s.starts_with("goggame-") && s.ends_with(".info") {
                return true;
            }
        }
    }
    false
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppConfig {
    pub runner: RunnerConfig,
    #[serde(default)]
    pub updates: UpdateConfig,
    #[serde(default)]
    pub social: SocialConfig,
    #[serde(default)]
    pub network: NetworkConfig,
    #[serde(default)]
    pub games: BTreeMap<String, GameConfig>,
}

pub fn default_config_dir() -> PathBuf {
    if let Ok(xdg) = std::env::var("XDG_CONFIG_HOME") {
        if !xdg.trim().is_empty() {
            return PathBuf::from(xdg).join("gog-nebula");
        }
    }
    home_dir().join(".config").join("gog-nebula")
}

pub fn default_cache_dir() -> PathBuf {
    if let Ok(xdg) = std::env::var("XDG_CACHE_HOME") {
        if !xdg.trim().is_empty() {
            return PathBuf::from(xdg).join("gog-nebula");
        }
    }
    home_dir().join(".cache").join("gog-nebula")
}

/// Where desktops look for the files of programs.
pub fn default_data_home() -> PathBuf {
    data_home(
        std::env::var_os("XDG_DATA_HOME").map(Into::into),
        home_dir(),
    )
}

fn data_home(xdg: Option<PathBuf>, home: PathBuf) -> PathBuf {
    xdg.filter(|dir| dir.is_absolute())
        .unwrap_or_else(|| home.join(".local/share"))
}

pub fn covers_cache_dir(cache_dir: &Path) -> PathBuf {
    cache_dir.join("covers")
}

pub fn config_file_path(config_dir: &Path) -> PathBuf {
    config_dir.join("config.toml")
}

pub fn auth_file_path(config_dir: &Path) -> PathBuf {
    config_dir.join("auth.json")
}

pub fn library_cache_path(config_dir: &Path) -> PathBuf {
    config_dir.join("library_cache.json")
}

pub(crate) fn home_dir() -> PathBuf {
    std::env::var("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("/tmp"))
}

impl AppConfig {
    pub fn default_for_host() -> Self {
        Self {
            runner: RunnerConfig {
                umu_path: PathBuf::from(UMU_RUN),
                proton_path: "GE-Proton".to_string(),
                install_root: default_install_root(),
                use_wayland: false,
                performance_mode: default_performance_mode(),
                env: BTreeMap::new(),
            },
            updates: UpdateConfig::default(),
            social: SocialConfig::default(),
            network: NetworkConfig::default(),
            games: BTreeMap::new(),
        }
    }

    pub fn load_or_init(path: &Path) -> Result<Self, NebulaError> {
        if !path.exists() {
            #[cfg(unix)]
            let _lock = acquire_config_file_lock(path)?;
            if !path.exists() {
                let cfg = Self::default_for_host();
                cfg.save_atomic_unlocked(path)?;
                return Ok(cfg);
            }
        }
        let raw = fs::read_to_string(path)?;
        let cfg: Self = toml::from_str(&raw)?;
        Ok(cfg)
    }

    fn save_atomic_unlocked(&self, path: &Path) -> Result<(), NebulaError> {
        if path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .is_none()
        {
            return Err(NebulaError::Config(
                "config path has no parent directory".into(),
            ));
        }
        let serialized = toml::to_string_pretty(self)?;
        write_file_atomic(path, serialized.as_bytes())?;
        Ok(())
    }

    pub fn save_atomic(&self, path: &Path) -> Result<(), NebulaError> {
        #[cfg(unix)]
        let _lock = acquire_config_file_lock(path)?;
        self.save_atomic_unlocked(path)
    }

    /// Serializes a full load → mutate → atomic save cycle on `path` across
    /// threads and processes using a sibling `.config.toml.lock` file.
    ///
    /// If `f` returns `Err`, `config.toml` is left untouched (and is not
    /// created if it did not previously exist).
    pub fn update_locked<F, R>(path: &Path, f: F) -> Result<(Self, R), NebulaError>
    where
        F: FnOnce(&mut Self) -> Result<R, NebulaError>,
    {
        Self::update_locked_with_fallback(path, Self::default_for_host(), f)
    }

    /// Same as [`AppConfig::update_locked`], using `fallback` instead of
    /// `default_for_host()` if `path` does not yet exist on disk.
    pub fn update_locked_with_fallback<F, R>(
        path: &Path,
        fallback: Self,
        f: F,
    ) -> Result<(Self, R), NebulaError>
    where
        F: FnOnce(&mut Self) -> Result<R, NebulaError>,
    {
        #[cfg(unix)]
        let _lock = acquire_config_file_lock(path)?;
        let mut cfg = if path.exists() {
            let raw = fs::read_to_string(path)?;
            toml::from_str(&raw)?
        } else {
            fallback
        };
        let ret = f(&mut cfg)?;
        cfg.save_atomic_unlocked(path)?;
        Ok((cfg, ret))
    }

    pub fn get_game(&self, slug: &str) -> Result<&GameConfig, NebulaError> {
        self.games
            .get(slug)
            .ok_or_else(|| NebulaError::GameNotFound(slug.to_string()))
    }

    pub fn add_game(&mut self, slug: String, game: GameConfig) {
        self.games.insert(slug, game);
    }

    pub fn remove_game(&mut self, slug: &str) -> Option<GameConfig> {
        self.games.remove(slug)
    }

    pub fn resolve_install_container(&self, slug: &str, dir_override: Option<&Path>) -> PathBuf {
        match dir_override {
            Some(dir) => dir.to_path_buf(),
            None => self.runner.install_root.join(slug),
        }
    }

    pub fn validate_game(&self, slug: &str) -> Result<&GameConfig, NebulaError> {
        let game = self.get_game(slug)?;
        if !game.exe.is_file() {
            return Err(NebulaError::InvalidPath {
                field: "exe",
                path: game.exe.clone(),
            });
        }
        if game.os == GameOs::Windows && !game.prefix.is_dir() {
            return Err(NebulaError::PrefixNotFound {
                path: game.prefix.clone(),
            });
        }
        if let Some(ref working_dir) = game.working_dir {
            if !working_dir.is_dir() {
                return Err(NebulaError::InvalidPath {
                    field: "working_dir",
                    path: working_dir.clone(),
                });
            }
        }
        Ok(game)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{sample_game, unique_test_dir};

    #[test]
    fn test_data_home() {
        let of = |xdg: Option<&str>| data_home(xdg.map(Into::into), "/home/a".into());
        assert_eq!(of(Some("/data")), Path::new("/data"));
        // The specification says to ignore these.
        for xdg in [None, Some(""), Some("data")] {
            assert_eq!(of(xdg), Path::new("/home/a/.local/share"));
        }
    }

    #[test]
    fn test_load_or_init_creates_a_config_without_games_and_roundtrips() {
        let dir = unique_test_dir("cfg_init");
        let path = config_file_path(&dir);
        let cfg = AppConfig::load_or_init(&path).unwrap();
        assert!(path.is_file());
        assert_eq!(cfg.runner.proton_path, "GE-Proton");
        assert!(cfg.games.is_empty());

        let reloaded = AppConfig::load_or_init(&path).unwrap();
        assert_eq!(reloaded.runner.umu_path, Path::new("umu-run"));
        assert_eq!(reloaded.runner.proton_path, "GE-Proton");
        assert!(reloaded.games.is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_social_config_defaults_and_errors() {
        let dir = unique_test_dir("cfg_social");
        let path = config_file_path(&dir);
        let both_on = SocialConfig {
            appear_online: true,
            desktop_notifications: true,
        };
        assert_eq!(load_social_config(&path).unwrap(), both_on);
        assert!(!path.exists(), "reading must not create the file");

        std::fs::write(&path, "[runner]\numu_path = \"/u\"\n").unwrap();
        assert_eq!(load_social_config(&path).unwrap(), both_on);

        std::fs::write(&path, "[social]\nappear_online = false\n").unwrap();
        let hidden = SocialConfig {
            appear_online: false,
            ..both_on
        };
        assert_eq!(load_social_config(&path).unwrap(), hidden);

        std::fs::write(&path, "[social\nappear_online = false\n").unwrap();
        assert!(load_social_config(&path).is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_network_config_defaults_limits_and_errors() {
        let dir = unique_test_dir("cfg_network");
        let path = config_file_path(&dir);
        let default = NetworkConfig {
            prefer_ipv4: true,
            ipv4_timeout_ms: 1000,
        };
        assert_eq!(load_network_config(&path).unwrap(), default);
        assert!(!path.exists());

        std::fs::write(&path, "[network]\nprefer_ipv4 = false\n").unwrap();
        let config = load_network_config(&path).unwrap();
        assert!(!config.prefer_ipv4);
        assert_eq!(config.ipv4_timeout_ms, 1000);

        for (set, used) in [(0, 100), (2500, 2500), (60_000, 5000)] {
            std::fs::write(&path, format!("[network]\nipv4_timeout_ms = {set}\n")).unwrap();
            let config = load_network_config(&path).unwrap();
            assert!(config.prefer_ipv4);
            assert_eq!(config.effective_ipv4_timeout(), Duration::from_millis(used));
        }

        std::fs::write(&path, "[network]\nipv4_timeout_ms = \"soon\"\n").unwrap();
        assert!(load_network_config(&path).is_err());
        // A mistake there does not change what friends see.
        assert_eq!(load_social_config(&path).unwrap(), SocialConfig::default());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_saving_the_config_keeps_the_network_settings() {
        let dir = unique_test_dir("cfg_network_kept");
        let path = config_file_path(&dir);
        AppConfig::load_or_init(&path).unwrap();
        let raw = std::fs::read_to_string(&path).unwrap();
        let mut raw: toml::Table = raw.parse().unwrap();
        raw.insert(
            "network".into(),
            toml::toml! { prefer_ipv4 = false
            ipv4_timeout_ms = 300 }
            .into(),
        );
        std::fs::write(&path, raw.to_string()).unwrap();
        AppConfig::update_locked(&path, |cfg| {
            cfg.social.appear_online = false;
            Ok(())
        })
        .unwrap();
        let expected = NetworkConfig {
            prefer_ipv4: false,
            ipv4_timeout_ms: 300,
        };
        assert_eq!(load_network_config(&path).unwrap(), expected);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_config_without_social_section_still_loads_and_keeps_the_setting() {
        let dir = unique_test_dir("cfg_social_old");
        let path = config_file_path(&dir);
        std::fs::write(
            &path,
            "[runner]\numu_path = \"/u\"\nproton_path = \"GE-Proton\"\n",
        )
        .unwrap();
        let cfg = AppConfig::load_or_init(&path).unwrap();
        assert!(cfg.social.appear_online && cfg.social.desktop_notifications);

        AppConfig::update_locked(&path, |c| {
            c.social.appear_online = false;
            Ok(())
        })
        .unwrap();
        assert!(!load_social_config(&path).unwrap().appear_online);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_add_game_preserves_existing_games_on_save() {
        let dir = unique_test_dir("cfg_add");
        let path = config_file_path(&dir);
        let mut cfg = AppConfig::load_or_init(&path).unwrap();
        cfg.add_game("bg3".into(), sample_game());
        cfg.save_atomic(&path).unwrap();

        let mut cfg = AppConfig::load_or_init(&path).unwrap();
        cfg.add_game(
            "witcher3".into(),
            GameConfig {
                name: "The Witcher 3".into(),
                gog_id: Some("1207664643".into()),
                os: GameOs::Windows,
                exe: dir.join("witcher3.exe"),
                prefix: dir.clone(),
                install_dir: None,
                working_dir: None,
                use_wayland: None,
                args: vec!["--skip-launcher".into()],
                env: BTreeMap::new(),
            },
        );
        cfg.save_atomic(&path).unwrap();

        let reloaded = AppConfig::load_or_init(&path).unwrap();
        assert!(reloaded.get_game("bg3").is_ok());
        assert_eq!(
            reloaded.get_game("witcher3").unwrap().args,
            vec!["--skip-launcher"]
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_config_validate_rejects_unknown_slug_and_missing_paths() {
        let dir = unique_test_dir("cfg_val");
        let mut cfg = AppConfig::default_for_host();
        assert!(matches!(
            cfg.validate_game("nope"),
            Err(NebulaError::GameNotFound(_))
        ));

        let fake_exe = dir.join("missing.exe");
        let fake_prefix = dir.join("missing_prefix");
        cfg.add_game(
            "broken_exe".into(),
            GameConfig {
                name: "Broken".into(),
                gog_id: None,
                os: GameOs::Windows,
                exe: fake_exe,
                prefix: dir.clone(),
                install_dir: None,
                working_dir: None,
                use_wayland: None,
                args: vec![],
                env: BTreeMap::new(),
            },
        );
        assert!(matches!(
            cfg.validate_game("broken_exe"),
            Err(NebulaError::InvalidPath { field: "exe", .. })
        ));

        let real_exe = dir.join("game.exe");
        std::fs::write(&real_exe, b"stub").unwrap();
        cfg.add_game(
            "broken_prefix".into(),
            GameConfig {
                name: "Broken Prefix".into(),
                gog_id: None,
                os: GameOs::Windows,
                exe: real_exe.clone(),
                prefix: fake_prefix,
                install_dir: None,
                working_dir: None,
                use_wayland: None,
                args: vec![],
                env: BTreeMap::new(),
            },
        );
        assert!(matches!(
            cfg.validate_game("broken_prefix"),
            Err(NebulaError::PrefixNotFound { .. })
        ));

        cfg.add_game(
            "valid".into(),
            GameConfig {
                name: "Valid".into(),
                gog_id: None,
                os: GameOs::Windows,
                exe: real_exe,
                prefix: dir.clone(),
                install_dir: None,
                working_dir: None,
                use_wayland: None,
                args: vec![],
                env: BTreeMap::new(),
            },
        );
        assert!(cfg.validate_game("valid").is_ok());

        // Missing or non-directory working_dir must be rejected
        cfg.add_game(
            "missing_wd".into(),
            GameConfig {
                name: "Missing WD".into(),
                gog_id: None,
                os: GameOs::Windows,
                exe: dir.join("game.exe"),
                prefix: dir.clone(),
                install_dir: None,
                working_dir: Some(dir.join("no_such_workdir")),
                use_wayland: None,
                args: vec![],
                env: BTreeMap::new(),
            },
        );
        assert!(matches!(
            cfg.validate_game("missing_wd"),
            Err(NebulaError::InvalidPath {
                field: "working_dir",
                ..
            })
        ));

        cfg.add_game(
            "file_wd".into(),
            GameConfig {
                name: "File WD".into(),
                gog_id: None,
                os: GameOs::Windows,
                exe: dir.join("game.exe"),
                prefix: dir.clone(),
                install_dir: None,
                working_dir: Some(dir.join("game.exe")),
                use_wayland: None,
                args: vec![],
                env: BTreeMap::new(),
            },
        );
        assert!(matches!(
            cfg.validate_game("file_wd"),
            Err(NebulaError::InvalidPath {
                field: "working_dir",
                ..
            })
        ));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_refused_prefix_says_what_to_choose() {
        let message = |path: &str| NebulaError::PrefixNotFound { path: path.into() }.to_string();
        assert_eq!(
            message(""),
            "A Windows game needs a Wine prefix. Choose an existing folder; an empty one becomes a new prefix"
        );
        assert_eq!(
            message("/missing"),
            "The Wine prefix /missing does not exist. Choose an existing folder; an empty one becomes a new prefix"
        );
    }

    #[test]
    fn test_phase1_config_toml_deserializes_with_defaults_and_resolves_install_dir() {
        let dir = unique_test_dir("cfg_p2");
        let game_root = dir.join("Baldurs Gate 3");
        let bin_dir = game_root.join("bin");
        std::fs::create_dir_all(&bin_dir).unwrap();
        std::fs::write(game_root.join("goggame-1456460669.info"), "{}").unwrap();
        let exe = bin_dir.join("bg3_dx11.exe");
        std::fs::write(&exe, b"stub").unwrap();

        let phase1_toml = format!(
            r#"
[runner]
umu_path = "/usr/bin/umu-run"
proton_path = "GE-Proton"

[games.bg3]
name = "Baldur's Gate 3"
gog_id = "1456460669"
exe = "{}"
prefix = "{}"
"#,
            exe.display(),
            dir.display()
        );
        let cfg: AppConfig = toml::from_str(&phase1_toml).unwrap();
        assert!(cfg.runner.install_root.ends_with("Games/gog"));
        assert!(!cfg.runner.use_wayland);
        let bg3 = cfg.get_game("bg3").unwrap();
        assert_eq!(bg3.os, GameOs::Windows);
        assert_eq!(bg3.use_wayland, None);
        assert_eq!(bg3.resolve_install_dir(), Some(game_root));
        assert_eq!(
            cfg.resolve_install_container("witcher3", Some(Path::new("/mnt/ssd/w3"))),
            PathBuf::from("/mnt/ssd/w3")
        );
        assert_eq!(
            cfg.resolve_install_container("witcher3", None),
            cfg.runner.install_root.join("witcher3")
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_wayland_config_defaults_and_per_game_override_roundtrip() {
        let mut defaults = AppConfig::default_for_host();
        assert!(!defaults.runner.use_wayland);
        defaults.add_game("bg3".into(), sample_game());
        assert_eq!(defaults.get_game("bg3").unwrap().use_wayland, None);

        let serialized_default = toml::to_string_pretty(&defaults).unwrap();
        assert!(serialized_default.contains("use_wayland = false"));
        let games_section = serialized_default.split("[games.bg3]").nth(1).unwrap();
        assert!(!games_section.contains("use_wayland"));

        let mut custom = defaults;
        custom.runner.use_wayland = false;
        custom.games.get_mut("bg3").unwrap().use_wayland = Some(true);
        let serialized_custom = toml::to_string_pretty(&custom).unwrap();
        let reloaded: AppConfig = toml::from_str(&serialized_custom).unwrap();
        assert!(!reloaded.runner.use_wayland);
        assert_eq!(reloaded.get_game("bg3").unwrap().use_wayland, Some(true));

        let mut force_xwayland = reloaded;
        force_xwayland.runner.use_wayland = true;
        force_xwayland.games.get_mut("bg3").unwrap().use_wayland = Some(false);
        let reloaded_xwayland: AppConfig =
            toml::from_str(&toml::to_string_pretty(&force_xwayland).unwrap()).unwrap();
        assert!(reloaded_xwayland.runner.use_wayland);
        assert_eq!(
            reloaded_xwayland.get_game("bg3").unwrap().use_wayland,
            Some(false)
        );
    }

    #[test]
    fn test_resolve_install_dir_returns_none_for_nonexistent_placeholder_exe() {
        let dir = unique_test_dir("placeholder");
        let missing_exe = dir.join("nonexistent_game/bin/bg3_dx11.exe");
        let game = GameConfig {
            name: "Placeholder".into(),
            gog_id: Some("1456460669".into()),
            os: GameOs::Windows,
            exe: missing_exe,
            prefix: dir.join("nonexistent_game"),
            install_dir: None,
            working_dir: None,
            use_wayland: None,
            args: vec![],
            env: BTreeMap::new(),
        };
        assert_eq!(game.resolve_install_dir(), None);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_resolve_install_dir_finds_deep_exe_root_and_never_guesses_exe_dir() {
        let dir = unique_test_dir("deep_exe");
        let game_root = dir.join("UE Game");
        let bin_dir = game_root.join("Game/Binaries/Win64");
        std::fs::create_dir_all(&bin_dir).unwrap();
        let exe = bin_dir.join("Game-Win64-Shipping.exe");
        std::fs::write(&exe, b"stub").unwrap();
        let mut game = GameConfig {
            name: "UE".into(),
            gog_id: Some("4242".into()),
            os: GameOs::Windows,
            exe,
            prefix: dir.clone(),
            install_dir: None,
            working_dir: None,
            use_wayland: None,
            args: vec![],
            env: BTreeMap::new(),
        };

        // No markers anywhere: must not fall back to the exe's own directory
        assert_eq!(game.resolve_install_dir(), None);

        // Marker four levels above the exe (root/Game/Binaries/Win64/exe) is found
        std::fs::write(game_root.join("goggame-4242.info"), "{}").unwrap();
        assert_eq!(game.resolve_install_dir(), Some(game_root.clone()));

        // Explicit install_dir always wins
        game.install_dir = Some(dir.clone());
        assert_eq!(game.resolve_install_dir(), Some(dir.clone()));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_resolve_install_dir_finds_linux_gameinfo_root() {
        let dir = unique_test_dir("linux_gameinfo");
        let game_root = dir.join("bg2ee");
        let bin_dir = game_root.join("game");
        std::fs::create_dir_all(&bin_dir).unwrap();
        std::fs::write(
            game_root.join("gameinfo"),
            "Baldur's Gate II: Enhanced Edition\n2.7.3.0\n91496\nen-US\n1207666373\n",
        )
        .unwrap();
        let exe = bin_dir.join("BaldursGateII");
        std::fs::write(&exe, b"elf").unwrap();
        let game = GameConfig {
            name: "BG2EE".into(),
            gog_id: Some("1207666373".into()),
            os: GameOs::Linux,
            exe,
            prefix: PathBuf::new(),
            install_dir: None,
            working_dir: None,
            use_wayland: None,
            args: vec![],
            env: BTreeMap::new(),
        };
        assert_eq!(game.resolve_install_dir(), Some(game_root));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_cache_dirs_and_remove_game() {
        let dir = unique_test_dir("cache_remove");
        assert!(default_cache_dir().ends_with("gog-nebula"));
        assert_eq!(covers_cache_dir(&dir), dir.join("covers"));

        let mut cfg = AppConfig::default_for_host();
        cfg.add_game("bg3".into(), sample_game());
        let removed = cfg.remove_game("bg3");
        assert!(removed.is_some());
        assert!(cfg.remove_game("bg3").is_none());
        assert!(cfg.get_game("bg3").is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_update_config_defaults_clamping_and_backward_compat() {
        let cfg = AppConfig::default_for_host();
        assert!(cfg.updates.auto_check_updates);
        assert_eq!(cfg.updates.max_parallel_checks, 4);
        assert_eq!(cfg.updates.effective_max_parallel_checks(), 4);

        // Legacy config without [updates] section deserializes with defaults
        let legacy = r#"
[runner]
umu_path = "/usr/bin/umu-run"
proton_path = "GE-Proton"
"#;
        let parsed: AppConfig = toml::from_str(legacy).unwrap();
        assert!(parsed.updates.auto_check_updates);
        assert_eq!(parsed.updates.max_parallel_checks, 4);

        // Clamping bounds
        let zero = UpdateConfig {
            auto_check_updates: false,
            max_parallel_checks: 0,
            ..UpdateConfig::default()
        };
        assert_eq!(zero.effective_max_parallel_checks(), 1);
        let huge = UpdateConfig {
            auto_check_updates: true,
            max_parallel_checks: 999,
            ..UpdateConfig::default()
        };
        assert_eq!(huge.effective_max_parallel_checks(), 16);
    }

    #[test]
    fn test_update_locked_serializes_concurrent_writers() {
        use std::sync::{Arc, Barrier};

        let dir = unique_test_dir("update_locked_race");
        let cfg_path = dir.join("config.toml");
        let mut initial = AppConfig::default_for_host();
        initial.games.clear();
        initial.save_atomic(&cfg_path).unwrap();

        let barrier = Arc::new(Barrier::new(2));
        let p1 = cfg_path.clone();
        let b1 = barrier.clone();
        let t1 = std::thread::spawn(move || {
            b1.wait();
            AppConfig::update_locked(&p1, |cfg| {
                // Deliberate pause inside critical section so an unlocked
                // read-modify-write would deterministically lose one write.
                std::thread::sleep(std::time::Duration::from_millis(60));
                cfg.add_game(
                    "game_a".into(),
                    GameConfig {
                        name: "Game A".into(),
                        gog_id: Some("1001".into()),
                        os: GameOs::Linux,
                        exe: PathBuf::from("/tmp/a"),
                        prefix: PathBuf::new(),
                        install_dir: None,
                        working_dir: None,
                        use_wayland: None,
                        args: vec![],
                        env: BTreeMap::new(),
                    },
                );
                Ok(())
            })
            .unwrap();
        });

        let p2 = cfg_path.clone();
        let b2 = barrier.clone();
        let t2 = std::thread::spawn(move || {
            b2.wait();
            AppConfig::update_locked(&p2, |cfg| {
                std::thread::sleep(std::time::Duration::from_millis(60));
                cfg.add_game(
                    "game_b".into(),
                    GameConfig {
                        name: "Game B".into(),
                        gog_id: Some("1002".into()),
                        os: GameOs::Linux,
                        exe: PathBuf::from("/tmp/b"),
                        prefix: PathBuf::new(),
                        install_dir: None,
                        working_dir: None,
                        use_wayland: None,
                        args: vec![],
                        env: BTreeMap::new(),
                    },
                );
                Ok(())
            })
            .unwrap();
        });

        t1.join().unwrap();
        t2.join().unwrap();

        let final_cfg = AppConfig::load_or_init(&cfg_path).unwrap();
        assert!(
            final_cfg.games.contains_key("game_a"),
            "concurrent writer A's game must survive"
        );
        assert!(
            final_cfg.games.contains_key("game_b"),
            "concurrent writer B's game must survive"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }
}
