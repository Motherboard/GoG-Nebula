use std::collections::BTreeMap;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use serde::{Deserialize, Serialize};

use crate::error::NebulaError;

static TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunnerConfig {
    pub umu_path: PathBuf,
    pub proton_path: String,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GameConfig {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gog_id: Option<String>,
    pub exe: PathBuf,
    pub prefix: PathBuf,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub working_dir: Option<PathBuf>,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppConfig {
    pub runner: RunnerConfig,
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

pub fn config_file_path(config_dir: &Path) -> PathBuf {
    config_dir.join("config.toml")
}

pub fn auth_file_path(config_dir: &Path) -> PathBuf {
    config_dir.join("auth.json")
}

fn home_dir() -> PathBuf {
    std::env::var("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("/tmp"))
}

impl AppConfig {
    pub fn default_for_host() -> Self {
        let home = home_dir();
        let bg3_prefix = home.join("Games/gog/baldurs-gate-3");
        let bg3_bin_dir =
            bg3_prefix.join("drive_c/Program Files (x86)/GOG Galaxy/Games/Baldurs Gate 3/bin");

        let mut games = BTreeMap::new();
        games.insert(
            "bg3".to_string(),
            GameConfig {
                name: "Baldur's Gate 3".to_string(),
                gog_id: Some("1456460669".to_string()),
                exe: bg3_bin_dir.join("bg3_dx11.exe"),
                prefix: bg3_prefix,
                working_dir: Some(bg3_bin_dir),
                args: Vec::new(),
                env: BTreeMap::new(),
            },
        );

        Self {
            runner: RunnerConfig {
                umu_path: home.join(".local/share/lutris/runtime/umu/umu-run"),
                proton_path: "GE-Proton".to_string(),
                env: BTreeMap::new(),
            },
            games,
        }
    }

    pub fn load_or_init(path: &Path) -> Result<Self, NebulaError> {
        if !path.exists() {
            let cfg = Self::default_for_host();
            cfg.save_atomic(path)?;
            return Ok(cfg);
        }
        let raw = std::fs::read_to_string(path)?;
        let cfg: Self = toml::from_str(&raw)?;
        Ok(cfg)
    }

    pub fn save_atomic(&self, path: &Path) -> Result<(), NebulaError> {
        let parent = path
            .parent()
            .ok_or_else(|| NebulaError::Config("config path has no parent directory".into()))?;
        std::fs::create_dir_all(parent)?;

        let serialized = toml::to_string_pretty(self)?;
        let seq = TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let file_name = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("config.toml");
        let tmp_path = parent.join(format!(".{file_name}.tmp.{}.{seq}", std::process::id()));

        {
            let mut file = std::fs::File::create(&tmp_path)?;
            file.write_all(serialized.as_bytes())?;
            file.sync_all()?;
        }
        std::fs::rename(&tmp_path, path)?;
        Ok(())
    }

    pub fn get_game(&self, slug: &str) -> Result<&GameConfig, NebulaError> {
        self.games
            .get(slug)
            .ok_or_else(|| NebulaError::GameNotFound(slug.to_string()))
    }

    pub fn add_game(&mut self, slug: String, game: GameConfig) {
        self.games.insert(slug, game);
    }

    pub fn validate_game(&self, slug: &str) -> Result<&GameConfig, NebulaError> {
        let game = self.get_game(slug)?;
        if !game.exe.is_file() {
            return Err(NebulaError::InvalidPath {
                field: "exe",
                path: game.exe.clone(),
            });
        }
        if !game.prefix.is_dir() {
            return Err(NebulaError::InvalidPath {
                field: "prefix",
                path: game.prefix.clone(),
            });
        }
        Ok(game)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    static COUNTER: AtomicU64 = AtomicU64::new(0);

    fn unique_test_dir(prefix: &str) -> PathBuf {
        let id = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "gog_nebula_test_{prefix}_{}_{id}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn test_load_or_init_creates_default_bg3_config_and_roundtrips() {
        let dir = unique_test_dir("cfg_init");
        let path = config_file_path(&dir);
        let cfg = AppConfig::load_or_init(&path).unwrap();
        assert!(path.is_file());
        assert_eq!(cfg.runner.proton_path, "GE-Proton");
        let bg3 = cfg.get_game("bg3").unwrap();
        assert_eq!(bg3.name, "Baldur's Gate 3");
        assert_eq!(bg3.gog_id.as_deref(), Some("1456460669"));
        assert!(bg3.exe.ends_with("bin/bg3_dx11.exe"));

        let reloaded = AppConfig::load_or_init(&path).unwrap();
        assert_eq!(reloaded.games.len(), cfg.games.len());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_add_game_preserves_existing_games_on_save() {
        let dir = unique_test_dir("cfg_add");
        let path = config_file_path(&dir);
        let mut cfg = AppConfig::load_or_init(&path).unwrap();
        cfg.add_game(
            "witcher3".into(),
            GameConfig {
                name: "The Witcher 3".into(),
                gog_id: Some("1207664643".into()),
                exe: dir.join("witcher3.exe"),
                prefix: dir.clone(),
                working_dir: None,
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
                exe: fake_exe,
                prefix: dir.clone(),
                working_dir: None,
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
                exe: real_exe.clone(),
                prefix: fake_prefix,
                working_dir: None,
                args: vec![],
                env: BTreeMap::new(),
            },
        );
        assert!(matches!(
            cfg.validate_game("broken_prefix"),
            Err(NebulaError::InvalidPath {
                field: "prefix",
                ..
            })
        ));

        cfg.add_game(
            "valid".into(),
            GameConfig {
                name: "Valid".into(),
                gog_id: None,
                exe: real_exe,
                prefix: dir.clone(),
                working_dir: None,
                args: vec![],
                env: BTreeMap::new(),
            },
        );
        assert!(cfg.validate_game("valid").is_ok());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
