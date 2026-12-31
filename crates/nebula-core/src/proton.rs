//! Which GE-Proton a launch uses. umu downloads the newest one without asking,
//! so whoever wants to offer a choice has to look first.

use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::Deserialize;
use tracing::debug;

use crate::config::{GameConfig, GameOs, RunnerConfig};
use crate::error::NebulaError;
use crate::launcher::build_launch_env;

const GITHUB_API: &str = "https://api.github.com";
const LATEST_RELEASE: &str = "/repos/GloriousEggroll/proton-ge-custom/releases/latest";
/// The value of PROTONPATH that means the newest GE-Proton.
const GE_PROTON: &str = "GE-Proton";

/// A GE-Proton that can be downloaded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProtonRelease {
    /// The folder it is installed as.
    pub folder: String,
    pub size: u64,
}

impl ProtonRelease {
    pub fn name(&self) -> &str {
        proton_name(&self.folder)
    }
}

/// A GE-Proton on this computer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstalledProton {
    pub path: PathBuf,
}

impl InstalledProton {
    pub fn name(&self) -> &str {
        proton_name(self.folder())
    }

    fn folder(&self) -> &str {
        self.path
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or_default()
    }
}

/// How to get the Proton for a launch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProtonChoice {
    /// The configured one is not "the newest GE-Proton", or nothing is known.
    AsConfigured,
    /// Start with this one: there is no newer, or nobody can tell.
    Installed(InstalledProton),
    /// umu will download this, because there is no other.
    Download(ProtonRelease),
    /// There is a newer one than the one installed.
    Newer {
        release: ProtonRelease,
        installed: InstalledProton,
    },
}

/// Finds out which GE-Proton is the newest.
#[derive(Debug, Clone)]
pub struct ProtonReleases {
    http: reqwest::Client,
    base_url: String,
}

impl ProtonReleases {
    pub fn new() -> Result<Self, NebulaError> {
        Self::with_base_url(GITHUB_API)
    }

    pub fn with_base_url(base_url: impl Into<String>) -> Result<Self, NebulaError> {
        Ok(Self {
            http: crate::http::client_builder()
                // The user is waiting for the game.
                .timeout(Duration::from_secs(5))
                .build()?,
            base_url: base_url.into(),
        })
    }

    /// Which Proton `game` should start with. It never fails: without an answer
    /// from GitHub it is the newest one installed.
    pub async fn choose(&self, runner: &RunnerConfig, game: &GameConfig) -> ProtonChoice {
        let env = build_launch_env(runner, game, false);
        if game.os != GameOs::Windows
            || env.get("PROTONPATH").map(String::as_str) != Some(GE_PROTON)
        {
            return ProtonChoice::AsConfigured;
        }
        let dir = compat_dir(|key| {
            env.get(key)
                .map(OsString::from)
                .or_else(|| std::env::var_os(key))
        });
        let installed = match dir {
            Some(dir) => newest_installed(&dir).await,
            None => None,
        };
        let latest = self.latest().await;
        debug!(?latest, ?installed, "looked for the newest GE-Proton");
        match (latest, installed) {
            (Some(release), Some(installed))
                if version(&release.folder) > version(installed.folder()) =>
            {
                ProtonChoice::Newer { release, installed }
            }
            (_, Some(installed)) => ProtonChoice::Installed(installed),
            (Some(release), None) => ProtonChoice::Download(release),
            (None, None) => ProtonChoice::AsConfigured,
        }
    }

    async fn latest(&self) -> Option<ProtonRelease> {
        match self.fetch_latest().await {
            Ok(release) => release,
            Err(e) => {
                debug!("cannot tell which GE-Proton is the newest: {e}");
                None
            }
        }
    }

    async fn fetch_latest(&self) -> Result<Option<ProtonRelease>, reqwest::Error> {
        #[derive(Deserialize)]
        struct Release {
            assets: Vec<Asset>,
        }
        #[derive(Deserialize)]
        struct Asset {
            name: String,
            size: u64,
        }

        let release: Release = self
            .http
            .get(format!("{}{LATEST_RELEASE}", self.base_url))
            .header("Accept", "application/vnd.github+json")
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        Ok(release.assets.into_iter().find_map(|asset| {
            let folder = asset
                .name
                .strip_suffix(".tar.gz")
                .or_else(|| asset.name.strip_suffix(".tar.xz"))
                .filter(|folder| is_ge_proton(folder))?;
            Some(ProtonRelease {
                folder: folder.to_string(),
                size: asset.size,
            })
        }))
    }
}

/// Whether this is the name of a GE-Proton for this kind of computer.
fn is_ge_proton(folder: &str) -> bool {
    folder.starts_with(GE_PROTON)
        && (std::env::consts::ARCH == "aarch64" || !folder.ends_with("-aarch64"))
}

/// "GE-Proton11-20-x86_64" is GE-Proton11-20 to the user.
pub(crate) fn proton_name(folder: &str) -> &str {
    folder
        .strip_suffix("-x86_64")
        .or_else(|| folder.strip_suffix("-aarch64"))
        .unwrap_or(folder)
}

/// The numbers in the name, so that GE-Proton11-9 comes before GE-Proton11-20.
fn version(folder: &str) -> Vec<u64> {
    proton_name(folder)
        .split(|c: char| !c.is_ascii_digit())
        .filter_map(|number| number.parse().ok())
        .collect()
}

/// Where umu installs GE-Proton. `var` reads an environment variable of umu.
fn compat_dir(var: impl Fn(&str) -> Option<OsString>) -> Option<PathBuf> {
    let folder = |key| {
        var(key)
            .filter(|value| !value.is_empty())
            .map(PathBuf::from)
    };
    let data = folder("UMU_FOLDERS_PATH")
        .or_else(|| folder("XDG_DATA_HOME"))
        .or_else(|| Some(folder("HOME")?.join(".local/share")))?;
    Some(data.join("Steam/compatibilitytools.d"))
}

async fn newest_installed(dir: &Path) -> Option<InstalledProton> {
    let mut entries = tokio::fs::read_dir(dir).await.ok()?;
    let mut newest: Option<InstalledProton> = None;
    while let Ok(Some(entry)) = entries.next_entry().await {
        let proton = InstalledProton { path: entry.path() };
        let is_newer = newest
            .as_ref()
            .is_none_or(|newest| version(proton.folder()) > version(newest.folder()));
        if is_newer && is_ge_proton(proton.folder()) && proton.path.is_dir() {
            newest = Some(proton);
        }
    }
    newest
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering::SeqCst;

    use super::*;
    use crate::test_support::{spawn_mock_token_server, unique_test_dir, MockTokenServer};

    /// GitHub's answer on 2026-12-31, shortened.
    const RELEASE_11_20: &str = r#"{
        "tag_name": "GE-Proton11-20",
        "assets": [
            {"name": "GE-Proton11-20-aarch64.sha512sum", "size": 160},
            {"name": "GE-Proton11-20-aarch64.tar.gz", "size": 683076966},
            {"name": "GE-Proton11-20-x86_64.sha512sum", "size": 159},
            {"name": "GE-Proton11-20-x86_64.tar.gz", "size": 599302131}
        ]
    }"#;

    /// A data folder for umu with these Protons in it.
    struct Setup {
        dir: PathBuf,
        github: MockTokenServer,
        runner: RunnerConfig,
        game: GameConfig,
    }

    impl Setup {
        async fn new(name: &str, installed: &[&str], status: u16, answer: &str) -> Self {
            let dir = unique_test_dir(name);
            for folder in installed {
                std::fs::create_dir_all(dir.join("Steam/compatibilitytools.d").join(folder))
                    .unwrap();
            }
            let runner = RunnerConfig {
                umu_path: PathBuf::from("umu-run"),
                proton_path: "GE-Proton".into(),
                install_root: dir.clone(),
                use_wayland: false,
                env: [("UMU_FOLDERS_PATH".into(), dir.display().to_string())].into(),
            };
            let game = GameConfig {
                name: "Demo".into(),
                gog_id: None,
                os: GameOs::Windows,
                exe: dir.join("game.exe"),
                prefix: dir.clone(),
                install_dir: None,
                working_dir: None,
                use_wayland: None,
                args: vec![],
                env: Default::default(),
            };
            Self {
                dir,
                github: spawn_mock_token_server(status, answer).await,
                runner,
                game,
            }
        }

        async fn choose(&self) -> ProtonChoice {
            ProtonReleases::with_base_url(&self.github.base_url)
                .unwrap()
                .choose(&self.runner, &self.game)
                .await
        }

        fn installed(&self, folder: &str) -> InstalledProton {
            InstalledProton {
                path: self.dir.join("Steam/compatibilitytools.d").join(folder),
            }
        }
    }

    impl Drop for Setup {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    #[tokio::test]
    async fn test_a_newer_proton_is_offered_with_its_size() {
        // In the order of the alphabet, 11-9 comes last.
        let installed = [
            "GE-Proton9-27",
            "GE-Proton11-9",
            "GE-Proton11-19-x86_64",
            "UMU-Proton-9.0-4e",
        ];
        let setup = Setup::new("proton_newer", &installed, 200, RELEASE_11_20).await;
        let ProtonChoice::Newer { release, installed } = setup.choose().await else {
            panic!("no choice");
        };
        assert_eq!(release.name(), "GE-Proton11-20");
        assert_eq!(release.size, 599_302_131);
        assert_eq!(installed, setup.installed("GE-Proton11-19-x86_64"));
        assert_eq!(installed.name(), "GE-Proton11-19");
    }

    #[tokio::test]
    async fn test_the_newest_proton_is_used_if_it_is_installed() {
        let installed = ["GE-Proton11-19-x86_64", "GE-Proton11-20-x86_64"];
        let setup = Setup::new("proton_latest", &installed, 200, RELEASE_11_20).await;
        let newest = setup.installed("GE-Proton11-20-x86_64");
        assert_eq!(setup.choose().await, ProtonChoice::Installed(newest));
    }

    /// GitHub may name an older release, for example after one was withdrawn.
    #[tokio::test]
    async fn test_an_older_release_is_not_offered() {
        let setup = Setup::new("proton_older", &["GE-Proton11-21"], 200, RELEASE_11_20).await;
        let newest = setup.installed("GE-Proton11-21");
        assert_eq!(setup.choose().await, ProtonChoice::Installed(newest));
    }

    #[tokio::test]
    async fn test_without_an_answer_from_github_the_newest_installed_one_is_used() {
        for (name, status, answer) in [
            ("proton_rate_limit", 403, RELEASE_11_20),
            ("proton_no_assets", 200, r#"{"assets": []}"#),
            ("proton_not_json", 200, "<html>"),
        ] {
            let installed = ["GE-Proton11-9", "GE-Proton11-19"];
            let setup = Setup::new(name, &installed, status, answer).await;
            let newest = setup.installed("GE-Proton11-19");
            assert_eq!(
                setup.choose().await,
                ProtonChoice::Installed(newest),
                "{name}"
            );
        }
    }

    #[tokio::test]
    async fn test_without_any_proton_there_is_nothing_to_choose() {
        let setup = Setup::new("proton_first", &[], 200, RELEASE_11_20).await;
        let ProtonChoice::Download(release) = setup.choose().await else {
            panic!("umu has to download it");
        };
        assert_eq!(release.name(), "GE-Proton11-20");

        let setup = Setup::new("proton_first_no_answer", &[], 500, "").await;
        assert_eq!(setup.choose().await, ProtonChoice::AsConfigured);
    }

    /// Nobody asked for the newest one, so GitHub is not asked either.
    #[tokio::test]
    async fn test_a_fixed_proton_is_left_alone() {
        let installed = ["GE-Proton11-19"];
        let mut setup = Setup::new("proton_fixed", &installed, 200, RELEASE_11_20).await;
        setup.runner.proton_path = "GE-Proton11-16".into();
        assert_eq!(setup.choose().await, ProtonChoice::AsConfigured);

        // A game can have its own.
        setup.runner.proton_path = "GE-Proton".into();
        setup.game.env = [("PROTONPATH".into(), "/opt/proton".into())].into();
        assert_eq!(setup.choose().await, ProtonChoice::AsConfigured);

        setup.game.env.clear();
        setup.game.os = GameOs::Linux;
        assert_eq!(setup.choose().await, ProtonChoice::AsConfigured);
        assert_eq!(setup.github.hits.load(SeqCst), 0);
    }

    #[test]
    fn test_umus_data_folder_is_found_the_way_umu_does() {
        let folder = |vars: &[(&str, &str)]| {
            let vars = vars.to_vec();
            compat_dir(|key| {
                let value = vars.iter().find(|(k, _)| *k == key)?.1;
                Some(value.into())
            })
        };
        let home = ("HOME", "/home/me");
        assert_eq!(
            folder(&[home]).unwrap(),
            Path::new("/home/me/.local/share/Steam/compatibilitytools.d")
        );
        assert_eq!(
            folder(&[home, ("XDG_DATA_HOME", "/data")]).unwrap(),
            Path::new("/data/Steam/compatibilitytools.d")
        );
        assert_eq!(
            folder(&[
                home,
                ("XDG_DATA_HOME", "/data"),
                ("UMU_FOLDERS_PATH", "/umu")
            ])
            .unwrap(),
            Path::new("/umu/Steam/compatibilitytools.d")
        );
        assert_eq!(folder(&[]), None);
    }
}
