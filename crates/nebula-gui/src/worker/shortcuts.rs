//! Creates and removes the menu entries of games.

use std::io;
use std::path::{Path, PathBuf};

use image::DynamicImage;
use nebula_core::config::{covers_cache_dir, GameConfig};
use tokio::task::spawn_blocking;
use tracing::{info, warn};

use crate::covers::load_or_fetch_cover;
use crate::shortcut::{self, icon, Shortcut, ShortcutError};
use crate::state::find_owned_by_gog_id;

use super::events::InternalEvent;
use super::WorkerState;

/// All it takes to create an entry, without the worker.
struct NewShortcut {
    slug: String,
    game: GameConfig,
    cover_url: Option<String>,
    http: reqwest::Client,
    covers_dir: PathBuf,
    data_home: PathBuf,
    program: Option<PathBuf>,
    config_dir: io::Result<Option<PathBuf>>,
}

impl NewShortcut {
    async fn create(self) -> Result<PathBuf, ShortcutError> {
        let missing = || io::Error::new(io::ErrorKind::NotFound, "this program was not found");
        let (program, config_dir) = (self.program.ok_or_else(missing)?, self.config_dir?);
        let cover_url = self.cover_url.as_deref();
        let icon = find_icon(&self.game, &self.http, &self.covers_dir, cover_url).await;
        let write = move || {
            let shortcut = Shortcut {
                slug: &self.slug,
                name: &self.game.name,
                program: &program,
                config_dir: config_dir.as_deref(),
            };
            shortcut::create(&self.data_home, &shortcut, icon.as_ref())
        };
        spawn_blocking(write).await.map_err(io::Error::other)?
    }
}

/// The game's own, or else its cover.
async fn find_icon(
    game: &GameConfig,
    http: &reqwest::Client,
    covers_dir: &Path,
    cover_url: Option<&str>,
) -> Option<DynamicImage> {
    let installed = game.clone();
    let look = move || {
        let dir = installed.resolve_install_dir()?;
        icon::from_game(&dir, installed.gog_id.as_deref())
    };
    let own = spawn_blocking(look).await.ok().flatten();
    if own.is_some() {
        return own;
    }
    let id = game.gog_id.as_deref()?;
    icon::from_cover(load_or_fetch_cover(http, covers_dir, id, cover_url).await?)
}

impl WorkerState {
    /// A banner says how it went.
    pub(super) fn create_shortcut(&mut self, slug: String) {
        let Some(game) = self.config.games.get(&slug).cloned() else {
            return;
        };
        let (cache, id) = (self.library_cache.as_ref(), game.gog_id.as_deref());
        let owned = id.and_then(|id| find_owned_by_gog_id(cache, id));
        let new = NewShortcut {
            slug: slug.clone(),
            cover_url: owned.and_then(|owned| owned.image.clone()),
            http: self.cover_http.clone(),
            covers_dir: covers_cache_dir(&self.cache_dir),
            data_home: self.data_home.clone(),
            program: self.program.clone(),
            config_dir: custom_dir(&self.config_dir, &self.default_config_dir),
            game,
        };
        let (name, events) = (new.game.name.clone(), self.ev_tx.clone());
        // The cover may have to be downloaded.
        tokio::spawn(async move {
            let result = new.create().await;
            let _ = events.send(InternalEvent::ShortcutCreated { slug, name, result });
        });
    }

    pub(super) async fn shortcut_created(
        &self,
        slug: &str,
        name: &str,
        result: Result<PathBuf, ShortcutError>,
    ) {
        // The game was removed while this was waiting for the cover. A failure
        // can leave an icon too.
        if !self.config.games.contains_key(slug) {
            self.remove_shortcut(slug).await;
            return;
        }
        match result {
            Ok(entry) => {
                info!("created {}", entry.display());
                self.banner_ok(format!("{name} is now in your application menu."));
            }
            Err(ShortcutError::NameTaken) => {
                self.banner_err("A menu entry with this name already exists.");
            }
            Err(ShortcutError::Io(e)) => {
                self.banner_err(format!("The shortcut could not be created: {e}"));
            }
        }
    }

    /// For a game that is no longer in Nebula.
    pub(super) async fn remove_shortcut(&self, slug: &str) {
        let (data_home, slug) = (self.data_home.clone(), slug.to_string());
        let remove = move || shortcut::remove(&data_home, &slug);
        if let Ok(Err(e)) = spawn_blocking(remove).await {
            warn!("cannot remove the shortcut of a removed game: {e}");
        }
    }
}

/// What an entry has to say about the settings, so that they are found from it.
fn custom_dir(dir: &Path, default: &Path) -> io::Result<Option<PathBuf>> {
    // The desktop starts programs in another folder.
    let dir = std::path::absolute(dir)?;
    Ok((dir != default).then_some(dir))
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};
    use std::sync::Arc;

    use image::{DynamicImage, RgbImage};
    use nebula_core::config::{config_file_path, covers_cache_dir, AppConfig, GameConfig, GameOs};
    use tokio::sync::mpsc::UnboundedSender;

    use crate::shortcut::{self, Shortcut};
    use crate::state::sample_game;
    use crate::worker::events::InternalEvent;
    use crate::worker::tests::{
        banners, services_nowhere, spawn_worker_with, temp_dir, test_state, wait_until, MockSink,
    };
    use crate::worker::{UiCommand, WorkerServices};

    const PROGRAM: &str = "/opt/gog-nebula-gui";
    const CREATED: &str = "Baldur's Gate 3 is now in your application menu.";

    struct Rig {
        dir: PathBuf,
        sink: Arc<MockSink>,
        commands: UnboundedSender<UiCommand>,
    }

    impl Rig {
        /// Two games, and no desktop of a real user.
        fn new(tag: &str, edit: impl FnOnce(&Path, &mut WorkerServices)) -> Self {
            let dir = temp_dir(&format!("shortcut_{tag}"));
            let mut config = AppConfig::default_for_host();
            config.games.clear();
            config.updates.auto_check_updates = false;
            for (slug, name, id) in [("bg3", "Baldur's Gate 3", "42"), ("g2", "Game Two", "43")] {
                let install_dir = dir.join(slug);
                std::fs::create_dir(&install_dir).unwrap();
                let exe = install_dir.join("start.sh");
                let game = GameConfig {
                    install_dir: Some(install_dir),
                    ..sample_game(name, Some(id), GameOs::Linux, exe)
                };
                config.add_game(slug.into(), game);
            }
            config.save_atomic(&config_file_path(&dir)).unwrap();
            let mut services = WorkerServices {
                program: Some(PROGRAM.into()),
                data_home: dir.join("data"),
                default_config_dir: dir.clone(),
                ..services_nowhere()
            };
            edit(&dir, &mut services);
            let sink = Arc::new(MockSink::default());
            let cache = dir.join("cache");
            let commands = spawn_worker_with(dir.clone(), cache, sink.clone(), services);
            commands.send(UiCommand::Init).unwrap();
            Self {
                dir,
                sink,
                commands,
            }
        }

        /// What the banner says.
        async fn create(&self, slug: &str) -> (bool, String) {
            let before = banners(&self.sink).len();
            let slug = slug.into();
            self.commands
                .send(UiCommand::CreateShortcut { slug })
                .unwrap();
            wait_until(&self.sink, || banners(&self.sink).len() > before).await;
            banners(&self.sink).pop().unwrap()
        }

        fn entry(&self, slug: &str) -> PathBuf {
            let file = format!("data/applications/gog-nebula-{slug}.desktop");
            self.dir.join(file)
        }

        fn icon(&self, slug: &str) -> PathBuf {
            self.dir.join(format!("data/gog-nebula/icons/{slug}.png"))
        }

        fn lines(&self, slug: &str) -> Vec<String> {
            let text = std::fs::read_to_string(self.entry(slug)).unwrap();
            text.lines().map(Into::into).collect()
        }

        async fn close(self) {
            let quit = UiCommand::RequestQuit { force_stop: true };
            self.commands.send(quit).unwrap();
            wait_until(&self.sink, || *self.sink.quit_ready.lock().unwrap()).await;
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    #[tokio::test]
    async fn test_create_shortcut_writes_the_entry_and_says_so() {
        let rig = Rig::new("create", |dir, _| {
            let covers = covers_cache_dir(&dir.join("cache"));
            std::fs::create_dir_all(&covers).unwrap();
            for id in ["42", "43"] {
                let cover = covers.join(format!("{id}.jpg"));
                RgbImage::new(60, 80).save(cover).unwrap();
            }
            std::fs::create_dir(dir.join("g2/support")).unwrap();
            let icon = dir.join("g2/support/icon.png");
            RgbImage::new(32, 32).save(icon).unwrap();
        });
        assert_eq!(rig.create("bg3").await, (false, CREATED.into()));
        let lines = rig.lines("bg3");
        let exec = format!("Exec=\"{PROGRAM}\" play bg3");
        let icon = format!("Icon={}", rig.icon("bg3").display());
        for line in [&exec, &icon, "Name=Baldur's Gate 3"] {
            assert!(lines.iter().any(|l| l == line), "no {line} in {lines:?}");
        }
        let size = |slug| image::image_dimensions(rig.icon(slug)).unwrap();
        assert_eq!(size("bg3"), (60, 60), "the middle of the cover");
        rig.create("g2").await;
        assert_eq!(size("g2"), (32, 32), "its own");

        assert_eq!(rig.create("bg3").await, (false, CREATED.into()));
        std::fs::write(rig.entry("bg3"), "[Desktop Entry]\n").unwrap();
        let taken = "A menu entry with this name already exists.";
        assert_eq!(rig.create("bg3").await, (true, taken.into()));
        assert_eq!(rig.lines("bg3"), ["[Desktop Entry]"]);
        rig.close().await;
    }

    #[tokio::test]
    async fn test_shortcut_that_cannot_be_created_says_why() {
        let failed = "The shortcut could not be created: ";
        let rig = Rig::new("failed", |dir, services| {
            std::fs::write(dir.join("file"), "").unwrap();
            services.data_home = dir.join("file");
        });
        let (is_error, text) = rig.create("bg3").await;
        assert!(is_error && text.starts_with(failed), "{text}");
        rig.close().await;

        let rig = Rig::new("no_program", |_, services| services.program = None);
        let expected = format!("{failed}this program was not found");
        assert_eq!(rig.create("bg3").await, (true, expected));
        rig.close().await;
    }

    #[tokio::test]
    async fn test_shortcut_keeps_a_custom_config_dir() {
        let other = |_: &Path, services: &mut WorkerServices| {
            services.default_config_dir = "/other".into();
        };
        let rig = Rig::new("config", other);
        rig.create("bg3").await;
        let dir = rig.dir.display();
        let exec = format!("Exec=\"{PROGRAM}\" --config-dir \"{dir}\" play bg3");
        assert!(rig.lines("bg3").contains(&exec), "{:?}", rig.lines("bg3"));
        rig.close().await;
    }

    /// Its cover can take longer to come than the player to remove the game.
    #[tokio::test]
    async fn test_late_shortcut_of_a_removed_game_goes_again() {
        let dir = temp_dir("shortcut_late");
        let sink = Arc::new(MockSink::default());
        let mut state = test_state(&dir, sink.clone());
        state.config.games.clear();
        state.data_home = dir.join("data");
        let shortcut = Shortcut {
            slug: "bg3",
            name: "Baldur's Gate 3",
            program: Path::new(PROGRAM),
            config_dir: None,
        };
        let picture = DynamicImage::new_rgba8(8, 8);
        let entry = shortcut::create(&state.data_home, &shortcut, Some(&picture)).unwrap();
        let icon = dir.join("data/gog-nebula/icons/bg3.png");
        assert!(entry.exists() && icon.exists());
        let late = InternalEvent::ShortcutCreated {
            slug: "bg3".into(),
            name: "Baldur's Gate 3".into(),
            result: Ok(entry.clone()),
        };
        state.handle_internal(late).await;
        assert!(!entry.exists() && !icon.exists());
        assert!(banners(&sink).is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_relative_config_dir_becomes_absolute() {
        let here = std::env::current_dir().unwrap();
        let of = |dir: &str| super::custom_dir(Path::new(dir), &here.join("default")).unwrap();
        assert_eq!(of("other"), Some(here.join("other")));
        assert_eq!(of("default"), None);
        assert_eq!(of("/other"), Some("/other".into()));
    }

    #[tokio::test]
    async fn test_removing_a_game_removes_its_shortcut() {
        let rig = Rig::new("remove", |dir, _| {
            for slug in ["bg3", "g2"] {
                std::fs::create_dir(dir.join(slug).join("support")).unwrap();
                let icon = dir.join(slug).join("support/icon.png");
                RgbImage::new(32, 32).save(icon).unwrap();
            }
        });
        rig.create("bg3").await;
        rig.create("g2").await;
        let slug = "bg3".into();
        rig.commands.send(UiCommand::RemoveGame { slug }).unwrap();
        wait_until(&rig.sink, || {
            let (_, text) = banners(&rig.sink).pop().unwrap();
            text.starts_with("Removed Baldur's Gate 3")
        })
        .await;
        assert!(!rig.entry("bg3").exists() && !rig.icon("bg3").exists());
        assert!(rig.entry("g2").exists() && rig.icon("g2").exists());
        rig.close().await;
    }
}
