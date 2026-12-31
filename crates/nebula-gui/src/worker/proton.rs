//! Offers a newer GE-Proton in a banner, and installs it. The first one is
//! installed without asking, because a Windows game needs one.

use std::collections::BTreeMap;
use std::time::Duration;

use nebula_core::config::{AppConfig, GameOs};
use nebula_core::error::NebulaError;
use nebula_core::launcher::build_launch_env;
use nebula_core::proton::{
    newest_installed, wants_newest, InstallProgress, ProtonClient, ProtonUpdate,
};
use tokio::sync::{oneshot, watch};
use tokio::task::JoinHandle;
use tracing::{info, warn};

use crate::state::{megabytes, JobKind, ProtonBannerView};

use super::events::InternalEvent;
use super::{TaskSlot, WorkerState};

pub(super) enum ProtonEvent {
    Checked {
        generation: u64,
        /// The user asked for it.
        manual: bool,
        result: Result<Option<ProtonUpdate>, NebulaError>,
    },
    Progress(InstallProgress),
    InstallFinished(Result<(), NebulaError>),
}

pub(super) struct ProtonState {
    client: ProtonClient,
    check: TaskSlot,
    /// Install what the check finds. It may be another check than the one that
    /// was started for this. Never set during an installation, or Cancel would
    /// not hold.
    is_needed: bool,
    offer: Option<ProtonUpdate>,
    /// Of the offered one.
    install: Option<Install>,
    /// What the window shows.
    banner: Option<ProtonBannerView>,
}

struct Install {
    progress: InstallProgress,
    cancel: Option<oneshot::Sender<()>>,
    task: JoinHandle<()>,
}

impl ProtonState {
    pub(super) fn new(client: ProtonClient) -> Self {
        Self {
            client,
            check: TaskSlot::default(),
            is_needed: false,
            offer: None,
            install: None,
            banner: None,
        }
    }

    /// For the end of the program. Gives the installation that has to clean up.
    pub(super) fn stop(&mut self) -> Option<JoinHandle<()>> {
        self.check.cancel();
        // Dropping the sender cancels it.
        self.install.take().map(|install| install.task)
    }

    fn view(&self) -> Option<ProtonBannerView> {
        let release = &self.offer.as_ref()?.release;
        let (name, size) = (release.name(), release.size);
        let mut fraction_milli = 0;
        let text = match self.install.as_ref().map(|install| install.progress) {
            None => format!("{name} is available ({} MB)", megabytes(size)),
            Some(InstallProgress::Downloading(done)) => {
                fraction_milli = (done.saturating_mul(1000) / size.max(1)) as i32;
                let (done, size) = (megabytes(done), megabytes(size));
                format!("Downloading {name}: {done} of {size} MB")
            }
            Some(InstallProgress::Verifying) => {
                fraction_milli = 1000;
                format!("Checking {name}...")
            }
            Some(InstallProgress::Unpacking) => {
                fraction_milli = 1000;
                format!("Installing {name}...")
            }
        };
        Some(ProtonBannerView {
            text,
            installing: self.install.is_some(),
            fraction_milli,
        })
    }
}

impl WorkerState {
    /// The environment of a game that is played with the newest GE-Proton.
    fn newest_proton_env(&self) -> Option<BTreeMap<String, String>> {
        self.config
            .games
            .values()
            .filter(|game| game.os == GameOs::Windows)
            .map(|game| build_launch_env(&self.config.runner, game, false))
            .find(wants_newest)
    }

    pub(super) fn check_for_newer_proton(&mut self, manual: bool) {
        if let Some(env) = self.newest_proton_env() {
            self.start_proton_check(env, manual);
        }
    }

    /// The environment of a new game, if it is played with the newest GE-Proton.
    fn new_game_env(&self) -> Option<BTreeMap<String, String>> {
        let runner = &self.config.runner;
        let mut env = BTreeMap::from([("PROTONPATH".to_string(), runner.proton_path.clone())]);
        env.extend(runner.env.clone());
        wants_newest(&env).then_some(env)
    }

    /// For a game that is being added or installed. Play would leave the
    /// download to umu, which waits for this one if it is still running.
    pub(super) async fn install_first_proton(&mut self, os: GameOs) {
        if os != GameOs::Windows || self.proton.install.is_some() {
            return;
        }
        let Some(env) = self.new_game_env() else {
            return;
        };
        if newest_installed(&env).await.is_none() {
            self.proton.is_needed = true;
            self.start_proton_check(env, false);
        }
    }

    fn start_proton_check(&mut self, env: BTreeMap<String, String>, manual: bool) {
        let client = self.proton.client.clone();
        let ev_tx = self.ev_tx.clone();
        self.proton.check.start(|generation| {
            tokio::spawn(async move {
                let result = client.find_update(&env).await;
                let _ = ev_tx.send(InternalEvent::Proton(ProtonEvent::Checked {
                    generation,
                    manual,
                    result,
                }));
            })
        });
    }

    pub(super) fn handle_proton_event(&mut self, event: ProtonEvent) {
        match event {
            ProtonEvent::Checked {
                generation,
                manual,
                result,
            } => {
                if !self.proton.check.finish_if_current(generation) || self.proton.install.is_some()
                {
                    return;
                }
                let is_needed = std::mem::take(&mut self.proton.is_needed);
                match result {
                    Ok(Some(update))
                        if !manual
                            && self.config.updates.dismissed_proton.as_deref()
                                == Some(update.release.name()) => {}
                    Ok(update) => {
                        self.proton.offer = update;
                        if is_needed {
                            self.download_proton();
                        }
                    }
                    Err(e) => info!("could not look for a newer GE-Proton: {e}"),
                }
            }
            ProtonEvent::Progress(progress) => {
                if let Some(install) = &mut self.proton.install {
                    install.progress = progress;
                }
            }
            ProtonEvent::InstallFinished(result) => {
                self.proton.install = None;
                let Some(offer) = &self.proton.offer else {
                    return;
                };
                let name = offer.release.name();
                match result {
                    Ok(()) => {
                        self.banner_ok(format!(
                            "{name} is installed. Games use it from their next start."
                        ));
                        self.proton.offer = None;
                    }
                    Err(NebulaError::Cancelled) => {}
                    Err(e) => self.banner_err(format!("{name} could not be installed: {e}")),
                }
            }
        }
        self.push_proton();
    }

    pub(super) fn download_proton(&mut self) {
        let Some(update) = self.proton.offer.clone() else {
            return;
        };
        if self.proton.install.is_some() {
            return;
        }
        self.proton.is_needed = false;
        let progress = InstallProgress::Downloading(0);
        let (progress_tx, mut progress_rx) = watch::channel(progress);
        let (cancel, cancelled) = oneshot::channel::<()>();
        let client = self.proton.client.clone();
        let cache_dir = self.cache_dir.clone();
        let ev_tx = self.ev_tx.clone();
        let task = tokio::spawn(async move {
            let install = async {
                let cancelled = Box::pin(async {
                    let _ = cancelled.await;
                });
                let progress_tx = progress_tx;
                client
                    .install(&update, &cache_dir, &progress_tx, cancelled)
                    .await
            };
            let forward = async {
                while progress_rx.changed().await.is_ok() {
                    let progress = *progress_rx.borrow_and_update();
                    let _ = ev_tx.send(InternalEvent::Proton(ProtonEvent::Progress(progress)));
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
            };
            let (result, ()) = tokio::join!(install, forward);
            let _ = ev_tx.send(InternalEvent::Proton(ProtonEvent::InstallFinished(result)));
        });
        self.proton.install = Some(Install {
            progress,
            cancel: Some(cancel),
            task,
        });
        self.push_proton();
    }

    pub(super) fn cancel_proton(&mut self) {
        if let Some(install) = &mut self.proton.install {
            install.cancel = None;
        }
    }

    pub(super) async fn dismiss_proton(&mut self) {
        if self.proton.install.is_some() {
            return;
        }
        let Some(offer) = self.proton.offer.take() else {
            return;
        };
        self.push_proton();
        let name = offer.release.name().to_string();
        self.config.updates.dismissed_proton = Some(name.clone());
        let path = self.cfg_path();
        let saved = tokio::task::spawn_blocking(move || {
            AppConfig::update_locked(&path, |config| {
                config.updates.dismissed_proton = Some(name);
                Ok(())
            })
        })
        .await;
        match saved {
            Ok(Ok(_)) => {}
            Ok(Err(e)) => warn!("could not save which Proton was dismissed: {e}"),
            Err(e) => warn!("could not save which Proton was dismissed: {e}"),
        }
    }

    pub(super) fn push_proton(&mut self) {
        // umu may have installed it, or the settings may ask for another one now.
        let is_offered = self
            .proton
            .offer
            .as_ref()
            .is_some_and(|o| !o.is_installed());
        // A game that is being installed is not in the settings yet.
        let is_installing = matches!(&self.active_job, Some(job) if job.kind == JobKind::Install);
        let has_game =
            self.newest_proton_env().is_some() || (is_installing && self.new_game_env().is_some());
        let is_wanted = self.proton.install.is_some() || (is_offered && has_game);
        let banner = self.proton.view().filter(|_| is_wanted);
        if banner != self.proton.banner {
            self.proton.banner = banner.clone();
            self.sink.push_proton(banner);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};
    use std::process::Command;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    use nebula_core::config::{config_file_path, library_cache_path, AppConfig};
    use nebula_core::library::{save_library_cache_atomic, LibraryCache, OwnedGame, WorksOn};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::sync::mpsc;

    use super::super::tests::{
        config_with_mock_umu, launch_demo, services_nowhere, sign_in_owning, spawn_worker_with,
        test_state, wait_until, write_http, MockSink,
    };
    use super::super::{UiCommand, WorkerServices};
    use super::*;
    use crate::state::{AddExistingDraft, ProtonBannerView};

    const NEWEST: &str = "GE-Proton11-20-x86_64";
    const OFFER: &str = "GE-Proton11-20 is available (3 MB)";

    /// What is wrong with GitHub's file server.
    #[derive(Clone, Copy, PartialEq)]
    enum Download {
        Works,
        Damaged,
        /// The first answer stops in the middle of the file.
        Stalls,
    }

    /// GitHub, with GE-Proton11-20 as the newest release.
    struct Github {
        url: String,
        checks: Arc<AtomicUsize>,
    }

    impl Github {
        async fn new(dir: &Path, download: Download) -> Self {
            let source = dir.join("source");
            std::fs::create_dir_all(source.join(NEWEST)).unwrap();
            std::fs::write(source.join(NEWEST).join("toolmanifest.vdf"), "").unwrap();
            let archive = dir.join("source.tar.gz");
            let made = Command::new("tar")
                .arg("-czf")
                .arg(&archive)
                .arg("-C")
                .arg(&source)
                .arg(NEWEST)
                .status();
            assert!(made.unwrap().success());
            // gzip ignores zeros after the end.
            let mut body = std::fs::read(&archive).unwrap();
            body.resize(3_000_000, 0);
            std::fs::write(&archive, &body).unwrap();
            let sum = Command::new("sha256sum").arg(&archive).output().unwrap();
            let sum = String::from_utf8(sum.stdout).unwrap()[..64].to_string();
            if download == Download::Damaged {
                body[2_000_000] = 1;
            }

            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            let release = format!(
                r#"{{"assets": [{{"name": "{NEWEST}.tar.gz", "size": {}, "digest": "sha256:{sum}", "browser_download_url": "{url}/file"}}]}}"#,
                body.len()
            );
            let checks = Arc::new(AtomicUsize::new(0));
            let counted = checks.clone();
            tokio::spawn(async move {
                let mut stalls = download == Download::Stalls;
                while let Ok((mut stream, _)) = listener.accept().await {
                    let mut request = [0; 4096];
                    let len = stream.read(&mut request).await.unwrap_or(0);
                    let request = String::from_utf8_lossy(&request[..len]).to_lowercase();
                    if !request.starts_with("get /file") {
                        counted.fetch_add(1, Ordering::SeqCst);
                        write_http(&mut stream, "200 OK", &release).await;
                        continue;
                    }
                    let start: usize = request
                        .lines()
                        .find_map(|l| {
                            l.strip_prefix("range: bytes=")?
                                .strip_suffix('-')?
                                .parse()
                                .ok()
                        })
                        .unwrap_or(0);
                    let status = if start > 0 {
                        "206 Partial Content"
                    } else {
                        "200 OK"
                    };
                    let rest = &body[start..];
                    let head = format!(
                        "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        rest.len()
                    );
                    let _ = stream.write_all(head.as_bytes()).await;
                    if std::mem::take(&mut stalls) {
                        let _ = stream.write_all(&rest[..1_000_000]).await;
                        tokio::spawn(async move {
                            let _stream = stream;
                            tokio::time::sleep(std::time::Duration::from_secs(60)).await;
                        });
                    } else {
                        let _ = stream.write_all(rest).await;
                    }
                }
            });
            Self { url, checks }
        }
    }

    /// Nebula's window with a Windows game, "demo", and umu's folder in `dir`.
    struct Window {
        sink: Arc<MockSink>,
        tx: mpsc::UnboundedSender<UiCommand>,
        dir: PathBuf,
    }

    impl Window {
        fn open(dir: &Path, github: &str) -> Self {
            let sink = Arc::new(MockSink::default());
            let services = WorkerServices {
                proton_client: ProtonClient::with_api_url(github).unwrap(),
                ..services_nowhere()
            };
            let dir = dir.to_path_buf();
            let tx = spawn_worker_with(dir.clone(), dir.join("cache"), sink.clone(), services);
            tx.send(UiCommand::Init).unwrap();
            Self { sink, tx, dir }
        }

        fn send(&self, command: UiCommand) {
            self.tx.send(command).unwrap();
        }

        fn proton(&self) -> Option<ProtonBannerView> {
            self.sink.proton.lock().unwrap().last().cloned().flatten()
        }

        async fn wait_for(&self, text: &str) {
            wait_until(&self.sink, || self.proton().is_some_and(|b| b.text == text)).await;
        }

        /// The text would match a little earlier, because it is rounded.
        async fn wait_for_the_stalled_download(&self) {
            let arrived = || self.proton().is_some_and(|b| b.fraction_milli == 333);
            wait_until(&self.sink, arrived).await;
        }

        async fn wait_for_message(&self, text: &str) {
            wait_until(&self.sink, || {
                let banners = self.sink.banners.lock().unwrap();
                banners.iter().any(|b| b.text == text)
            })
            .await;
        }

        /// The Proton that the stand-in for umu gets for the game.
        async fn play(&self) -> String {
            self.send(launch_demo());
            let given = self.dir.join("proton.txt");
            wait_until(&self.sink, || given.exists()).await;
            std::fs::read_to_string(given).unwrap().trim().to_string()
        }

        async fn quit(self) {
            self.send(UiCommand::RequestQuit { force_stop: true });
            wait_until(&self.sink, || *self.sink.quit_ready.lock().unwrap()).await;
        }
    }

    fn folder(dir: &Path, proton: &str) -> PathBuf {
        dir.join("Steam/compatibilitytools.d").join(proton)
    }

    fn setup(name: &str, installed: &[&str]) -> PathBuf {
        let dir = config_with_mock_umu(
            name,
            "#!/bin/sh\n\
             echo \"$PROTONPATH\" > \"$WINEPREFIX/proton.tmp\"\n\
             mv \"$WINEPREFIX/proton.tmp\" \"$WINEPREFIX/proton.txt\"\n\
             exec sleep 30\n",
        );
        for proton in installed {
            std::fs::create_dir_all(folder(&dir, proton)).unwrap();
            std::fs::write(folder(&dir, proton).join("toolmanifest.vdf"), "").unwrap();
        }
        dir
    }

    fn edit_config(dir: &Path, edit: impl FnOnce(&mut AppConfig)) {
        let edit = |config: &mut AppConfig| {
            edit(config);
            Ok(())
        };
        AppConfig::update_locked(&config_file_path(dir), edit).unwrap();
    }

    #[tokio::test]
    async fn test_a_newer_proton_is_offered_installed_and_used() {
        let dir = setup("proton_offer", &["GE-Proton11-19"]);
        let github = Github::new(&dir, Download::Works).await;
        let window = Window::open(&dir, &github.url);
        window.wait_for(OFFER).await;
        assert!(!window.proton().unwrap().installing);

        window.send(UiCommand::DownloadProton);
        window
            .wait_for_message("GE-Proton11-20 is installed. Games use it from their next start.")
            .await;
        assert_eq!(window.proton(), None);
        let used = window.play().await;
        assert_eq!(used, folder(&dir, NEWEST).display().to_string());
        window.quit().await;
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn test_play_uses_the_newest_installed_proton_without_the_offered_one() {
        let dir = setup("proton_play", &["GE-Proton11-9", "GE-Proton11-19"]);
        let window = Window::open(&dir, "http://127.0.0.1:1");
        let used = window.play().await;
        assert_eq!(used, folder(&dir, "GE-Proton11-19").display().to_string());
        assert_eq!(window.proton(), None);
        window.quit().await;
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn test_play_leaves_the_download_to_umu_if_no_proton_is_installed() {
        let dir = setup("proton_none", &[]);
        let window = Window::open(&dir, "http://127.0.0.1:1");
        assert_eq!(window.play().await, "GE-Proton");
        window.quit().await;
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn test_a_proton_download_shows_its_progress_and_can_be_cancelled_and_resumed() {
        let dir = setup("proton_cancel", &[]);
        let github = Github::new(&dir, Download::Stalls).await;
        let window = Window::open(&dir, &github.url);
        window.wait_for(OFFER).await;
        window.send(UiCommand::DownloadProton);
        window.wait_for_the_stalled_download().await;
        let banner = window.proton().unwrap();
        assert!(banner.installing);
        assert_eq!(banner.text, "Downloading GE-Proton11-20: 1 of 3 MB");

        window.send(UiCommand::CancelProton);
        window.wait_for(OFFER).await;
        assert!(!folder(&dir, NEWEST).exists());

        window.send(UiCommand::DownloadProton);
        wait_until(&window.sink, || folder(&dir, NEWEST).exists()).await;
        window.quit().await;
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn test_quitting_stops_a_proton_download_and_keeps_the_file() {
        let dir = setup("proton_quit", &[]);
        let github = Github::new(&dir, Download::Stalls).await;
        let window = Window::open(&dir, &github.url);
        window.wait_for(OFFER).await;
        window.send(UiCommand::DownloadProton);
        window.wait_for_the_stalled_download().await;
        let asked = std::time::Instant::now();
        window.quit().await;
        // Quitting gives up waiting after 5 s.
        assert!(asked.elapsed() < Duration::from_secs(3));
        let part = dir.join(format!("cache/proton/{NEWEST}.tar.gz.part"));
        assert_eq!(std::fs::metadata(part).unwrap().len(), 1_000_000);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn test_a_failed_proton_download_is_reported_and_offered_again() {
        let dir = setup("proton_failed", &[]);
        let github = Github::new(&dir, Download::Damaged).await;
        let window = Window::open(&dir, &github.url);
        window.wait_for(OFFER).await;
        window.send(UiCommand::DownloadProton);
        window
            .wait_for_message(
                "GE-Proton11-20 could not be installed: The download is damaged. Try again",
            )
            .await;
        window.wait_for(OFFER).await;
        window.quit().await;
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn test_a_dismissed_proton_stays_away_until_the_user_checks_for_updates() {
        let dir = setup("proton_dismiss", &[]);
        let github = Github::new(&dir, Download::Works).await;
        let window = Window::open(&dir, &github.url);
        window.wait_for(OFFER).await;
        window.send(UiCommand::DismissProton);
        wait_until(&window.sink, || window.proton().is_none()).await;
        window.quit().await;

        let window = Window::open(&dir, &github.url);
        wait_until(&window.sink, || github.checks.load(Ordering::SeqCst) == 2).await;
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        assert_eq!(window.proton(), None);
        window.send(UiCommand::CheckUpdatesAll);
        window.wait_for(OFFER).await;
        assert!(github.checks.load(Ordering::SeqCst) == 3);
        window.quit().await;
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn test_the_release_after_a_dismissed_one_is_offered() {
        let dir = setup("proton_next", &["GE-Proton11-18"]);
        let github = Github::new(&dir, Download::Works).await;
        edit_config(&dir, |config| {
            config.updates.dismissed_proton = Some("GE-Proton11-19".into());
        });
        let window = Window::open(&dir, &github.url);
        window.wait_for(OFFER).await;
        window.quit().await;
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn test_the_offer_goes_away_if_the_settings_name_a_certain_proton() {
        let dir = setup("proton_pinned", &["GE-Proton11-19"]);
        let github = Github::new(&dir, Download::Works).await;
        let window = Window::open(&dir, &github.url);
        window.wait_for(OFFER).await;
        window.send(UiCommand::OpenRunnerSettings);
        let drafts = &window.sink.runner_settings;
        wait_until(&window.sink, || !drafts.lock().unwrap().is_empty()).await;
        let mut draft = drafts.lock().unwrap().remove(0);
        draft.proton_path = "GE-Proton11-19".into();
        window.send(UiCommand::SaveRunnerSettings(draft));
        wait_until(&window.sink, || window.proton().is_none()).await;
        window.quit().await;
        let _ = std::fs::remove_dir_all(dir);
    }

    /// `global` is in the settings, `own` in the game's launch options.
    fn set_proton(dir: &Path, global: &str, own: &str) {
        edit_config(dir, |config| {
            config.runner.proton_path = global.into();
            let game = config.games.get_mut("demo").unwrap();
            game.env.insert("PROTONPATH".into(), own.into());
        });
    }

    #[tokio::test]
    async fn test_a_game_can_have_its_own_proton() {
        let dir = setup("proton_own", &["GE-Proton11-16", "GE-Proton11-19"]);
        let github = Github::new(&dir, Download::Works).await;
        set_proton(&dir, "GE-Proton", "GE-Proton11-16");
        let window = Window::open(&dir, &github.url);
        assert_eq!(window.play().await, "GE-Proton11-16");
        assert_eq!(window.proton(), None);
        window.quit().await;
        assert_eq!(github.checks.load(Ordering::SeqCst), 0);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn test_a_single_game_can_use_the_newest_proton() {
        let dir = setup("proton_own_newest", &["GE-Proton11-16", "GE-Proton11-19"]);
        let github = Github::new(&dir, Download::Works).await;
        set_proton(&dir, "GE-Proton11-16", "GE-Proton");
        let window = Window::open(&dir, &github.url);
        window.wait_for(OFFER).await;
        let used = window.play().await;
        assert_eq!(used, folder(&dir, "GE-Proton11-19").display().to_string());
        window.quit().await;
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn test_the_offer_goes_away_once_umu_has_installed_it() {
        let dir = setup("proton_by_umu", &[]);
        let github = Github::new(&dir, Download::Works).await;
        let window = Window::open(&dir, &github.url);
        window.wait_for(OFFER).await;
        std::fs::create_dir_all(folder(&dir, NEWEST)).unwrap();
        std::fs::write(folder(&dir, NEWEST).join("toolmanifest.vdf"), "").unwrap();
        window.play().await;
        wait_until(&window.sink, || window.proton().is_none()).await;
        window.quit().await;
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn test_no_proton_is_looked_for_if_the_settings_say_so() {
        let dir = setup("proton_settings", &["GE-Proton11-16"]);
        let github = Github::new(&dir, Download::Works).await;
        edit_config(&dir, |config| config.updates.auto_check_updates = false);
        let window = Window::open(&dir, &github.url);
        window.play().await;
        assert_eq!(window.proton(), None);
        window.quit().await;

        std::fs::remove_file(dir.join("proton.txt")).unwrap();
        edit_config(&dir, |config| {
            config.updates.auto_check_updates = true;
            config.runner.proton_path = "GE-Proton11-16".into();
        });
        let window = Window::open(&dir, &github.url);
        assert_eq!(window.play().await, "GE-Proton11-16");
        assert_eq!(window.proton(), None);
        window.quit().await;
        assert_eq!(github.checks.load(Ordering::SeqCst), 0);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Like `setup`, but for a new user: there is no game yet, only one to add
    /// or install. Nebula looks for updates only if the user asks.
    fn setup_without_games(name: &str, installed: &[&str]) -> PathBuf {
        let dir = setup(name, installed);
        edit_config(&dir, |config| {
            config.games.clear();
            config.updates.auto_check_updates = false;
        });
        sign_in_owning(&dir, &[7]);
        let library = LibraryCache {
            synced_at: 1,
            user_id: Some("111".into()),
            games: vec![OwnedGame {
                id: 7,
                title: "New Game".into(),
                slug: "new".into(),
                image: None,
                works_on: WorksOn::default(),
                dlc_count: 0,
            }],
            owned_ids: vec![7],
        };
        save_library_cache_atomic(&library_cache_path(&dir), &library).unwrap();
        std::fs::create_dir_all(dir.join("new")).unwrap();
        std::fs::write(dir.join("new/new.exe"), "").unwrap();
        std::fs::write(
            dir.join("new/goggame-7.info"),
            r#"{"gameId":"7","rootGameId":"7","name":"New Game"}"#,
        )
        .unwrap();
        dir
    }

    fn add_new_game(dir: &Path, os: GameOs) -> UiCommand {
        UiCommand::SaveAddedGame(AddExistingDraft {
            slug: "new".into(),
            name: "New Game".into(),
            os,
            dir: dir.join("new").display().to_string(),
            exe: dir.join("new/new.exe").display().to_string(),
            prefix: dir.display().to_string(),
            ..AddExistingDraft::default()
        })
    }

    fn install_new_game(os: GameOs) -> UiCommand {
        UiCommand::InstallGame {
            id_or_slug: "7".into(),
            os,
            lang: "en-US".into(),
            include_dlcs: false,
            dir_override: None,
        }
    }

    const INSTALLED: &str = "GE-Proton11-20 is installed. Games use it from their next start.";

    #[tokio::test]
    async fn test_the_first_windows_game_brings_proton_with_it() {
        for installs in [false, true] {
            let dir = setup_without_games("proton_first", &[]);
            let github = Github::new(&dir, Download::Works).await;
            let window = Window::open(&dir, &github.url);
            window.send(if installs {
                install_new_game(GameOs::Windows)
            } else {
                add_new_game(&dir, GameOs::Windows)
            });
            window.wait_for_message(INSTALLED).await;
            assert!(folder(&dir, NEWEST).is_dir());
            window.quit().await;
            let _ = std::fs::remove_dir_all(dir);
        }
    }

    #[tokio::test]
    async fn test_a_check_for_updates_does_not_stop_the_first_proton() {
        let dir = setup_without_games("proton_first_check", &[]);
        let github = Github::new(&dir, Download::Works).await;
        let window = Window::open(&dir, &github.url);
        window.send(add_new_game(&dir, GameOs::Windows));
        window.send(UiCommand::CheckUpdatesAll);
        window.wait_for_message(INSTALLED).await;
        window.quit().await;
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn test_a_new_game_that_needs_no_new_proton_downloads_none() {
        for (os, proton, installed, looks) in [
            (GameOs::Windows, "GE-Proton", vec![], true),
            (GameOs::Linux, "GE-Proton", vec![], false),
            (GameOs::Windows, "GE-Proton11-16", vec![], false),
            (GameOs::Windows, "GE-Proton", vec!["GE-Proton11-16"], false),
        ] {
            for installs in [false, true] {
                let dir = setup_without_games("proton_not_needed", &installed);
                edit_config(&dir, |config| config.runner.proton_path = proton.into());
                let sink = Arc::new(MockSink::default());
                let mut state = test_state(&dir, sink.clone());
                state.handle_command(UiCommand::Init).await;
                let command = if installs {
                    install_new_game(os)
                } else {
                    add_new_game(&dir, os)
                };
                state.handle_command(command).await;
                let started = if installs {
                    state.active_job.is_some()
                } else {
                    state.config.games.contains_key("new")
                };
                assert!(started, "{:?}", sink.banners.lock().unwrap());
                let case = format!("{os:?} {proton} {installed:?} installs: {installs}");
                assert_eq!(state.proton.check.is_running(), looks, "{case}");
                let _ = std::fs::remove_dir_all(dir);
            }
        }
    }

    #[tokio::test]
    async fn test_cancel_holds_after_another_game_was_added_during_the_download() {
        let dir = setup_without_games("proton_first_twice", &[]);
        let github = Github::new(&dir, Download::Stalls).await;
        let window = Window::open(&dir, &github.url);
        window.send(add_new_game(&dir, GameOs::Windows));
        window.wait_for_the_stalled_download().await;
        window.send(UiCommand::RemoveGame { slug: "new".into() });
        window.send(add_new_game(&dir, GameOs::Windows));
        window.send(UiCommand::CancelProton);
        window.wait_for(OFFER).await;

        window.send(UiCommand::CheckUpdatesAll);
        let checked = || github.checks.load(Ordering::SeqCst) >= 2;
        wait_until(&window.sink, checked).await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(window.proton().unwrap().text, OFFER);
        assert!(!folder(&dir, NEWEST).exists());
        window.quit().await;
        let _ = std::fs::remove_dir_all(dir);
    }

    /// The newest release, as a check finds it.
    async fn find_update(state: &WorkerState, github: &Github) -> ProtonUpdate {
        let env = state.new_game_env().unwrap();
        let client = ProtonClient::with_api_url(&github.url).unwrap();
        client.find_update(&env).await.unwrap().unwrap()
    }

    #[tokio::test]
    async fn test_a_download_started_by_the_user_is_not_started_again_after_cancel() {
        let dir = setup("proton_first_click", &[]);
        let github = Github::new(&dir, Download::Works).await;
        let mut state = test_state(&dir, Arc::new(MockSink::default()));
        state.handle_command(UiCommand::Init).await;
        let update = find_update(&state, &github).await;
        let found = |state: &WorkerState| ProtonEvent::Checked {
            generation: state.proton.check.generation(),
            manual: true,
            result: Ok(Some(update.clone())),
        };
        state.proton.offer = Some(update.clone());
        state.install_first_proton(GameOs::Windows).await;
        state.download_proton();
        state.handle_proton_event(found(&state));
        state.handle_proton_event(ProtonEvent::InstallFinished(Err(NebulaError::Cancelled)));

        state.check_for_newer_proton(true);
        state.handle_proton_event(found(&state));
        assert!(state.proton.offer.is_some());
        assert!(state.proton.install.is_none());
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn test_a_cancelled_proton_is_offered_while_the_first_game_is_installing() {
        let dir = setup_without_games("proton_first_offer", &[]);
        let github = Github::new(&dir, Download::Works).await;
        let sink = Arc::new(MockSink::default());
        let mut state = test_state(&dir, sink.clone());
        state.handle_command(UiCommand::Init).await;
        state
            .handle_command(install_new_game(GameOs::Windows))
            .await;
        state.proton.offer = Some(find_update(&state, &github).await);
        state.push_proton();
        let banner = sink.proton.lock().unwrap().last().cloned().flatten();
        assert_eq!(banner.map(|b| b.text).as_deref(), Some(OFFER));

        state.config.runner.proton_path = "GE-Proton11-16".into();
        state.push_proton();
        assert_eq!(sink.proton.lock().unwrap().last(), Some(&None));
        let _ = std::fs::remove_dir_all(dir);
    }
}
