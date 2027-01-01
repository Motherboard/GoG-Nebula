mod fake_gog;

use std::collections::BTreeMap;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use nebula_core::config::{config_file_path, library_cache_path, AppConfig, GameConfig, GameOs};
use nebula_core::downloader::{DownloadProgress, Room};
use nebula_core::library::{save_library_cache_atomic, UpdateCheckStatus};
use nebula_core::manifest::{save_install_record_atomic, InstallRecord, InstallSource};
use tokio::sync::mpsc;
use tokio::task::JoinSet;

use crate::play_state::PlayAction::{OpenNebula, PlayOffline, PlayWithoutUpdate, TryAgain};
use crate::play_state::PlayCommand::{Action, CancelAndPlay, Skip, Update, UpdateInPlace};
use crate::play_state::{PlayAction, PlayCommand, PlayStateView, PlayView, Problem};
use crate::state::{sample_game, JobKind, JobView};
use crate::worker::events::InternalEvent;
use crate::worker::jobs::{ActiveJobHandle, JobOutcome};
use crate::worker::tests::{
    cache_of, save_user, spawn_worker_with, temp_dir, test_state, tokens_of, wait_until, MockSink,
};
use crate::worker::{run_worker_loop_with_shutdown, UiCommand, WorkerServices, WorkerState};

use super::{PlayEvent, PlayFlow, Retry, Step};

use fake_gog::{file, Answer, Build, FakeGog, File, BUILDS, CHUNKS, GAME, LIBRARY, LISTS, SIGN_IN};

const SLUG: &str = "stub-slug";
const TITLE: &str = "Stub Game";
/// More than any disk has.
const HUGE: u64 = 1 << 60;
/// Long enough that no test runs into it by accident.
const NO_LIMIT: Duration = Duration::from_secs(60);
const MARKER: &str = ".nebula-update-unfinished";

/// Notes each start, and ends when the test says so.
const GAME_SCRIPT: &str = r#"#!/bin/sh
here="$(dirname "$0")"
echo started >> "$here/starts"
while [ ! -e "$here/exit-code" ]; do sleep 0.02; done
exit "$(cat "$here/exit-code")"
"#;

fn write_program(path: &Path, script: &str) {
    std::fs::write(path, script).unwrap();
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
}

fn old_build() -> Build {
    Build {
        id: "1",
        files: vec![file("a.txt", "old a"), file("b.txt", "old b")],
    }
}

fn new_build(a: File) -> Build {
    Build {
        id: "2",
        files: vec![a, file("b.txt", "new b, longer")],
    }
}

fn update() -> Vec<Build> {
    vec![old_build(), new_build(file("a.txt", "new a"))]
}

/// Fits only without downloading it first.
fn update_for_in_place() -> Vec<Build> {
    let a = File {
        download: HUGE,
        ..file("a.txt", "new a")
    };
    vec![old_build(), new_build(a)]
}

fn update_too_large() -> Vec<Build> {
    let a = File {
        size: HUGE,
        ..file("a.txt", "new a")
    };
    vec![old_build(), new_build(a)]
}

fn old_record() -> InstallRecord {
    InstallRecord {
        product_id: GAME.into(),
        build_id: "1".into(),
        version_name: "v1".into(),
        os: GameOs::Linux,
        language: "en-US".into(),
        source: InstallSource::Gen2,
        installer_id: None,
        include_dlcs: true,
        installed_dlcs: Vec::new(),
        files: old_build().files.iter().map(|f| f.path.into()).collect(),
        file_md5s: BTreeMap::new(),
    }
}

/// One window for one game, with build 1 installed.
struct Rig {
    dir: PathBuf,
    gog: FakeGog,
    sink: Arc<MockSink>,
    commands: Option<mpsc::UnboundedSender<UiCommand>>,
}

impl Rig {
    async fn new(tag: &str, builds: Vec<Build>) -> Self {
        let dir = temp_dir(&format!("play_{tag}"));
        std::fs::create_dir(dir.join("game")).unwrap();
        write_program(&dir.join("game.sh"), GAME_SCRIPT);
        for file in old_build().files {
            std::fs::write(dir.join("game").join(file.path), file.text).unwrap();
        }
        save_install_record_atomic(&dir.join("game"), &old_record()).unwrap();

        let rig = Self {
            gog: FakeGog::start(builds).await,
            sink: Arc::default(),
            commands: None,
            dir,
        };
        let game = GameConfig {
            install_dir: Some(rig.dir.join("game")),
            ..sample_game(TITLE, Some(GAME), GameOs::Linux, rig.dir.join("game.sh"))
        };
        let mut config = AppConfig::default_for_host();
        config.games.clear();
        config.runner.performance_mode = false;
        config.add_game(SLUG.into(), game);
        config.save_atomic(&config_file_path(&rig.dir)).unwrap();
        save_user(&rig.dir, &tokens_of("111", "alice"));
        rig.save_library("111", &[GAME.parse().unwrap()]);
        rig
    }

    async fn unfinished(tag: &str, builds: Vec<Build>) -> Self {
        let rig = Self::new(tag, builds).await;
        std::fs::write(rig.dir.join("game").join(MARKER), "").unwrap();
        rig
    }

    fn save_library(&self, user_id: &str, owned: &[u64]) {
        let mut cache = cache_of(user_id);
        cache.owned_ids = owned.to_vec();
        save_library_cache_atomic(&library_cache_path(&self.dir), &cache).unwrap();
    }

    fn edit_config(&self, edit: impl FnOnce(&mut AppConfig)) {
        let path = config_file_path(&self.dir);
        let mut config = AppConfig::load_or_init(&path).unwrap();
        edit(&mut config);
        config.save_atomic(&path).unwrap();
    }

    fn sign_in_expired(&self) {
        let mut tokens = tokens_of("111", "alice");
        tokens.expires_at = 1;
        save_user(&self.dir, &tokens);
    }

    fn open(&mut self) {
        self.open_with(NO_LIMIT, self.gog.services());
    }

    fn open_with(&mut self, check_limit: Duration, services: WorkerServices) {
        let (dir, cache) = (self.dir.clone(), self.dir.join("cache"));
        let commands = spawn_worker_with(dir, cache, self.sink.clone(), services);
        let slug = SLUG.into();
        let init = UiCommand::InitPlay { slug, check_limit };
        commands.send(init).unwrap();
        self.commands = Some(commands);
    }

    /// Another window for the same game.
    fn second(&self) -> Rig {
        Rig {
            dir: self.dir.clone(),
            gog: self.gog.clone(),
            sink: Arc::default(),
            commands: None,
        }
    }

    fn send(&self, command: PlayCommand) {
        let commands = self.commands.as_ref().unwrap();
        commands.send(UiCommand::Play(command)).unwrap();
    }

    fn states(&self) -> Vec<PlayStateView> {
        let plays = self.sink.plays.lock().unwrap();
        plays.iter().map(|view| view.state.clone()).collect()
    }

    fn state(&self) -> Option<PlayStateView> {
        self.states().pop()
    }

    async fn wait_for(&self, what: &str, is_it: impl Fn(&PlayStateView) -> bool) -> PlayStateView {
        let wait = wait_until(&self.sink, || self.state().is_some_and(|s| is_it(&s)));
        let end = Duration::from_secs(14);
        if tokio::time::timeout(end, wait).await.is_err() {
            panic!("no {what}, but {:#?}", self.states());
        }
        self.state().unwrap()
    }

    async fn asks(&self) -> PlayStateView {
        let asks = |s: &PlayStateView| matches!(s, PlayStateView::Asking { .. });
        self.wait_for("question", asks).await
    }

    async fn asks_to_finish(&self) -> PlayStateView {
        let asks = |s: &PlayStateView| matches!(s, PlayStateView::Unfinished { .. });
        self.wait_for("question to finish the update", asks).await
    }

    async fn updates(&self) -> bool {
        let updates = |s: &PlayStateView| matches!(s, PlayStateView::Updating { .. });
        match self.wait_for("update", updates).await {
            PlayStateView::Updating { can_play, .. } => can_play,
            _ => unreachable!(),
        }
    }

    async fn has_problem(&self) -> (String, Vec<PlayAction>) {
        let is_problem = |s: &PlayStateView| matches!(s, PlayStateView::Problem { .. });
        match self.wait_for("problem", is_problem).await {
            PlayStateView::Problem { text, actions } => (text, actions),
            _ => unreachable!(),
        }
    }

    async fn waits_for(&self, what: &str, is_so: impl Fn() -> bool) {
        let end = tokio::time::Instant::now() + Duration::from_secs(14);
        while !is_so() {
            let now = tokio::time::Instant::now();
            assert!(now < end, "not {what}: {:#?}", self.states());
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    fn starts(&self) -> usize {
        let starts = std::fs::read_to_string(self.dir.join("starts"));
        starts.unwrap_or_default().lines().count()
    }

    async fn starts_game(&self) {
        self.waits_for("started", || self.starts() == 1).await;
    }

    /// Long enough for a click to do something it should not.
    async fn nothing_happens(&self) {
        let before = (self.states(), self.starts(), self.installed());
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert_eq!((self.states(), self.starts(), self.installed()), before);
    }

    fn end_game(&self, code: i32) {
        let ready = self.dir.join("exit-code.new");
        std::fs::write(&ready, code.to_string()).unwrap();
        std::fs::rename(ready, self.dir.join("exit-code")).unwrap();
    }

    fn installed(&self) -> [String; 2] {
        ["a.txt", "b.txt"]
            .map(|name| std::fs::read_to_string(self.dir.join("game").join(name)).unwrap())
    }

    fn has_problems(&self) -> bool {
        let is_problem = |s: &PlayStateView| matches!(s, PlayStateView::Problem { .. });
        self.states().iter().any(is_problem)
    }

    async fn quits(&self) {
        wait_until(&self.sink, || *self.sink.quit_ready.lock().unwrap()).await;
    }

    /// Ends everything, also a game that still runs.
    async fn close(self) {
        if !*self.sink.quit_ready.lock().unwrap() {
            let quit = UiCommand::RequestQuit { force_stop: true };
            let _ = self.commands.as_ref().unwrap().send(quit);
            self.quits().await;
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

const OLD: [&str; 2] = ["old a", "old b"];
const NEW: [&str; 2] = ["new a", "new b, longer"];
/// Both files of the update.
const DOWNLOAD: u64 = 18;

fn asking(size: Option<u64>, room: Option<Room>) -> PlayStateView {
    let version = "v2".into();
    PlayStateView::Asking {
        version,
        size,
        room,
    }
}

fn is_starting(state: &PlayStateView) -> bool {
    matches!(state, PlayStateView::Starting { .. })
}

#[tokio::test]
async fn test_up_to_date_game_starts_without_a_question() {
    let mut rig = Rig::new("up_to_date", vec![old_build()]).await;
    rig.open();
    rig.wait_for("running", |s| *s == PlayStateView::Running)
        .await;
    let states = rig.states();
    assert_eq!(states[0], PlayStateView::Checking);
    assert!(states[1..states.len() - 1].iter().all(is_starting));
    assert!(states.len() > 2);
    let titles = rig.sink.plays.lock().unwrap().clone();
    assert!(titles.iter().all(|view: &PlayView| view.title == TITLE));
    rig.end_game(0);
    rig.quits().await;
    assert_eq!(rig.states().len(), states.len());
    rig.close().await;
}

#[tokio::test]
async fn test_game_starts_whatever_the_check_says() {
    let unknown = async {
        let mut rig = Rig::new("unknown_build", update()).await;
        std::fs::remove_file(rig.dir.join("game/nebula-install.json")).unwrap();
        rig.open();
        rig
    };
    let failed = async {
        let mut rig = Rig::new("failed_check", update()).await;
        rig.gog.answer("/products/", Answer::Fail);
        rig.open();
        rig
    };
    let turned_off = async {
        let mut rig = Rig::new("check_off", update()).await;
        rig.edit_config(|config| config.updates.auto_check_updates = false);
        rig.open();
        rig
    };
    let no_gog_id = async {
        let mut rig = Rig::new("no_gog_id", update()).await;
        rig.edit_config(|config| config.games.get_mut(SLUG).unwrap().gog_id = None);
        rig.open();
        rig
    };
    let skipped = async {
        let mut rig = Rig::new("skip", update()).await;
        rig.gog.answer(BUILDS, Answer::Hold);
        rig.open();
        rig.waits_for("checked", || rig.gog.requests(BUILDS) == 1)
            .await;
        rig.send(Skip);
        rig
    };
    let (unknown, failed, turned_off, no_gog_id, skipped) =
        tokio::join!(unknown, failed, turned_off, no_gog_id, skipped);
    for rig in [&turned_off, &no_gog_id] {
        rig.starts_game().await;
        assert_eq!(rig.gog.all_requests(), Vec::<String>::new());
    }
    for rig in [unknown, failed, turned_off, no_gog_id, skipped] {
        rig.starts_game().await;
        assert_eq!(rig.states()[0], PlayStateView::Checking);
        assert!(rig.states()[1..].iter().all(is_starting));
        rig.close().await;
    }
}

#[tokio::test]
async fn test_silent_gog_does_not_hold_up_the_game() {
    let mut rig = Rig::new("silent", update()).await;
    rig.gog.answer(BUILDS, Answer::Hold);
    rig.open_with(Duration::from_millis(100), rig.gog.services());
    rig.starts_game().await;
    rig.close().await;
}

/// Without a loop, so that nothing happens in between. Nobody is signed in, and
/// nothing gets an answer.
async fn state_of(
    tag: &str,
    edit: impl FnOnce(&mut AppConfig),
) -> (PathBuf, Arc<MockSink>, WorkerState) {
    let dir = temp_dir(&format!("play_{tag}"));
    let sink = Arc::new(MockSink::default());
    let mut state = test_state(&dir, sink.clone());
    let game = sample_game(TITLE, Some(GAME), GameOs::Linux, dir.join("game.sh"));
    write_program(&dir.join("game.sh"), GAME_SCRIPT);
    let mut config = state.config.clone();
    config.games.clear();
    config.add_game(SLUG.into(), game);
    edit(&mut config);
    config.save_atomic(&config_file_path(&dir)).unwrap();
    state.init_play(SLUG.into(), NO_LIMIT).await;
    (dir, sink, state)
}

/// The window for one game, which runs.
pub(in crate::worker) fn playing(slug: &str) -> PlayFlow {
    PlayFlow {
        slug: slug.into(),
        title: TITLE.into(),
        check_limit: NO_LIMIT,
        unfinished: false,
        version: None,
        step: Step::Playing { offline: false },
        shown: None,
    }
}

fn starts_online(state: &WorkerState) -> Option<bool> {
    state.running_games.get(SLUG).map(|game| game.online)
}

fn found_update() -> UpdateCheckStatus {
    UpdateCheckStatus::UpdateAvailable {
        installed_build_id: "1".into(),
        latest_build_id: "2".into(),
        latest_version_name: "v2".into(),
    }
}

#[tokio::test]
async fn test_check_and_size_share_one_limit() {
    let (dir, sink, mut state) = state_of("one_limit", |_| {}).await;
    let (ev_tx, mut events) = mpsc::unbounded_channel();
    state.ev_tx = ev_tx;
    tokio::time::pause();
    let begin = tokio::time::Instant::now();
    state.wait_for_gog();
    tokio::time::sleep(NO_LIMIT.mul_f32(0.8)).await;
    state.play_checked(&Ok(found_update()));
    let timed_out = |event| matches!(event, InternalEvent::Play(PlayEvent::TimedOut));
    while !timed_out(events.recv().await.unwrap()) {}
    assert!(begin.elapsed() < NO_LIMIT.mul_f32(1.1));

    state.handle_play_event(PlayEvent::TimedOut);
    // This comes too late.
    state.handle_play_event(PlayEvent::Measured(Some((1, Room::Enough))));
    let shown = sink.plays.lock().unwrap().last().unwrap().state.clone();
    assert_eq!(shown, asking(None, None));
    tokio::time::resume();
    state.perform_quit().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Answers that the player no longer waits for.
#[tokio::test]
async fn test_late_answer_asks_nothing() {
    for skipped_before_the_check in [true, false] {
        let (dir, sink, mut state) = state_of("late", |_| {}).await;
        let found = InternalEvent::UpdateCheckFinished {
            check_id: state.update_scheduler.in_flight[SLUG].id,
            slug: SLUG.into(),
            result: Ok(found_update()),
        };
        if skipped_before_the_check {
            state.handle_play_command(Skip).await;
            state.handle_internal(found).await;
        } else {
            state.handle_internal(found).await;
            state.handle_play_command(Skip).await;
        }
        let shown = sink.plays.lock().unwrap().clone();
        assert!(is_starting(&shown.last().unwrap().state));
        for late in [
            PlayEvent::Measured(Some((1, Room::Enough))),
            PlayEvent::TimedOut,
        ] {
            state.handle_internal(InternalEvent::Play(late)).await;
        }
        assert_eq!(*sink.plays.lock().unwrap(), shown);
        assert_eq!(starts_online(&state), Some(true));
        state.perform_quit().await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[tokio::test]
async fn test_game_starts_online_unless_the_player_said_otherwise() {
    enum By {
        Click(PlayCommand),
        Event(PlayEvent),
        Job(JobOutcome),
        Exit(i32),
    }
    let problem = |actions: &[PlayAction], retry| Step::Problem {
        problem: Problem {
            text: String::new(),
            actions: actions.to_vec(),
        },
        retry,
    };
    let asking = Step::Asking {
        size: None,
        room: None,
    };
    let in_place = false;
    let update_failed = problem(&[PlayWithoutUpdate], Retry::Update { in_place });
    let start_failed = |offline| problem(&[TryAgain, PlayOffline], Retry::Launch { offline });
    // `None` is the step that the row before it led to.
    let rows = [
        (
            "too slow",
            Some(Step::Checking(JoinSet::new())),
            By::Event(PlayEvent::TimedOut),
            Some(true),
        ),
        (
            "without update",
            Some(asking),
            By::Click(Action(PlayWithoutUpdate)),
            Some(true),
        ),
        (
            "failed update",
            Some(update_failed),
            By::Click(Action(PlayWithoutUpdate)),
            Some(true),
        ),
        (
            "cancelled sync",
            Some(Step::Syncing { in_place }),
            By::Click(CancelAndPlay),
            Some(true),
        ),
        (
            "cancelled update",
            Some(Step::Updating { in_place }),
            By::Job(JobOutcome::Cancelled),
            Some(true),
        ),
        (
            "again",
            Some(start_failed(false)),
            By::Click(Action(TryAgain)),
            Some(true),
        ),
        (
            "offline",
            Some(start_failed(false)),
            By::Click(Action(PlayOffline)),
            Some(false),
        ),
        ("closed early", None, By::Exit(4), None),
        (
            "offline again",
            None,
            By::Click(Action(TryAgain)),
            Some(false),
        ),
    ];

    let (dir, _, mut state) = state_of("online", |_| {}).await;
    let mut wrong = Vec::new();
    for (what, step, by, expected) in rows {
        state.running_games.clear();
        if let Some(step) = step {
            state.set_step(step);
        }
        match by {
            By::Click(command) => state.handle_play_command(command).await,
            By::Event(event) => state.handle_play_event(event),
            By::Job(outcome) => state.play_job_finished(&outcome).await,
            By::Exit(code) => state.play_exited(SLUG, &Ok(code), false),
        }
        let online = starts_online(&state);
        if online != expected {
            wrong.push((what, online));
        }
    }
    assert_eq!(wrong, []);
    state.perform_quit().await;
    let _ = std::fs::remove_dir_all(&dir);

    let no_check = |config: &mut AppConfig| config.updates.auto_check_updates = false;
    let (dir, _, mut state) = state_of("online_no_check", no_check).await;
    assert_eq!(starts_online(&state), Some(true));
    state.perform_quit().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_unfinished_update_waits_for_the_library() {
    let (dir, sink, mut state) = state_of("unfinished_sync", |_| {}).await;
    state.flow().unfinished = true;
    state.set_step(Step::Syncing { in_place: false });
    let shown = sink.plays.lock().unwrap().clone();
    let expected = PlayStateView::Updating {
        job: None,
        can_play: false,
    };
    assert_eq!(shown.last().unwrap().state, expected);
    state.handle_play_command(CancelAndPlay).await;
    assert_eq!(*sink.plays.lock().unwrap(), shown);
    assert_eq!(starts_online(&state), None);
    state.perform_quit().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_all_progress_of_the_update_is_shown() {
    let (dir, sink, mut state) = state_of("progress", |_| {}).await;
    let view = JobView::from_progress(
        SLUG.into(),
        None,
        TITLE.into(),
        JobKind::Update,
        &DownloadProgress::default(),
        0,
    );
    state.active_job = Some(ActiveJobHandle {
        id: 1,
        slug: SLUG.into(),
        gog_id: None,
        kind: JobKind::Update,
        cancel_tx: None,
        progress_rx: None,
        progress_task: tokio::spawn(async {}),
        join: tokio::spawn(async {}),
        latest_view: view.clone(),
    });
    state.set_step(Step::Updating { in_place: false });
    let view = JobView {
        bytes_label: "1 MB more".into(),
        ..view
    };
    let progress = InternalEvent::JobProgress {
        job_id: 1,
        view: view.clone(),
        update_snapshot: false,
    };
    state.handle_internal(progress).await;
    let shown = sink.plays.lock().unwrap().last().unwrap().state.clone();
    assert!(matches!(shown, PlayStateView::Updating { job: Some(job), .. } if job == view));
    state.active_job = None;
    state.perform_quit().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// Another game may be on a disk that has to start first.
#[tokio::test]
async fn test_only_the_folder_of_the_game_is_read() {
    let dirs = ["one_folder_a", "one_folder_b"].map(temp_dir);
    for dir in &dirs {
        save_install_record_atomic(dir, &old_record()).unwrap();
    }
    let edit = |config: &mut AppConfig| {
        let [game_dir, other_dir] = dirs.clone();
        config.games.get_mut(SLUG).unwrap().install_dir = Some(game_dir);
        let other = GameConfig {
            install_dir: Some(other_dir),
            ..sample_game("Other", Some(GAME), GameOs::Linux, "/none".into())
        };
        config.add_game("other".into(), other);
    };
    let (dir, _, mut state) = state_of("one_folder", edit).await;
    assert_eq!(state.local_builds.keys().collect::<Vec<_>>(), [SLUG]);
    state.perform_quit().await;
    for dir in dirs.iter().chain([&dir]) {
        let _ = std::fs::remove_dir_all(dir);
    }
}

#[tokio::test]
async fn test_update_question_has_the_size_and_the_free_space() {
    let mut rig = Rig::new("question", update()).await;
    rig.open();
    rig.asks().await;
    let expected = asking(Some(DOWNLOAD), Some(Room::Enough));
    assert_eq!(rig.states(), [PlayStateView::Checking, expected]);
    rig.close().await;

    let mut rig = Rig::new("no_size", update()).await;
    rig.gog.answer(LISTS, Answer::Fail);
    rig.open();
    assert_eq!(rig.asks().await, asking(None, None));
    rig.close().await;
}

#[tokio::test]
async fn test_little_space_asks_about_updating_in_place() {
    let mut rig = Rig::new("in_place", update_for_in_place()).await;
    rig.open();
    let PlayStateView::Asking { size, room, .. } = rig.asks().await else {
        unreachable!()
    };
    assert!(size.unwrap() > HUGE);
    assert!(matches!(room, Some(Room::OnlyInPlace { .. })));
    rig.send(Update);
    rig.nothing_happens().await;

    rig.gog.answer(CHUNKS, Answer::Hold);
    rig.send(UpdateInPlace);
    let locked = |s: &PlayStateView| matches!(s, PlayStateView::Updating { can_play: false, job: Some(job) } if !job.can_cancel);
    rig.wait_for("update that changes files", locked).await;
    let marker = rig.dir.join("game").join(MARKER);
    rig.waits_for("marked", || marker.exists()).await;
    rig.send(CancelAndPlay);
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(rig.starts(), 0);
    assert!(locked(&rig.state().unwrap()));
    rig.gog.answer(CHUNKS, Answer::Serve);
    rig.starts_game().await;
    assert_eq!(rig.installed(), NEW);
    rig.close().await;
}

#[tokio::test]
async fn test_too_little_space_for_either() {
    let mut rig = Rig::new("no_space", update_too_large()).await;
    rig.open();
    let PlayStateView::Asking { room, .. } = rig.asks().await else {
        unreachable!()
    };
    let Some(Room::TooLittle { required, .. }) = room else {
        panic!("{room:?}")
    };
    assert!(required > HUGE);
    rig.send(Update);
    rig.send(UpdateInPlace);
    rig.nothing_happens().await;

    // As if the player had made room.
    rig.gog.set_builds(update());
    rig.send(Action(TryAgain));
    let expected = asking(Some(DOWNLOAD), Some(Room::Enough));
    rig.wait_for("room", |s| *s == expected).await;
    // There is nothing to try again now.
    rig.send(Action(TryAgain));
    rig.nothing_happens().await;

    rig.gog.set_builds(update_too_large());
    rig.send(Action(PlayWithoutUpdate));
    rig.starts_game().await;
    assert_eq!(rig.installed(), OLD);
    rig.close().await;
}

/// The estimate does not know which files the update has already changed, so it can
/// offer what the update then refuses.
#[tokio::test]
async fn test_try_again_goes_on_with_an_unfinished_update() {
    let mut rig = Rig::unfinished("finish_space", update_too_large()).await;
    rig.open();
    let too_little = |s: &PlayStateView| {
        let PlayStateView::Unfinished { room, .. } = s else {
            return false;
        };
        matches!(room, Some(Room::TooLittle { required, .. }) if *required > HUGE)
    };
    assert!(too_little(&rig.asks_to_finish().await));

    rig.send(Action(TryAgain));
    rig.updates().await;
    rig.wait_for("question about space", too_little).await;
    assert_eq!((rig.installed(), rig.starts()), (OLD.map(String::from), 0));

    // As if the player had made room.
    rig.gog.set_builds(update());
    rig.send(Action(TryAgain));
    rig.starts_game().await;
    assert_eq!(rig.installed(), NEW);
    rig.close().await;
}

/// What changes the game's files for good has its own question.
#[tokio::test]
async fn test_try_again_does_not_update_in_place_unasked() {
    let mut rig = Rig::unfinished("finish_in_place", update_too_large()).await;
    rig.open();
    rig.asks_to_finish().await;
    rig.gog.set_builds(update_for_in_place());
    rig.send(Action(TryAgain));
    let in_place = |s: &PlayStateView| {
        let PlayStateView::Unfinished { room, .. } = s else {
            return false;
        };
        matches!(room, Some(Room::OnlyInPlace { .. }))
    };
    rig.wait_for("question about updating in place", in_place)
        .await;
    rig.nothing_happens().await;
    assert_eq!(rig.gog.requests(CHUNKS), 0);
    assert_eq!(rig.installed(), OLD);
    rig.close().await;
}

#[tokio::test]
async fn test_space_found_short_after_the_question() {
    for unfinished in [false, true] {
        for (builds, only_in_place) in [(update_for_in_place(), true), (update_too_large(), false)]
        {
            let mut rig = if unfinished {
                Rig::unfinished("short_later", builds).await
            } else {
                Rig::new("short_later", builds).await
            };
            rig.gog.answer(LISTS, Answer::Fail);
            rig.open();
            let question = if unfinished {
                rig.asks_to_finish().await
            } else {
                rig.asks().await
            };
            let room_of = |state: &PlayStateView| match state {
                PlayStateView::Asking { size, room, .. } if !unfinished => Some((*size, *room)),
                PlayStateView::Unfinished { size, room } if unfinished => Some((*size, *room)),
                _ => None,
            };
            assert_eq!(room_of(&question), Some((None, None)));

            rig.gog.answer(LISTS, Answer::Serve);
            rig.send(Update);
            let has_room = |s: &PlayStateView| room_of(s).is_some_and(|(_, room)| room.is_some());
            let question = rig.wait_for("question about space", has_room).await;
            let (size, room) = room_of(&question).unwrap();
            if only_in_place {
                assert!(size.unwrap() > HUGE);
                assert!(matches!(room, Some(Room::OnlyInPlace { .. })));
            } else {
                assert!(matches!(room, Some(Room::TooLittle { required, .. }) if required > HUGE));
            }
            assert_eq!(rig.installed(), OLD);
            assert!(!rig.has_problems());
            rig.close().await;
        }
    }
}

#[tokio::test]
async fn test_nothing_is_updated_without_an_answer() {
    let mut asked = Rig::new("no_answer", update()).await;
    let mut unfinished = Rig::unfinished("no_answer_unfinished", update()).await;
    asked.open();
    unfinished.open();
    asked.asks().await;
    unfinished.asks_to_finish().await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    for rig in [asked, unfinished] {
        assert_eq!(
            rig.gog.requests("secure_link") + rig.gog.requests(CHUNKS),
            0
        );
        assert_eq!((rig.installed(), rig.starts()), (OLD.map(String::from), 0));
        assert!(!rig.dir.join("game/.nebula-update").exists());
        rig.close().await;
    }
}

#[tokio::test]
async fn test_update_then_play() {
    let mut rig = Rig::new("update", update()).await;
    rig.open();
    rig.asks().await;
    rig.send(Update);
    assert!(rig.updates().await);
    rig.starts_game().await;
    assert_eq!(rig.installed(), NEW);
    assert!(!rig.has_problems());
    rig.close().await;
}

#[tokio::test]
async fn test_play_without_update() {
    let mut rig = Rig::new("without", update()).await;
    rig.open();
    rig.asks().await;
    // These belong to other states.
    for command in [Skip, CancelAndPlay, UpdateInPlace, Action(PlayOffline)] {
        rig.send(command);
    }
    rig.nothing_happens().await;
    rig.send(Action(PlayWithoutUpdate));
    rig.starts_game().await;
    assert_eq!(
        (rig.installed(), rig.gog.requests(CHUNKS)),
        (OLD.map(String::from), 0)
    );
    rig.close().await;
}

#[tokio::test]
async fn test_cancel_and_play_starts_the_installed_version() {
    // While the library is synced, the build is looked up, and pieces are loaded.
    for (tag, request) in [("sync", LIBRARY), ("lookup", BUILDS), ("download", CHUNKS)] {
        let mut rig = Rig::new(tag, update()).await;
        if request == LIBRARY {
            std::fs::remove_file(library_cache_path(&rig.dir)).unwrap();
        }
        rig.open();
        rig.asks().await;
        let before = rig.gog.requests(request);
        rig.gog.answer(request, Answer::Hold);
        rig.send(Update);
        rig.waits_for(tag, || rig.gog.requests(request) > before)
            .await;
        assert!(rig.updates().await, "{tag}");
        rig.send(CancelAndPlay);
        rig.starts_game().await;
        assert_eq!(rig.installed(), OLD, "{tag}");
        assert!(!rig.has_problems(), "{tag}");
        rig.close().await;
    }
}

#[tokio::test]
async fn test_unfinished_update_cannot_be_cancelled_into_playing() {
    let mut rig = Rig::unfinished("finish", update()).await;
    rig.open();
    let expected = PlayStateView::Unfinished {
        size: Some(DOWNLOAD),
        room: Some(Room::Enough),
    };
    assert_eq!(rig.asks_to_finish().await, expected);
    rig.gog.answer(CHUNKS, Answer::Hold);
    rig.send(Update);
    assert!(!rig.updates().await);
    rig.waits_for("downloading", || rig.gog.requests(CHUNKS) > 0)
        .await;
    rig.send(CancelAndPlay);
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(!rig.updates().await);
    assert_eq!(rig.starts(), 0);
    rig.close().await;

    let mut rig = Rig::unfinished("finish_done", update()).await;
    rig.open();
    rig.asks_to_finish().await;
    rig.send(Update);
    rig.starts_game().await;
    assert_eq!(rig.installed(), NEW);
    rig.close().await;
}

#[tokio::test]
async fn test_check_does_not_wait_for_the_sign_in() {
    let mut rig = Rig::new("slow_sign_in", update()).await;
    rig.sign_in_expired();
    rig.gog.answer(SIGN_IN, Answer::Hold);
    rig.open();
    rig.asks().await;
    // Quitting waits for the refresh of the sign-in.
    drop(rig.commands.take());
    let _ = std::fs::remove_dir_all(&rig.dir);
}

#[tokio::test]
async fn test_update_syncs_a_missing_library_first() {
    let mut rig = Rig::new("no_library", update()).await;
    std::fs::remove_file(library_cache_path(&rig.dir)).unwrap();
    rig.open();
    assert_eq!(rig.asks().await, asking(None, None));
    assert_eq!(rig.gog.requests(LIBRARY), 0);
    rig.send(Update);
    rig.starts_game().await;
    assert_eq!(
        (rig.installed(), rig.gog.requests(LIBRARY)),
        (NEW.map(String::from), 1)
    );
    rig.close().await;
}

#[tokio::test]
async fn test_update_waits_for_a_sync_that_already_runs() {
    let mut rig = Rig::new("other_library", update()).await;
    // It is replaced at once, because somebody else is signed in now.
    rig.save_library("222", &[]);
    rig.gog.answer(LIBRARY, Answer::Hold);
    rig.open();
    rig.asks().await;
    rig.waits_for("synced", || rig.gog.requests(LIBRARY) == 1)
        .await;
    rig.send(Update);
    assert!(rig.updates().await);
    rig.gog.answer(LIBRARY, Answer::Serve);
    rig.starts_game().await;
    assert_eq!(
        (rig.installed(), rig.gog.requests(LIBRARY)),
        (NEW.map(String::from), 1)
    );
    assert!(!rig.has_problems());
    rig.close().await;
}

#[tokio::test]
async fn test_update_problems_before_the_job() {
    // The library cannot be loaded.
    let mut rig = Rig::new("sync_fails", update()).await;
    std::fs::remove_file(library_cache_path(&rig.dir)).unwrap();
    rig.gog.answer(LIBRARY, Answer::Fail);
    rig.open();
    rig.asks().await;
    rig.send(Update);
    let (text, actions) = rig.has_problem().await;
    assert!(text.starts_with("The update failed: "), "{text}");
    assert_eq!(actions, [TryAgain, PlayWithoutUpdate]);
    rig.gog.answer(LIBRARY, Answer::Serve);
    rig.send(Action(TryAgain));
    rig.starts_game().await;
    assert_eq!(rig.installed(), NEW);
    rig.close().await;

    // Nobody is signed in, or no longer.
    for signed_in_at_first in [false, true] {
        let mut rig = Rig::new("sync_signed_out", update()).await;
        std::fs::remove_file(library_cache_path(&rig.dir)).unwrap();
        let sign_in = rig.dir.join("auth.json");
        if !signed_in_at_first {
            std::fs::remove_file(&sign_in).unwrap();
        }
        rig.open();
        rig.asks().await;
        if signed_in_at_first {
            std::fs::remove_file(&sign_in).unwrap();
        }
        rig.send(Update);
        let (text, actions) = rig.has_problem().await;
        assert_eq!(text, "Sign in to GOG to update Stub Game.");
        assert_eq!(actions, [OpenNebula, PlayWithoutUpdate]);
        rig.close().await;
    }

    let mut rig = Rig::new("not_owned", update()).await;
    rig.save_library("111", &[5]);
    rig.open();
    rig.asks().await;
    rig.send(Update);
    let (text, _) = rig.has_problem().await;
    assert_eq!(text, "Stub Game isn't in your GOG library.");
    rig.close().await;
}

#[tokio::test]
async fn test_unfinished_update_cannot_be_skipped() {
    let mut silent = Rig::unfinished("unfinished_silent", update()).await;
    silent.gog.answer("/", Answer::Hold);
    silent.open_with(Duration::from_millis(100), silent.gog.services());
    let mut turned_off = Rig::unfinished("unfinished_off", update()).await;
    turned_off.edit_config(|config| config.updates.auto_check_updates = false);
    turned_off.open();
    let mut impatient = Rig::unfinished("unfinished_skip", update()).await;
    impatient.gog.answer("/", Answer::Hold);
    impatient.open();
    impatient.send(Skip);
    for rig in [silent, turned_off, impatient] {
        rig.asks_to_finish().await;
        rig.send(Skip);
        rig.send(Action(PlayWithoutUpdate));
        rig.nothing_happens().await;
        assert_eq!(rig.starts(), 0);
        rig.close().await;
    }
}

#[tokio::test]
async fn test_failed_update_offers_play_only_if_no_file_changed() {
    let mut rig = Rig::new("fails_early", update()).await;
    rig.gog.answer(CHUNKS, Answer::Fail);
    rig.open();
    rig.asks().await;
    rig.send(Update);
    let (text, actions) = rig.has_problem().await;
    assert!(text.starts_with("The update failed: "), "{text}");
    assert_eq!(actions, [TryAgain, PlayWithoutUpdate]);
    rig.send(Action(PlayWithoutUpdate));
    rig.starts_game().await;
    assert_eq!(rig.installed(), OLD);
    rig.close().await;

    let mut rig = Rig::new("fails_late", update_for_in_place()).await;
    rig.gog.answer(CHUNKS, Answer::Fail);
    rig.open();
    rig.asks().await;
    rig.send(UpdateInPlace);
    let (_, actions) = rig.has_problem().await;
    assert_eq!(actions, [TryAgain]);
    rig.send(Action(PlayWithoutUpdate));
    rig.nothing_happens().await;
    // The player agreed to this way before.
    rig.gog.answer(CHUNKS, Answer::Serve);
    rig.send(Action(TryAgain));
    rig.starts_game().await;
    assert_eq!(rig.installed(), NEW);
    rig.close().await;
}

#[tokio::test]
async fn test_second_click_reports_the_running_game() {
    let mut first = Rig::new("second_click", vec![old_build()]).await;
    first.open();
    first.starts_game().await;
    let mut second = first.second();
    second.open();
    let expected = "Stub Game is running or being updated.".to_string();
    assert_eq!(second.has_problem().await, (expected, vec![]));
    assert_eq!(first.starts(), 1);
    assert!(!*first.sink.quit_ready.lock().unwrap());
    let quit = UiCommand::RequestQuit { force_stop: true };
    second.commands.as_ref().unwrap().send(quit).unwrap();
    second.quits().await;
    assert!(!*first.sink.quit_ready.lock().unwrap());
    first.close().await;

    // Also if there is an update, about which the first window has asked.
    let mut first = Rig::new("second_click_update", update()).await;
    first.open();
    first.asks().await;
    first.send(Action(PlayWithoutUpdate));
    first.starts_game().await;
    let checks = first.gog.requests(BUILDS);
    let mut second = first.second();
    second.open();
    let not_checking = |s: &PlayStateView| *s != PlayStateView::Checking;
    let shown = second.wait_for("answer", not_checking).await;
    let expected = PlayStateView::Problem {
        text: "Stub Game is running or being updated.".into(),
        actions: vec![],
    };
    assert_eq!(shown, expected);
    assert_eq!(first.gog.requests(BUILDS), checks);
    let quit = UiCommand::RequestQuit { force_stop: true };
    second.commands.as_ref().unwrap().send(quit).unwrap();
    second.quits().await;
    first.close().await;
}

#[tokio::test]
async fn test_sign_in_lost_while_the_window_asks() {
    let mut rig = Rig::new("signed_out_later", update()).await;
    rig.open();
    rig.asks().await;
    std::fs::remove_file(rig.dir.join("auth.json")).unwrap();
    rig.send(Action(PlayWithoutUpdate));
    let expected = "Sign in to GOG to play online.".to_string();
    assert_eq!(
        rig.has_problem().await,
        (expected, vec![PlayOffline, OpenNebula])
    );
    rig.close().await;
}

/// Another program began an update after this one had looked.
#[tokio::test]
async fn test_update_cut_off_meanwhile_has_to_be_finished() {
    let mut rig = Rig::new("cut_off_meanwhile", update()).await;
    rig.open();
    rig.asks().await;
    std::fs::write(rig.dir.join("game").join(MARKER), "").unwrap();
    rig.send(Action(PlayWithoutUpdate));
    rig.asks_to_finish().await;
    assert_eq!(rig.starts(), 0);
    rig.close().await;
}

#[tokio::test]
async fn test_expired_sign_in_without_network_offers_offline() {
    let mut rig = Rig::new("offline", vec![old_build()]).await;
    rig.sign_in_expired();
    let services = crate::worker::tests::services_nowhere();
    rig.open_with(NO_LIMIT, services);
    let expected = "GOG cannot be reached.".to_string();
    assert_eq!(
        rig.has_problem().await,
        (expected, vec![TryAgain, PlayOffline])
    );
    rig.send(Action(PlayOffline));
    rig.starts_game().await;
    rig.close().await;
}

#[tokio::test]
async fn test_game_error_after_start_shows_nothing() {
    let mut rig = Rig::new("exit_code", vec![old_build()]).await;
    std::fs::remove_file(rig.dir.join("auth.json")).unwrap();
    rig.open();
    let (text, actions) = rig.has_problem().await;
    assert_eq!(text, "Sign in to GOG to play online.");
    assert_eq!(actions, [PlayOffline, OpenNebula]);
    rig.send(Action(PlayOffline));
    rig.wait_for("running", |s| *s == PlayStateView::Running)
        .await;
    rig.end_game(3);
    rig.quits().await;
    assert_eq!(rig.state(), Some(PlayStateView::Running));
    rig.close().await;
}

#[tokio::test]
async fn test_game_that_closes_before_it_started_is_a_problem() {
    let mut rig = Rig::new("early_exit", vec![old_build()]).await;
    rig.end_game(4);
    rig.open();
    let expected = "Stub Game closed before it started (code 4).".to_string();
    assert_eq!(
        rig.has_problem().await,
        (expected, vec![TryAgain, OpenNebula])
    );
    std::fs::remove_file(rig.dir.join("exit-code")).unwrap();
    rig.send(Action(TryAgain));
    rig.waits_for("started again", || rig.starts() == 2).await;
    rig.close().await;
}

/// The player may have followed the advice and changed them in the main window.
#[tokio::test]
async fn test_try_again_uses_the_present_settings() {
    let closed = "Stub Game closed before it started (code 4).";
    let unreadable = "The settings of GoG-Nebula could not be read.";
    let says = |wanted: &'static str| move |s: &PlayStateView| matches!(s, PlayStateView::Problem { text, .. } if text == wanted);
    let mut rig = Rig::new("new_settings", vec![old_build()]).await;
    rig.end_game(4);
    rig.open();
    rig.wait_for("problem", says(closed)).await;
    std::fs::remove_file(rig.dir.join("exit-code")).unwrap();
    std::fs::write(config_file_path(&rig.dir), "games = 3").unwrap();
    rig.send(Action(TryAgain));
    rig.wait_for("problem with the settings", says(unreadable))
        .await;
    rig.close().await;

    let mut rig = Rig::new("other_program", vec![old_build()]).await;
    rig.end_game(4);
    rig.open();
    rig.wait_for("problem", says(closed)).await;
    std::fs::remove_file(rig.dir.join("exit-code")).unwrap();
    let other = rig.dir.join("other.sh");
    write_program(&other, &GAME_SCRIPT.replace("echo started", "echo other"));
    rig.edit_config(|config| config.games.get_mut(SLUG).unwrap().exe = other.clone());
    rig.send(Action(TryAgain));
    rig.waits_for("started again", || rig.starts() == 2).await;
    let starts = std::fs::read_to_string(rig.dir.join("starts")).unwrap();
    assert_eq!(starts, "started\nother\n");
    rig.close().await;
}

#[tokio::test]
async fn test_game_or_settings_that_cannot_be_read() {
    let mut rig = Rig::new("removed", update()).await;
    rig.edit_config(|config| config.games.clear());
    rig.open();
    let expected = "This game is no longer in GoG-Nebula.".to_string();
    assert_eq!(rig.has_problem().await, (expected, vec![OpenNebula]));
    assert_eq!(rig.sink.plays.lock().unwrap()[0].title, "GoG-Nebula");
    rig.close().await;

    let mut rig = Rig::new("no_files", vec![old_build()]).await;
    std::fs::remove_file(rig.dir.join("game.sh")).unwrap();
    rig.open();
    let expected = "The files of Stub Game were not found.".to_string();
    assert_eq!(rig.has_problem().await, (expected, vec![OpenNebula]));
    rig.close().await;

    let mut rig = Rig::new("bad_settings", update()).await;
    std::fs::write(config_file_path(&rig.dir), "games = 3").unwrap();
    rig.open();
    let expected = "The settings of GoG-Nebula could not be read.".to_string();
    assert_eq!(rig.has_problem().await, (expected, vec![OpenNebula]));
    assert_eq!(rig.gog.all_requests(), Vec::<String>::new());
    rig.close().await;
}

#[tokio::test]
async fn test_main_window_opens_with_the_same_settings() {
    let mut rig = Rig::new("open_main", update()).await;
    rig.edit_config(|config| config.games.clear());
    let program = rig.dir.join("nebula");
    write_program(
        &program,
        "#!/bin/sh\necho \"$@\" > \"$0.new\"\nmv \"$0.new\" \"$0.args\"\n",
    );
    let services = WorkerServices {
        program: Some(program),
        ..rig.gog.services()
    };
    rig.open_with(NO_LIMIT, services);
    rig.has_problem().await;
    rig.send(Action(OpenNebula));
    rig.quits().await;
    let args = rig.dir.join("nebula.args");
    rig.waits_for("opened", || args.exists()).await;
    let expected = format!("--config-dir {}\n", rig.dir.display());
    assert_eq!(std::fs::read_to_string(args).unwrap(), expected);
    rig.close().await;

    // Without a program nothing opens, and the other ways out remain.
    let mut rig = Rig::new("open_nothing", vec![old_build()]).await;
    std::fs::remove_file(rig.dir.join("auth.json")).unwrap();
    rig.open();
    rig.has_problem().await;
    rig.send(Action(OpenNebula));
    let failed = "GoG-Nebula could not be opened.";
    rig.wait_for(
        "reason",
        |s| matches!(s, PlayStateView::Problem { text, .. } if text == failed),
    )
    .await;
    assert_eq!(rig.has_problem().await.1, [PlayOffline, OpenNebula]);
    rig.send(Action(PlayOffline));
    rig.starts_game().await;
    rig.close().await;
}

#[tokio::test]
async fn test_play_mode_does_only_its_game() {
    let mut rig = Rig::new("only_one", vec![old_build()]).await;
    rig.edit_config(|config| {
        let other = sample_game("Other", Some("99"), GameOs::Windows, "/none.exe".into());
        config.add_game("other".into(), other);
    });
    let (commands, received) = mpsc::unbounded_channel();
    // Requests for Proton would show up there, too.
    let services = WorkerServices {
        proton_client: nebula_core::proton::ProtonClient::with_api_url(rig.gog.base.clone())
            .unwrap(),
        ..rig.gog.services()
    };
    tokio::spawn(run_worker_loop_with_shutdown(
        rig.dir.clone(),
        rig.dir.join("cache"),
        rig.sink.clone(),
        received,
        services,
        Duration::from_millis(50),
        std::future::pending(),
    ));
    let init = UiCommand::InitPlay {
        slug: SLUG.into(),
        check_limit: NO_LIMIT,
    };
    commands.send(init).unwrap();
    rig.commands = Some(commands);
    rig.starts_game().await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let requests = rig.gog.all_requests();
    assert_eq!(requests, [format!("/products/{GAME}/os/linux/builds")]);
    let sink = &rig.sink;
    assert!(sink.covers.lock().unwrap().is_empty());
    assert!(sink.proton.lock().unwrap().is_empty());
    assert!(sink.snapshots.lock().unwrap().is_empty());
    rig.close().await;
}
