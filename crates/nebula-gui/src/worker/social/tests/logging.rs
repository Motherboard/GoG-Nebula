//! What a debug log says about invites and joins.

use super::joins::newer;
use super::*;

#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Log {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().write(bytes)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Log {
    /// Everything that is logged on this thread until the second value is dropped.
    fn capture() -> (Self, impl Sized) {
        let log = Self::default();
        let writer = log.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::DEBUG)
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish();
        let guard = tracing::subscriber::set_default(subscriber);
        // With a single subscriber, tracing turns off a log line for good if a test
        // on another thread, which has no subscriber, happens to reach it first.
        let second = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
        (log, (guard, second))
    }

    fn text(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
    }
}

#[tokio::test]
async fn test_debug_log_follows_an_invite_and_a_join_without_private_data() {
    let (log, _capturing) = Log::capture();

    let (mut rig, mut game) = Rig::with_lobby("logging").await;
    game.click_invite("our-code").await;
    rig.until("the new lobby", |r| {
        let lobby = r.state.running_games["g1"].lobby.as_ref();
        lobby.is_some_and(|l| l.connection_string.expose() == "our-code")
    })
    .await;
    rig.invite_bob().await;
    rig.invited().await;
    let key = rig.invite(newer(1, "their-code")).await;
    rig.command(SocialCommand::JoinInvite(key)).await;
    assert_eq!(game.next_join().await, "their-code");
    rig.until("the answer", |_| log.text().contains("the join ended"))
        .await;

    let text = log.text();
    let mut rest = text.as_str();
    for step in [
        "told the game that an overlay is ready",
        "connected a game to friends slug=\"g1\"",
        "a game signed in slug=\"g1\"",
        "the game asks which friends to invite",
        "a game opened a lobby slug=\"g1\"",
        "switching to the Friends tab",
        "inviting a friend",
        "GOG answered to our invite ok=true",
        "showing a banner is_error=false",
        "a game invite came source=Push",
        "clicked to join a friend action=Join",
        "telling the game to join slug=\"g1\"",
        "wrote a join to the game connections=1 written=1",
        "the join ended slug=\"g1\" delivered=true",
    ] {
        let at = rest.find(step);
        let at = at.unwrap_or_else(|| panic!("no {step:?} in order in:\n{text}"));
        rest = &rest[at + step.len()..];
    }
    for private in ["Bob", "our-code", "their-code"] {
        assert!(!text.contains(private), "{private} is in:\n{text}");
    }
}

#[tokio::test]
async fn test_debug_log_does_not_tell_unusual_launch_options() {
    let (log, _capturing) = Log::capture();
    let mut rig = Rig::new("logging_held").await;
    rig.install_writing_args();
    let key = rig.invite(newer(1, "-logFile /secret/file")).await;
    rig.command(SocialCommand::JoinInvite(key)).await;
    let held = rig.view().held_launch.expect("a question");
    rig.command(SocialCommand::LaunchHeld(held.key)).await;
    assert_eq!(rig.args().await, "-logFile\n/secret/file\n");

    let text = log.text();
    for step in [
        "asking about unusual launch options slug=\"g1\"",
        "the launch options were accepted slug=\"g1\"",
        "passing a friend's session to the game",
    ] {
        assert!(text.contains(step), "no {step:?} in:\n{text}");
    }
    for private in ["Bob", "logFile", "secret"] {
        assert!(!text.contains(private), "{private} is in:\n{text}");
    }
}
