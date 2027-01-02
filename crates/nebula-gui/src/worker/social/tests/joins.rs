//! Game invites, and joining a friend's game.

use std::os::unix::fs::PermissionsExt;
use std::sync::atomic::Ordering::Relaxed;

use nebula_core::auth::current_unix_secs;
use nebula_core::comm::framing::{read_frame, write_frame};
use nebula_core::config::GameOs;
use nebula_core::proto::{comm_service, overlay, pb};
use nebula_core::social::invites::{GameInvite, InviteKey, InviteSource};
use prost::Message;
use tokio::net::TcpStream;
use tokio::sync::oneshot;

use super::*;
use crate::join_state::ActionView;
use crate::social_state::{HeldLaunchView, InviteView};
use crate::state::{sample_game, sample_job, GameKey, GameTab, JobKind};
use crate::worker::jobs::JobOutcome;
use crate::worker::tests::active_job;

/// What Baldur's Gate 3 calls a lobby.
const LOBBY: &str = "109775243012345678";
/// What no game calls one.
const UNUSUAL: &str = r"-logFile Z:\home\you\.bashrc";

/// Bob's invite to the game `900`, sent `age` seconds ago.
fn invite_from_bob(age: u64) -> GameInvite {
    GameInvite {
        sender_id: "2".into(),
        sender_username: "Bob".into(),
        client_id: "555".into(),
        connection_string: LOBBY.to_string().into(),
        game_id: Some("900".into()),
        game_title: Some("Songs of Conquest".into()),
        published_at: Some(current_unix_secs() - age),
    }
}

pub(super) fn newer(age: u64, code: &str) -> GameInvite {
    GameInvite {
        connection_string: code.to_string().into(),
        ..invite_from_bob(age)
    }
}

/// GOG's inbox with one invite from `sender`, called Cleo.
fn in_inbox(sender: &str, sent_at: &str) -> String {
    let payload = format!(
        r#"{{\"key\":\"gameInvitation\",\"data\":{{\"sender_id\":\"{sender}\",\"sender_username\":\"Cleo\",\"client_id\":\"555\",\"connection_string\":\"x\",\"publish_date\":\"{sent_at}\"}}}}"#
    );
    format!(r#"{{"items":[{{"consumed":false,"payload":"{payload}"}}]}}"#)
}

/// A game that is signed in to our comm server.
pub(super) struct Game {
    stream: TcpStream,
    _stop: oneshot::Sender<()>,
}

impl Game {
    /// The player clicks invite in a lobby with this code.
    pub(super) async fn click_invite(&mut self, code: &str) {
        let request = overlay::ShowInvitationDialog {
            connection_string: Some(code.into()),
        }
        .encode_to_vec();
        let header = pb::Header {
            sort: 6,
            r#type: 2,
            size: Some(request.len() as u32),
            ..Default::default()
        };
        write_frame(&mut self.stream, &header, &request)
            .await
            .unwrap();
    }

    /// The invite code of the next join it is told about.
    pub(super) async fn next_join(&mut self) -> String {
        loop {
            let frame = tokio::time::timeout(Duration::from_secs(10), read_frame(&mut self.stream));
            let frame = frame.await.expect("a join in time").unwrap().unwrap();
            if (frame.header.sort, frame.header.r#type) == (6, 3) {
                let join = overlay::GameJoinRequestNotification::decode(&frame.payload[..]);
                return join.unwrap().connection_string.unwrap();
            }
        }
    }
}

impl Rig {
    pub(super) async fn invite(&mut self, invite: GameInvite) -> InviteKey {
        self.live(ParsedTopicEvent::GameInviteReceived(Box::new(invite)))
            .await;
        self.shown_invite().expect("an invite").key
    }

    fn shown_invite(&self) -> Option<InviteView> {
        self.view().invite
    }

    /// Label and hint of the button, and whether it can be clicked.
    fn button(&self) -> (String, String, bool) {
        let ActionView {
            label,
            hint,
            enabled,
        } = self.shown_invite().expect("an invite").join;
        (label.into(), hint.into(), enabled)
    }

    /// Bob's status shows an open session with the code `connect`.
    async fn bob_opens(&mut self, connect: &str) {
        let status = format!(
            r#"{{"items":[{{"user_id":"2","client_id":"555","game_id":"900","data":{{"connect":"{connect}"}}}}]}}"#
        );
        self.site.answer(STATUSES, "200 OK", &status);
        self.command(SocialCommand::Refresh).await;
        self.loaded().await;
    }

    /// Installs Bob's game as `g1`.
    fn install(&mut self) {
        let exe = self.dir.join("game.sh");
        std::fs::write(&exe, "#!/bin/sh\n").unwrap();
        let game = sample_game("Game One", Some("900"), GameOs::Linux, exe);
        self.state.config.runner.performance_mode = false;
        self.state.config.add_game("g1".into(), game);
    }

    /// `g1` runs, but has not connected.
    pub(super) fn run(&mut self) {
        self.install();
        let game = running_game(Some("111"), self.state.social_generation);
        self.state.running_games.insert("g1".into(), game);
    }

    /// Lets the launch that just began end before it does anything.
    fn stop_real_launch(&mut self) {
        self.state.running_games["g1"].join.abort();
    }

    /// `g1` connects and signs in, as a real game does.
    pub(super) async fn sign_in(&mut self) -> Game {
        let token = r#"{"access_token":"a","refresh_token":"r","expires_in":3600,"user_id":"111","session_id":"1","scope":"","token_type":"bearer"}"#;
        self.site.answer("GET /token", "200 OK", token);
        let base = self.base.clone();
        let auth_client = AuthClient::with_base_urls(base.clone(), base).unwrap();
        let tokens = tokens_of("111", "alice");
        let server = CommServer::bind("127.0.0.1:0".parse().unwrap(), auth_client, tokens, None)
            .await
            .unwrap();
        self.state.game_ready_hook("g1")(server.handle());
        let addr = server.local_addr();
        let (stop, stopped) = oneshot::channel::<()>();
        tokio::spawn(server.run_until(async move {
            let _ = stopped.await;
        }));

        let mut stream = TcpStream::connect(addr).await.unwrap();
        let request = comm_service::AuthInfoRequest {
            client_id: Some("555".into()),
            client_secret: Some("sec".into()),
            ..Default::default()
        }
        .encode_to_vec();
        let header = pb::Header {
            sort: 1,
            r#type: 3,
            size: Some(request.len() as u32),
            oseq: Some(1),
            ..Default::default()
        };
        write_frame(&mut stream, &header, &request).await.unwrap();
        let overlay = read_frame(&mut stream).await.unwrap().unwrap();
        assert_eq!((overlay.header.sort, overlay.header.r#type), (1, 58));
        let answer = read_frame(&mut stream).await.unwrap().unwrap();
        assert_eq!(answer.header.code, Some(200));
        Game {
            stream,
            _stop: stop,
        }
    }

    pub(super) async fn exit(&mut self, slug: &str) {
        self.state
            .handle_internal(InternalEvent::GameExited {
                slug: slug.into(),
                result: Ok(0),
                was_running: true,
            })
            .await;
    }
}

#[tokio::test]
async fn test_invite_is_shown_and_announced_once() {
    let mut rig = Rig::new("invite_shown").await;
    rig.site.incoming(&[]);
    rig.command(SocialCommand::Refresh).await;
    rig.loaded().await;
    assert!(!rig.view().has_attention);
    let invite = invite_from_bob(1);
    rig.invite(invite.clone()).await;
    rig.invite(invite).await;
    let shown = rig.shown_invite().unwrap();
    assert_eq!((&*shown.from, &*shown.game), ("Bob", "Songs of Conquest"));
    assert_eq!(shown.more, 0);
    assert!(rig.view().has_attention);
    assert_eq!(
        *rig.shown.0.lock().unwrap(),
        ["Bob invites you to play Songs of Conquest"]
    );

    rig.state.config.social.desktop_notifications = false;
    let mut other = invite_from_bob(0);
    other.sender_id = "3".into();
    other.game_title = None;
    other.game_id = None;
    rig.invite(other).await;
    let shown = rig.shown_invite().unwrap();
    assert_eq!((shown.more, &*shown.game), (1, "Multiplayer Game"));
    assert_eq!(rig.shown.0.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn test_missed_invite_is_read_from_the_inbox() {
    let mut rig = Rig::new("invite_inbox").await;
    // Far in the future, so that the test does not depend on the time.
    let body = in_inbox("3", "2099-01-01T00:00:00+00:00");
    rig.site.answer(INBOX, "200 OK", &body);
    rig.event(SocialEvent::Live(PusherEvent::Connected)).await;
    rig.until("the invite", |r| r.shown_invite().is_some())
        .await;
    assert_eq!(rig.shown_invite().unwrap().from, "Cleo");
    rig.loaded().await;

    // An inbox that fails holds up nothing else.
    rig.site.answer(INBOX, "500 Internal Server Error", "");
    rig.site.friends(&[("2", "Bob")]);
    rig.command(SocialCommand::Refresh).await;
    rig.loaded().await;
    assert_eq!(rig.friends().len(), 1);
    assert!(rig.shown_invite().is_some());
    assert_eq!(rig.view().problem, "", "nothing about friends is old");

    // Only the inbox is asked again.
    let count = |r: &Rig| (r.site.count(INBOX), r.site.count(FRIENDS));
    let missed = |r: &Rig| r.state.social_runtime.as_ref().unwrap().inbox_missed;
    rig.until("the failure", missed).await;
    rig.site
        .answer(INBOX, "200 OK", &in_inbox("2", "2099-01-02T00:00:00+00:00"));
    let before = count(&rig);
    for _ in 0..2 {
        rig.event(SocialEvent::Tick).await;
    }
    rig.until("a second invite", |r| r.shown_invite().unwrap().more == 1)
        .await;
    assert_eq!(count(&rig), (before.0 + 1, before.1));
}

#[tokio::test]
async fn test_inbox_that_never_answers_holds_up_no_refresh() {
    let mut rig = Rig::new("inbox_hangs").await;
    rig.site.held.send_replace(Some(INBOX));
    rig.command(SocialCommand::Refresh).await;
    rig.loaded().await;
}

#[tokio::test]
async fn test_inbox_is_read_when_everything_else_fails() {
    let mut rig = Rig::new("inbox_alone").await;
    for part in [FRIENDS, INCOMING, OUTGOING, STATUSES] {
        rig.site.answer(part, "503 Service Unavailable", "");
    }
    let body = in_inbox("3", "2099-01-01T00:00:00+00:00");
    rig.site.answer(INBOX, "200 OK", &body);
    rig.command(SocialCommand::Refresh).await;
    rig.until("the invite", |r| r.shown_invite().is_some())
        .await;
    assert_eq!(rig.shown_invite().unwrap().from, "Cleo");
}

#[tokio::test]
async fn test_old_invite_disappears_by_itself() {
    let mut rig = Rig::new("invite_expires").await;
    let runtime = rig.state.social_runtime.as_mut().unwrap();
    let long_ago = current_unix_secs() - 3600;
    let new = runtime
        .invites
        .observe(invite_from_bob(3600), InviteSource::Push, long_ago);
    assert!(new.is_some());
    rig.state.push_social();
    assert!(rig.shown_invite().is_some());
    // Also when there is nothing to fetch.
    rig.event(SocialEvent::Live(PusherEvent::Connected)).await;
    rig.loaded().await;
    rig.event(SocialEvent::Tick).await;
    assert_eq!(rig.shown_invite(), None);
}

/// Nobody tells us whether the game joins: one that still loads does not.
#[tokio::test]
async fn test_join_a_running_game_once_it_has_signed_in() {
    let mut rig = Rig::new("join_running").await;
    rig.run();
    let key = rig.invite(invite_from_bob(1)).await;
    let too_early = "The game is not connected to GOG yet";
    assert_eq!(rig.button(), ("Join Game".into(), too_early.into(), false));
    let mut game = rig.sign_in().await;
    rig.until("the sign-in", |r| r.button().2).await;
    for _ in 0..2 {
        rig.command(SocialCommand::JoinInvite(key)).await;
        assert_eq!(game.next_join().await, LOBBY);
        assert_eq!(rig.button(), ("Join Game".into(), "".into(), true));
    }
    rig.command(SocialCommand::DismissInvite(key)).await;
    assert_eq!(rig.shown_invite(), None);
    assert_eq!(rig.errors(), [""; 0]);
}

#[tokio::test]
async fn test_launch_and_join_starts_the_game_with_the_session() {
    let mut rig = Rig::new("join_launch_args").await;
    rig.install();
    let script = "#!/bin/sh\nprintf '%s' \"$*\" > args\n";
    let exe = rig.dir.join("game.sh");
    std::fs::write(&exe, script).unwrap();
    std::fs::set_permissions(&exe, std::fs::Permissions::from_mode(0o755)).unwrap();
    let key = rig.invite(invite_from_bob(1)).await;
    rig.command(SocialCommand::JoinInvite(key)).await;
    rig.until("the exit", |r| r.state.running_games.is_empty())
        .await;
    let args = std::fs::read_to_string(rig.dir.join("args")).unwrap();
    assert_eq!(args, LOBBY);
    assert_eq!(rig.button(), ("Launch & Join".into(), "".into(), true));
}

#[tokio::test]
async fn test_a_launched_game_is_not_told_to_join_again() {
    let mut rig = Rig::new("join_launch").await;
    rig.install();
    let key = rig.invite(invite_from_bob(1)).await;
    assert_eq!(rig.button(), ("Launch & Join".into(), "".into(), true));
    rig.command(SocialCommand::JoinInvite(key)).await;
    rig.stop_real_launch();
    assert!(!rig.button().2, "it is starting");

    let mut game = rig.sign_in().await;
    rig.until("the sign-in", |r| r.button().2).await;
    // Had the game been told to join by itself, that code would come first.
    let key = rig.invite(newer(0, "second")).await;
    rig.command(SocialCommand::JoinInvite(key)).await;
    assert_eq!(game.next_join().await, "second");
}

#[tokio::test]
async fn test_sign_out_forgets_invites() {
    let mut rig = Rig::new("invite_sign_out").await;
    rig.invite(invite_from_bob(1)).await;
    rig.state.handle_command(sign_out("111")).await;
    rig.state.complete_login(tokens_of("111", "alice"));
    assert_eq!(rig.shown_invite(), None);
}

#[tokio::test]
async fn test_expired_session_forgets_invites() {
    let mut rig = Rig::new("invite_expired").await;
    rig.invite(invite_from_bob(1)).await;
    rig.event(SocialEvent::SignInLost).await;
    let (social_generation, result) = (1, Ok(tokens_of("111", "alice")));
    rig.state
        .handle_internal(InternalEvent::TokensChecked {
            social_generation,
            result,
        })
        .await;
    assert!(!rig.view().auth_expired && rig.shown_invite().is_none());
}

#[tokio::test]
async fn test_failed_delivery_shows_an_error() {
    let mut rig = Rig::new("join_fails").await;
    rig.run();
    let _game = rig.sign_in().await;
    // The invite is for the same game, which signed in as another client.
    let mut invite = invite_from_bob(1);
    invite.client_id = "777".into();
    let key = rig.invite(invite).await;
    rig.until("the sign-in", |r| r.button().2).await;
    rig.command(SocialCommand::JoinInvite(key)).await;
    rig.until("the answer", |r| !r.errors().is_empty()).await;
    let error = ["Game One could not be told to join Bob. Try again."];
    assert_eq!(rig.errors(), error);
    assert_eq!(rig.button().0, "Join Game");

    // The game is stopped before the answer, and ends.
    let undelivered = || SocialEvent::JoinDelivered {
        slug: "g1".into(),
        username: "Bob".into(),
        delivered: false,
    };
    let slug = "g1".to_string();
    rig.state.handle_command(UiCommand::StopGame { slug }).await;
    rig.event(undelivered()).await;
    rig.exit("g1").await;
    rig.event(undelivered()).await;
    assert_eq!(rig.errors(), error);
}

#[tokio::test]
async fn test_join_a_friend_from_their_status() {
    let mut rig = Rig::new("join_friend").await;
    rig.bob_opens("open").await;
    rig.command(SocialCommand::SelectFriend("3".into())).await;
    assert_eq!(rig.view().detail.unwrap().join, None);
    rig.command(SocialCommand::JoinFriend("3".into())).await;

    rig.run();
    let mut game = rig.sign_in().await;
    rig.command(SocialCommand::SelectFriend("2".into())).await;
    rig.until("the sign-in", |r| {
        r.view().detail.unwrap().join.unwrap().enabled
    })
    .await;
    rig.command(SocialCommand::JoinFriend("2".into())).await;
    assert_eq!(game.next_join().await, "open");
}

#[tokio::test]
async fn test_game_that_is_closing_cannot_be_joined() {
    let mut rig = Rig::new("join_closing").await;
    rig.run();
    let key = rig.invite(invite_from_bob(1)).await;
    assert_eq!(rig.button().0, "Join Game");
    let slug = "g1".to_string();
    rig.state.handle_command(UiCommand::StopGame { slug }).await;
    let closing = ("Join Game".into(), "The game is closing".into(), false);
    assert_eq!(rig.button(), closing);
    rig.command(SocialCommand::JoinInvite(key)).await;
    rig.exit("g1").await;
    assert_eq!(rig.button().0, "Launch & Join");
}

#[tokio::test]
async fn test_failed_launch_and_join_can_be_tried_again() {
    let mut rig = Rig::new("join_no_launch").await;
    rig.install();
    std::fs::remove_file(rig.dir.join("game.sh")).unwrap();
    let key = rig.invite(invite_from_bob(1)).await;
    rig.command(SocialCommand::JoinInvite(key)).await;
    assert_eq!(rig.errors().len(), 1);
    assert_eq!(rig.button().0, "Launch & Join");
}

#[tokio::test]
async fn test_click_on_a_replaced_invite_does_nothing() {
    let mut rig = Rig::new("join_replaced").await;
    rig.run();
    let mut game = rig.sign_in().await;
    let old = rig.invite(invite_from_bob(5)).await;
    let new = rig.invite(invite_from_bob(1)).await;
    assert_ne!(old, new);
    rig.until("the sign-in", |r| r.button().2).await;
    rig.command(SocialCommand::JoinInvite(old)).await;
    rig.command(SocialCommand::DismissInvite(old)).await;
    assert_eq!(rig.shown_invite().unwrap().key, new);

    // Had the first click joined anything, that code would come first.
    let third = rig.invite(newer(0, "third")).await;
    rig.command(SocialCommand::JoinInvite(third)).await;
    assert_eq!(game.next_join().await, "third");
}

#[tokio::test]
async fn test_game_of_an_earlier_session_cannot_join() {
    let mut rig = Rig::new("join_old_session").await;
    rig.run();
    let key = rig.invite(invite_from_bob(1)).await;
    let cannot = "Stop the current session to join online";
    let handle = |rig: &mut Rig| rig.state.running_games.remove("g1").unwrap();
    let mut game = handle(&mut rig);
    game.online = false;
    rig.state.running_games.insert("g1".into(), game);
    rig.state.push_social();
    assert_eq!(rig.button().1, cannot, "offline");
    rig.state
        .running_games
        .insert("g1".into(), running_game(Some("111"), 7));
    rig.state.push_social();
    assert_eq!(rig.button().1, cannot, "before a sign-out");
    rig.command(SocialCommand::JoinInvite(key)).await;
}

#[tokio::test]
async fn test_view_in_library_clears_the_search() {
    let mut rig = Rig::new("invite_library").await;
    let mut cache = cache_of("111");
    cache.games = library_games("900", "Songs of Conquest");
    rig.state.library_cache = Some(cache);
    for command in [
        UiCommand::SetSearch("other".into()),
        UiCommand::SetTab(TabKind::Friends),
    ] {
        rig.state.handle_command(command).await;
    }
    let key = rig.invite(invite_from_bob(1)).await;
    assert_eq!(rig.button(), ("View in Library".into(), "".into(), true));
    rig.command(SocialCommand::JoinInvite(key)).await;
    let last = rig.sink.snapshots.lock().unwrap().last().unwrap().clone();
    assert_eq!(last.tab, TabKind::Library);
    assert_eq!(last.selected_key, Some(GameKey::Library("900".into())));
    assert_eq!(last.rows.len(), 1);
    assert_eq!(*rig.sink.search_cleared.lock().unwrap(), 1);
    assert!(rig.shown_invite().is_some());
}

#[tokio::test]
async fn test_finished_install_changes_the_invite_button() {
    let mut rig = Rig::new("invite_install").await;
    let mut cache = cache_of("111");
    cache.games = library_games("900", "Songs of Conquest");
    rig.state.library_cache = Some(cache);
    // Only its files say which game signs in as `777`.
    let mut invite = invite_from_bob(1);
    invite.client_id = "777".into();
    rig.invite(invite).await;
    assert_eq!(rig.button().0, "View in Library");

    rig.install();
    let game = rig.state.config.games.get_mut("g1").unwrap();
    game.install_dir = Some(rig.dir.clone());
    let info = r#"{"gameId":"900","clientId":"777"}"#;
    std::fs::write(rig.dir.join("goggame-900.info"), info).unwrap();
    let path = config_file_path(&rig.dir);
    rig.state.config.save_atomic(&path).unwrap();
    rig.state.config.games.clear();
    let summary = nebula_core::downloader::InstallSummary {
        slug: "g1".into(),
        name: "Game One".into(),
        build_id: "1".into(),
        version_name: "1".into(),
        install_dir: rig.dir.clone(),
        exe: rig.dir.join("game.sh"),
        bytes_downloaded: 0,
        bytes_reused: 0,
        files_removed: 0,
    };
    rig.state.active_job = Some(active_job(1, sample_job("g1", JobKind::Install)));
    rig.state.tab = GameTab::Library;
    rig.state.selected_key = Some(GameKey::Library("900".into()));
    rig.state
        .handle_internal(InternalEvent::JobFinished {
            job_id: 1,
            outcome: JobOutcome::Done(summary),
        })
        .await;
    assert_eq!(rig.button().0, "Launch & Join");
    assert_eq!(rig.state.local_client_ids["g1"], "777");
    assert_eq!(rig.state.tab, GameTab::Installed);
    let installed = GameKey::Installed("g1".into());
    assert_eq!(rig.state.selected_key, Some(installed));

    rig.state.active_job = Some(active_job(2, sample_job("g1", JobKind::Update)));
    rig.state.push_social();
    let hint = "The game is being updated or verified";
    assert_eq!(rig.button(), ("Join Game".into(), hint.into(), false));
}

impl Rig {
    /// `g1` runs on a desktop that can show things over it.
    async fn in_game(tag: &str) -> (Self, Game) {
        let mut rig = Self::new(tag).await;
        rig.sink.shows_over_games.store(true, Relaxed);
        rig.run();
        let game = rig.sign_in().await;
        rig.until("the game", |r| r.state.running_games["g1"].comm.is_some())
            .await;
        (rig, game)
    }

    fn over_game(&self) -> Option<InviteView> {
        self.view().over_game.invite
    }
}

#[tokio::test]
async fn test_new_invite_is_shown_over_the_game() {
    let (mut rig, mut game) = Rig::in_game("announce").await;
    let first = rig.invite(invite_from_bob(1)).await;
    let shown = rig.over_game().expect("over the game");
    assert_eq!((shown.key, shown.from.as_str()), (first, "Bob"));
    rig.until("the sign-in", |r| r.button().2).await;
    assert_eq!(rig.over_game().unwrap().join.label, "Join Game");
    assert!(rig.over_game().unwrap().join.enabled);

    rig.command(SocialCommand::JoinInvite(first)).await;
    assert_eq!(game.next_join().await, LOBBY);
    assert_eq!(rig.over_game(), None, "it is answered");
    assert!(rig.shown_invite().is_some());

    rig.invite(newer(1, "another")).await;
    let second = rig.invite(newer(0, "second")).await;
    assert_eq!(rig.over_game().unwrap().key, second, "of the same friend");
    rig.event(SocialEvent::AnnouncementEnded(first)).await;
    assert!(rig.over_game().is_some(), "that was the first one");
    rig.command(SocialCommand::DismissInvite(second)).await;
    assert_eq!((rig.over_game(), rig.shown_invite()), (None, None));
}

#[tokio::test]
async fn test_invite_leaves_the_game_by_itself() {
    let (mut rig, _game) = Rig::in_game("announce_ends").await;
    rig.invite(invite_from_bob(1)).await;
    assert!(rig.over_game().is_some());
    tokio::time::pause();
    let start = tokio::time::Instant::now();
    while rig.over_game().is_some() {
        let event = rig.ev_rx.recv().await.unwrap();
        rig.state.handle_internal(event).await;
        assert!(start.elapsed() < Duration::from_secs(30), "still there");
    }
    assert!(start.elapsed() >= Duration::from_secs(19));
    assert!(rig.shown_invite().is_some(), "it stays in the window");
}

#[tokio::test]
async fn test_invite_is_shown_only_over_a_game_and_if_wanted() {
    let mut rig = Rig::new("announce_no_game").await;
    rig.sink.shows_over_games.store(true, Relaxed);
    rig.invite(invite_from_bob(1)).await;
    rig.run();
    rig.state.push_social();
    assert_eq!(rig.over_game(), None, "it came before the game");

    let (mut rig, _game) = Rig::in_game("announce_off").await;
    rig.state.config.social.desktop_notifications = false;
    rig.invite(invite_from_bob(1)).await;
    assert_eq!(rig.over_game(), None, "not wanted");

    let (mut rig, _game) = Rig::in_game("announce_exit").await;
    rig.invite(invite_from_bob(1)).await;
    assert!(rig.over_game().is_some());
    rig.exit("g1").await;
    assert_eq!(rig.over_game(), None, "the game has ended");
}

#[tokio::test]
async fn test_invite_over_the_game_offers_nothing_behind_it() {
    let (mut rig, _game) = Rig::in_game("announce_library").await;
    let mut cache = cache_of("111");
    cache.games = library_games("901", "Another Game");
    rig.state.library_cache = Some(cache);
    let other = GameInvite {
        client_id: "777".into(),
        game_id: Some("901".into()),
        ..invite_from_bob(1)
    };
    rig.invite(other).await;
    assert_eq!(rig.button().0, "View in Library");
    let join = rig.over_game().unwrap().join;
    assert!(!join.enabled);
    assert_eq!(join.hint, "This game is not installed");
}

#[tokio::test]
async fn test_invites_of_two_friends_wait_for_each_other() {
    let (mut rig, _game) = Rig::in_game("announce_two").await;
    let bob = rig.invite(invite_from_bob(1)).await;
    let older = GameInvite {
        sender_id: "3".into(),
        sender_username: "Cleo".into(),
        ..invite_from_bob(60)
    };
    rig.invite(older).await;
    let shown = rig.over_game().unwrap();
    assert_eq!((shown.key, shown.more), (bob, 1), "the newest one");

    rig.command(SocialCommand::DismissInvite(bob)).await;
    let shown = rig.over_game().unwrap();
    assert_eq!((shown.from.as_str(), shown.more), ("Cleo", 0));
}

impl Rig {
    fn held(&self) -> Option<HeldLaunchView> {
        self.view().held_launch
    }

    fn launched(&self) -> bool {
        !self.state.running_games.is_empty()
    }

    /// `g1` writes its arguments to a file, one on each line.
    pub(super) fn install_writing_args(&mut self) {
        self.install();
        let exe = self.dir.join("game.sh");
        std::fs::write(&exe, "#!/bin/sh\nprintf '%s\\n' \"$@\" > args\n").unwrap();
        std::fs::set_permissions(&exe, std::fs::Permissions::from_mode(0o755)).unwrap();
    }

    /// The arguments of the game that just started.
    pub(super) async fn args(&mut self) -> String {
        self.until("the exit", |r| !r.launched()).await;
        std::fs::read_to_string(self.dir.join("args")).unwrap()
    }
}

/// Text and whether it is marked as a path, of each launch option.
fn options(held: &HeldLaunchView) -> Vec<(&str, bool)> {
    let options = held.options.iter();
    options.map(|o| (o.text.expose(), o.has_path)).collect()
}

#[tokio::test]
async fn test_unusual_launch_options_wait_for_the_user() {
    let mut rig = Rig::new("held_invite").await;
    rig.install_writing_args();
    let key = rig.invite(newer(1, UNUSUAL)).await;
    assert_eq!(rig.held(), None, "nobody has clicked");
    rig.command(SocialCommand::JoinInvite(key)).await;
    assert!(!rig.launched());
    let held = rig.held().expect("a question");
    assert_eq!((&*held.from, &*held.game), ("Bob", "Game One"));
    let shown = [("-logFile", false), (r"Z:\home\you\.bashrc", true)];
    assert_eq!(options(&held), shown);

    rig.command(SocialCommand::LaunchHeld(held.key)).await;
    assert!(rig.launched());
    assert_eq!(rig.held(), None);
    assert_eq!(rig.args().await, "-logFile\nZ:\\home\\you\\.bashrc\n");

    // The answer was for that one time.
    rig.command(SocialCommand::JoinInvite(key)).await;
    assert!(!rig.launched());
    assert_ne!(rig.held().unwrap().key, held.key);
    assert_eq!(rig.errors(), [""; 0]);
}

#[tokio::test]
async fn test_unusual_launch_options_of_a_friends_status_wait_too() {
    let mut rig = Rig::new("held_friend").await;
    rig.install();
    rig.bob_opens("-batchmode").await;
    rig.command(SocialCommand::JoinFriend("2".into())).await;
    assert!(!rig.launched());
    let held = rig.held().expect("a question");
    assert_eq!(held.from, "Bob");
    assert_eq!(options(&held), [("-batchmode", false)]);
    rig.command(SocialCommand::LaunchHeld(held.key)).await;
    assert!(rig.launched());
    rig.stop_real_launch();
}

#[tokio::test]
async fn test_cancelled_launch_does_not_start_the_game() {
    let mut rig = Rig::new("held_cancel").await;
    rig.install();
    let key = rig.invite(newer(1, UNUSUAL)).await;
    rig.command(SocialCommand::JoinInvite(key)).await;
    let first = rig.held().expect("a question").key;
    rig.command(SocialCommand::CancelHeld(first)).await;
    assert_eq!(rig.held(), None);
    rig.command(SocialCommand::LaunchHeld(first)).await;
    assert!(!rig.launched());
    assert!(rig.shown_invite().is_some(), "it can be tried again");

    // A late click is not an answer to the next question.
    rig.command(SocialCommand::JoinInvite(key)).await;
    rig.command(SocialCommand::LaunchHeld(first)).await;
    rig.command(SocialCommand::CancelHeld(first)).await;
    assert!(!rig.launched() && rig.held().is_some());
}

#[tokio::test]
async fn test_question_ends_with_its_invite() {
    let mut rig = Rig::new("held_invite_gone").await;
    rig.install();
    let old = rig.invite(newer(5, UNUSUAL)).await;
    rig.command(SocialCommand::JoinInvite(old)).await;
    assert!(rig.held().is_some());
    let new = rig.invite(newer(1, "-batchmode")).await;
    assert_eq!(rig.held(), None, "replaced");
    rig.command(SocialCommand::JoinInvite(new)).await;
    assert!(rig.held().is_some());
    rig.command(SocialCommand::DismissInvite(new)).await;
    assert_eq!(rig.held(), None, "dismissed");
}

#[tokio::test]
async fn test_question_ends_when_the_game_starts_without_it() {
    let mut rig = Rig::new("held_started").await;
    rig.install();
    let key = rig.invite(newer(1, UNUSUAL)).await;
    rig.command(SocialCommand::JoinInvite(key)).await;
    let held = rig.held().expect("a question").key;
    rig.run();
    // Before the window knows.
    rig.command(SocialCommand::LaunchHeld(held)).await;
    assert_eq!(rig.held(), None);
    assert_eq!(rig.errors(), [""; 0]);
    rig.exit("g1").await;
    assert_eq!(rig.held(), None, "it does not come back");
}

#[tokio::test]
async fn test_sign_out_ends_the_question() {
    let mut rig = Rig::new("held_sign_out").await;
    rig.install();
    let key = rig.invite(newer(1, UNUSUAL)).await;
    rig.command(SocialCommand::JoinInvite(key)).await;
    assert!(rig.held().is_some());
    rig.state.handle_command(sign_out("111")).await;
    assert_eq!(rig.held(), None);
    rig.state.complete_login(tokens_of("111", "alice"));
    assert_eq!(rig.held(), None);
}

#[tokio::test]
async fn test_launch_options_hide_nothing_and_stay_out_of_debug_output() {
    let mut rig = Rig::new("held_text").await;
    rig.install();
    let code = "a\u{202e}b\u{7}\u{200b}  -o=/tmp/x \"q\\ \u{2800}";
    let key = rig.invite(newer(1, code)).await;
    rig.command(SocialCommand::JoinInvite(key)).await;
    let held = rig.held().expect("a question");
    let shown = [
        (r"a\u{202e}b\u{7}\u{200b}", false),
        ("-o=/tmp/x", true),
        ("\"q\\", true),
        // A blank that is no white space.
        (r"\u{2800}", false),
    ];
    assert_eq!(options(&held), shown);
    let debug = format!("{:?}", rig.view());
    assert!(debug.contains("held_launch") && !debug.contains("/tmp/x"));
}
