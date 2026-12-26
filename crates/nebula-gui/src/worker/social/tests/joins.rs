//! Game invites, and joining a friend's game.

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
use crate::social_state::InviteView;
use crate::state::{sample_game, JobKind};
use crate::worker::jobs::JobOutcome;

/// Bob's invite to the game `900`, sent `age` seconds ago.
fn invite_from_bob(age: u64) -> GameInvite {
    GameInvite {
        sender_id: "2".into(),
        sender_username: "Bob".into(),
        client_id: "555".into(),
        connection_string: "lobby".to_string().into(),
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
                auth_lost: false,
            })
            .await;
    }

    pub(super) fn joining(&self) -> bool {
        self.state.social_runtime.as_ref().unwrap().join.is_some()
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
    rig.loaded().await;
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

#[tokio::test]
async fn test_join_a_game_that_is_signed_in() {
    let mut rig = Rig::new("join_running").await;
    rig.run();
    let mut game = rig.sign_in().await;
    rig.until("the game", |r| r.state.running_games["g1"].comm.is_some())
        .await;
    let key = rig.invite(invite_from_bob(1)).await;
    assert_eq!(rig.button().0, "Join Game");
    rig.command(SocialCommand::JoinInvite(key)).await;
    assert_eq!(rig.button(), ("Joining...".into(), "".into(), false));
    rig.until("the join", |r| !r.joining()).await;
    assert_eq!(game.next_join().await, "lobby");
    assert_eq!(rig.shown_invite(), None, "a successful join removes it");
    assert_eq!(rig.errors(), [""; 0]);
}

#[tokio::test]
async fn test_launch_and_join_delivers_after_the_settle_delay() {
    let mut rig = Rig::new("join_launch").await;
    rig.install();
    let key = rig.invite(invite_from_bob(1)).await;
    assert_eq!(rig.button(), ("Launch & Join".into(), "".into(), true));
    rig.command(SocialCommand::JoinInvite(key)).await;
    rig.stop_real_launch();
    assert_eq!(rig.button().0, "Launching & joining...");

    let mut game = rig.sign_in().await;
    rig.until("the sign-in", |r| r.button().0 == "Joining...")
        .await;
    let signed_in = tokio::time::Instant::now();
    rig.until("the join", |r| !r.joining()).await;
    let waited = signed_in.elapsed();
    assert!(waited >= Duration::from_millis(450), "{waited:?}");
    assert_eq!(game.next_join().await, "lobby");
    assert_eq!(rig.shown_invite(), None);
}

#[tokio::test]
async fn test_join_a_friend_from_their_status() {
    let mut rig = Rig::new("join_friend").await;
    rig.bob_opens("open").await;
    rig.command(SocialCommand::SelectFriend("3".into())).await;
    assert_eq!(rig.view().detail.unwrap().join, None);
    rig.command(SocialCommand::JoinFriend("3".into())).await;
    assert!(!rig.joining());

    rig.run();
    let mut game = rig.sign_in().await;
    rig.command(SocialCommand::SelectFriend("2".into())).await;
    assert_eq!(rig.view().detail.unwrap().join.unwrap().label, "Join Game");
    rig.command(SocialCommand::JoinFriend("2".into())).await;
    assert!(!rig.view().detail.unwrap().join.unwrap().enabled);
    rig.until("the join", |r| !r.joining()).await;
    assert_eq!(game.next_join().await, "open");
}

#[tokio::test]
async fn test_dismiss_cancels_a_waiting_join_but_not_the_launch() {
    let mut rig = Rig::new("join_dismiss").await;
    rig.run();
    let key = rig.invite(invite_from_bob(2)).await;
    rig.command(SocialCommand::JoinInvite(key)).await;
    assert!(rig.joining());
    rig.command(SocialCommand::DismissInvite(key)).await;
    assert!(!rig.joining());
    assert_eq!(rig.shown_invite(), None);
    assert!(!rig.state.running_games["g1"].stop_requested);

    // Once it may have been sent, only the invite goes.
    let mut game = rig.sign_in().await;
    rig.until("the game", |r| r.state.running_games["g1"].comm.is_some())
        .await;
    let key = rig.invite(invite_from_bob(1)).await;
    rig.command(SocialCommand::JoinInvite(key)).await;
    rig.command(SocialCommand::DismissInvite(key)).await;
    assert_eq!(rig.shown_invite(), None);
    assert!(rig.joining());
    assert_eq!(game.next_join().await, "lobby");
    rig.until("the join", |r| !r.joining()).await;
}

#[tokio::test]
async fn test_dismissing_another_invite_does_not_cancel_the_join() {
    let mut rig = Rig::new("join_dismiss_other").await;
    rig.run();
    let key = rig.invite(invite_from_bob(1)).await;
    rig.command(SocialCommand::JoinInvite(key)).await;
    let mut other = invite_from_bob(0);
    other.sender_id = "3".into();
    let other = rig.invite(other).await;
    assert_eq!(rig.button().1, "Another join is under way");
    rig.command(SocialCommand::JoinInvite(other)).await;
    rig.command(SocialCommand::DismissInvite(other)).await;
    assert!(rig.joining());
    assert_eq!(rig.shown_invite().unwrap().key, key);
}

/// The friend may have closed the lobby of the first one.
#[tokio::test]
async fn test_newer_invite_takes_over_the_waiting_join() {
    let mut rig = Rig::new("join_newer").await;
    rig.run();
    let key = rig.invite(invite_from_bob(9)).await;
    rig.command(SocialCommand::JoinInvite(key)).await;
    let key = rig.invite(newer(8, "second")).await;
    assert_eq!(rig.button().0, "Launching & joining...");
    rig.command(SocialCommand::DismissInvite(key)).await;
    assert!(!rig.joining());

    let key = rig.invite(newer(7, "third")).await;
    rig.command(SocialCommand::JoinInvite(key)).await;
    let mut other_game = newer(6, "other");
    (other_game.client_id, other_game.game_id) = ("666".into(), None);
    rig.invite(other_game).await;
    rig.invite(newer(5, "fourth")).await;
    let mut game = rig.sign_in().await;
    rig.until("the join", |r| !r.joining()).await;
    assert_eq!(game.next_join().await, "fourth");
    let left = rig.shown_invite().expect("the one to the other game");
    assert_eq!((left.more, left.join.enabled), (0, false));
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
    assert!(!rig.joining());
    rig.exit("g1").await;
    assert_eq!(rig.button().0, "Launch & Join");
}

#[tokio::test]
async fn test_stopping_the_game_ends_the_waiting_join() {
    let mut rig = Rig::new("join_stop_waiting").await;
    rig.run();
    let key = rig.invite(invite_from_bob(1)).await;
    rig.command(SocialCommand::JoinInvite(key)).await;
    let slug = "g1".to_string();
    rig.state.handle_command(UiCommand::StopGame { slug }).await;
    assert!(!rig.joining());
    assert!(rig.shown_invite().is_some());
}

/// The status is newer than what the inbox still has.
#[tokio::test]
async fn test_invite_from_the_inbox_does_not_replace_a_friends_session() {
    let mut rig = Rig::new("join_friend_inbox").await;
    rig.bob_opens("open").await;
    rig.run();
    rig.command(SocialCommand::JoinFriend("2".into())).await;
    rig.event(SocialEvent::InviteInbox(Ok(vec![invite_from_bob(600)])))
        .await;
    let mut game = rig.sign_in().await;
    rig.until("the join", |r| !r.joining()).await;
    assert_eq!(game.next_join().await, "open");
    assert!(rig.shown_invite().is_some(), "it may be to another session");
    assert!(rig.shown.0.lock().unwrap().is_empty(), "it is old");
}

#[tokio::test]
async fn test_dismissing_an_invite_from_the_inbox_cancels_the_join_it_shows() {
    let mut rig = Rig::new("dismiss_inbox").await;
    rig.bob_opens("open").await;
    rig.run();
    rig.command(SocialCommand::JoinFriend("2".into())).await;
    rig.event(SocialEvent::InviteInbox(Ok(vec![invite_from_bob(600)])))
        .await;
    assert_eq!(rig.button().0, "Launching & joining...");
    let key = rig.shown_invite().unwrap().key;
    rig.command(SocialCommand::DismissInvite(key)).await;
    assert!(!rig.joining());
}

#[tokio::test]
async fn test_newer_invite_from_the_inbox_takes_over_an_invites_join() {
    let mut rig = Rig::new("join_newer_inbox").await;
    rig.run();
    let key = rig.invite(invite_from_bob(9)).await;
    rig.command(SocialCommand::JoinInvite(key)).await;
    rig.event(SocialEvent::InviteInbox(Ok(vec![newer(8, "second")])))
        .await;
    let mut game = rig.sign_in().await;
    rig.until("the join", |r| !r.joining()).await;
    assert_eq!(game.next_join().await, "second");
    assert_eq!(rig.shown_invite(), None);
}

#[tokio::test]
async fn test_invite_that_comes_during_the_delivery_stays() {
    let mut rig = Rig::new("join_newer_late").await;
    rig.run();
    let mut game = rig.sign_in().await;
    rig.until("the sign-in", |r| {
        let comm = &r.state.running_games["g1"].comm;
        comm.as_ref().is_some_and(|c| c.is_signed_in("555"))
    })
    .await;
    let key = rig.invite(invite_from_bob(9)).await;
    rig.command(SocialCommand::JoinInvite(key)).await;
    rig.invite(newer(8, "second")).await;
    assert!(rig.joining());
    rig.until("the join", |r| !r.joining()).await;
    assert_eq!(game.next_join().await, "lobby");
    assert!(rig.shown_invite().is_some());
}

#[tokio::test]
async fn test_joining_a_friend_uses_up_the_invite_on_screen() {
    let mut rig = Rig::new("join_friend_invited").await;
    rig.bob_opens("open").await;
    rig.run();
    let key = rig.invite(invite_from_bob(2)).await;
    rig.command(SocialCommand::JoinFriend("2".into())).await;
    assert_eq!(rig.button().0, "Launching & joining...");
    rig.command(SocialCommand::DismissInvite(key)).await;
    assert!(!rig.joining());

    rig.invite(invite_from_bob(1)).await;
    rig.command(SocialCommand::JoinFriend("2".into())).await;
    let mut game = rig.sign_in().await;
    rig.until("the join", |r| !r.joining()).await;
    assert_eq!(
        game.next_join().await,
        "open",
        "what the friend's page shows"
    );
    assert_eq!(rig.shown_invite(), None);
}

#[tokio::test]
async fn test_joining_a_friend_uses_the_newest_code() {
    let mut rig = Rig::new("join_friend_newest").await;
    let join = SocialCommand::JoinFriend("2".into());
    rig.bob_opens("first").await;
    rig.run();
    rig.command(join.clone()).await;
    rig.bob_opens("second").await;
    let mut game = rig.sign_in().await;
    rig.until("the join", |r| !r.joining()).await;
    assert_eq!(game.next_join().await, "second");

    // GOG sometimes leaves the session out for a while.
    rig.run();
    rig.command(join.clone()).await;
    rig.site.answer(STATUSES, "200 OK", r#"{"items":[]}"#);
    rig.command(SocialCommand::Refresh).await;
    rig.loaded().await;
    let mut game = rig.sign_in().await;
    rig.until("the join", |r| !r.joining()).await;
    assert_eq!(game.next_join().await, "second");

    // Bob invites meanwhile.
    rig.bob_opens("third").await;
    rig.run();
    rig.command(join).await;
    rig.invite(invite_from_bob(1)).await;
    let mut game = rig.sign_in().await;
    rig.until("the join", |r| !r.joining()).await;
    assert_eq!(game.next_join().await, "lobby");
    assert_eq!(rig.shown_invite(), None);
}

#[tokio::test]
async fn test_sign_out_forgets_invites_and_the_join() {
    let mut rig = Rig::new("join_sign_out").await;
    rig.run();
    let key = rig.invite(invite_from_bob(1)).await;
    rig.command(SocialCommand::JoinInvite(key)).await;
    rig.state.handle_command(sign_out("111")).await;
    rig.state.complete_login(tokens_of("111", "alice"));
    assert_eq!(rig.shown_invite(), None);
    assert!(!rig.joining());
}

#[tokio::test]
async fn test_expired_session_forgets_invites_and_the_join() {
    let mut rig = Rig::new("join_expired").await;
    rig.run();
    let key = rig.invite(invite_from_bob(1)).await;
    rig.command(SocialCommand::JoinInvite(key)).await;
    rig.event(SocialEvent::SignInLost).await;
    let (social_generation, result) = (1, Ok(tokens_of("111", "alice")));
    rig.state
        .handle_internal(InternalEvent::TokensChecked {
            social_generation,
            result,
        })
        .await;
    assert!(!rig.view().auth_expired && rig.shown_invite().is_none());
    assert!(!rig.joining());
}

#[tokio::test]
async fn test_game_exit_clears_the_pending_join() {
    let mut rig = Rig::new("join_exit").await;
    rig.run();
    let key = rig.invite(invite_from_bob(1)).await;
    rig.command(SocialCommand::JoinInvite(key)).await;
    rig.exit("g2").await;
    assert!(rig.joining());
    rig.exit("g1").await;
    assert!(!rig.joining());
    assert_eq!(rig.button().0, "Launch & Join", "it can be tried again");
}

#[tokio::test]
async fn test_failed_launch_starts_no_join() {
    let mut rig = Rig::new("join_no_launch").await;
    rig.install();
    std::fs::remove_file(rig.dir.join("game.sh")).unwrap();
    let key = rig.invite(invite_from_bob(1)).await;
    rig.command(SocialCommand::JoinInvite(key)).await;
    assert!(!rig.joining());
    assert_eq!(rig.errors().len(), 1);
}

#[tokio::test]
async fn test_failed_delivery_clears_and_shows_an_error() {
    let mut rig = Rig::new("join_fails").await;
    rig.run();
    let game = rig.sign_in().await;
    let key = rig.invite(invite_from_bob(1)).await;
    rig.command(SocialCommand::JoinInvite(key)).await;
    rig.until("the sign-in", |r| r.button().0 == "Joining...")
        .await;
    // It closes before the join is sent.
    drop(game);
    rig.until("the end", |r| !r.joining()).await;
    assert_eq!(
        rig.errors(),
        ["Game One could not be told to join Bob. Try again."]
    );
    assert_eq!(rig.button().0, "Join Game");
}

#[tokio::test(start_paused = true)]
async fn test_pending_join_times_out_after_ten_minutes() {
    let mut rig = Rig::not_started("join_timeout").await;
    rig.state.start_social();
    rig.run();
    let start = |rig: &mut Rig| {
        rig.state.social_runtime.as_mut().unwrap().end_refresh(true);
    };
    start(&mut rig);
    let key = rig.invite(invite_from_bob(1)).await;
    rig.command(SocialCommand::JoinInvite(key)).await;
    let started = tokio::time::Instant::now();
    while rig.joining() {
        let event = rig.ev_rx.recv().await.unwrap();
        if let InternalEvent::Social {
            event: SocialEvent::JoinTimedOut { .. },
            ..
        } = event
        {
            rig.state.handle_internal(event).await;
        }
    }
    assert_eq!(started.elapsed().as_secs(), 600);
    assert!(rig.errors()[0].starts_with("Game One did not connect to GOG"));
    assert!(rig.shown_invite().is_some());

    // Once the game has signed in, only the settle delay counts.
    rig.command(SocialCommand::JoinInvite(key)).await;
    rig.event(SocialEvent::GameSignedIn {
        slug: "g1".into(),
        client_id: "555".into(),
    })
    .await;
    let started = tokio::time::Instant::now();
    loop {
        let event = rig.ev_rx.recv().await.unwrap();
        if let InternalEvent::Social { event, .. } = event {
            assert!(!matches!(event, SocialEvent::JoinTimedOut { .. }));
            if started.elapsed() > Duration::from_secs(700) {
                break;
            }
        }
    }
}

#[tokio::test]
async fn test_only_the_right_sign_in_starts_the_join() {
    let mut rig = Rig::new("join_other_sign_in").await;
    rig.run();
    let key = rig.invite(invite_from_bob(1)).await;
    rig.command(SocialCommand::JoinInvite(key)).await;
    for (slug, client_id) in [("g2", "555"), ("g1", "556")] {
        rig.event(SocialEvent::GameSignedIn {
            slug: slug.into(),
            client_id: client_id.into(),
        })
        .await;
        assert_eq!(rig.button().0, "Launching & joining...");
    }
}

#[tokio::test]
async fn test_answer_to_an_earlier_join_is_ignored() {
    let mut rig = Rig::new("join_stale").await;
    rig.run();
    let key = rig.invite(invite_from_bob(1)).await;
    rig.command(SocialCommand::JoinInvite(key)).await;
    for event in [
        SocialEvent::JoinSettled { join_id: 9_999 },
        SocialEvent::JoinTimedOut { join_id: 9_999 },
        SocialEvent::JoinDelivered {
            join_id: 9_999,
            delivered: true,
        },
    ] {
        rig.event(event).await;
    }
    assert!(rig.joining());
    assert_eq!(rig.button().0, "Launching & joining...");
}

#[tokio::test]
async fn test_click_on_a_replaced_invite_does_nothing() {
    let mut rig = Rig::new("join_replaced").await;
    rig.run();
    let old = rig.invite(invite_from_bob(5)).await;
    let new = rig.invite(invite_from_bob(1)).await;
    assert_ne!(old, new);
    rig.command(SocialCommand::JoinInvite(old)).await;
    rig.command(SocialCommand::DismissInvite(old)).await;
    assert!(!rig.joining());
    assert_eq!(rig.shown_invite().unwrap().key, new);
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
    assert!(!rig.joining());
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
    rig.state
        .handle_internal(InternalEvent::JobFinished {
            job_id: 1,
            kind: JobKind::Install,
            slug: "g1".into(),
            outcome: JobOutcome::Done(summary),
        })
        .await;
    assert_eq!(rig.button().0, "Launch & Join");
    assert_eq!(rig.state.local_client_ids["g1"], "777");
}
