//! Inviting friends to the game that runs.

use super::joins::Game;
use super::*;
use crate::join_state::ActionView;
use crate::worker::social::Lobby;

const INVITE_BOB: &str = "POST /users/2/game_invitations";
const NO_LOBBY: &str = "To invite friends, click invite in your game's multiplayer lobby.";

fn ready() -> ActionView {
    ActionView {
        label: "Invite to Game",
        hint: "",
        enabled: true,
    }
}

fn disabled(hint: &'static str) -> ActionView {
    ActionView {
        hint,
        enabled: false,
        ..ready()
    }
}

impl Rig {
    /// Bob is on screen, and GOG accepts invites to him.
    async fn with_bob(tag: &str) -> Self {
        let mut rig = Self::not_started(tag).await;
        // The game's token comes from here too.
        let base = rig.base.clone();
        rig.state.auth_client = AuthClient::with_base_urls(base.clone(), base).unwrap();
        rig.site.answer(INVITE_BOB, "204 No Content", "");
        rig.state.start_social();
        rig.loaded().await;
        rig.command(SocialCommand::SelectFriend("2".into())).await;
        rig
    }

    /// `g1` runs and is signed in, and the player clicked invite in it.
    pub(super) async fn with_lobby(tag: &str) -> (Self, Game) {
        let mut rig = Self::with_bob(tag).await;
        rig.run();
        let mut game = rig.sign_in().await;
        game.click_invite("lobby").await;
        rig.until("the lobby", |r| r.invite_button() == ready())
            .await;
        (rig, game)
    }

    fn invite_button(&self) -> ActionView {
        self.view().detail.unwrap().invite.unwrap()
    }

    pub(super) async fn invite_bob(&mut self) {
        self.command(SocialCommand::InviteFriend("2".into())).await;
    }

    /// `g1` reports a lobby.
    async fn lobby_opened(&mut self, code: &str) {
        let lobby = Lobby {
            client_id: "555".into(),
            connection_string: code.to_string().into(),
        };
        let slug = "g1".to_string();
        let event = InternalEvent::LobbyOpened { slug, lobby };
        self.state.handle_internal(event).await;
    }

    /// Until GOG has answered.
    pub(super) async fn invited(&mut self) {
        self.until("the answer", |r| r.state.social.inviting.is_empty())
            .await;
    }

    fn tab(&self) -> TabKind {
        self.sink.snapshots.lock().unwrap().last().unwrap().tab
    }

    async fn open_tab(&mut self, tab: TabKind) {
        self.state.handle_command(UiCommand::SetTab(tab)).await;
    }

    fn notified(&self) -> Vec<String> {
        self.shown.0.lock().unwrap().clone()
    }
}

#[tokio::test]
async fn test_invite_button_needs_a_lobby() {
    let mut rig = Rig::with_bob("invite_button").await;
    assert_eq!(rig.invite_button(), disabled(NO_LOBBY));
    rig.run();
    let mut game = rig.sign_in().await;
    rig.until("the game", |r| r.state.running_games["g1"].comm.is_some())
        .await;
    assert_eq!(rig.invite_button(), disabled(NO_LOBBY));
    rig.invite_bob().await;
    assert_eq!(rig.site.count(INVITE_BOB), 0);

    game.click_invite("lobby").await;
    rig.until("the lobby", |r| r.invite_button() == ready())
        .await;
    // Only friends can be invited.
    rig.command(SocialCommand::SelectFriend("7".into())).await;
    assert_eq!(rig.view().detail.unwrap().invite, None);
    rig.command(SocialCommand::InviteFriend("7".into())).await;
    assert!(rig.state.social.inviting.is_empty());
}

#[tokio::test]
async fn test_a_friend_is_invited_once_per_click() {
    let (mut rig, _game) = Rig::with_lobby("invite_bob").await;
    rig.invite_bob().await;
    let sending = ActionView {
        label: "Inviting...",
        ..disabled("")
    };
    assert_eq!(rig.invite_button(), sending);
    rig.invite_bob().await;
    rig.invited().await;
    assert_eq!(rig.site.count(INVITE_BOB), 1);
    let banner = banners(&rig.sink).pop().unwrap();
    assert_eq!(banner, (false, "Invited Bob to Game One.".to_string()));
    assert_eq!(rig.invite_button(), ready());
    rig.invite_bob().await;
    rig.invited().await;
    assert_eq!(rig.site.count(INVITE_BOB), 2);
}

#[tokio::test]
async fn test_rejected_invite_keeps_the_session() {
    let (mut rig, game) = Rig::with_lobby("invite_rejected").await;
    for (status, body, reason) in [
        (
            "401 Unauthorized",
            "{}",
            "GOG did not accept the invite (HTTP 401)",
        ),
        (
            "403 Forbidden",
            r#"{"error":"receiver_disallowed_inviting"}"#,
            "This person does not accept invites.",
        ),
    ] {
        rig.site.answer(INVITE_BOB, status, body);
        rig.invite_bob().await;
        rig.invited().await;
        let error = rig.errors().pop().unwrap();
        assert_eq!(error, format!("Could not invite Bob: {reason}"));
        assert!(!rig.view().auth_expired);
        assert_eq!(rig.friends().len(), 2);
        assert_eq!(rig.invite_button(), ready());
    }

    // The game is gone, though it has not exited.
    let sent = rig.site.count(INVITE_BOB);
    drop(game);
    let comm = rig.state.running_games["g1"].comm.clone().unwrap();
    while comm.game_credentials("555").is_some() {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    rig.invite_bob().await;
    let error = "Could not invite Bob: Game One is no longer connected.";
    assert_eq!(rig.errors().pop().unwrap(), error);
    assert_eq!(rig.site.count(INVITE_BOB), sent);
}

#[tokio::test]
async fn test_lobby_lasts_as_long_as_the_game_and_the_session() {
    let (mut rig, _game) = Rig::with_lobby("lobby_game").await;
    let slug = "g1".to_string();
    rig.state.handle_command(UiCommand::StopGame { slug }).await;
    assert_eq!(rig.invite_button(), disabled("The game is closing"));
    rig.exit("g1").await;
    assert_eq!(rig.invite_button(), disabled(NO_LOBBY));
    rig.run();
    rig.state.push_social();
    assert_eq!(rig.invite_button(), disabled(NO_LOBBY), "another run");

    // The game belongs to the session it was launched in.
    let (mut rig, _game) = Rig::with_lobby("lobby_session").await;
    rig.event(SocialEvent::SignInLost).await;
    rig.state.recover_shown_account().await;
    rig.loaded().await;
    rig.command(SocialCommand::SelectFriend("2".into())).await;
    let restart = disabled("Restart the game online to invite friends");
    assert_eq!(rig.invite_button(), restart);
    rig.invite_bob().await;
    assert_eq!(rig.site.count(INVITE_BOB), 0);
}

#[tokio::test]
async fn test_a_new_lobby_opens_friends_and_notifies_once() {
    let mut rig = Rig::with_bob("lobby_notify").await;
    rig.run();
    let mut game = rig.sign_in().await;
    rig.open_tab(TabKind::Installed).await;
    game.click_invite("lobby").await;
    rig.until("the lobby", |r| r.invite_button() == ready())
        .await;
    assert_eq!(rig.tab(), TabKind::Friends);
    let once = ["Choose a friend in GoG-Nebula to invite to Game One"];
    assert_eq!(rig.notified(), once);

    rig.open_tab(TabKind::Installed).await;
    rig.lobby_opened("lobby").await;
    assert_eq!(rig.tab(), TabKind::Installed, "nothing new");
    assert_eq!(rig.notified(), once);

    rig.lobby_opened("second").await;
    assert_eq!(rig.tab(), TabKind::Friends);
    assert_eq!(rig.notified().len(), 2);
    rig.state.config.social.desktop_notifications = false;
    rig.lobby_opened("third").await;
    assert_eq!(rig.notified().len(), 2);
}

#[tokio::test]
async fn test_invite_click_after_the_session_ended_says_why() {
    let (mut rig, _game) = Rig::with_lobby("lobby_expired").await;
    let notified = rig.notified();
    rig.event(SocialEvent::SignInLost).await;
    let mut errors = rig.errors();
    rig.open_tab(TabKind::Installed).await;
    rig.lobby_opened("lobby").await;
    // It says that the session has expired.
    assert_eq!(rig.tab(), TabKind::Friends);
    assert_eq!(rig.errors(), errors);

    rig.state.recover_shown_account().await;
    rig.loaded().await;
    for code in ["lobby", "second", "second"] {
        rig.open_tab(TabKind::Installed).await;
        rig.lobby_opened(code).await;
        assert_eq!(rig.tab(), TabKind::Friends, "{code}");
        errors.push("Restart the game online to invite friends".into());
        assert_eq!(rig.errors(), errors, "{code}");
    }
    assert_eq!(rig.notified(), notified);
}

#[tokio::test]
async fn test_offline_games_do_not_hide_the_lobby() {
    let (mut rig, _game) = Rig::with_lobby("lobby_offline").await;
    // Several, because their order is random.
    for n in 0..8 {
        let mut game = running_game(Some("111"), rig.state.social_generation);
        game.online = false;
        rig.state.running_games.insert(format!("offline{n}"), game);
    }
    rig.state.push_social();
    assert_eq!(rig.invite_button(), ready());
}

#[tokio::test]
async fn test_sign_in_lost_while_inviting() {
    let (mut rig, _game) = Rig::with_lobby("invite_lost").await;
    let lost = NebulaError::AuthHttp {
        status: 400,
        message: "invalid_grant".into(),
    };
    rig.event(SocialEvent::Invited {
        user_id: "2".into(),
        username: "Bob".into(),
        title: "Game One".into(),
        result: Err(lost),
    })
    .await;
    assert!(rig.view().auth_expired);
    let errors = rig.errors();
    assert!(!errors.iter().any(|e| e.starts_with("Could not invite")));
}
