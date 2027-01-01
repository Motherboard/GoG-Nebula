use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use nebula_core::auth::{AuthClient, AuthTokens};
use nebula_core::comm::CommServer;
use nebula_core::config::{config_file_path, AppConfig};
use nebula_core::error::NebulaError;
use nebula_core::library::LibraryCache;
use nebula_core::notify::DesktopNotifier;
use nebula_core::pusher::protocol::ParsedTopicEvent;
use nebula_core::pusher::transport::PusherEvent;
use nebula_core::social::models::{Friend, FriendPresence, PresenceState};
use nebula_core::social::SocialClient;
use tokio::sync::{mpsc, watch};
use tokio::task::AbortHandle;

use super::{SocialCommand, SocialEvent, SocialRuntime};
use crate::social_state::SocialSnapshot;
use crate::state::{GameKey, RunnerSettingsDraft, TabKind};
use crate::worker::events::InternalEvent;
use crate::worker::tests::{
    banners, cache_of, running_game, save_user, sign_out, state_of_alice, temp_dir, tokens_of,
    write_http, MockSink,
};
use crate::worker::{UiCommand, WorkerState};

mod inviting;
mod joins;
mod logging;

/// GOG's web services for account `111`. Unknown requests get a 404.
#[derive(Default)]
struct Site {
    answers: Mutex<HashMap<String, (&'static str, String)>>,
    requests: Mutex<Vec<String>>,
    /// While `true`, the list of friends gets no answer.
    held: watch::Sender<Option<&'static str>>,
}

const FRIENDS: &str = "GET /users/111/friends";
const INCOMING: &str = "GET /users/111/invitations";
const OUTGOING: &str = "GET /users/111/sent_invites";
const STATUSES: &str = "GET /statuses";
const INBOX: &str = "GET /clients/46899977096215655/users/111/notifications";

impl Site {
    /// Alice with the friends Bob (`2`, playing `900`) and Cleo (`3`, offline)
    /// and a request from Dan (`7`).
    async fn start() -> (Arc<Self>, String) {
        let site = Arc::new(Self::default());
        site.friends(&[("2", "Bob"), ("3", "Cleo")]);
        site.incoming(&[("7", "Dan")]);
        for empty in [OUTGOING, INBOX] {
            site.answer(empty, "200 OK", r#"{"items":[]}"#);
        }
        site.status("2", "900");
        for change in ["POST /users/111/status", "DELETE /users/111/status"] {
            site.answer(change, "204 No Content", "");
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let shared = site.clone();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let shared = shared.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 4096];
                    let n = tokio::io::AsyncReadExt::read(&mut stream, &mut buf)
                        .await
                        .unwrap_or(0);
                    let request = String::from_utf8_lossy(&buf[..n]);
                    let line = request.split(" HTTP").next().unwrap_or("").to_string();
                    shared.requests.lock().unwrap().push(line.clone());
                    let released = |held: &Option<&str>| held.is_none_or(|h| !line.starts_with(h));
                    let _ = shared.held.subscribe().wait_for(released).await;
                    let (status, body) = shared.answer_to(&line);
                    write_http(&mut stream, status, &body).await;
                });
            }
        });
        (site, base)
    }

    fn answer(&self, request: &str, status: &'static str, body: &str) {
        let answer = (status, body.to_string());
        self.answers.lock().unwrap().insert(request.into(), answer);
    }

    fn answer_to(&self, line: &str) -> (&'static str, String) {
        let path = line.split('?').next().unwrap_or_default();
        let answers = self.answers.lock().unwrap();
        let answer = answers.get(line).or_else(|| answers.get(path));
        answer.cloned().unwrap_or(("404 Not Found", "{}".into()))
    }

    fn friends(&self, people: &[(&str, &str)]) {
        let items: Vec<String> = people
            .iter()
            .map(|(id, name)| {
                format!(r#"{{"user_id":"{id}","username":"{name}","friend_status":"friend"}}"#)
            })
            .collect();
        let body = format!(r#"{{"items":[{}]}}"#, items.join(","));
        self.answer(FRIENDS, "200 OK", &body);
    }

    fn incoming(&self, people: &[(&str, &str)]) {
        let items: Vec<String> = people
            .iter()
            .map(|(id, name)| format!(r#"{{"friend_user_id":"{id}","friend_username":"{name}"}}"#))
            .collect();
        let body = format!(r#"{{"items":[{}]}}"#, items.join(","));
        self.answer(INCOMING, "200 OK", &body);
    }

    /// `user_id` is playing `game_id`; everyone else is offline.
    fn status(&self, user_id: &str, game_id: &str) {
        let body = format!(
            r#"{{"items":[{{"user_id":"{user_id}","client_id":"5{game_id}","game_id":"{game_id}","data":{{}}}}]}}"#
        );
        self.answer(STATUSES, "200 OK", &body);
    }

    fn count(&self, request: &str) -> usize {
        let requests = self.requests.lock().unwrap();
        requests.iter().filter(|r| r.starts_with(request)).count()
    }
}

#[derive(Default)]
struct Shown(Mutex<Vec<String>>);

impl DesktopNotifier for Shown {
    fn notify(&self, _title: String, body: String) {
        self.0.lock().unwrap().push(body);
    }
}

struct Rig {
    dir: PathBuf,
    state: WorkerState,
    sink: Arc<MockSink>,
    ev_rx: mpsc::UnboundedReceiver<InternalEvent>,
    site: Arc<Site>,
    /// Where the site is.
    base: String,
    shown: Arc<Shown>,
}

impl Rig {
    /// Alice is signed in and her friends are on screen.
    async fn new(tag: &str) -> Self {
        let mut rig = Self::not_started(tag).await;
        rig.state.start_social();
        rig.loaded().await;
        rig
    }

    async fn not_started(tag: &str) -> Self {
        let dir = temp_dir(tag);
        let (state, sink, ev_rx) = state_of_alice(&dir, Some(&tokens_of("111", "alice")));
        let (site, base) = Site::start().await;
        let shown = Arc::new(Shown::default());
        let state = WorkerState {
            social_client: SocialClient::with_base_urls(&base, &base, &base, &base).unwrap(),
            notifier: shown.clone(),
            ..state
        };
        Self {
            dir,
            state,
            sink,
            ev_rx,
            site,
            base,
            shown,
        }
    }

    /// Handles events until `done`.
    async fn until(&mut self, what: &str, done: impl Fn(&Self) -> bool) {
        let limit = tokio::time::Instant::now() + Duration::from_secs(10);
        while !done(self) {
            match tokio::time::timeout_at(limit, self.ev_rx.recv()).await {
                Ok(event) => self.state.handle_internal(event.unwrap()).await,
                Err(_) => panic!("timed out: {what}"),
            }
        }
    }

    /// Until no request for the lists is under way.
    async fn loaded(&mut self) {
        self.until("the lists", |r| !r.refreshing()).await;
    }

    fn refreshing(&self) -> bool {
        self.state
            .social_runtime
            .as_ref()
            .is_some_and(SocialRuntime::is_refreshing)
    }

    /// Until our online status was set (`POST`) or removed (`DELETE`) `count` times.
    async fn status_requests(&self, method: &str, count: usize) {
        let request = format!("{method} /users/111/status");
        let limit = tokio::time::Instant::now() + Duration::from_secs(10);
        while self.site.count(&request) < count {
            assert!(tokio::time::Instant::now() < limit, "timed out: {request}");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(self.site.count(&request), count);
    }

    fn save_config(&self, appear_online: bool) {
        let mut config = AppConfig::default_for_host();
        config.games.clear();
        config.social.appear_online = appear_online;
        config.save_atomic(&config_file_path(&self.dir)).unwrap();
    }

    async fn event(&mut self, event: SocialEvent) {
        let social_generation = self.state.social_generation;
        let event = InternalEvent::Social {
            social_generation,
            event,
        };
        self.state.handle_internal(event).await;
    }

    async fn live(&mut self, parsed: ParsedTopicEvent) {
        let event = PusherEvent::TopicMessage {
            topic: "friends".into(),
            content: String::new(),
            id: 1,
            parsed: Some(parsed),
        };
        self.event(SocialEvent::Live(event)).await;
    }

    async fn command(&mut self, command: SocialCommand) {
        self.state.handle_command(UiCommand::Social(command)).await;
    }

    fn view(&self) -> SocialSnapshot {
        self.sink.social.lock().unwrap().last().unwrap().clone()
    }

    fn friends(&self) -> Vec<(String, String)> {
        let rows = self.view().friends.into_iter();
        rows.map(|f| (f.username, f.subtitle)).collect()
    }

    fn errors(&self) -> Vec<String> {
        let shown = banners(&self.sink).into_iter();
        shown.filter(|b| b.0).map(|b| b.1).collect()
    }
}

impl Drop for Rig {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn row(name: &str, subtitle: &str) -> (String, String) {
    (name.into(), subtitle.into())
}

fn friend(user_id: &str, username: &str) -> Friend {
    Friend {
        user_id: user_id.into(),
        username: username.into(),
    }
}

fn online() -> FriendPresence {
    FriendPresence {
        state: PresenceState::Online,
        client_id: None,
        game_id: None,
        status_text: None,
        connect: None,
    }
}

#[tokio::test]
async fn test_start_shows_friends_requests_and_presence() {
    let rig = Rig::new("social_start").await;
    let view = rig.view();
    assert!(view.signed_in && view.has_attention);
    assert_eq!(
        rig.friends(),
        [row("Bob", "In Game"), row("Cleo", "Offline")]
    );
    assert_eq!(view.incoming[0].username, "Dan");
    assert_eq!(view.pill, "○ Friends: Connecting");
    assert_eq!(rig.errors(), [""; 0]);
}

#[tokio::test]
async fn test_events_from_an_old_generation_are_dropped() {
    let mut rig = Rig::new("social_old_generation").await;
    for event in [
        SocialEvent::Friends {
            number: 1_000,
            friends: vec![],
        },
        SocialEvent::SignInLost,
        SocialEvent::Live(PusherEvent::AuthLost),
    ] {
        let event = InternalEvent::Social {
            social_generation: rig.state.social_generation + 1,
            event,
        };
        rig.state.handle_internal(event).await;
    }
    assert_eq!(rig.friends().len(), 2);
    assert!(!rig.state.auth_view.expired);
}

#[tokio::test]
async fn test_older_response_does_not_overwrite_a_newer_one() {
    let mut rig = Rig::new("social_order").await;
    let list = |number, name| SocialEvent::Friends {
        number,
        friends: vec![friend("2", name), friend("3", "Cleo")],
    };
    rig.event(list(1_002, "Newer")).await;
    rig.event(list(1_001, "Older")).await;
    assert_eq!(rig.view().friends[0].username, "Newer");

    let presence = |number, user: &str, p| SocialEvent::Presence {
        number,
        presence: HashMap::from([(user.to_string(), p)]),
    };
    let offline = FriendPresence {
        state: PresenceState::Offline,
        ..online()
    };
    rig.event(presence(1_004, "2", online())).await;
    rig.event(presence(1_003, "2", offline)).await;
    // The order counts for each user separately.
    rig.event(presence(1_003, "3", online())).await;
    assert_eq!(
        rig.friends(),
        [row("Cleo", "Online"), row("Newer", "Online")]
    );
}

#[tokio::test]
async fn test_failed_refresh_keeps_the_list_and_shows_one_error() {
    let mut rig = Rig::new("social_502").await;
    rig.site.answer(FRIENDS, "502 Bad Gateway", "<html></html>");
    for event in [
        None,
        Some(SocialEvent::LiveLagged),
        Some(SocialEvent::Live(PusherEvent::Connected)),
    ] {
        match event {
            None => rig.command(SocialCommand::Refresh).await,
            Some(event) => rig.event(event).await,
        }
        rig.until("a refresh", |r| r.refreshing()).await;
        rig.loaded().await;
        assert!(rig
            .view()
            .problem
            .starts_with("Could not update your friends: "));
        assert_eq!(rig.friends().len(), 2);
    }
    // On the Friends tab only: a banner could cover something more important.
    assert_eq!(rig.errors(), [""; 0]);
    rig.site.friends(&[("2", "Bob")]);
    rig.command(SocialCommand::Refresh).await;
    rig.loaded().await;
    assert_eq!(rig.view().problem, "");
}

#[tokio::test]
async fn test_presence_outage_hides_no_requests() {
    let mut rig = Rig::new("social_presence_outage").await;
    rig.site.answer(STATUSES, "503 Service Unavailable", "");
    rig.site.answer("POST /users/111/friends/7", "200 OK", "{}");
    rig.site.incoming(&[("8", "Eve")]);
    rig.command(SocialCommand::Accept("7".into())).await;
    rig.until("the reply", |r| r.refreshing()).await;
    rig.loaded().await;
    let view = rig.view();
    assert_eq!(view.incoming.len(), 1);
    assert_eq!(view.incoming[0].username, "Eve");
    assert!(rig.state.social.busy.is_empty(), "the lists show it");
    assert_ne!(view.problem, "");

    // The same for each of the lists.
    rig.site.incoming(&[("7", "Dan")]);
    rig.site.answer(FRIENDS, "503 Service Unavailable", "");
    rig.site.status("3", "999");
    rig.command(SocialCommand::Refresh).await;
    rig.loaded().await;
    assert_eq!(rig.view().incoming[0].username, "Dan");
    // Still asks about the friends it knows.
    assert_eq!(rig.friends()[0], ("Cleo".into(), "In Game".into()));
}

#[tokio::test]
async fn test_failed_presence_is_made_up_for() {
    let mut rig = Rig::new("social_presence_502").await;
    let failed = || SocialEvent::PresenceFailed(NebulaError::SocialHttp { status: 502 });
    rig.event(SocialEvent::Live(PusherEvent::Connected)).await;
    rig.loaded().await;
    rig.event(failed()).await;
    assert_eq!(rig.view().problem, "", "the next refresh may work");
    rig.event(SocialEvent::Tick).await;
    rig.event(SocialEvent::Tick).await;
    assert!(rig.refreshing(), "no event would make up for it");
    rig.loaded().await;

    // One that fails during a refresh may be newer than what the refresh got.
    rig.command(SocialCommand::Refresh).await;
    let before = rig.site.count(OUTGOING);
    rig.event(failed()).await;
    rig.loaded().await;
    assert_eq!(rig.site.count(OUTGOING), before + 2);
}

#[tokio::test]
async fn test_changed_row_stays_disabled_until_the_lists_are_fetched() {
    let mut rig = Rig::new("social_settling").await;
    rig.site.answer("POST /users/111/friends/7", "200 OK", "{}");
    rig.site.answer(FRIENDS, "502 Bad Gateway", "");
    rig.command(SocialCommand::Accept("7".into())).await;
    rig.until("the reply", |r| r.refreshing()).await;
    rig.loaded().await;
    assert!(rig.view().incoming[0].busy, "still an old list");
    rig.site.friends(&[("7", "Dan")]);
    rig.command(SocialCommand::Refresh).await;
    rig.loaded().await;
    assert!(!rig.view().incoming[0].busy);
}

#[tokio::test]
async fn test_failed_change_is_not_covered_by_the_failed_refresh() {
    let mut rig = Rig::new("social_change_offline").await;
    rig.site.answer(FRIENDS, "502 Bad Gateway", "");
    let accept = "POST /users/111/friends/7";
    rig.site.answer(accept, "502 Bad Gateway", "");
    rig.command(SocialCommand::Accept("7".into())).await;
    rig.until("the reply", |r| r.refreshing()).await;
    rig.loaded().await;
    let errors = rig.errors();
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(errors[0].starts_with("Could not accept Dan's friend request: "));
}

#[tokio::test]
async fn test_double_click_sends_one_request() {
    let mut rig = Rig::new("social_double_click").await;
    let accept = "POST /users/111/friends/7";
    rig.site.answer(accept, "200 OK", "{}");
    rig.command(SocialCommand::Accept("7".into())).await;
    rig.command(SocialCommand::Accept("7".into())).await;
    assert!(rig.view().incoming[0].busy);

    // The row stays disabled until the lists show what happened.
    rig.site.incoming(&[]);
    rig.site
        .friends(&[("2", "Bob"), ("3", "Cleo"), ("7", "Dan")]);
    rig.until("the reply", |r| r.refreshing()).await;
    assert!(rig.view().incoming[0].busy);
    assert_eq!(
        banners(&rig.sink).last().unwrap().1,
        "You and Dan are now friends."
    );
    rig.loaded().await;
    assert_eq!(rig.site.count(accept), 1);
    assert!(rig.view().incoming.is_empty());
    assert_eq!(rig.view().friend_count, 3);
    assert!(rig.state.social.busy.is_empty());
}

#[tokio::test]
async fn test_refused_change_says_why_and_frees_the_row() {
    let mut rig = Rig::new("social_refused").await;
    rig.site.answer(
        "DELETE /users/111/invites/7",
        "409 Conflict",
        r#"{"error":"invite_not_exist"}"#,
    );
    rig.site.incoming(&[]);
    rig.command(SocialCommand::Decline("7".into())).await;
    rig.until("the reply", |r| r.state.social.busy.is_empty())
        .await;
    assert_eq!(
        rig.errors(),
        ["Could not decline Dan's friend request: This friend request no longer exists."]
    );
    // GOG knows better than our list, so it is fetched again.
    rig.loaded().await;
    assert!(rig.view().incoming.is_empty());
}

#[tokio::test]
async fn test_remove_a_friend() {
    let mut rig = Rig::new("social_remove").await;
    let remove = "DELETE /users/111/friends/3";
    rig.site.answer(remove, "200 OK", "{}");
    rig.site.friends(&[("2", "Bob")]);
    rig.command(SocialCommand::SelectFriend("3".into())).await;
    rig.command(SocialCommand::Remove("3".into())).await;
    assert!(rig.view().detail.unwrap().busy);
    rig.until("the reply", |r| r.refreshing()).await;
    let shown = banners(&rig.sink);
    assert_eq!(shown.last().unwrap().1, "Removed Cleo from your friends.");
    rig.loaded().await;
    assert_eq!(rig.site.count(remove), 1);
    assert_eq!(rig.friends(), [row("Bob", "In Game")]);
    assert_eq!(rig.view().detail, None);

    // Asking them again must not turn the page.
    let sent = r#"{"items":[{"id":"3","user_id":"3","date_created":"2026-12-25T16:38:35+00:00"}]}"#;
    rig.site.answer(OUTGOING, "200 OK", sent);
    let cleo = r#"{"items":[{"id":"3","username":"Cleo"}]}"#;
    rig.site.answer("GET /users?ids=3", "200 OK", cleo);
    rig.command(SocialCommand::Refresh).await;
    rig.loaded().await;
    assert_eq!(rig.view().outgoing.len(), 1);
    assert_eq!(rig.view().detail, None);
}

#[tokio::test]
async fn test_search_and_send_a_request() {
    let mut rig = Rig::new("social_search").await;
    let searched = |r: &Rig| !r.view().search.searching;
    rig.command(SocialCommand::Search("  ".into())).await;
    assert_eq!(rig.site.count("GET /users?"), 0);

    rig.command(SocialCommand::Search("nobody".into())).await;
    assert!(rig.view().search.searching);
    rig.until("no result", searched).await;
    assert!(rig.view().search.message.starts_with("No one found."));

    rig.site.answer(
        "GET /users?username=Eve&use_privacy_settings=true",
        "200 OK",
        r#"{"id":"8","username":"Eve"}"#,
    );
    // Only the answer to the latest search counts.
    rig.command(SocialCommand::Search("nobody".into())).await;
    rig.command(SocialCommand::Search(" Eve ".into())).await;
    rig.until("a result", searched).await;
    assert_eq!(rig.view().search.result.unwrap().username, "Eve");

    let send = "PUT /users/111/friends/8";
    rig.site.answer(send, "201 Created", "{}");
    rig.command(SocialCommand::SendRequest("8".into())).await;
    assert!(rig.view().search.result.unwrap().busy);
    rig.until("the request", |r| r.refreshing()).await;
    assert_eq!(
        banners(&rig.sink).last().unwrap().1,
        "Friend request sent to Eve."
    );
    rig.loaded().await;
    assert_eq!(rig.site.count(send), 1);
}

#[tokio::test]
async fn test_presence_push_refetches_only_marked_users() {
    let mut rig = Rig::new("social_presence").await;
    let before = rig.site.requests.lock().unwrap().len();
    rig.site.status("3", "901");
    // Not a friend: nothing to show.
    for user_id in ["3", "2", "3", "99"] {
        let user_id = user_id.to_string();
        rig.live(ParsedTopicEvent::PresenceUpdated { user_id })
            .await;
    }
    rig.until("Cleo's game", |r| r.friends()[0].0 == "Cleo")
        .await;
    assert_eq!(
        rig.friends(),
        [row("Cleo", "In Game"), row("Bob", "Offline")]
    );
    let mut requests = rig.site.requests.lock().unwrap()[before..].to_vec();
    // The inbox is read on its own, so its first request can still come in here.
    requests.retain(|r| !r.ends_with("/status") && !r.starts_with(INBOX));
    assert_eq!(requests.len(), 1, "{requests:?}");
    assert!(["2,3", "3,2"].iter().any(|ids| requests[0].ends_with(ids)));
}

#[tokio::test]
async fn test_first_connected_triggers_a_full_refresh() {
    let mut rig = Rig::new("social_connected").await;
    rig.site.friends(&[("2", "Bob")]);
    rig.event(SocialEvent::Live(PusherEvent::Connected)).await;
    assert!(rig.refreshing());
    rig.loaded().await;
    assert_eq!(rig.view().pill, "● Friends: 1 online · 1 req");
    assert_eq!(rig.friends().len(), 1);

    rig.event(SocialEvent::Live(PusherEvent::Disconnected))
        .await;
    assert_eq!(rig.view().pill, "○ Friends: Reconnecting");
    assert!(!rig.refreshing());

    // Events were lost, so anything may have changed.
    rig.site.friends(&[]);
    rig.event(SocialEvent::LiveLagged).await;
    rig.until("an empty list", |r| r.friends().is_empty()).await;
}

#[tokio::test]
async fn test_friend_who_quits_goes_offline_while_connected() {
    // GOG announces who comes online, but not who leaves.
    let mut rig = Rig::new("social_friend_quits").await;
    rig.event(SocialEvent::Live(PusherEvent::Connected)).await;
    rig.loaded().await;
    assert_eq!(rig.friends()[0], row("Bob", "In Game"));

    rig.site.answer(STATUSES, "200 OK", r#"{"items":[]}"#);
    let (lists, statuses) = (rig.site.count(FRIENDS), rig.site.count(STATUSES));
    rig.event(SocialEvent::Tick).await;
    rig.event(SocialEvent::Tick).await;
    rig.until("Bob to be offline", |r| {
        r.friends()[0] == row("Bob", "Offline")
    })
    .await;
    assert_eq!(rig.site.count(STATUSES), statuses + 1, "every two minutes");
    assert_eq!(
        rig.site.count(FRIENDS),
        lists,
        "changes to it are announced"
    );

    // On the Friends tab, every minute.
    rig.site.status("2", "900");
    rig.state
        .handle_command(UiCommand::SetTab(TabKind::Friends))
        .await;
    rig.event(SocialEvent::Tick).await;
    rig.until("Bob to be back", |r| {
        r.friends()[0] == row("Bob", "In Game")
    })
    .await;
    assert_eq!(rig.site.count(FRIENDS), lists);
}

#[tokio::test]
async fn test_a_change_during_a_refresh_is_not_missed() {
    let mut rig = Rig::new("social_again").await;
    rig.event(SocialEvent::Live(PusherEvent::Connected)).await;
    let first = rig.site.count(OUTGOING);
    rig.event(SocialEvent::Live(PusherEvent::Connected)).await;
    rig.event(SocialEvent::Live(PusherEvent::Connected)).await;
    rig.loaded().await;
    assert_eq!(rig.site.count(OUTGOING), first + 2);
}

#[tokio::test(start_paused = true)]
async fn test_fallback_refresh_runs_only_while_disconnected() {
    // Reads the clock only: every refresh is ended by hand.
    let mut rig = Rig::not_started("social_fallback").await;
    rig.state.start_social();
    let started = tokio::time::Instant::now();
    let refreshes = |rig: &mut Rig| {
        let was = rig.refreshing();
        rig.state.social_runtime.as_mut().unwrap().end_refresh(true);
        was
    };
    assert!(refreshes(&mut rig), "the first one");

    let mut at = Vec::new();
    while started.elapsed() < Duration::from_secs(250) {
        match rig.ev_rx.recv().await.unwrap() {
            InternalEvent::Social {
                event: SocialEvent::Tick,
                ..
            } => rig.event(SocialEvent::Tick).await,
            _ => continue,
        }
        if refreshes(&mut rig) {
            at.push(started.elapsed().as_secs());
        }
    }
    assert_eq!(at, [120, 240], "elsewhere");

    rig.state
        .handle_command(UiCommand::SetTab(TabKind::Friends))
        .await;
    for _ in 0..2 {
        rig.event(SocialEvent::Tick).await;
        assert!(refreshes(&mut rig), "on the Friends tab");
    }

    rig.event(SocialEvent::Live(PusherEvent::Connected)).await;
    refreshes(&mut rig);
    for _ in 0..3 {
        rig.event(SocialEvent::Tick).await;
        assert!(!refreshes(&mut rig), "while connected");
    }
    // Unless the last refresh failed: no event would make up for it.
    rig.event(SocialEvent::Loaded {
        lists_fetched: false,
        result: Err(NebulaError::SocialHttp { status: 502 }),
    })
    .await;
    rig.event(SocialEvent::Tick).await;
    assert!(refreshes(&mut rig));
}

#[tokio::test]
async fn test_friend_request_push_notifies_once_if_enabled() {
    let mut rig = Rig::new("social_notify").await;
    for enabled in [true, false] {
        rig.state.config.social.desktop_notifications = enabled;
        rig.live(ParsedTopicEvent::FriendRequestReceived {
            user_id: "8".into(),
            username: "Eve".into(),
        })
        .await;
    }
    assert_eq!(
        *rig.shown.0.lock().unwrap(),
        ["Eve wants to be friends on GOG"]
    );
    rig.site.incoming(&[("7", "Dan"), ("8", "Eve")]);
    rig.until("the request", |r| r.view().incoming.len() == 2)
        .await;
}

#[tokio::test]
async fn test_library_sync_updates_friend_game_titles() {
    let mut rig = Rig::new("social_titles").await;
    let generation = rig
        .state
        .sync_slot
        .start(|_| tokio::spawn(std::future::pending()));
    let mut cache: LibraryCache = cache_of("111");
    cache.games = library_games("900", "Songs of Conquest");
    let result = Ok(cache);
    rig.state
        .handle_internal(InternalEvent::SyncFinished { generation, result })
        .await;
    assert_eq!(rig.friends()[0], row("Bob", "Songs of Conquest"));
}

fn library_games(id: &str, title: &str) -> Vec<nebula_core::library::OwnedGame> {
    vec![nebula_core::library::OwnedGame {
        id: id.parse().unwrap(),
        title: title.into(),
        slug: "game".into(),
        image: None,
        works_on: Default::default(),
        dlc_count: 0,
    }]
}

#[tokio::test]
async fn test_sign_out_stops_everything() {
    let mut rig = Rig::new("social_sign_out").await;
    rig.status_requests("POST", 1).await;
    rig.command(SocialCommand::SetFilter("bo".into())).await;
    rig.live(ParsedTopicEvent::FriendListChanged).await;
    rig.site.held.send_replace(Some(FRIENDS));
    let (friends, presence) = (rig.site.count(FRIENDS), rig.site.count(STATUSES));
    rig.command(SocialCommand::Refresh).await;
    let limit = tokio::time::Instant::now() + Duration::from_secs(10);
    while rig.site.count(FRIENDS) == friends {
        assert!(tokio::time::Instant::now() < limit, "no request");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    rig.state.handle_command(sign_out("111")).await;
    rig.site.held.send_replace(None);
    let view = rig.view();
    assert!(!view.signed_in && view.friends.is_empty() && !view.has_attention);
    assert_eq!(view.pill, "Friends (Sign in)");
    assert_eq!(view.social_generation, 1);
    assert!(rig.state.social.filter.is_empty());

    // Longer than the wait before a pushed change is fetched.
    tokio::time::sleep(Duration::from_millis(700)).await;
    rig.status_requests("DELETE", 1).await;
    assert_eq!(rig.site.count(STATUSES), presence, "the refresh stopped");
    let requests = rig.site.requests.lock().unwrap().len();
    while let Ok(event) = rig.ev_rx.try_recv() {
        rig.state.handle_internal(event).await;
    }
    rig.command(SocialCommand::Refresh).await;
    rig.command(SocialCommand::Accept("7".into())).await;
    rig.command(SocialCommand::Search("Eve".into())).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(rig.site.requests.lock().unwrap().len(), requests);
    assert!(rig.view().friends.is_empty());
}

#[tokio::test]
async fn test_quit_shows_us_as_offline() {
    let mut rig = Rig::new("social_quit").await;
    rig.status_requests("POST", 1).await;
    rig.state.perform_quit().await;
    assert!(*rig.sink.quit_ready.lock().unwrap());
    // Not a moment later: by then the program has ended.
    assert_eq!(rig.site.count("DELETE /users/111/status"), 1);
}

#[tokio::test]
async fn test_appear_online_is_respected_from_the_start() {
    let mut rig = Rig::not_started("social_hidden").await;
    rig.state.config.social.appear_online = false;
    rig.state.start_social();
    rig.loaded().await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(rig.site.count("POST /users/111/status"), 0);
}

#[tokio::test]
async fn test_unreadable_config_does_not_show_us_as_online() {
    let mut rig = Rig::not_started("social_bad_config").await;
    std::fs::write(config_file_path(&rig.dir), "[social\n").unwrap();
    rig.state.handle_command(UiCommand::Init).await;
    rig.loaded().await;
    assert_eq!(rig.friends().len(), 2, "everything else works");
    assert!(!rig.state.config.social.desktop_notifications);
    tokio::time::sleep(Duration::from_millis(100)).await;
    // They may have chosen not to be shown.
    rig.status_requests("POST", 0).await;

    rig.save_config(true);
    rig.state
        .handle_command(UiCommand::OpenRunnerSettings)
        .await;
    rig.status_requests("POST", 1).await;
}

#[tokio::test]
async fn test_setting_changed_in_the_file_reaches_the_online_status() {
    let mut rig = Rig::not_started("social_edited_config").await;
    rig.save_config(true);
    rig.state.handle_command(UiCommand::Init).await;
    rig.status_requests("POST", 1).await;
    rig.save_config(false);
    rig.state
        .handle_command(UiCommand::OpenRunnerSettings)
        .await;
    rig.status_requests("DELETE", 1).await;
}

#[tokio::test]
async fn test_saving_settings_updates_the_running_heartbeat() {
    let mut rig = Rig::not_started("social_settings").await;
    rig.save_config(true);
    rig.state.handle_command(UiCommand::Init).await;
    rig.status_requests("POST", 1).await;
    let hidden = |rig: &Rig| {
        UiCommand::SaveRunnerSettings(RunnerSettingsDraft {
            appear_online: false,
            desktop_notifications: false,
            ..RunnerSettingsDraft::from_config(&rig.state.config)
        })
    };

    // Not saved, so not applied either.
    let good = std::fs::read(config_file_path(&rig.dir)).unwrap();
    std::fs::write(config_file_path(&rig.dir), "[social\n").unwrap();
    let save = hidden(&rig);
    rig.state.handle_command(save).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    rig.status_requests("DELETE", 0).await;

    std::fs::write(config_file_path(&rig.dir), good).unwrap();
    let save = hidden(&rig);
    rig.state.handle_command(save).await;
    let saved = AppConfig::load_or_init(&config_file_path(&rig.dir))
        .unwrap()
        .social;
    assert!(!saved.appear_online && !saved.desktop_notifications);
    rig.status_requests("DELETE", 1).await;
}

#[tokio::test]
async fn test_background_services_notice_another_account() {
    let mut rig = Rig::not_started("social_switched").await;
    save_user(&rig.dir, &tokens_of("222", "bob"));
    rig.state.start_social();
    // Each of them on its own.
    let (mut live, mut status, mut lists) = (None, None, None);
    let limit = tokio::time::Instant::now() + Duration::from_secs(10);
    while live.is_none() || status.is_none() || lists.is_none() {
        let event = tokio::time::timeout_at(limit, rig.ev_rx.recv());
        let event = event.await.expect("all three").unwrap();
        let InternalEvent::Social { event: kind, .. } = &event else {
            continue;
        };
        match kind {
            SocialEvent::Live(PusherEvent::AuthLost) => live = Some(event),
            SocialEvent::SignInLost => status = Some(event),
            SocialEvent::Loaded { result: Err(_), .. } => lists = Some(event),
            _ => {}
        }
    }
    for event in [live, status, lists] {
        rig.state.handle_internal(event.unwrap()).await;
    }
    assert_eq!(rig.state.auth_view.user_id, "222");
    assert_eq!(rig.state.social_generation, 1);
    assert!(rig.state.social_runtime.is_some(), "bob's friends");
    assert!(rig.view().friends.is_empty(), "none of alice's");
}

#[tokio::test]
async fn test_expired_session_stops_until_the_sign_in_works_again() {
    let mut rig = Rig::new("social_expired").await;
    rig.event(SocialEvent::Live(PusherEvent::AuthLost)).await;
    assert!(rig.state.social_runtime.is_none());
    let view = rig.view();
    assert!(view.signed_in && view.auth_expired && view.friends.is_empty());

    // As after a library sync.
    let (social_generation, result) = (1, Ok(tokens_of("111", "alice")));
    rig.state
        .handle_internal(InternalEvent::TokensChecked {
            social_generation,
            result,
        })
        .await;
    rig.loaded().await;
    assert!(!rig.view().auth_expired);
    assert_eq!(rig.friends().len(), 2);
}

async fn comm_server(tokens: AuthTokens) -> CommServer {
    let nowhere = || "http://127.0.0.1:1".to_string();
    let auth_client = AuthClient::with_base_urls(nowhere(), nowhere()).unwrap();
    CommServer::bind("127.0.0.1:0".parse().unwrap(), auth_client, tokens, None)
        .await
        .unwrap()
}

#[tokio::test]
async fn test_a_game_gets_live_events_until_it_or_the_session_ends() {
    let mut rig = Rig::new("social_bridge").await;
    let alice = comm_server(tokens_of("111", "alice")).await;
    let bob = comm_server(tokens_of("222", "bob")).await;
    // Reports to the generation on screen, which an expiry changes.
    async fn ready(rig: &mut Rig, server: &CommServer) {
        let event = InternalEvent::GameReady {
            social_generation: rig.state.social_generation,
            slug: "g1".into(),
            comm: server.handle(),
        };
        rig.state.handle_internal(event).await;
    }
    let bridge = |rig: &Rig| rig.state.social_runtime.as_ref().unwrap().bridge("g1");
    async fn ended(bridge: AbortHandle) {
        let limit = tokio::time::Instant::now() + Duration::from_secs(10);
        while !bridge.is_finished() {
            assert!(tokio::time::Instant::now() < limit, "still running");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    ready(&mut rig, &bob).await;
    assert!(bridge(&rig).is_none(), "not this account's game");
    // As the launcher does it.
    rig.state.game_ready_hook("g1")(alice.handle());
    rig.until("the bridge", |r| bridge(r).is_some()).await;
    let first = bridge(&rig).unwrap();
    assert!(!first.is_finished());
    rig.state
        .running_games
        .insert("g1".into(), running_game(Some("111"), 0));
    rig.state
        .handle_internal(InternalEvent::GameExited {
            slug: "g1".into(),
            result: Ok(0),
            was_running: true,
        })
        .await;
    assert!(bridge(&rig).is_none());
    ended(first).await;

    ready(&mut rig, &alice).await;
    let second = bridge(&rig).unwrap();
    rig.event(SocialEvent::SignInLost).await;
    assert!(rig.state.auth_view.expired);
    ended(second).await;

    // A game that starts after an expiry ends the expiry.
    ready(&mut rig, &alice).await;
    assert!(!rig.state.auth_view.expired);
    assert!(bridge(&rig).is_some());
}

#[tokio::test]
async fn test_switching_to_friends_keeps_game_rows_and_selection() {
    let mut rig = Rig::new("social_tabs").await;
    let mut cache = cache_of("111");
    cache.games = library_games("900", "Songs of Conquest");
    rig.state.library_cache = Some(cache);
    rig.state
        .handle_command(UiCommand::SetTab(TabKind::Library))
        .await;
    let last = |rig: &Rig| rig.sink.snapshots.lock().unwrap().last().unwrap().clone();
    let before = last(&rig);
    assert_eq!(before.rows.len(), 1);
    assert_eq!(before.selected_key, Some(GameKey::Library("900".into())));

    rig.state
        .handle_command(UiCommand::SetTab(TabKind::Friends))
        .await;
    let after = last(&rig);
    assert_eq!(after.tab, TabKind::Friends);
    assert_eq!(after.rows, before.rows);
    assert_eq!(after.selected_key, before.selected_key);
}

#[tokio::test]
async fn test_unchanged_snapshot_is_not_pushed_again() {
    let mut rig = Rig::new("social_unchanged").await;
    let pushed = |rig: &Rig| rig.sink.social.lock().unwrap().len();
    let before = pushed(&rig);
    rig.command(SocialCommand::Refresh).await;
    rig.loaded().await;
    rig.state.push_snapshot_and_maybe_cover();
    assert_eq!(pushed(&rig), before);
    rig.command(SocialCommand::SelectFriend("2".into())).await;
    assert_eq!(pushed(&rig), before + 1);
    assert_eq!(rig.view().detail.unwrap().username, "Bob");
    rig.command(SocialCommand::SelectFriend(String::new()))
        .await;
    assert_eq!(rig.view().detail, None);
}
