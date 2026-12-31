//! Connects the Friends tab, the status pill and the remove dialog to the worker.

use nebula_core::social::invites::InviteKey;
use nebula_core::social::models::{PresenceState, Relationship};
use slint::{ComponentHandle, Model, ModelRc, SharedString, VecModel};
use tokio::sync::mpsc::UnboundedSender;

use crate::join_state::ActionView;
use crate::social_state::{
    HeldLaunchView, InviteView, PersonRow, SocialSnapshot, NO_FRIENDS, WAITING_FOR_FRIENDS,
};
use crate::state::title_monogram;
use crate::ui_model::show_rows;
use crate::worker::{SocialCommand, UiCommand};
use crate::{
    MainWindow, PresenceKind, RelationKind, SlintAction, SlintHeldLaunch, SlintInvite,
    SlintLaunchOption, SlintPerson, SlintSocialRow, SocialBridge, SocialRowKind,
};

/// Whether something typed or opened in session `then` belongs to another
/// session than the one on screen now.
fn is_other_session(then: i32, now: u64) -> bool {
    i64::from(then) != now as i64
}

/// Whether the dialog that asks about removing `user_id` must close, because they
/// are no friend of the account on screen any more.
fn closes_remove_dialog(opened_in: i32, user_id: &str, snapshot: &SocialSnapshot) -> bool {
    // The dialog is always about the person on the right-hand side.
    let still_friends = snapshot
        .detail
        .as_ref()
        .is_some_and(|d| d.user_id == user_id && d.relationship == Relationship::Friends);
    is_other_session(opened_in, snapshot.social_generation) || !still_friends
}

pub fn presence_kind(state: PresenceState) -> PresenceKind {
    match state {
        PresenceState::Offline => PresenceKind::Offline,
        PresenceState::Online => PresenceKind::Online,
        PresenceState::InGame => PresenceKind::InGame,
    }
}

fn relation_kind(relationship: Relationship) -> RelationKind {
    match relationship {
        Relationship::None => RelationKind::Stranger,
        Relationship::Friends => RelationKind::Friend,
        Relationship::RequestReceived => RelationKind::Incoming,
        Relationship::RequestSent => RelationKind::Outgoing,
    }
}

/// Has no number until GOG told us how many there are.
fn friends_label(snapshot: &SocialSnapshot) -> String {
    if snapshot.loaded {
        format!("Friends ({})", snapshot.friend_count)
    } else {
        "Friends".into()
    }
}

/// The sidebar from top to bottom.
fn sidebar_rows(snapshot: &SocialSnapshot, filtered: bool) -> Vec<SlintSocialRow> {
    let text = |kind, title: String| SlintSocialRow {
        kind,
        title: title.into(),
        ..SlintSocialRow::default()
    };
    let person = |kind, subtitle: &str, p: &PersonRow| SlintSocialRow {
        kind,
        user_id: p.user_id.as_str().into(),
        title: p.username.as_str().into(),
        subtitle: subtitle.into(),
        selected: p.selected,
        busy: p.busy,
        ..SlintSocialRow::default()
    };
    let mut rows = Vec::new();
    if !snapshot.incoming.is_empty() {
        let title = format!("Friend requests ({})", snapshot.incoming.len());
        rows.push(text(SocialRowKind::Heading, title));
        let incoming = snapshot.incoming.iter();
        rows.extend(incoming.map(|p| person(SocialRowKind::Incoming, "", p)));
    }
    rows.push(text(SocialRowKind::Heading, friends_label(snapshot)));
    if snapshot.friends.is_empty() {
        let note = match (snapshot.loaded, filtered && snapshot.friend_count > 0) {
            (false, _) => WAITING_FOR_FRIENDS,
            (true, true) => "No friend matches the filter.",
            (true, false) => NO_FRIENDS,
        };
        rows.push(text(SocialRowKind::Note, note.into()));
    }
    rows.extend(snapshot.friends.iter().map(|f| SlintSocialRow {
        kind: SocialRowKind::Friend,
        user_id: f.user_id.as_str().into(),
        title: f.username.as_str().into(),
        subtitle: f.subtitle.as_str().into(),
        presence: f.state.map_or(PresenceKind::Unknown, presence_kind),
        joinable: f.joinable,
        selected: f.selected,
        busy: false,
    }));
    if !snapshot.outgoing.is_empty() {
        let title = format!("Sent requests ({})", snapshot.outgoing.len());
        rows.push(text(SocialRowKind::Heading, title));
        let outgoing = snapshot.outgoing.iter();
        rows.extend(outgoing.map(|p| person(SocialRowKind::Outgoing, "Pending", p)));
    }
    rows
}

pub fn action(view: ActionView) -> SlintAction {
    SlintAction {
        label: view.label.into(),
        hint: view.hint.into(),
        enabled: view.enabled,
    }
}

pub fn apply(ui: &MainWindow, snapshot: &SocialSnapshot) {
    let bridge = ui.global::<SocialBridge>();
    // Another account must not see what was typed for the last one.
    if is_other_session(bridge.get_generation(), snapshot.social_generation) {
        bridge.set_filter_text(SharedString::new());
        bridge.set_search_text(SharedString::new());
    }
    if closes_remove_dialog(
        bridge.get_generation(),
        &bridge.get_remove_user_id(),
        snapshot,
    ) {
        bridge.set_remove_open(false);
    }
    bridge.set_generation(snapshot.social_generation as i32);

    bridge.set_signed_in(snapshot.signed_in);
    bridge.set_auth_expired(snapshot.auth_expired);
    bridge.set_pill(snapshot.pill.as_str().into());
    bridge.set_live(snapshot.live);
    bridge.set_has_attention(snapshot.has_attention);
    bridge.set_friends_label(friends_label(snapshot).into());
    bridge.set_problem(snapshot.problem.as_str().into());

    let filtered = !bridge.get_filter_text().trim().is_empty();
    let rows = sidebar_rows(snapshot, filtered);
    show_rows(
        bridge.get_rows(),
        rows,
        |r| (r.kind, r.user_id.clone()),
        |rows| bridge.set_rows(rows),
    );

    // As a list of one, so that a press on an invite cannot be released onto the
    // next one.
    show_rows(
        bridge.get_invites(),
        snapshot.invite.iter().map(slint_invite).collect(),
        |i| i.key,
        |invites| bridge.set_invites(invites),
    );

    // A new list only for a new question, so that a press on one cannot be
    // released onto the next one, and the options stay scrolled.
    let shown = bridge.get_held_launches().row_data(0).map(|held| held.key);
    let held = snapshot.held_launch.as_ref().map(slint_held_launch);
    if shown != held.as_ref().map(|held| held.key) {
        bridge.set_options_key(0);
        bridge.set_held_launches(ModelRc::new(VecModel::from_iter(held)));
    }

    bridge.set_has_person(snapshot.detail.is_some());
    if let Some(d) = &snapshot.detail {
        bridge.set_person(SlintPerson {
            user_id: d.user_id.as_str().into(),
            username: d.username.as_str().into(),
            monogram: title_monogram(&d.username).into(),
            relation: relation_kind(d.relationship),
            presence: d.state.map_or(PresenceKind::Unknown, presence_kind),
            game: d.game.as_str().into(),
            status_text: d.status_text.as_str().into(),
            join: d.join.map(action).unwrap_or_default(),
            invite: d.invite.map(action).unwrap_or_default(),
            busy: d.busy,
        });
    }

    let search = &snapshot.search;
    bridge.set_searching(search.searching);
    bridge.set_search_message(search.message.as_str().into());
    bridge.set_search_failed(search.is_error);
    bridge.set_has_result(search.result.is_some());
    if let Some(r) = &search.result {
        bridge.set_result(SlintPerson {
            user_id: r.user_id.as_str().into(),
            username: r.username.as_str().into(),
            monogram: title_monogram(&r.username).into(),
            relation: if r.is_self {
                RelationKind::Myself
            } else {
                relation_kind(r.relationship)
            },
            busy: r.busy,
            ..SlintPerson::default()
        });
    }
}

pub fn slint_invite(invite: &InviteView) -> SlintInvite {
    SlintInvite {
        key: invite.key.0 as i32,
        from: invite.from.as_str().into(),
        game: invite.game.as_str().into(),
        join: action(invite.join),
        more: invite.more as i32,
    }
}

fn slint_held_launch(held: &HeldLaunchView) -> SlintHeldLaunch {
    let options = held.options.iter().map(|option| SlintLaunchOption {
        text: option.text.expose().into(),
        has_path: option.has_path,
    });
    SlintHeldLaunch {
        key: held.key as i32,
        from: held.from.as_str().into(),
        game: held.game.as_str().into(),
        options: ModelRc::new(VecModel::from_iter(options)),
    }
}

pub fn bind(ui: &MainWindow, commands: UnboundedSender<UiCommand>) {
    let bridge = ui.global::<SocialBridge>();
    let send = |command: fn(String) -> SocialCommand| {
        let commands = commands.clone();
        move |text: SharedString| {
            let _ = commands.send(UiCommand::Social(command(text.into())));
        }
    };
    bridge.on_filter_changed(send(SocialCommand::SetFilter));
    bridge.on_select(send(SocialCommand::SelectFriend));
    bridge.on_accept(send(SocialCommand::Accept));
    bridge.on_decline(send(SocialCommand::Decline));
    bridge.on_remove(send(SocialCommand::Remove));
    bridge.on_search(send(SocialCommand::Search));
    bridge.on_send_request(send(SocialCommand::SendRequest));
    bridge.on_join_friend(send(SocialCommand::JoinFriend));
    bridge.on_invite_friend(send(SocialCommand::InviteFriend));
    let send_key = |command: fn(u64) -> SocialCommand| {
        let commands = commands.clone();
        move |key: i32| {
            let _ = commands.send(UiCommand::Social(command(key as u64)));
        }
    };
    bridge.on_join_invite(send_key(|key| SocialCommand::JoinInvite(InviteKey(key))));
    bridge.on_dismiss_invite(send_key(|key| SocialCommand::DismissInvite(InviteKey(key))));
    bridge.on_launch_held(send_key(SocialCommand::LaunchHeld));
    bridge.on_cancel_held(send_key(SocialCommand::CancelHeld));
    bridge.on_refresh(move || {
        let _ = commands.send(UiCommand::Social(SocialCommand::Refresh));
    });
}

#[cfg(test)]
mod tests {
    use std::rc::Rc;

    use slint::platform::software_renderer::{MinimalSoftwareWindow, RepaintBufferType};
    use slint::platform::{Platform, PointerEventButton, WindowAdapter, WindowEvent};
    use slint::{LogicalPosition, LogicalSize, PlatformError, Rgb8Pixel};
    use tokio::sync::mpsc::unbounded_channel;

    use super::*;
    use crate::social_state::{FriendDetail, FriendRow, OverGame, SearchView};

    fn snapshot() -> SocialSnapshot {
        SocialSnapshot {
            social_generation: 3,
            signed_in: true,
            auth_expired: false,
            pill: String::new(),
            has_attention: true,
            invite: None,
            loaded: true,
            problem: String::new(),
            live: true,
            friend_count: 1,
            incoming: vec![],
            friends: vec![FriendRow {
                user_id: "1".into(),
                username: "Bea".into(),
                state: Some(PresenceState::Online),
                subtitle: "Online".into(),
                joinable: false,
                selected: true,
            }],
            outgoing: vec![],
            detail: Some(FriendDetail {
                user_id: "1".into(),
                username: "Bea".into(),
                relationship: Relationship::Friends,
                state: Some(PresenceState::Online),
                game: String::new(),
                status_text: String::new(),
                join: None,
                invite: None,
                busy: false,
            }),
            search: SearchView::default(),
            over_game: OverGame::default(),
            held_launch: None,
        }
    }

    #[test]
    fn test_an_unknown_status_is_not_shown_as_offline() {
        let mut snapshot = snapshot();
        for (state, shown) in [
            (None, PresenceKind::Unknown),
            (Some(PresenceState::Offline), PresenceKind::Offline),
        ] {
            snapshot.friends[0].state = state;
            let rows = sidebar_rows(&snapshot, false);
            let friend = rows.iter().find(|r| r.kind == SocialRowKind::Friend);
            assert_eq!(friend.unwrap().presence, shown);
        }
    }

    #[test]
    fn test_inputs_clear_only_when_the_generation_changes() {
        assert!(is_other_session(-1, 0));
        assert!(!is_other_session(3, 3));
        assert!(is_other_session(3, 4));
    }

    #[test]
    fn test_remove_dialog_closes_when_the_friend_disappears() {
        let mut shown = snapshot();
        assert!(!closes_remove_dialog(3, "1", &shown));
        assert!(closes_remove_dialog(2, "1", &shown), "another account");
        assert!(closes_remove_dialog(3, "2", &shown), "someone else");
        // Hidden by the filter, but still a friend.
        shown.friends.clear();
        assert!(!closes_remove_dialog(3, "1", &shown));
        shown.detail.as_mut().unwrap().relationship = Relationship::RequestSent;
        assert!(closes_remove_dialog(3, "1", &shown));
        shown.detail = None;
        assert!(closes_remove_dialog(3, "1", &shown));
    }

    /// Draws the window into memory.
    struct InMemory(Rc<MinimalSoftwareWindow>);

    impl Platform for InMemory {
        fn create_window_adapter(&self) -> Result<Rc<dyn WindowAdapter>, PlatformError> {
            Ok(self.0.clone())
        }
    }

    fn click(window: &MinimalSoftwareWindow, (x, y): (f32, f32)) {
        let position = LogicalPosition::new(x, y);
        let button = PointerEventButton::Left;
        for event in [
            WindowEvent::PointerMoved { position },
            WindowEvent::PointerPressed { position, button },
            WindowEvent::PointerReleased { position, button },
        ] {
            window.window().dispatch_event(event);
        }
        draw(window);
    }

    /// Also lays the window out, so that the next click finds its buttons.
    fn draw(window: &MinimalSoftwareWindow) -> Vec<Rgb8Pixel> {
        window.request_redraw();
        let size = window.size();
        let mut pixels = vec![Rgb8Pixel::default(); (size.width * size.height) as usize];
        window.draw_if_needed(|renderer| {
            renderer.render(&mut pixels, size.width as usize);
        });
        pixels
    }

    fn held(key: u64) -> SocialSnapshot {
        let code = r"-logFile Z:\home\you\.bashrc".to_string().into();
        SocialSnapshot {
            held_launch: Some(HeldLaunchView::new(key, "Bob", "Game One", &code)),
            ..snapshot()
        }
    }

    #[test]
    fn test_held_launch_starts_only_from_its_options() {
        const SHOW_OPTIONS: (f32, f32) = (870.0, 73.0);
        const CANCEL: (f32, f32) = (959.0, 73.0);
        const LAUNCH_ONCE: (f32, f32) = (704.0, 483.0);
        const CANCEL_OPTIONS: (f32, f32) = (604.0, 483.0);
        // Slint needs a thread of its own.
        let test = || {
            let window = MinimalSoftwareWindow::new(RepaintBufferType::NewBuffer);
            slint::platform::set_platform(Box::new(InMemory(window.clone()))).unwrap();
            let ui = MainWindow::new().unwrap();
            let (commands, mut sent) = unbounded_channel();
            bind(&ui, commands);
            ui.show().unwrap();
            window.set_size(LogicalSize::new(1000.0, 700.0));
            let options_open = || {
                let open = ui.global::<SocialBridge>().get_options_key() != 0;
                // Nothing behind the options may take the keyboard.
                assert_eq!(ui.get_any_modal_open(), open);
                open
            };
            let mut sent = || match sent.try_recv().ok()? {
                UiCommand::Social(command) => Some(command),
                other => panic!("{other:?}"),
            };

            apply(&ui, &held(7));
            draw(&window);
            click(&window, LAUNCH_ONCE);
            assert_eq!(sent(), None, "the options were not seen");
            click(&window, SHOW_OPTIONS);
            assert!(options_open());
            assert_eq!(sent(), None);
            // Other news about friends change nothing.
            apply(&ui, &held(7));
            assert!(options_open());
            click(&window, LAUNCH_ONCE);
            assert_eq!(sent(), Some(SocialCommand::LaunchHeld(7)));
            assert!(!options_open());

            click(&window, SHOW_OPTIONS);
            click(&window, CANCEL_OPTIONS);
            assert_eq!(sent(), Some(SocialCommand::CancelHeld(7)));
            assert!(!options_open());
            click(&window, CANCEL);
            assert_eq!(sent(), Some(SocialCommand::CancelHeld(7)));

            click(&window, SHOW_OPTIONS);
            apply(&ui, &held(8));
            assert!(!options_open(), "those were of another question");
            click(&window, SHOW_OPTIONS);
            assert!(options_open());
            apply(&ui, &snapshot());
            assert!(!options_open());
            draw(&window);
            click(&window, SHOW_OPTIONS);
            assert!(!options_open(), "nothing is held");

            let mut long_names = held(9);
            let launch = long_names.held_launch.as_mut().unwrap();
            launch.from = "Longname".repeat(20);
            launch.game = "Long title ".repeat(20);
            apply(&ui, &long_names);
            draw(&window);
            click(&window, SHOW_OPTIONS);
            assert!(options_open(), "the button is still there");
        };
        std::thread::spawn(test).join().unwrap();
    }

    #[test]
    fn test_sidebar_sections() {
        let titles = |snapshot: &SocialSnapshot, filtered| -> Vec<String> {
            let rows = sidebar_rows(snapshot, filtered).into_iter();
            rows.map(|r| r.title.to_string()).collect()
        };
        let person = |name: &str| PersonRow {
            user_id: name.into(),
            username: name.into(),
            selected: false,
            busy: true,
        };
        let mut shown = snapshot();
        assert_eq!(titles(&shown, false), ["Friends (1)", "Bea"]);
        shown.incoming = vec![person("Dan")];
        shown.outgoing = vec![person("Eve")];
        let all = [
            "Friend requests (1)",
            "Dan",
            "Friends (1)",
            "Bea",
            "Sent requests (1)",
            "Eve",
        ];
        assert_eq!(titles(&shown, false), all);
        assert!(sidebar_rows(&shown, false)[1].busy);

        shown = SocialSnapshot {
            friends: vec![],
            ..snapshot()
        };
        assert_eq!(titles(&shown, true)[1], "No friend matches the filter.");
        shown.friend_count = 0;
        assert_eq!(titles(&shown, true)[1], "No friends yet.");
        shown.loaded = false;
        assert_eq!(titles(&shown, false), ["Friends", "Waiting for GOG..."]);
    }
}
