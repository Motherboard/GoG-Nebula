//! Connects the Friends tab, the status pill and the remove dialog to the worker.

use std::rc::Rc;

use nebula_core::social::invites::InviteKey;
use nebula_core::social::models::{PresenceState, Relationship};
use slint::{ComponentHandle, Model, ModelRc, SharedString, VecModel};
use tokio::sync::mpsc::UnboundedSender;

use crate::join_state::JoinView;
use crate::social_state::{PersonRow, SocialSnapshot};
use crate::state::title_monogram;
use crate::worker::{SocialCommand, UiCommand};
use crate::{
    MainWindow, PresenceKind, RelationKind, SlintInvite, SlintJoin, SlintPerson, SlintSocialRow,
    SocialBridge, SocialRowKind,
};

/// Indices of rows that differ between `old` and `new`, or `None` if the row
/// count or any row's key changed (the caller then replaces the whole model, so
/// a press can't be released onto a different row after a reorder).
fn changed_rows<T: PartialEq, K: PartialEq>(
    old: &[T],
    new: &[T],
    key: impl Fn(&T) -> K,
) -> Option<Vec<usize>> {
    if old.len() != new.len() || old.iter().zip(new).any(|(a, b)| key(a) != key(b)) {
        return None;
    }
    let pairs = old.iter().zip(new).enumerate();
    Some(pairs.filter(|(_, (a, b))| a != b).map(|p| p.0).collect())
}

/// Shows `new` in `model`.
///
/// `set_vec` rebuilds every row and drops a click whose press landed on the old
/// one. With the same rows in the same order, only those that changed are
/// updated, in place.
pub(crate) fn sync_vec_model<T: Clone + PartialEq + 'static, K: PartialEq>(
    model: &VecModel<T>,
    new: Vec<T>,
    key: impl Fn(&T) -> K,
) {
    let old: Vec<T> = model.iter().collect();
    match changed_rows(&old, &new, key) {
        Some(changed) => {
            for i in changed {
                model.set_row_data(i, new[i].clone());
            }
        }
        None => model.set_vec(new),
    }
}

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

fn presence_kind(state: PresenceState) -> PresenceKind {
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
            (false, _) => "Waiting for GOG...",
            (true, true) => "No friend matches the filter.",
            (true, false) => "No friends yet.",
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

fn join_button(view: JoinView) -> SlintJoin {
    SlintJoin {
        label: view.label.into(),
        hint: view.hint.into(),
        enabled: view.enabled,
    }
}

/// Shows `rows` in `current`, or in a new list for `set` the first time.
fn show_rows<T: Clone + PartialEq + 'static, K: PartialEq>(
    current: ModelRc<T>,
    rows: Vec<T>,
    key: impl Fn(&T) -> K,
    set: impl FnOnce(ModelRc<T>),
) {
    match current.as_any().downcast_ref::<VecModel<T>>() {
        Some(model) => sync_vec_model(model, rows, key),
        None => set(ModelRc::from(Rc::new(VecModel::from(rows)))),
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
    let invites = snapshot.invite.iter().map(|invite| SlintInvite {
        key: invite.key.0 as i32,
        from: invite.from.as_str().into(),
        game: invite.game.as_str().into(),
        join: join_button(invite.join),
        more: invite.more as i32,
    });
    show_rows(
        bridge.get_invites(),
        invites.collect(),
        |i| i.key,
        |invites| bridge.set_invites(invites),
    );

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
            join: d.join.map(join_button).unwrap_or_default(),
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
    let send_key = |command: fn(InviteKey) -> SocialCommand| {
        let commands = commands.clone();
        move |key: i32| {
            let _ = commands.send(UiCommand::Social(command(InviteKey(key as u64))));
        }
    };
    bridge.on_join_invite(send_key(SocialCommand::JoinInvite));
    bridge.on_dismiss_invite(send_key(SocialCommand::DismissInvite));
    bridge.on_refresh(move || {
        let _ = commands.send(UiCommand::Social(SocialCommand::Refresh));
    });
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use slint::ModelExt;

    use super::*;
    use crate::social_state::{FriendDetail, FriendRow, SearchView};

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
                busy: false,
            }),
            search: SearchView::default(),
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
    fn test_changed_rows_lists_only_differing_rows_when_count_and_keys_are_unchanged() {
        // Rows are (key, status).
        let key = |r: &(&str, i32)| r.0.to_string();
        let rows = [("a", 1), ("b", 2), ("c", 3)];
        assert_eq!(changed_rows(&rows, &rows[..2], key), None);
        assert_eq!(changed_rows(&rows[..2], &rows, key), None);
        assert_eq!(changed_rows(&rows, &rows, key), Some(vec![]));
        assert_eq!(
            changed_rows(&rows, &[("a", 1), ("b", 9), ("c", 3)], key),
            Some(vec![1])
        );
        assert_eq!(
            changed_rows(&rows, &[("a", 0), ("b", 2), ("c", 4)], key),
            Some(vec![0, 2])
        );
        assert_eq!(
            changed_rows::<(&str, i32), String>(&[], &[], key),
            Some(vec![])
        );
        // Same count but a different game at a row (a reorder): replace the whole
        // model, so a press can't be released onto another game.
        assert_eq!(
            changed_rows(&rows, &[("a", 1), ("c", 3), ("b", 2)], key),
            None
        );
        assert_eq!(
            changed_rows(&rows, &[("a", 1), ("b", 2), ("d", 3)], key),
            None
        );
    }

    #[test]
    fn test_sync_vec_model_updates_rows_in_place() {
        let model = Rc::new(VecModel::from(vec![("a", 1), ("b", 2)]));
        // Sees every row that is rebuilt.
        let rebuilt = Rc::new(RefCell::new(vec![]));
        let log = rebuilt.clone();
        let window = model.clone().filter(move |row| {
            log.borrow_mut().push(*row);
            true
        });
        assert_eq!(window.row_count(), 2);
        for (new, expected) in [
            (vec![("a", 1), ("b", 9)], vec![("b", 9)]),
            (vec![("a", 1), ("b", 9)], vec![]),
            (vec![("b", 9), ("a", 1)], vec![("b", 9), ("a", 1)]),
            (vec![("b", 9)], vec![("b", 9)]),
            (vec![], vec![]),
        ] {
            rebuilt.borrow_mut().clear();
            sync_vec_model(&model, new.clone(), |r| r.0);
            assert_eq!(model.iter().collect::<Vec<_>>(), new);
            assert_eq!(window.row_count(), new.len());
            assert_eq!(*rebuilt.borrow(), expected);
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
