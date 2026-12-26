//! What is shown over the game looks like this, and its buttons do this. Knows
//! nothing of where it is shown.

use std::cell::RefCell;
use std::rc::Rc;

use nebula_core::social::invites::InviteKey;
use slint::platform::software_renderer::{
    MinimalSoftwareWindow, PremultipliedRgbaColor, RepaintBufferType,
};
use slint::platform::{Platform, WindowAdapter, WindowEvent};
use slint::{ComponentHandle, LogicalSize, PlatformError};
use tokio::sync::mpsc::UnboundedSender;

use crate::social_state::{InviteView, PanelView};
use crate::ui_model::show_rows;
use crate::ui_social::{action, presence_kind, slint_invite};
use crate::worker::{SocialCommand, UiCommand};
use crate::{InviteNotice, InvitePanel, PresenceKind, SlintInviteRow};

/// Of the friends, in logical pixels.
pub(super) const PANEL: LogicalSize = LogicalSize::new(360.0, 440.0);
/// Of an invite, in logical pixels.
pub(super) const NOTICE: LogicalSize = LogicalSize::new(360.0, 112.0);

/// Slint for this thread: draws windows into memory. Holds the newest one.
#[derive(Clone, Default)]
struct InMemory(Rc<RefCell<Option<Rc<MinimalSoftwareWindow>>>>);

impl Platform for InMemory {
    fn create_window_adapter(&self) -> Result<Rc<dyn WindowAdapter>, PlatformError> {
        let window = MinimalSoftwareWindow::new(RepaintBufferType::NewBuffer);
        self.0.replace(Some(window.clone()));
        Ok(window)
    }
}

/// Everything that can be shown over the game.
pub(super) struct Views {
    friends: InvitePanel,
    invite: InviteNotice,
}

impl Views {
    /// With the pictures of the friends and of an invite. Takes over Slint for
    /// this thread, so call it only once per thread.
    pub(super) fn new(
        commands: &UnboundedSender<UiCommand>,
    ) -> Result<(Self, Canvas, Canvas), PlatformError> {
        let windows = InMemory::default();
        slint::platform::set_platform(Box::new(windows.clone()))
            .map_err(|e| PlatformError::Other(e.to_string()))?;
        let canvas = |size| {
            let window = windows.0.take().ok_or(PlatformError::NoPlatform)?;
            Ok::<_, PlatformError>(Canvas { window, size })
        };

        let panel = InvitePanel::new()?;
        let send = commands.clone();
        panel.on_invite(move |user_id| {
            let invite = SocialCommand::InviteFriend(user_id.into());
            let _ = send.send(UiCommand::Social(invite));
        });
        let send = commands.clone();
        panel.on_close_clicked(move || {
            let _ = send.send(UiCommand::Social(SocialCommand::ClosePanel));
        });
        panel.show()?;
        let friends = canvas(PANEL)?;

        let notice = InviteNotice::new()?;
        let send_key = |command: fn(InviteKey) -> SocialCommand| {
            let send = commands.clone();
            move |key: i32| {
                let _ = send.send(UiCommand::Social(command(InviteKey(key as u64))));
            }
        };
        notice.on_join(send_key(SocialCommand::JoinInvite));
        notice.on_dismiss(send_key(SocialCommand::DismissInvite));
        notice.show()?;
        let invite = canvas(NOTICE)?;
        let views = Self {
            friends: panel,
            invite: notice,
        };
        Ok((views, friends, invite))
    }

    pub(super) fn show_friends(&self, panel: &PanelView) {
        self.friends.set_game(panel.game.as_str().into());
        self.friends.set_note(panel.note.into());
        self.friends.set_problem(panel.problem.as_str().into());
        let rows = panel.friends.iter().map(|f| SlintInviteRow {
            user_id: f.user_id.as_str().into(),
            username: f.username.as_str().into(),
            subtitle: f.subtitle.as_str().into(),
            presence: f.state.map_or(PresenceKind::Unknown, presence_kind),
            invite: action(f.invite),
        });
        show_rows(
            self.friends.get_friends(),
            rows.collect(),
            |r| r.user_id.clone(),
            |rows| self.friends.set_friends(rows),
        );
    }

    pub(super) fn show_invite(&self, invite: &InviteView) {
        // As in the window: a press on an invite cannot be released onto the
        // next one.
        show_rows(
            self.invite.get_invites(),
            vec![slint_invite(invite)],
            |i| i.key,
            |invites| self.invite.set_invites(invites),
        );
    }
}

/// A window that is drawn into memory.
pub(super) struct Canvas {
    window: Rc<MinimalSoftwareWindow>,
    /// In logical pixels.
    pub(super) size: LogicalSize,
}

impl Canvas {
    /// How many real pixels a logical one has in each direction.
    pub(super) fn set_scale(&self, scale: i32) {
        let scale_factor = scale as f32;
        self.input(WindowEvent::ScaleFactorChanged { scale_factor });
        self.window.set_size(self.size);
    }

    pub(super) fn input(&self, event: WindowEvent) {
        self.window.window().dispatch_event(event);
    }

    /// Draws all of it the next time.
    pub(super) fn redraw(&self) {
        self.window.request_redraw();
    }

    pub(super) fn is_animating(&self) -> bool {
        self.window.has_active_animations()
    }

    /// The pixels as blue, green, red and alpha, if they changed.
    pub(super) fn draw(&self) -> Option<Vec<u8>> {
        slint::platform::update_timers_and_animations();
        let mut drawn = None;
        self.window.draw_if_needed(|renderer| {
            let size = self.window.size();
            let width = size.width as usize;
            let mut pixels = vec![PremultipliedRgbaColor::default(); width * size.height as usize];
            renderer.render(&mut pixels, width);
            let bytes = pixels
                .iter()
                .flat_map(|p| [p.blue, p.green, p.red, p.alpha]);
            drawn = Some(bytes.collect());
        });
        drawn
    }
}

#[cfg(test)]
mod tests {
    use nebula_core::social::models::PresenceState;
    use slint::platform::PointerEventButton;
    use slint::LogicalPosition;
    use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver};

    use std::time::Instant;

    use super::*;
    use crate::join_state::ActionView;
    use crate::social_state::PanelRow;

    const WIDTH: usize = PANEL.width as usize;
    const CLOSE: (f32, f32) = (325.0, 32.0);

    /// The middle of the button of a friend, with nothing above the list.
    fn button(row: usize) -> (f32, f32) {
        (280.0, 60.0 + 25.0 + 50.0 * row as f32)
    }

    fn panel(friends: usize) -> PanelView {
        let friends = 0..friends;
        let friends = friends.map(|n| PanelRow {
            user_id: n.to_string(),
            username: format!("Friend {n}"),
            state: Some(PresenceState::Online),
            subtitle: "Online".into(),
            invite: ActionView {
                label: "Invite",
                hint: "",
                enabled: n != 1,
            },
        });
        PanelView {
            clicked: Instant::now(),
            game: "Game One".into(),
            note: "",
            problem: String::new(),
            friends: friends.collect(),
        }
    }

    /// Views on a thread of their own, as Slint needs it.
    fn with_views(
        test: impl FnOnce(Views, [Canvas; 2], UnboundedReceiver<UiCommand>) + Send + 'static,
    ) {
        let thread = std::thread::spawn(|| {
            let (commands, sent) = unbounded_channel();
            let (views, friends, invite) = Views::new(&commands).unwrap();
            friends.set_scale(1);
            invite.set_scale(1);
            test(views, [friends, invite], sent);
        });
        thread.join().unwrap();
    }

    fn click(view: &Canvas, (x, y): (f32, f32)) {
        let position = LogicalPosition::new(x, y);
        let button = PointerEventButton::Left;
        view.input(WindowEvent::PointerMoved { position });
        view.input(WindowEvent::PointerPressed { position, button });
        view.input(WindowEvent::PointerReleased { position, button });
    }

    fn sent(commands: &mut UnboundedReceiver<UiCommand>) -> Option<SocialCommand> {
        match commands.try_recv().ok()? {
            UiCommand::Social(command) => Some(command),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn test_buttons_invite_the_friend_next_to_them() {
        with_views(|views, [view, _], mut commands| {
            views.show_friends(&panel(3));
            view.draw();
            for row in [0, 2] {
                click(&view, button(row));
                let invited = SocialCommand::InviteFriend(row.to_string());
                assert_eq!(sent(&mut commands), Some(invited));
            }
            click(&view, button(1));
            assert_eq!(sent(&mut commands), None, "it is disabled");
            click(&view, CLOSE);
            assert_eq!(sent(&mut commands), Some(SocialCommand::ClosePanel));
        });
    }

    #[test]
    fn test_long_list_scrolls() {
        with_views(|views, [view, _], mut commands| {
            views.show_friends(&panel(100));
            view.draw();
            let position = LogicalPosition::new(100.0, 200.0);
            view.input(WindowEvent::PointerScrolled {
                position,
                delta_x: 0.0,
                delta_y: -500.0,
            });
            view.draw();
            click(&view, button(0));
            let tenth = SocialCommand::InviteFriend("10".into());
            assert_eq!(sent(&mut commands), Some(tenth));
        });
    }

    #[test]
    fn test_draws_only_what_changed_with_clear_corners() {
        with_views(|views, [view, _], _commands| {
            views.show_friends(&panel(1));
            let first = view.draw().expect("nothing was drawn yet");
            assert_eq!(first.len(), WIDTH * PANEL.height as usize * 4);
            assert_eq!(first[..4], [0; 4], "the corner is round");
            let middle = (430 * WIDTH + WIDTH / 2) * 4;
            // Blue, green, red, alpha.
            assert_eq!(first[middle..middle + 4], [0x1a, 0x14, 0x12, 0xff]);

            views.show_friends(&panel(1));
            assert_eq!(view.draw(), None);
            views.show_friends(&panel(2));
            assert!(view.draw().is_some());
            view.set_scale(2);
            assert_eq!(view.draw().unwrap().len(), first.len() * 4);
        });
    }

    #[test]
    fn test_buttons_of_an_invite_answer_it() {
        with_views(|views, [_, view], mut commands| {
            let (join, dismiss) = ((230.0, 83.0), (313.0, 83.0));
            let mut invite = InviteView {
                key: InviteKey(7),
                from: "Bob".into(),
                game: "Game One".into(),
                join: ActionView {
                    label: "Join Game",
                    hint: "",
                    enabled: true,
                },
                more: 0,
            };
            views.show_invite(&invite);
            let pixels = view.draw().expect("nothing was drawn yet");
            assert_eq!(pixels.len(), (NOTICE.width * NOTICE.height) as usize * 4);
            click(&view, join);
            let joined = SocialCommand::JoinInvite(InviteKey(7));
            assert_eq!(sent(&mut commands), Some(joined));

            invite.key = InviteKey(8);
            invite.join.enabled = false;
            views.show_invite(&invite);
            view.draw();
            click(&view, join);
            assert_eq!(sent(&mut commands), None);
            click(&view, dismiss);
            let dismissed = SocialCommand::DismissInvite(InviteKey(8));
            assert_eq!(sent(&mut commands), Some(dismissed));
        });
    }
}
