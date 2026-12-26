//! What the panel looks like and what its buttons do. Knows nothing of where it
//! is shown.

use std::rc::Rc;

use slint::platform::software_renderer::{
    MinimalSoftwareWindow, PremultipliedRgbaColor, RepaintBufferType,
};
use slint::platform::{Platform, WindowAdapter, WindowEvent};
use slint::{ComponentHandle, LogicalSize, PlatformError};
use tokio::sync::mpsc::UnboundedSender;

use crate::social_state::PanelView;
use crate::ui_model::show_rows;
use crate::ui_social::{action, presence_kind};
use crate::worker::{SocialCommand, UiCommand};
use crate::{InvitePanel, PresenceKind, SlintInviteRow};

/// In logical pixels.
pub(super) const SIZE: LogicalSize = LogicalSize::new(360.0, 440.0);

/// Slint for this thread: draws one window into memory.
struct InMemory(Rc<MinimalSoftwareWindow>);

impl Platform for InMemory {
    fn create_window_adapter(&self) -> Result<Rc<dyn WindowAdapter>, PlatformError> {
        Ok(self.0.clone())
    }
}

pub(super) struct View {
    window: Rc<MinimalSoftwareWindow>,
    ui: InvitePanel,
}

impl View {
    /// Takes over Slint for this thread, so there can be only one per thread.
    pub(super) fn new(commands: UnboundedSender<UiCommand>) -> Result<Self, PlatformError> {
        let window = MinimalSoftwareWindow::new(RepaintBufferType::NewBuffer);
        slint::platform::set_platform(Box::new(InMemory(window.clone())))
            .map_err(|e| PlatformError::Other(e.to_string()))?;
        let ui = InvitePanel::new()?;
        let invites = commands.clone();
        ui.on_invite(move |user_id| {
            let invite = SocialCommand::InviteFriend(user_id.into());
            let _ = invites.send(UiCommand::Social(invite));
        });
        ui.on_close_clicked(move || {
            let _ = commands.send(UiCommand::Social(SocialCommand::ClosePanel));
        });
        ui.show()?;
        Ok(Self { window, ui })
    }

    /// How many real pixels a logical one has in each direction.
    pub(super) fn set_scale(&self, scale: i32) {
        let scale_factor = scale as f32;
        self.input(WindowEvent::ScaleFactorChanged { scale_factor });
        self.window.set_size(SIZE);
    }

    pub(super) fn show(&self, panel: &PanelView) {
        self.ui.set_game(panel.game.as_str().into());
        self.ui.set_note(panel.note.into());
        self.ui.set_problem(panel.problem.as_str().into());
        let rows = panel.friends.iter().map(|f| SlintInviteRow {
            user_id: f.user_id.as_str().into(),
            username: f.username.as_str().into(),
            subtitle: f.subtitle.as_str().into(),
            presence: f.state.map_or(PresenceKind::Unknown, presence_kind),
            invite: action(f.invite),
        });
        show_rows(
            self.ui.get_friends(),
            rows.collect(),
            |r| r.user_id.clone(),
            |rows| self.ui.set_friends(rows),
        );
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

    const WIDTH: usize = SIZE.width as usize;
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

    /// A view on a thread of its own, as Slint needs it.
    fn with_view(test: impl FnOnce(View, UnboundedReceiver<UiCommand>) + Send + 'static) {
        let thread = std::thread::spawn(|| {
            let (commands, sent) = unbounded_channel();
            let view = View::new(commands).unwrap();
            view.set_scale(1);
            test(view, sent);
        });
        thread.join().unwrap();
    }

    fn click(view: &View, (x, y): (f32, f32)) {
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
        with_view(|view, mut commands| {
            view.show(&panel(3));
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
        with_view(|view, mut commands| {
            view.show(&panel(100));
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
        with_view(|view, _commands| {
            view.show(&panel(1));
            let first = view.draw().expect("nothing was drawn yet");
            assert_eq!(first.len(), WIDTH * SIZE.height as usize * 4);
            assert_eq!(first[..4], [0; 4], "the corner is round");
            let middle = (430 * WIDTH + WIDTH / 2) * 4;
            // Blue, green, red, alpha.
            assert_eq!(first[middle..middle + 4], [0x1a, 0x14, 0x12, 0xff]);

            view.show(&panel(1));
            assert_eq!(view.draw(), None);
            view.show(&panel(2));
            assert!(view.draw().is_some());
            view.set_scale(2);
            assert_eq!(view.draw().unwrap().len(), first.len() * 4);
        });
    }
}
