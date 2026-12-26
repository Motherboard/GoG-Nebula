//! Puts the views above everything else on a Wayland desktop.

use std::error::Error;
use std::time::{Duration, Instant};

use slint::platform::{PointerEventButton, WindowEvent};
use slint::LogicalPosition;
use smithay_client_toolkit::compositor::{CompositorHandler, CompositorState};
use smithay_client_toolkit::output::{OutputHandler, OutputState};
use smithay_client_toolkit::reexports::calloop::channel::{Channel, Event};
use smithay_client_toolkit::reexports::calloop::EventLoop;
use smithay_client_toolkit::reexports::calloop_wayland_source::WaylandSource;
use smithay_client_toolkit::reexports::client::globals::{registry_queue_init, GlobalList};
use smithay_client_toolkit::reexports::client::protocol::wl_output::{Transform, WlOutput};
use smithay_client_toolkit::reexports::client::protocol::wl_pointer::WlPointer;
use smithay_client_toolkit::reexports::client::protocol::wl_seat::WlSeat;
use smithay_client_toolkit::reexports::client::protocol::wl_surface::WlSurface;
use smithay_client_toolkit::reexports::client::{Connection, EventQueue, QueueHandle};
use smithay_client_toolkit::registry::{ProvidesRegistryState, RegistryState};
use smithay_client_toolkit::seat::pointer::{
    AxisScroll, CursorIcon, PointerEvent, PointerEventKind, PointerHandler, ThemeSpec,
    ThemedPointer, BTN_LEFT,
};
use smithay_client_toolkit::seat::{Capability, SeatHandler, SeatState};
use smithay_client_toolkit::shell::wlr_layer::{
    Anchor, KeyboardInteractivity, Layer, LayerShell, LayerShellHandler, LayerSurface,
    LayerSurfaceConfigure,
};
use smithay_client_toolkit::shell::WaylandSurface;
use smithay_client_toolkit::shm::slot::SlotPool;
use smithay_client_toolkit::shm::{Shm, ShmHandler};
use smithay_client_toolkit::{
    delegate_compositor, delegate_layer, delegate_output, delegate_pointer, delegate_registry,
    delegate_seat, delegate_shm, registry_handlers,
};
use tokio::sync::mpsc::UnboundedSender;
use tracing::{debug, warn};

use super::popup::{Popup, Stage, MARGIN};
use super::view::{Views, PANEL};
use crate::social_state::{InviteView, OverGame, PanelView};
use crate::worker::{SocialCommand, UiCommand};

const LAYER_SHELL: &str = "zwlr_layer_shell_v1";
/// How long to look for the pointer. The desktop reports it only once the mouse
/// button is up again.
const LOOK: Duration = Duration::from_secs(1);

/// A desktop that can show them.
pub(super) struct Desktop {
    connection: Connection,
    globals: GlobalList,
    queue: EventQueue<Surface>,
}

impl Desktop {
    pub(super) fn connect() -> Result<Self, String> {
        let connection = Connection::connect_to_env().map_err(|e| e.to_string())?;
        let (globals, queue) = registry_queue_init(&connection).map_err(|e| e.to_string())?;
        let offered = globals.contents();
        if !offered.with_list(|list| list.iter().any(|g| g.interface == LAYER_SHELL)) {
            return Err("the desktop has no layer shell".into());
        }
        Ok(Self {
            connection,
            globals,
            queue,
        })
    }
}

/// Shows what `views` says until its sender is gone.
pub(super) fn run(
    desktop: Desktop,
    views: Channel<OverGame>,
    commands: UnboundedSender<UiCommand>,
) -> Result<(), Box<dyn Error>> {
    let Desktop {
        connection,
        globals,
        queue,
    } = desktop;
    let requests = queue.handle();
    let shm = Shm::bind(&globals, &requests)?;
    let (ui, friends, invite) = Views::new(&commands)?;
    let mut surface = Surface {
        registry: RegistryState::new(&globals),
        seats: SeatState::new(&globals, &requests),
        outputs: OutputState::new(&globals, &requests),
        compositor: CompositorState::bind(&globals, &requests)?,
        layer_shell: LayerShell::bind(&globals, &requests)?,
        pool: SlotPool::new((PANEL.width * PANEL.height) as usize * 4, &shm)?,
        shm,
        requests,
        pointer: None,
        views: ui,
        friends: Popup::new(friends),
        clicked: None,
        invite: Popup::new(invite),
        commands,
        ended: false,
    };
    let mut events = EventLoop::<Surface>::try_new()?;
    WaylandSource::new(connection, queue).insert(events.handle())?;
    let source = events
        .handle()
        .insert_source(views, |event, (), surface| match event {
            Event::Msg(view) => surface.show(view),
            Event::Closed => surface.ended = true,
        });
    source.map_err(|e| e.error)?;
    while !surface.ended {
        let timer = slint::platform::duration_until_next_timer_update();
        let timer = timer.filter(|_| surface.friends.is_shown() || surface.invite.is_shown());
        let look = surface.friends.look_until();
        let look = look.map(|until| until.saturating_duration_since(Instant::now()));
        events.dispatch(timer.into_iter().chain(look).min(), &mut surface)?;
        surface.friends.stop_looking(Instant::now());
        surface.draw()?;
    }
    Ok(())
}

/// How far to scroll, in logical pixels.
fn wheel(axis: &AxisScroll) -> f32 {
    // As far as Slint scrolls in a normal window.
    const STEP: f32 = 60.0;
    // Down is positive here, and negative for Slint.
    -match (axis.value120, axis.discrete) {
        (0, 0) => axis.absolute as f32,
        (0, steps) => steps as f32 * STEP,
        (parts, _) => parts as f32 / 120.0 * STEP,
    }
}

/// The one of `popups` that is shown on `surface`.
fn popup_on<'a>(popups: [&'a mut Popup; 2], surface: &WlSurface) -> Option<&'a mut Popup> {
    popups.into_iter().find(|popup| popup.is_on(surface))
}

struct Surface {
    registry: RegistryState,
    seats: SeatState,
    outputs: OutputState,
    compositor: CompositorState,
    layer_shell: LayerShell,
    shm: Shm,
    pool: SlotPool,
    requests: QueueHandle<Self>,
    pointer: Option<ThemedPointer>,
    views: Views,
    friends: Popup,
    /// The click that the friends were opened with.
    clicked: Option<Instant>,
    invite: Popup,
    commands: UnboundedSender<UiCommand>,
    ended: bool,
}

impl Surface {
    fn show(&mut self, view: OverGame) {
        self.show_friends(view.friends);
        self.show_invite(view.invite);
    }

    fn show_friends(&mut self, view: Option<PanelView>) {
        let Some(view) = view else {
            if self.friends.hide() {
                debug!("took friends off the game");
            }
            return;
        };
        self.views.show_friends(&view);
        if self.friends.is_shown() && self.clicked == Some(view.clicked) {
            return;
        }
        debug!("putting friends over the game");
        self.clicked = Some(view.clicked);
        self.friends.hide();
        let layer = self.new_layer();
        // The whole screen, also where the desktop has its bars.
        layer.set_anchor(Anchor::all());
        layer.set_exclusive_zone(-1);
        let looking = Stage::Looking {
            until: Instant::now() + LOOK,
            screen: None,
        };
        self.friends.open(layer, looking);
    }

    fn show_invite(&mut self, view: Option<InviteView>) {
        let Some(view) = view else {
            if self.invite.hide() {
                debug!("took the invite off the game");
            }
            return;
        };
        self.views.show_invite(&view);
        if !self.invite.is_shown() {
            debug!("putting an invite over the game");
            let layer = self.new_layer();
            layer.set_anchor(Anchor::TOP | Anchor::RIGHT);
            layer.set_margin(MARGIN, MARGIN, 0, 0);
            let (width, height) = self.invite.size();
            layer.set_size(width, height);
            self.invite.open(layer, Stage::Placed);
        }
    }

    fn new_layer(&self) -> LayerSurface {
        let layer = self.layer_shell.create_layer_surface(
            &self.requests,
            self.compositor.create_surface(&self.requests),
            Layer::Overlay,
            Some("gog-nebula"),
            None,
        );
        // The keyboard stays with the game.
        layer.set_keyboard_interactivity(KeyboardInteractivity::None);
        layer
    }

    fn draw(&mut self) -> Result<(), Box<dyn Error>> {
        self.friends.draw(&mut self.pool, &self.requests)?;
        self.invite.draw(&mut self.pool, &self.requests)
    }
}

impl CompositorHandler for Surface {
    fn scale_factor_changed(
        &mut self,
        _: &Connection,
        _: &QueueHandle<Self>,
        surface: &WlSurface,
        scale: i32,
    ) {
        // The pointer has a surface too.
        let Some(popup) = popup_on([&mut self.friends, &mut self.invite], surface) else {
            return;
        };
        popup.set_scale(scale);
    }

    fn transform_changed(
        &mut self,
        _: &Connection,
        _: &QueueHandle<Self>,
        _: &WlSurface,
        _: Transform,
    ) {
    }

    fn frame(&mut self, _: &Connection, _: &QueueHandle<Self>, _: &WlSurface, _: u32) {}

    fn surface_enter(
        &mut self,
        _: &Connection,
        _: &QueueHandle<Self>,
        _: &WlSurface,
        _: &WlOutput,
    ) {
    }

    fn surface_leave(
        &mut self,
        _: &Connection,
        _: &QueueHandle<Self>,
        _: &WlSurface,
        _: &WlOutput,
    ) {
    }
}

impl LayerShellHandler for Surface {
    /// The desktop took it away, for example with its screen.
    fn closed(&mut self, _: &Connection, _: &QueueHandle<Self>, layer: &LayerSurface) {
        if self.friends.is_on(layer.wl_surface()) {
            self.friends.hide();
            let close = UiCommand::Social(SocialCommand::ClosePanel);
            let _ = self.commands.send(close);
        } else if self.invite.is_on(layer.wl_surface()) {
            // Shown again on another screen, if its time is not over.
            self.invite.hide();
        }
    }

    fn configure(
        &mut self,
        connection: &Connection,
        requests: &QueueHandle<Self>,
        layer: &LayerSurface,
        configure: LayerSurfaceConfigure,
        _: u32,
    ) {
        let popups = [&mut self.friends, &mut self.invite];
        let Some(popup) = popup_on(popups, layer.wl_surface()) else {
            return;
        };
        if let Err(e) = popup.configure(configure.new_size, &self.shm) {
            warn!("cannot show friends over the game: {e}");
            self.closed(connection, requests, layer);
        }
    }
}

impl PointerHandler for Surface {
    fn pointer_frame(
        &mut self,
        connection: &Connection,
        _: &QueueHandle<Self>,
        _: &WlPointer,
        events: &[PointerEvent],
    ) {
        for event in events {
            let popups = [&mut self.friends, &mut self.invite];
            let Some(popup) = popup_on(popups, &event.surface) else {
                continue;
            };
            let entered = matches!(event.kind, PointerEventKind::Enter { .. });
            if let Some(pointer) = self.pointer.as_ref().filter(|_| entered) {
                // The game may have hidden it.
                let _ = pointer.set_cursor(connection, CursorIcon::Default);
            }
            if !popup.is_ready() {
                if entered {
                    popup.place(Some(event.position));
                }
                continue;
            }
            let (x, y) = event.position;
            let position = LogicalPosition::new(x as f32, y as f32);
            let left = PointerEventButton::Left;
            popup.input(match event.kind {
                PointerEventKind::Enter { .. } | PointerEventKind::Motion { .. } => {
                    WindowEvent::PointerMoved { position }
                }
                PointerEventKind::Leave { .. } => WindowEvent::PointerExited,
                PointerEventKind::Press { button, .. } if button == BTN_LEFT => {
                    WindowEvent::PointerPressed {
                        position,
                        button: left,
                    }
                }
                PointerEventKind::Release { button, .. } if button == BTN_LEFT => {
                    WindowEvent::PointerReleased {
                        position,
                        button: left,
                    }
                }
                PointerEventKind::Axis { vertical, .. } => WindowEvent::PointerScrolled {
                    position,
                    delta_x: 0.0,
                    delta_y: wheel(&vertical),
                },
                _ => continue,
            });
        }
    }
}

impl SeatHandler for Surface {
    fn seat_state(&mut self) -> &mut SeatState {
        &mut self.seats
    }

    fn new_seat(&mut self, _: &Connection, _: &QueueHandle<Self>, _: WlSeat) {}

    fn new_capability(
        &mut self,
        _: &Connection,
        requests: &QueueHandle<Self>,
        seat: WlSeat,
        capability: Capability,
    ) {
        if capability == Capability::Pointer && self.pointer.is_none() {
            let cursor = self.compositor.create_surface(requests);
            let (shm, theme) = (self.shm.wl_shm(), ThemeSpec::System);
            let pointer = self
                .seats
                .get_pointer_with_theme(requests, &seat, shm, cursor, theme);
            self.pointer = pointer
                .inspect_err(|e| debug!("no pointer over the game: {e}"))
                .ok();
        }
    }

    fn remove_capability(
        &mut self,
        _: &Connection,
        _: &QueueHandle<Self>,
        _: WlSeat,
        capability: Capability,
    ) {
        if capability == Capability::Pointer {
            self.pointer = None;
        }
    }

    fn remove_seat(&mut self, _: &Connection, _: &QueueHandle<Self>, _: WlSeat) {}
}

impl OutputHandler for Surface {
    fn output_state(&mut self) -> &mut OutputState {
        &mut self.outputs
    }

    fn new_output(&mut self, _: &Connection, _: &QueueHandle<Self>, _: WlOutput) {}

    fn update_output(&mut self, _: &Connection, _: &QueueHandle<Self>, _: WlOutput) {}

    fn output_destroyed(&mut self, _: &Connection, _: &QueueHandle<Self>, _: WlOutput) {}
}

impl ShmHandler for Surface {
    fn shm_state(&mut self) -> &mut Shm {
        &mut self.shm
    }
}

impl ProvidesRegistryState for Surface {
    fn registry(&mut self) -> &mut RegistryState {
        &mut self.registry
    }

    registry_handlers![OutputState, SeatState];
}

delegate_compositor!(Surface);
delegate_output!(Surface);
delegate_shm!(Surface);
delegate_seat!(Surface);
delegate_pointer!(Surface);
delegate_layer!(Surface);
delegate_registry!(Surface);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_a_wheel_step_scrolls_as_far_as_in_the_window() {
        let axis = |absolute, discrete, value120| AxisScroll {
            absolute,
            discrete,
            value120,
            ..AxisScroll::default()
        };
        assert_eq!(wheel(&axis(15.0, 0, 120)), -60.0);
        assert_eq!(wheel(&axis(-15.0, 0, -120)), 60.0);
        assert_eq!(wheel(&axis(15.0, 1, 0)), -60.0, "an older desktop");
        assert_eq!(wheel(&axis(7.5, 0, 0)), -7.5, "a touchpad");
    }
}
