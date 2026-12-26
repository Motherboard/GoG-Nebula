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
use smithay_client_toolkit::reexports::client::protocol::wl_shm;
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

use super::view::{Canvas, Views, NOTICE, PANEL};
use crate::social_state::{InviteView, OverGame, PanelView};
use crate::worker::{SocialCommand, UiCommand};

const LAYER_SHELL: &str = "zwlr_layer_shell_v1";
/// At least this far from the edges of the screen, in logical pixels.
const MARGIN: i32 = 24;
/// Between the pointer and the panel, in logical pixels, to leave the game's
/// invite button in sight.
const GAP: i32 = 32;
/// How long to look for the pointer. The desktop reports it only once the mouse
/// button is up again.
const LOOK: Duration = Duration::from_secs(1);

/// A desktop that can show the panel.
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
        if surface
            .friends
            .look_until()
            .is_some_and(|until| until <= Instant::now())
        {
            surface.friends.place(None);
        }
        surface.draw()?;
    }
    Ok(())
}

/// The panel's left and top on a `screen` of this size, so that it is next to
/// the invite button in the game, where the pointer is.
fn position(pointer: Option<(f64, f64)>, screen: (i32, i32)) -> (i32, i32) {
    let (width, height) = (PANEL.width as i32, PANEL.height as i32);
    let Some((x, y)) = pointer else {
        return (screen.0 - width - MARGIN, (screen.1 - height) / 2);
    };
    let (x, y) = (x as i32, y as i32);
    let fit = |at: i32, size, room| at.min(room - size - MARGIN).max(MARGIN);
    let below = y + GAP;
    let has_room = below + height + MARGIN <= screen.1;
    let top = if has_room { below } else { y - GAP - height };
    (
        fit(x - width / 2, width, screen.0),
        fit(top, height, screen.1),
    )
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

/// The desktop tells where the pointer is only to the window below it. To open
/// next to the pointer, a window first covers the whole screen, without being
/// seen.
enum Stage {
    /// Looks for the pointer.
    Looking {
        until: Instant,
        /// Its size, once the desktop has said it.
        screen: Option<(i32, i32)>,
    },
    /// Waits for the desktop to agree with its final size.
    Placed,
    /// Can be seen and used.
    Ready,
}

/// A window while it is on screen.
struct Shown {
    layer: LayerSurface,
    stage: Stage,
    scale: i32,
}

/// A window over the game.
struct Popup {
    canvas: Canvas,
    shown: Option<Shown>,
}

impl Popup {
    fn new(canvas: Canvas) -> Self {
        Self {
            canvas,
            shown: None,
        }
    }

    fn is_shown(&self) -> bool {
        self.shown.is_some()
    }

    fn is_on(&self, surface: &WlSurface) -> bool {
        let shown = self.shown.as_ref();
        shown.is_some_and(|shown| shown.layer.wl_surface() == surface)
    }

    /// The size on screen, in logical pixels.
    fn size(&self) -> (u32, u32) {
        let size = self.canvas.size;
        (size.width as u32, size.height as u32)
    }

    fn open(&mut self, layer: LayerSurface, stage: Stage) {
        layer.commit();
        self.canvas.set_scale(1);
        self.canvas.redraw();
        self.shown = Some(Shown {
            layer,
            stage,
            scale: 1,
        });
    }

    /// Returns whether it was shown.
    fn hide(&mut self) -> bool {
        let was_shown = self.shown.take().is_some();
        if was_shown {
            self.canvas.input(WindowEvent::PointerExited);
        }
        was_shown
    }

    fn look_until(&self) -> Option<Instant> {
        match self.shown.as_ref()?.stage {
            Stage::Looking {
                until,
                screen: Some(_),
            } => Some(until),
            _ => None,
        }
    }

    /// Moves next to the pointer, if it is still looking for it.
    fn place(&mut self, pointer: Option<(f64, f64)>) {
        let (width, height) = self.size();
        let Some(shown) = &mut self.shown else {
            return;
        };
        if let Stage::Looking {
            screen: Some(screen),
            ..
        } = shown.stage
        {
            debug!(found = pointer.is_some(), "looked for the pointer");
            let (left, top) = position(pointer, screen);
            shown.layer.set_anchor(Anchor::TOP | Anchor::LEFT);
            shown.layer.set_margin(top, 0, 0, left);
            shown.layer.set_size(width, height);
            shown.layer.commit();
            shown.stage = Stage::Placed;
        }
    }

    /// The desktop gave it this size.
    fn configure(&mut self, given: (u32, u32), shm: &Shm) -> Result<(), Box<dyn Error>> {
        let size = self.size();
        let Some(shown) = &mut self.shown else {
            return Ok(());
        };
        match &mut shown.stage {
            Stage::Looking { screen, .. } => {
                let (width, height) = (given.0 as i32, given.1 as i32);
                // Not the shared pool, which would stay this big. It starts as
                // zeros, which cannot be seen.
                let mut pool = SlotPool::new((width * height) as usize * 4, shm)?;
                let format = wl_shm::Format::Argb8888;
                let (buffer, _) = pool.create_buffer(width, height, width * 4, format)?;
                buffer.attach_to(shown.layer.wl_surface())?;
                shown.layer.commit();
                *screen = Some((width, height));
            }
            Stage::Placed if given == size => shown.stage = Stage::Ready,
            Stage::Placed | Stage::Ready => {}
        }
        Ok(())
    }

    fn draw(
        &mut self,
        pool: &mut SlotPool,
        requests: &QueueHandle<Surface>,
    ) -> Result<(), Box<dyn Error>> {
        let shown = self.shown.as_ref();
        let Some(shown) = shown.filter(|shown| matches!(shown.stage, Stage::Ready)) else {
            return Ok(());
        };
        let Some(pixels) = self.canvas.draw() else {
            return Ok(());
        };
        let (width, height) = self.size();
        let (width, height) = (width as i32 * shown.scale, height as i32 * shown.scale);
        let format = wl_shm::Format::Argb8888;
        let (buffer, canvas) = pool.create_buffer(width, height, width * 4, format)?;
        canvas.copy_from_slice(&pixels);
        let surface = shown.layer.wl_surface();
        surface.set_buffer_scale(shown.scale);
        surface.damage_buffer(0, 0, width, height);
        buffer.attach_to(surface)?;
        if self.canvas.is_animating() {
            // Wakes the loop for the next picture.
            surface.frame(requests, surface.clone());
        }
        shown.layer.commit();
        Ok(())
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
            layer.set_size(NOTICE.width as u32, NOTICE.height as u32);
            self.invite.open(layer, Stage::Placed);
        }
    }

    fn new_layer(&self) -> LayerSurface {
        let layer = self.layer_shell.create_layer_surface(
            &self.requests,
            self.compositor.create_surface(&self.requests),
            Layer::Overlay,
            Some("gog-nebula-friends"),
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
        if let Some(shown) = &mut popup.shown {
            shown.scale = scale;
            popup.canvas.set_scale(scale);
        }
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
            let shown = popup.shown.as_ref();
            if !shown.is_some_and(|shown| matches!(shown.stage, Stage::Ready)) {
                if let PointerEventKind::Enter { .. } = event.kind {
                    popup.place(Some(event.position));
                }
                continue;
            }
            let (x, y) = event.position;
            let position = LogicalPosition::new(x as f32, y as f32);
            let left = PointerEventButton::Left;
            popup.canvas.input(match event.kind {
                PointerEventKind::Enter { .. } => {
                    // The game may have hidden it.
                    if let Some(pointer) = &self.pointer {
                        let _ = pointer.set_cursor(connection, CursorIcon::Default);
                    }
                    WindowEvent::PointerMoved { position }
                }
                PointerEventKind::Motion { .. } => WindowEvent::PointerMoved { position },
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
    fn test_panel_opens_next_to_the_pointer() {
        let screen = (1920, 1080);
        let at = |x, y| position(Some((x, y)), screen);
        assert_eq!(at(900.0, 300.0), (720, 332), "centred below it");
        assert_eq!(at(900.0, 800.0), (720, 328), "above, without room below");
        assert_eq!(at(10.0, 300.0), (24, 332), "not over the left edge");
        assert_eq!(at(1910.0, 300.0), (1536, 332), "nor the right one");
        assert_eq!(position(None, screen), (1536, 320), "no pointer");
        // A screen with too little room on both sides.
        let small = position(Some((400.0, 300.0)), (800, 480));
        assert_eq!(small, (220, 24));
        assert_eq!(position(Some((5.0, 5.0)), (200, 200)), (24, 24));
    }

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
