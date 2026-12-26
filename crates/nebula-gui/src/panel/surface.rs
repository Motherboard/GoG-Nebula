//! Puts the view above everything else on a Wayland desktop.

use std::error::Error;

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
use tracing::debug;

use super::view::{View, SIZE};
use crate::social_state::PanelView;
use crate::worker::{SocialCommand, UiCommand};

const LAYER_SHELL: &str = "zwlr_layer_shell_v1";
/// From the right-hand edge of the screen, in logical pixels.
const MARGIN: i32 = 24;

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
    views: Channel<Option<PanelView>>,
    commands: UnboundedSender<UiCommand>,
) -> Result<(), Box<dyn Error>> {
    let Desktop {
        connection,
        globals,
        queue,
    } = desktop;
    let requests = queue.handle();
    let shm = Shm::bind(&globals, &requests)?;
    let mut surface = Surface {
        registry: RegistryState::new(&globals),
        seats: SeatState::new(&globals, &requests),
        outputs: OutputState::new(&globals, &requests),
        compositor: CompositorState::bind(&globals, &requests)?,
        layer_shell: LayerShell::bind(&globals, &requests)?,
        pool: SlotPool::new((SIZE.width * SIZE.height) as usize * 4, &shm)?,
        shm,
        requests,
        pointer: None,
        view: View::new(commands.clone())?,
        shown: None,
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
        let timer = timer.filter(|_| surface.shown.is_some());
        events.dispatch(timer, &mut surface)?;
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

/// The panel while it is on screen.
struct Shown {
    layer: LayerSurface,
    /// The desktop is ready to show pixels.
    ready: bool,
    scale: i32,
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
    view: View,
    shown: Option<Shown>,
    commands: UnboundedSender<UiCommand>,
    ended: bool,
}

impl Surface {
    fn show(&mut self, view: Option<PanelView>) {
        let Some(view) = view else {
            return self.hide();
        };
        self.view.show(&view);
        if self.shown.is_none() {
            debug!("putting friends over the game");
            let layer = self.layer_shell.create_layer_surface(
                &self.requests,
                self.compositor.create_surface(&self.requests),
                Layer::Overlay,
                Some("gog-nebula-friends"),
                None,
            );
            layer.set_anchor(Anchor::RIGHT);
            layer.set_margin(0, MARGIN, 0, 0);
            layer.set_size(SIZE.width as u32, SIZE.height as u32);
            // The keyboard stays with the game.
            layer.set_keyboard_interactivity(KeyboardInteractivity::None);
            layer.commit();
            self.view.set_scale(1);
            self.view.redraw();
            self.shown = Some(Shown {
                layer,
                ready: false,
                scale: 1,
            });
        }
    }

    fn hide(&mut self) {
        if self.shown.take().is_some() {
            debug!("took friends off the game");
            self.view.input(WindowEvent::PointerExited);
        }
    }

    fn draw(&mut self) -> Result<(), Box<dyn Error>> {
        let Some(shown) = self.shown.as_ref().filter(|shown| shown.ready) else {
            return Ok(());
        };
        let Some(pixels) = self.view.draw() else {
            return Ok(());
        };
        let (width, height) = (SIZE.width as i32, SIZE.height as i32);
        let (width, height) = (width * shown.scale, height * shown.scale);
        let format = wl_shm::Format::Argb8888;
        let (buffer, canvas) = self.pool.create_buffer(width, height, width * 4, format)?;
        canvas.copy_from_slice(&pixels);
        let surface = shown.layer.wl_surface();
        surface.set_buffer_scale(shown.scale);
        surface.damage_buffer(0, 0, width, height);
        buffer.attach_to(surface)?;
        if self.view.is_animating() {
            // Wakes the loop for the next picture.
            surface.frame(&self.requests, surface.clone());
        }
        shown.layer.commit();
        Ok(())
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
        let shown = self.shown.as_mut();
        if let Some(shown) = shown.filter(|shown| shown.layer.wl_surface() == surface) {
            shown.scale = scale;
            self.view.set_scale(scale);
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
    fn closed(&mut self, _: &Connection, _: &QueueHandle<Self>, _: &LayerSurface) {
        self.hide();
        let close = UiCommand::Social(SocialCommand::ClosePanel);
        let _ = self.commands.send(close);
    }

    fn configure(
        &mut self,
        _: &Connection,
        _: &QueueHandle<Self>,
        layer: &LayerSurface,
        _: LayerSurfaceConfigure,
        _: u32,
    ) {
        let shown = self.shown.as_mut();
        if let Some(shown) = shown.filter(|shown| shown.layer == *layer) {
            shown.ready = true;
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
            let (x, y) = event.position;
            let position = LogicalPosition::new(x as f32, y as f32);
            let left = PointerEventButton::Left;
            self.view.input(match event.kind {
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
