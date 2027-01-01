//! One window over the game: where it opens, and what is drawn into it when.

use std::error::Error;
use std::time::{Duration, Instant};

use slint::platform::WindowEvent;
use smithay_client_toolkit::compositor::FrameCallbackData;
use smithay_client_toolkit::reexports::client::protocol::wl_callback::WlCallback;
use smithay_client_toolkit::reexports::client::protocol::wl_shm;
use smithay_client_toolkit::reexports::client::protocol::wl_surface::WlSurface;
use smithay_client_toolkit::reexports::client::{Dispatch, QueueHandle};
use smithay_client_toolkit::shell::wlr_layer::{Anchor, LayerSurface};
use smithay_client_toolkit::shell::WaylandSurface;
use smithay_client_toolkit::shm::slot::SlotPool;
use smithay_client_toolkit::shm::Shm;
use tracing::debug;

use super::view::Canvas;

/// At least this far from the edges of the screen, in logical pixels.
const MARGIN: i32 = 24;
/// Between the pointer and the window, in logical pixels, to leave the game's
/// invite button in sight.
const GAP: i32 = 32;
/// How long to look for the pointer. The desktop reports it only once the mouse
/// button is up again.
const LOOK: Duration = Duration::from_secs(1);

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
pub(super) struct Popup {
    canvas: Canvas,
    shown: Option<Shown>,
}

impl Popup {
    pub(super) fn new(canvas: Canvas) -> Self {
        Self {
            canvas,
            shown: None,
        }
    }

    pub(super) fn is_shown(&self) -> bool {
        self.shown.is_some()
    }

    pub(super) fn is_on(&self, surface: &WlSurface) -> bool {
        let shown = self.shown.as_ref();
        shown.is_some_and(|shown| shown.layer.wl_surface() == surface)
    }

    /// The size on screen, in logical pixels.
    pub(super) fn size(&self) -> (u32, u32) {
        let size = self.canvas.size;
        (size.width as u32, size.height as u32)
    }

    pub(super) fn open_at_pointer(&mut self, layer: LayerSurface) {
        // The whole screen, also where the desktop has its bars.
        layer.set_anchor(Anchor::all());
        layer.set_exclusive_zone(-1);
        let looking = Stage::Looking {
            until: Instant::now() + LOOK,
            screen: None,
        };
        self.open(layer, looking);
    }

    /// Opens at the top right.
    pub(super) fn open_in_corner(&mut self, layer: LayerSurface) {
        let (width, height) = self.size();
        layer.set_anchor(Anchor::TOP | Anchor::RIGHT);
        layer.set_margin(MARGIN, MARGIN, 0, 0);
        layer.set_size(width, height);
        self.open(layer, Stage::Placed);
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
    pub(super) fn hide(&mut self) -> bool {
        let was_shown = self.shown.take().is_some();
        if was_shown {
            self.canvas.input(WindowEvent::PointerExited);
        }
        was_shown
    }

    pub(super) fn look_until(&self) -> Option<Instant> {
        match self.shown.as_ref()?.stage {
            Stage::Looking {
                until,
                screen: Some(_),
            } => Some(until),
            _ => None,
        }
    }

    /// Moves next to the pointer, if it is still looking for it.
    pub(super) fn place(&mut self, pointer: Option<(f64, f64)>) {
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
            let size = (width as i32, height as i32);
            let (left, top) = position(pointer, size, screen);
            shown.layer.set_anchor(Anchor::TOP | Anchor::LEFT);
            shown.layer.set_margin(top, 0, 0, left);
            shown.layer.set_size(width, height);
            shown.layer.commit();
            shown.stage = Stage::Placed;
        }
    }

    /// The desktop gave it this size.
    pub(super) fn configure(&mut self, given: (u32, u32), shm: &Shm) -> Result<(), Box<dyn Error>> {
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

    /// It can be seen and used.
    pub(super) fn is_ready(&self) -> bool {
        let shown = self.shown.as_ref();
        shown.is_some_and(|shown| matches!(shown.stage, Stage::Ready))
    }

    pub(super) fn set_scale(&mut self, scale: i32) {
        if let Some(shown) = &mut self.shown {
            shown.scale = scale;
            self.canvas.set_scale(scale);
        }
    }

    pub(super) fn input(&self, event: WindowEvent) {
        self.canvas.input(event);
    }

    /// Opens without the pointer if it was not found in time.
    pub(super) fn stop_looking(&mut self, now: Instant) {
        if self.look_until().is_some_and(|until| until <= now) {
            self.place(None);
        }
    }

    pub(super) fn draw<State>(
        &mut self,
        pool: &mut SlotPool,
        requests: &QueueHandle<State>,
    ) -> Result<(), Box<dyn Error>>
    where
        State: Dispatch<WlCallback, FrameCallbackData> + 'static,
    {
        let Some(shown) = self.shown.as_ref().filter(|_| self.is_ready()) else {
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
            surface.frame(requests, FrameCallbackData(surface.clone()));
        }
        shown.layer.commit();
        Ok(())
    }
}

/// The left and top of a window of this size on a `screen` of this size, so that
/// it is next to the pointer.
fn position(
    pointer: Option<(f64, f64)>,
    (width, height): (i32, i32),
    screen: (i32, i32),
) -> (i32, i32) {
    let Some((x, y)) = pointer else {
        return (screen.0 - width - MARGIN, (screen.1 - height) / 2);
    };
    let (x, y) = (x as i32, y as i32);
    let fit = |at: i32, size, room| at.min(room - size - MARGIN).max(MARGIN);
    let (below, above) = (y + GAP, y - GAP - height);
    let (right, left) = (x + GAP, x - GAP - width);
    let (at_x, at_y) = if below + height + MARGIN <= screen.1 {
        (x - width / 2, below)
    } else if above >= MARGIN {
        (x - width / 2, above)
    } else if right + width + MARGIN <= screen.0 {
        (right, y - height / 2)
    } else {
        (left, y - height / 2)
    };
    (fit(at_x, width, screen.0), fit(at_y, height, screen.1))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_opens_next_to_the_pointer() {
        let (size, screen) = ((360, 440), (1920, 1080));
        let at = |x, y| position(Some((x, y)), size, screen);
        assert_eq!(at(900.0, 300.0), (720, 332), "centred below it");
        assert_eq!(at(900.0, 800.0), (720, 328), "above, without room below");
        assert_eq!(at(10.0, 300.0), (24, 332), "not over the left edge");
        assert_eq!(at(1910.0, 300.0), (1536, 332), "nor the right one");
        assert_eq!(position(None, size, screen), (1536, 320), "no pointer");

        // Too low a screen for above or below.
        let at = |x, y| position(Some((x, y)), size, (1366, 768));
        assert_eq!(at(300.0, 385.0), (332, 165), "right of it");
        assert_eq!(at(1200.0, 385.0), (808, 165), "left of it");
        let tiny = position(Some((5.0, 5.0)), size, (200, 200));
        assert_eq!(tiny, (24, 24));
    }
}
