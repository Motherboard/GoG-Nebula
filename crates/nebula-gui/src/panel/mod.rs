//! Friends shown over the running game, to invite them without leaving it. Only
//! some Wayland desktops can show a window above a full-screen one.

mod surface;
mod view;

use std::sync::{Arc, Weak};

use smithay_client_toolkit::reexports::calloop::channel::{channel, Channel, Sender};
use tokio::sync::mpsc::UnboundedSender;
use tracing::{debug, warn};

use crate::social_state::PanelView;
use crate::worker::UiCommand;
use surface::Desktop;

/// Shows and hides the panel. It closes for good when this is dropped.
pub struct PanelHandle {
    views: Sender<Option<PanelView>>,
    running: Weak<()>,
}

impl PanelHandle {
    pub fn is_running(&self) -> bool {
        self.running.strong_count() > 0
    }

    /// Hides it if there is no `view`.
    pub fn show(&self, view: Option<PanelView>) {
        let _ = self.views.send(view);
    }
}

/// A panel that still needs someone to tell about clicks.
pub struct Panel {
    desktop: Desktop,
    views: Channel<Option<PanelView>>,
    running: Arc<()>,
}

/// Returns nothing if this desktop cannot show it.
pub fn connect() -> Option<(PanelHandle, Panel)> {
    let desktop = Desktop::connect()
        .inspect_err(|reason| debug!(reason, "cannot show friends over games"))
        .ok()?;
    let (sender, views) = channel();
    let running = Arc::new(());
    let handle = PanelHandle {
        views: sender,
        running: Arc::downgrade(&running),
    };
    let panel = Panel {
        desktop,
        views,
        running,
    };
    Some((handle, panel))
}

impl Panel {
    /// Slint has one window system per thread, so the panel has its own thread.
    pub fn start(self, commands: UnboundedSender<UiCommand>) {
        let thread = std::thread::Builder::new().name("nebula-gui-panel".into());
        let started = thread.spawn(move || {
            let _running = self.running;
            if let Err(e) = surface::run(self.desktop, self.views, commands) {
                warn!("cannot show friends over games any more: {e}");
            }
        });
        if let Err(e) = started {
            warn!("cannot show friends over games: {e}");
        }
    }
}
