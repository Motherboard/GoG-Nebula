//! Friends shown over the running game, to invite them without leaving it. Only
//! some Wayland desktops can show a window above a full-screen one.

mod surface;
mod view;

use std::thread::JoinHandle;

use smithay_client_toolkit::reexports::calloop::channel::{channel, Sender};
use tokio::sync::mpsc::UnboundedSender;
use tracing::{debug, warn};

use crate::social_state::PanelView;
use crate::worker::UiCommand;
use surface::Desktop;

/// Shows and hides the panel. It closes for good when this is dropped.
pub struct PanelHandle {
    views: Sender<Option<PanelView>>,
    thread: JoinHandle<()>,
}

impl PanelHandle {
    pub fn is_running(&self) -> bool {
        !self.thread.is_finished()
    }

    /// Hides it if there is no `view`.
    pub fn show(&self, view: Option<PanelView>) {
        let _ = self.views.send(view);
    }
}

/// Clicks go to `commands`. Returns nothing if this desktop cannot show it.
pub fn start(commands: UnboundedSender<UiCommand>) -> Option<PanelHandle> {
    let desktop = Desktop::connect()
        .inspect_err(|reason| debug!(reason, "cannot show friends over games"))
        .ok()?;
    let (sender, views) = channel();
    // Slint has one window system per thread, so the panel has its own thread.
    let thread = std::thread::Builder::new().name("nebula-gui-panel".into());
    let thread = thread.spawn(move || {
        if let Err(e) = surface::run(desktop, views, commands) {
            warn!("cannot show friends over games any more: {e}");
        }
    });
    let thread = thread
        .inspect_err(|e| warn!("cannot show friends over games: {e}"))
        .ok()?;
    Some(PanelHandle {
        views: sender,
        thread,
    })
}
