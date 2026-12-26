//! Shown over the running game, to stay in it: friends to invite, and invites
//! from friends. Only some Wayland desktops can show a window above a
//! full-screen one.

mod popup;
mod surface;
mod view;

use std::thread::JoinHandle;

use smithay_client_toolkit::reexports::calloop::channel::{channel, Sender};
use tokio::sync::mpsc::UnboundedSender;
use tracing::{debug, warn};

use crate::social_state::OverGame;
use crate::worker::UiCommand;
use surface::Desktop;

/// Shows and hides them. They close for good when this is dropped.
pub struct PanelHandle {
    views: Sender<OverGame>,
    thread: JoinHandle<()>,
}

impl PanelHandle {
    pub fn is_running(&self) -> bool {
        !self.thread.is_finished()
    }

    /// Hides what is not in the `view`.
    pub fn show(&self, view: OverGame) {
        let _ = self.views.send(view);
    }
}

/// Clicks go to `commands`. Returns nothing if this desktop cannot show it.
pub fn start(commands: UnboundedSender<UiCommand>) -> Option<PanelHandle> {
    let desktop = Desktop::connect()
        .inspect_err(|reason| debug!(reason, "cannot show friends and invites over games"))
        .ok()?;
    let (sender, views) = channel();
    // Slint has one window system per thread, so the panel has its own thread.
    let thread = std::thread::Builder::new().name("nebula-gui-panel".into());
    let thread = thread.spawn(move || {
        if let Err(e) = surface::run(desktop, views, commands) {
            warn!("cannot show friends and invites over games any more: {e}");
        }
    });
    let thread = thread
        .inspect_err(|e| warn!("cannot show friends and invites over games: {e}"))
        .ok()?;
    Some(PanelHandle {
        views: sender,
        thread,
    })
}
