use nebula_core::auth::{current_unix_secs, load_tokens};
use nebula_core::error::NebulaError;
use nebula_core::library::LibraryCache;
use tracing::warn;

use crate::state::AuthView;

use super::events::InternalEvent;
use super::WorkerState;

impl WorkerState {
    pub(super) fn reload_auth_view(&mut self) {
        self.auth_view = match load_tokens(&self.auth_path()) {
            Ok(tokens) => {
                let validity = if tokens.is_expired_or_near(current_unix_secs()) {
                    "Expired/near-expiry (auto-refreshes)"
                } else {
                    "Valid"
                };
                AuthView {
                    logged_in: true,
                    username: tokens.username,
                    user_id: tokens.user_id,
                    token_status: validity.to_string(),
                }
            }
            Err(_) => AuthView::default(),
        };
    }

    /// Forgets the library cache and deletes `library_cache.json`. `which` names
    /// the cache in the warning if the delete fails.
    pub(super) fn drop_library_cache(&mut self, which: &str) {
        self.library_cache = None;
        match std::fs::remove_file(self.cache_path()) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => warn!("failed to remove {which} library_cache.json: {e}"),
        }
    }

    pub(super) fn start_library_sync(&mut self) -> bool {
        if self.syncing_library {
            return false;
        }
        self.syncing_library = true;
        self.sync_gen = self.sync_gen.wrapping_add(1);
        let generation = self.sync_gen;
        self.push_snapshot_and_maybe_cover();
        let auth_client = self.auth_client.clone();
        let lib_client = self.library_client.clone();
        let auth_path = self.auth_path();
        let ev_tx = self.ev_tx.clone();
        self.sync_task = Some(tokio::spawn(async move {
            let res = async {
                let tokens = auth_client.ensure_fresh_tokens(&auth_path).await?;
                let mut cache = lib_client.sync_library(&tokens.access_token).await?;
                cache.user_id = Some(tokens.user_id.clone());
                Ok::<LibraryCache, NebulaError>(cache)
            }
            .await
            .map_err(|e| e.to_string());
            let _ = ev_tx.send(InternalEvent::SyncFinished {
                generation,
                result: res,
            });
        }));
        true
    }
}
