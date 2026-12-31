use nebula_core::auth::{current_unix_secs, is_terminal_auth_error, load_tokens, AuthTokens};
use nebula_core::error::NebulaError;
use nebula_core::library::remove_library_cache;
use tracing::warn;

use crate::state::AuthView;

use super::events::InternalEvent;
use super::{ModalKind, WorkerState};

/// Every change of the signed-in account goes through this file.
impl WorkerState {
    async fn load_saved_tokens(&self) -> Option<AuthTokens> {
        let path = self.auth_path();
        match tokio::task::spawn_blocking(move || load_tokens(&path)).await {
            Ok(tokens) => tokens.ok(),
            Err(e) => {
                warn!("reading auth.json failed: {e}");
                None
            }
        }
    }

    /// Shows the saved account. Returns whether its token needs a refresh.
    pub(super) async fn load_auth_view(&mut self) -> bool {
        let tokens = self.load_saved_tokens().await;
        self.auth_view = tokens.as_ref().map(AuthView::of).unwrap_or_default();
        tokens.is_some_and(|t| t.is_expired_or_near(current_unix_secs()))
    }

    /// Ends everything that belongs to the current GOG session. The caller then
    /// sets `auth_view`.
    fn end_session(&mut self) {
        self.social_generation += 1;
        self.stop_social();
        self.sync_slot.cancel();
        if let Some(task) = self.token_warm_task.take() {
            task.abort();
        }
        self.sink.push_modal_closed(ModalKind::Account);
        self.sink.push_modal_closed(ModalKind::SignOut);
    }

    /// Finds out why GOG no longer accepts `failing_user_id` and shows it.
    /// Returns `false` if that account is not the one on screen any more.
    pub(super) async fn reconcile_external_auth_change(&mut self, failing_user_id: &str) -> bool {
        if !self.auth_view.logged_in || self.auth_view.user_id != failing_user_id {
            return false;
        }
        match self.load_saved_tokens().await {
            None => {
                self.end_session();
                self.auth_view = AuthView::default();
                self.banner_err("You are no longer signed in to GOG.");
            }
            Some(tokens) if tokens.user_id != failing_user_id => {
                self.switch_active_account(tokens);
                return true;
            }
            Some(_) => {
                self.end_session();
                self.auth_view.expired = true;
                self.auth_view.token_status = "Session expired".to_string();
                self.banner_err("Your GOG session has expired. Sign in again.");
            }
        }
        // This ended the sync, too.
        self.play_synced(Some(&NebulaError::NotLoggedIn));
        self.push_snapshot_and_maybe_cover();
        true
    }

    pub(super) async fn reconcile_shown_account(&mut self) {
        let user_id = self.auth_view.user_id.clone();
        self.reconcile_external_auth_change(&user_id).await;
    }

    /// GOG accepts `tokens` of the account on screen. After an expiry, someone
    /// signed in again outside this window.
    pub(super) fn confirm_sign_in(&mut self, tokens: &AuthTokens) {
        self.auth_view = AuthView::of(tokens);
        self.start_social();
        self.push_snapshot_and_maybe_cover();
    }

    pub(super) async fn recover_shown_account(&mut self) {
        let saved = self.load_saved_tokens().await;
        if let Some(tokens) = saved.filter(|t| t.user_id == self.auth_view.user_id) {
            self.confirm_sign_in(&tokens);
        }
    }

    /// Shows the account of `tokens`, which signed in outside this window.
    pub(super) fn switch_active_account(&mut self, tokens: AuthTokens) {
        self.end_session();
        self.drop_library_cache("previous account's");
        self.reset_cover();
        self.auth_view = AuthView::of(&tokens);
        self.banner_ok(format!("Switched GOG account to {}.", tokens.username));
        self.start_social();
        self.start_library_sync();
    }

    pub(super) fn complete_login(&mut self, tokens: AuthTokens) {
        self.end_session();
        // If a kept library cache belongs to a different GOG user, clear it
        // before starting the fresh sync so the new user never sees another
        // account's library.
        let different_owner = self
            .library_cache
            .as_ref()
            .is_some_and(|c| c.owned_by_other(&tokens.user_id));
        if different_owner {
            self.drop_library_cache("previous account's");
            self.reset_cover();
        }
        self.auth_view = AuthView::of(&tokens);
        self.sink.push_modal_closed(ModalKind::Login);
        self.banner_ok(format!("Signed in as {}.", tokens.username));
        self.start_social();
        self.start_library_sync();
    }

    pub(super) fn complete_sign_out(&mut self, remove_library: bool) {
        self.end_session();
        if remove_library {
            self.drop_library_cache("signed-out");
        }
        self.reset_cover();
        self.auth_view = AuthView::default();
        self.banner_ok(if remove_library {
            "Signed out of GOG and removed cached library."
        } else {
            "Signed out of GOG."
        });
        self.push_snapshot_and_maybe_cover();
    }

    /// Forgets the library cache and deletes `library_cache.json`. `which` names
    /// the cache in the warning if the delete fails.
    pub(super) fn drop_library_cache(&mut self, which: &str) {
        self.library_cache = None;
        if let Err(e) = remove_library_cache(&self.cache_path()) {
            warn!("failed to remove {which} library_cache.json: {e}");
        }
    }

    /// Returns `false` if a sync is running or nobody is signed in.
    pub(super) fn start_library_sync(&mut self) -> bool {
        if self.sync_slot.is_running() || !self.auth_view.logged_in {
            return false;
        }
        let auth_client = self.auth_client.clone();
        let lib_client = self.library_client.clone();
        let auth_path = self.auth_path();
        let user_id = self.auth_view.user_id.clone();
        let social_generation = self.social_generation;
        let ev_tx = self.ev_tx.clone();
        self.sync_slot.start(move |generation| {
            tokio::spawn(async move {
                let send = |event| drop(ev_tx.send(event));
                let finished = |result| send(InternalEvent::SyncFinished { generation, result });
                let checked = |result| {
                    send(InternalEvent::TokensChecked {
                        social_generation,
                        result,
                    })
                };
                let tokens = match auth_client
                    .ensure_fresh_tokens_for_user(&auth_path, &user_id)
                    .await
                {
                    Ok(tokens) => tokens,
                    Err(e) if is_terminal_auth_error(&e) => {
                        // Ends the session, and this sync with it.
                        checked(Err(e));
                        return;
                    }
                    Err(e) => {
                        finished(Err(e));
                        return;
                    }
                };
                checked(Ok(tokens.clone()));
                // The library refusing the token (403, say) need not mean that
                // the sign-in is lost.
                finished(lib_client.sync_library_for(&tokens).await);
            })
        });
        self.push_snapshot_and_maybe_cover();
        true
    }
}
