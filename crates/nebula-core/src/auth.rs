use std::fmt;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use tokio::sync::{watch, Mutex};
use tracing::warn;
use url::Url;

use crate::error::NebulaError;

pub const GALAXY_CLIENT_ID: &str = "46899977096215655";
pub const GALAXY_CLIENT_SECRET: &str =
    "9d85c43b1482497dbbce61f6e4aa173a433796eeae2ca8c5f6129f2dc4de46d9";
pub const GALAXY_REDIRECT_URI: &str = "https://embed.gog.com/on_login_success?origin=client";
pub const REFRESH_LEEWAY_SECS: u64 = 300;
pub const AUTH_HTTP_TIMEOUT_SECS: u64 = 10;

const DEFAULT_AUTH_BASE_URL: &str = "https://auth.gog.com";
const DEFAULT_USERS_BASE_URL: &str = "https://users.gog.com";
const AUTH_SAVE_LOCK_TIMEOUT: Duration = Duration::from_secs(5);
const AUTH_LOCK_TIMEOUT_MARGIN: Duration = Duration::from_secs(2);
#[cfg(unix)]
const AUTH_LOCK_POLL_INTERVAL: Duration = Duration::from_millis(25);

static AUTH_TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Serialize, Deserialize)]
pub struct AuthTokens {
    pub user_id: String,
    pub username: String,
    pub access_token: String,
    pub refresh_token: String,
    pub expires_at: u64,
}

impl fmt::Debug for AuthTokens {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AuthTokens")
            .field("user_id", &self.user_id)
            .field("username", &self.username)
            .field("access_token", &"[REDACTED]")
            .field("refresh_token", &"[REDACTED]")
            .field("expires_at", &self.expires_at)
            .finish()
    }
}

impl AuthTokens {
    pub fn is_expired_or_near(&self, now_unix: u64) -> bool {
        now_unix.saturating_add(REFRESH_LEEWAY_SECS) >= self.expires_at
    }

    pub fn numeric_user_id(&self) -> Result<u64, NebulaError> {
        self.user_id
            .parse::<u64>()
            .map_err(|_| NebulaError::Auth(format!("invalid numeric user_id: {}", self.user_id)))
    }
}

#[derive(Clone, Deserialize)]
pub struct GameTokenResponse {
    pub access_token: String,
    pub refresh_token: String,
    pub expires_in: u64,
}

impl fmt::Debug for GameTokenResponse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GameTokenResponse")
            .field("access_token", &"[REDACTED]")
            .field("refresh_token", &"[REDACTED]")
            .field("expires_in", &self.expires_in)
            .finish()
    }
}

#[derive(Deserialize)]
struct GogTokenPayload {
    access_token: String,
    refresh_token: String,
    expires_in: u64,
    user_id: Option<String>,
}

#[derive(Deserialize)]
struct GogUserProfile {
    username: String,
}

#[derive(Deserialize)]
struct OAuthErrorBody {
    error: Option<String>,
}

pub fn authorization_url() -> String {
    let mut url = Url::parse("https://auth.gog.com/auth").expect("valid static auth URL");
    url.query_pairs_mut()
        .append_pair("client_id", GALAXY_CLIENT_ID)
        .append_pair("redirect_uri", GALAXY_REDIRECT_URI)
        .append_pair("response_type", "code")
        .append_pair("layout", "client2");
    url.into()
}

pub fn extract_auth_code(input: &str) -> Result<String, NebulaError> {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        return Err(NebulaError::InvalidAuthCode(
            "authorization input is empty".into(),
        ));
    }

    let url_candidate = if trimmed.contains("://") {
        Some(trimmed.to_string())
    } else if trimmed.contains('?') || trimmed.contains('/') {
        let normalized = trimmed.trim_start_matches('/');
        if normalized.starts_with('?') {
            Some(format!(
                "https://embed.gog.com/on_login_success{normalized}"
            ))
        } else {
            Some(format!("https://{normalized}"))
        }
    } else {
        None
    };

    if let Some(candidate) = url_candidate {
        let url = Url::parse(&candidate)
            .map_err(|e| NebulaError::InvalidAuthCode(format!("malformed redirect URL: {e}")))?;
        let code = url
            .query_pairs()
            .find(|(k, _)| k == "code")
            .map(|(_, v)| v.trim().to_string())
            .filter(|v| !v.is_empty())
            .ok_or_else(|| {
                NebulaError::InvalidAuthCode(
                    "redirect URL does not contain a `code` parameter".into(),
                )
            })?;
        return Ok(code);
    }

    if trimmed.chars().any(char::is_whitespace) {
        return Err(NebulaError::InvalidAuthCode(
            "authorization code contains whitespace".into(),
        ));
    }

    Ok(trimmed.to_string())
}

pub fn load_tokens(path: &Path) -> Result<AuthTokens, NebulaError> {
    let raw = match fs::read_to_string(path) {
        Ok(s) => s,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Err(NebulaError::NotLoggedIn),
        Err(e) => return Err(NebulaError::Io(e)),
    };
    let tokens: AuthTokens = serde_json::from_str(&raw).map_err(|e| {
        NebulaError::Auth(format!(
            "corrupt auth file {}: {e} — run `gog-nebula login` to re-authenticate",
            path.display()
        ))
    })?;
    Ok(tokens)
}

pub(crate) async fn refresh_and_persist(
    auth: &AuthClient,
    tokens: &AuthTokens,
    path: Option<&Path>,
) -> Result<AuthTokens, NebulaError> {
    auth.refresh_shielded(Some(tokens.clone()), path.map(Path::to_path_buf), false)
        .await
}

#[cfg(unix)]
struct AuthFileLock {
    _file: fs::File,
}

#[cfg(unix)]
impl Drop for AuthFileLock {
    fn drop(&mut self) {
        use std::os::fd::AsRawFd;
        // SAFETY: `_file` holds a valid open descriptor until after `drop` returns.
        unsafe {
            libc::flock(self._file.as_raw_fd(), libc::LOCK_UN);
        }
    }
}

/// Acquires an exclusive advisory `flock` on a sibling lock file next to
/// `auth_path` (e.g. `.auth.json.lock` or `.auth.json.refresh.lock`) using
/// non-blocking retries up to `timeout`. The lock file is never unlinked so
/// concurrent processes always synchronize on the same inode even while
/// `auth.json` is atomically renamed or deleted.
#[cfg(unix)]
fn acquire_sibling_file_lock(
    auth_path: &Path,
    suffix: &str,
    timeout: Duration,
    abort_flag: Option<&AtomicBool>,
) -> Result<AuthFileLock, NebulaError> {
    use std::os::fd::AsRawFd;

    let parent = auth_path
        .parent()
        .ok_or_else(|| NebulaError::Auth("auth file path has no parent directory".into()))?;
    let file_name = auth_path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("auth.json");
    let lock_path = parent.join(format!(".{file_name}.{suffix}"));

    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(&lock_path)?;
    let _ = file.set_permissions(fs::Permissions::from_mode(0o600));

    let deadline = Instant::now() + timeout;
    loop {
        // SAFETY: `file` is a valid open descriptor for the duration of the call.
        let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        if rc == 0 {
            return Ok(AuthFileLock { _file: file });
        }
        let err = std::io::Error::last_os_error();
        if err.kind() == std::io::ErrorKind::Interrupted {
            continue;
        }
        if err.kind() == std::io::ErrorKind::WouldBlock {
            if abort_flag.is_some_and(|f| f.load(Ordering::SeqCst)) {
                return Err(NebulaError::Auth(
                    "auth client is shutting down while waiting for auth lock".into(),
                ));
            }
            let now = Instant::now();
            if now >= deadline {
                return Err(NebulaError::Auth(format!(
                    "timed out waiting for another gog-nebula process holding .{file_name}.{suffix}"
                )));
            }
            std::thread::sleep(
                AUTH_LOCK_POLL_INTERVAL.min(deadline.saturating_duration_since(now)),
            );
            continue;
        }
        return Err(NebulaError::Io(err));
    }
}

#[cfg(unix)]
fn acquire_auth_file_lock(
    auth_path: &Path,
    timeout: Duration,
) -> Result<AuthFileLock, NebulaError> {
    acquire_sibling_file_lock(auth_path, "lock", timeout, None)
}

/// How long to wait for the cross-process auth locks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct AuthLockTimeouts {
    /// `.auth.json.lock`, held only around a read-check-write of `auth.json`.
    save_lock: Duration,
    /// `.auth.json.refresh.lock`. Its holder keeps it through the HTTP refresh
    /// (up to `http`) and then waits for `.auth.json.lock` (up to `save_lock`)
    /// before saving, so a waiter allows for both plus `margin`. A shorter wait
    /// could give up just before the holder writes a token it could reuse.
    refresh_lock: Duration,
}

impl AuthLockTimeouts {
    fn new(http: Duration, save_lock: Duration, margin: Duration) -> Self {
        Self {
            save_lock,
            refresh_lock: http + save_lock + margin,
        }
    }
}

impl Default for AuthLockTimeouts {
    fn default() -> Self {
        Self::new(
            Duration::from_secs(AUTH_HTTP_TIMEOUT_SECS),
            AUTH_SAVE_LOCK_TIMEOUT,
            AUTH_LOCK_TIMEOUT_MARGIN,
        )
    }
}

/// Acquires the cross-process refresh lock (`.auth.json.refresh.lock`) on the
/// blocking pool so waiting on another process's HTTP refresh never stalls a
/// Tokio worker thread. Returns `Ok(None)` if `auth_path` does not exist so we
/// do not create directories or lock files when already signed out.
#[cfg(unix)]
async fn acquire_refresh_file_lock_off_runtime(
    auth_path: &Path,
    timeout: Duration,
    shutting_down: Arc<AtomicBool>,
) -> Result<Option<AuthFileLock>, NebulaError> {
    let path = auth_path.to_path_buf();
    tokio::task::spawn_blocking(move || {
        if !path.exists() {
            return Ok(None);
        }
        acquire_sibling_file_lock(&path, "refresh.lock", timeout, Some(&shutting_down)).map(Some)
    })
    .await
    .map_err(|e| NebulaError::Auth(format!("refresh lock task failed: {e}")))?
}

fn save_tokens_atomic_unlocked(path: &Path, tokens: &AuthTokens) -> Result<(), NebulaError> {
    #[cfg(test)]
    save_delay_hook::apply(path);

    let parent = path
        .parent()
        .ok_or_else(|| NebulaError::Auth("auth file path has no parent directory".into()))?;
    if !parent.exists() {
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(parent)?;
    }

    let serialized = serde_json::to_string_pretty(tokens)?;
    let seq = AUTH_TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("auth.json");
    let tmp_path = parent.join(format!(".{file_name}.tmp.{}.{seq}", std::process::id()));

    let write_res = (|| -> Result<(), NebulaError> {
        {
            let mut file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&tmp_path)?;
            file.set_permissions(fs::Permissions::from_mode(0o600))?;
            file.write_all(serialized.as_bytes())?;
            file.sync_all()?;
        }
        fs::rename(&tmp_path, path)?;
        Ok(())
    })();
    if write_res.is_err() {
        let _ = fs::remove_file(&tmp_path);
    }
    write_res
}

pub fn save_tokens_atomic(path: &Path, tokens: &AuthTokens) -> Result<(), NebulaError> {
    let parent = path
        .parent()
        .ok_or_else(|| NebulaError::Auth("auth file path has no parent directory".into()))?;
    if !parent.exists() {
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(parent)?;
    }
    #[cfg(unix)]
    let _file_lock = acquire_auth_file_lock(path, AUTH_SAVE_LOCK_TIMEOUT)?;
    save_tokens_atomic_unlocked(path, tokens)
}

enum PersistRefreshOutcome {
    Saved,
    SupersededBySameUser(AuthTokens),
    SignedOutOrAccountChanged,
    SaveError(NebulaError),
}

/// Verifies under the cross-process auth file lock that `path` still belongs to
/// `expected_user_id` with unchanged `expected_refresh_token` and atomically
/// writes `tokens` on the blocking pool so a slow disk or contended lock cannot
/// stall a single-thread Tokio runtime.
async fn persist_refreshed_tokens_off_runtime(
    path: &Path,
    expected_user_id: &str,
    expected_refresh_token: &str,
    tokens: &AuthTokens,
    #[cfg_attr(not(unix), allow(unused_variables))] save_lock_timeout: Duration,
) -> Result<PersistRefreshOutcome, NebulaError> {
    let path = path.to_path_buf();
    let expected_user_id = expected_user_id.to_string();
    let expected_refresh_token = expected_refresh_token.to_string();
    let tokens = tokens.clone();
    tokio::task::spawn_blocking(move || {
        let Some(parent) = path.parent() else {
            return PersistRefreshOutcome::SignedOutOrAccountChanged;
        };
        if !parent.exists() {
            return PersistRefreshOutcome::SignedOutOrAccountChanged;
        }
        #[cfg(unix)]
        let _file_lock = match acquire_auth_file_lock(&path, save_lock_timeout) {
            Ok(l) => l,
            Err(e) => return PersistRefreshOutcome::SaveError(e),
        };
        #[cfg(test)]
        let reread = if reread_fail_hook::take(&path) {
            Err(NebulaError::Io(std::io::Error::other(
                "injected re-read failure",
            )))
        } else {
            load_tokens(&path)
        };
        #[cfg(not(test))]
        let reread = load_tokens(&path);
        match reread {
            Ok(saved) if saved.user_id == expected_user_id => {
                if saved.refresh_token != expected_refresh_token {
                    // Another process explicitly re-logged in as the same account
                    // while this refresh was in flight; keep its newer session.
                    return PersistRefreshOutcome::SupersededBySameUser(saved);
                }
            }
            // A missing file means signed out; a different user means another
            // account logged in. Either way, don't write.
            Ok(_) | Err(NebulaError::NotLoggedIn) => {
                return PersistRefreshOutcome::SignedOutOrAccountChanged;
            }
            // Any other read error (I/O, corrupt JSON) says nothing about who is
            // signed in: keep the rotated tokens in memory and don't write.
            Err(e) => return PersistRefreshOutcome::SaveError(e),
        }
        match save_tokens_atomic_unlocked(&path, &tokens) {
            Ok(()) => PersistRefreshOutcome::Saved,
            Err(e) => PersistRefreshOutcome::SaveError(e),
        }
    })
    .await
    .map_err(|e| NebulaError::Auth(format!("token save task failed: {e}")))
}

/// Test-only seam: makes the re-read of `auth.json` under the file lock in
/// `persist_refreshed_tokens_off_runtime` fail once for one specific path.
#[cfg(test)]
pub(crate) mod reread_fail_hook {
    use std::path::{Path, PathBuf};
    use std::sync::Mutex;

    static FAIL_ONCE: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

    pub(crate) fn set(path: &Path) {
        FAIL_ONCE.lock().unwrap().push(path.to_path_buf());
    }

    pub(crate) fn take(path: &Path) -> bool {
        let mut paths = FAIL_ONCE.lock().unwrap();
        match paths.iter().position(|p| p == path) {
            Some(i) => {
                paths.remove(i);
                true
            }
            None => false,
        }
    }
}

/// Test-only seam: makes `save_tokens_atomic` sleep for one specific path, so a
/// test can tell whether the save blocks the async runtime thread.
#[cfg(test)]
pub(crate) mod save_delay_hook {
    use std::path::{Path, PathBuf};
    use std::sync::Mutex;
    use std::time::Duration;

    static SLOW_PATHS: Mutex<Vec<(PathBuf, Duration)>> = Mutex::new(Vec::new());

    pub(crate) fn set(path: &Path, delay: Duration) {
        SLOW_PATHS.lock().unwrap().push((path.to_path_buf(), delay));
    }

    pub(crate) fn apply(path: &Path) {
        let delay = SLOW_PATHS
            .lock()
            .unwrap()
            .iter()
            .find(|(p, _)| p == path)
            .map(|(_, d)| *d);
        if let Some(delay) = delay {
            std::thread::sleep(delay);
        }
    }
}

pub fn current_unix_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

struct InflightRefreshGuard {
    tx: Arc<watch::Sender<usize>>,
}

impl Drop for InflightRefreshGuard {
    fn drop(&mut self) {
        self.tx.send_modify(|n| *n = n.saturating_sub(1));
    }
}

#[derive(Clone)]
pub struct AuthClient {
    client: reqwest::Client,
    auth_base_url: String,
    users_base_url: String,
    refresh_lock: Arc<Mutex<()>>,
    save_lock: Arc<Mutex<()>>,
    auth_generation: Arc<AtomicU64>,
    shutting_down: Arc<AtomicBool>,
    inflight_tx: Arc<watch::Sender<usize>>,
    lock_timeouts: AuthLockTimeouts,
}

impl AuthClient {
    pub fn new() -> Result<Self, NebulaError> {
        Self::with_base_urls(
            DEFAULT_AUTH_BASE_URL.to_string(),
            DEFAULT_USERS_BASE_URL.to_string(),
        )
    }

    pub fn with_base_urls(
        auth_base_url: String,
        users_base_url: String,
    ) -> Result<Self, NebulaError> {
        let client = crate::http::client_builder()
            .timeout(Duration::from_secs(AUTH_HTTP_TIMEOUT_SECS))
            .build()?;
        let (inflight_tx, _inflight_rx) = watch::channel(0usize);
        Ok(Self {
            client,
            auth_base_url: auth_base_url.trim_end_matches('/').to_string(),
            users_base_url: users_base_url.trim_end_matches('/').to_string(),
            refresh_lock: Arc::new(Mutex::new(())),
            save_lock: Arc::new(Mutex::new(())),
            auth_generation: Arc::new(AtomicU64::new(0)),
            shutting_down: Arc::new(AtomicBool::new(false)),
            inflight_tx: Arc::new(inflight_tx),
            lock_timeouts: AuthLockTimeouts::default(),
        })
    }

    #[cfg(test)]
    fn with_lock_timeouts(mut self, lock_timeouts: AuthLockTimeouts) -> Self {
        self.lock_timeouts = lock_timeouts;
        self
    }

    /// Prevent any new token refreshes from starting (including refreshes still
    /// waiting on in-process or cross-process locks) while allowing any HTTP
    /// refresh already sent to GOG to finish and persist its rotated token.
    pub fn begin_shutdown(&self) {
        self.shutting_down.store(true, Ordering::SeqCst);
    }

    /// The longest an in-flight refresh can take to persist its rotated token: the
    /// HTTP call, the wait for the auth file lock and a margin. This is also how
    /// long a refresh waits for another process's refresh lock. Callers that wait
    /// for in-flight refreshes before exiting use it as their timeout.
    pub fn inflight_refresh_wait_limit(&self) -> Duration {
        self.lock_timeouts.refresh_lock
    }

    /// Wait for all in-flight token refreshes & saves (from any caller sharing
    /// this `AuthClient`) to reach zero before exiting the process.
    pub async fn wait_for_inflight_refresh(&self) {
        let mut rx = self.inflight_tx.subscribe();
        let _ = rx.wait_for(|&count| count == 0).await;
    }

    /// Sign out by deleting `path` and invalidating any in-flight token refreshes.
    ///
    /// Acquires the in-process `save_lock`, then the cross-process auth file lock
    /// (neither is ever held across HTTP), removes `auth.json`, and then bumps
    /// `auth_generation` while still holding `save_lock`. A refresh in this process
    /// checks the generation under `save_lock` before saving, and one in another
    /// process re-reads `auth.json` under the file lock, so neither can recreate
    /// `auth.json` after sign-out.
    pub async fn sign_out(&self, path: &Path) -> Result<(), NebulaError> {
        self.sign_out_with_lock_timeout(path, self.lock_timeouts.save_lock)
            .await
    }

    async fn sign_out_with_lock_timeout(
        &self,
        path: &Path,
        #[cfg_attr(not(unix), allow(unused_variables))] lock_timeout: Duration,
    ) -> Result<(), NebulaError> {
        let _save_guard = self.save_lock.lock().await;
        let path = path.to_path_buf();
        tokio::task::spawn_blocking(move || {
            let parent_exists = path.parent().is_some_and(Path::exists);
            if !parent_exists {
                return Ok(());
            }
            #[cfg(unix)]
            let _file_lock = acquire_sibling_file_lock(&path, "lock", lock_timeout, None)?;
            match fs::remove_file(&path) {
                Ok(()) => Ok(()),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
                Err(e) => Err(NebulaError::Io(e)),
            }
        })
        .await
        .map_err(|e| NebulaError::Auth(format!("sign-out task failed: {e}")))??;
        self.auth_generation.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    pub async fn exchange_code(&self, code: &str) -> Result<AuthTokens, NebulaError> {
        let mut url = Url::parse(&format!("{}/token", self.auth_base_url))
            .map_err(|e| NebulaError::Auth(format!("invalid auth base URL: {e}")))?;
        url.query_pairs_mut()
            .append_pair("client_id", GALAXY_CLIENT_ID)
            .append_pair("client_secret", GALAXY_CLIENT_SECRET)
            .append_pair("grant_type", "authorization_code")
            .append_pair("redirect_uri", GALAXY_REDIRECT_URI)
            .append_pair("code", code);

        let payload: GogTokenPayload = self.get_json_sanitized(url, None).await?;
        let user_id = payload
            .user_id
            .ok_or_else(|| NebulaError::Auth("GOG token response missing user_id".into()))?;
        let username = self.fetch_username(&user_id, &payload.access_token).await?;
        let expires_at = current_unix_secs().saturating_add(payload.expires_in);

        Ok(AuthTokens {
            user_id,
            username,
            access_token: payload.access_token,
            refresh_token: payload.refresh_token,
            expires_at,
        })
    }

    pub async fn refresh_galaxy_token(
        &self,
        tokens: &AuthTokens,
    ) -> Result<AuthTokens, NebulaError> {
        let mut url = Url::parse(&format!("{}/token", self.auth_base_url))
            .map_err(|e| NebulaError::Auth(format!("invalid auth base URL: {e}")))?;
        url.query_pairs_mut()
            .append_pair("client_id", GALAXY_CLIENT_ID)
            .append_pair("client_secret", GALAXY_CLIENT_SECRET)
            .append_pair("grant_type", "refresh_token")
            .append_pair("without_new_session", "1")
            .append_pair("refresh_token", &tokens.refresh_token);

        let payload: GogTokenPayload = self.get_json_sanitized(url, None).await?;
        let user_id = payload.user_id.unwrap_or_else(|| tokens.user_id.clone());
        let expires_at = current_unix_secs().saturating_add(payload.expires_in);

        Ok(AuthTokens {
            user_id,
            username: tokens.username.clone(),
            access_token: payload.access_token,
            refresh_token: payload.refresh_token,
            expires_at,
        })
    }

    pub async fn ensure_fresh_tokens(&self, path: &Path) -> Result<AuthTokens, NebulaError> {
        let tokens = load_tokens(path)?;
        if !tokens.is_expired_or_near(current_unix_secs()) {
            return Ok(tokens);
        }
        self.refresh_shielded(None, Some(path.to_path_buf()), true)
            .await
    }

    /// Runs the locked token refresh + atomic save inside a spawned task so
    /// cancelling/dropping the caller future (e.g. Ctrl+C, Stop Game, or quick
    /// exit) cannot lose a rotated refresh token that GOG already issued.
    ///
    /// If `sign_out` ran before or during the refresh, refuses to recreate
    /// `auth.json` and returns `NebulaError::NotLoggedIn`.
    async fn refresh_shielded(
        &self,
        caller_tokens: Option<AuthTokens>,
        path: Option<std::path::PathBuf>,
        propagate_save_error: bool,
    ) -> Result<AuthTokens, NebulaError> {
        if self.shutting_down.load(Ordering::SeqCst) {
            return Err(NebulaError::Auth("auth client is shutting down".into()));
        }
        let guard = self.refresh_lock.clone().lock_owned().await;
        self.inflight_tx.send_modify(|n| *n += 1);
        let inflight_guard = InflightRefreshGuard {
            tx: self.inflight_tx.clone(),
        };
        if self.shutting_down.load(Ordering::SeqCst) {
            drop(inflight_guard);
            drop(guard);
            return Err(NebulaError::Auth("auth client is shutting down".into()));
        }
        let auth = self.clone();
        let handle = tokio::spawn(async move {
            let _inflight_guard = inflight_guard;
            let _guard = guard;
            #[cfg(unix)]
            let _refresh_file_lock = if let Some(p) = path.as_deref() {
                acquire_refresh_file_lock_off_runtime(
                    p,
                    auth.lock_timeouts.refresh_lock,
                    auth.shutting_down.clone(),
                )
                .await?
            } else {
                None
            };
            if auth.shutting_down.load(Ordering::SeqCst) {
                return Err(NebulaError::Auth("auth client is shutting down".into()));
            }
            let gen_at_start = auth.auth_generation.load(Ordering::SeqCst);

            let effective = match (path.as_deref(), caller_tokens) {
                (Some(p), None) => {
                    let current = load_tokens(p)?;
                    if !current.is_expired_or_near(current_unix_secs()) {
                        return Ok(current);
                    }
                    current
                }
                (Some(p), Some(caller)) => {
                    // Treat a missing auth.json as signed out regardless of which
                    // process/client removed it, and never switch a running session
                    // to a different GOG user's tokens.
                    let saved = load_tokens(p)?;
                    if saved.user_id != caller.user_id {
                        return Err(NebulaError::NotLoggedIn);
                    }
                    let now = current_unix_secs();
                    let changed = saved.refresh_token != caller.refresh_token
                        || saved.access_token != caller.access_token;
                    if changed && !saved.is_expired_or_near(now) {
                        return Ok(saved);
                    }
                    if saved.refresh_token != caller.refresh_token {
                        saved
                    } else {
                        caller
                    }
                }
                (None, Some(caller)) => caller,
                (None, None) => return Err(NebulaError::NotLoggedIn),
            };

            let refreshed = auth.refresh_galaxy_token(&effective).await?;

            if let Some(p) = path.as_deref() {
                let _save_guard = auth.save_lock.lock().await;
                if auth.auth_generation.load(Ordering::SeqCst) != gen_at_start {
                    return Err(NebulaError::NotLoggedIn);
                }
                match persist_refreshed_tokens_off_runtime(
                    p,
                    &effective.user_id,
                    &effective.refresh_token,
                    &refreshed,
                    auth.lock_timeouts.save_lock,
                )
                .await?
                {
                    PersistRefreshOutcome::Saved => {}
                    PersistRefreshOutcome::SupersededBySameUser(newer) => {
                        return Ok(newer);
                    }
                    PersistRefreshOutcome::SignedOutOrAccountChanged => {
                        return Err(NebulaError::NotLoggedIn);
                    }
                    PersistRefreshOutcome::SaveError(e) => {
                        if propagate_save_error {
                            return Err(e);
                        }
                        warn!("failed to persist refreshed auth tokens: {e}");
                    }
                }
            }
            Ok(refreshed)
        });

        handle
            .await
            .map_err(|e| NebulaError::Auth(format!("token refresh task failed: {e}")))?
    }

    pub async fn exchange_game_token(
        &self,
        client_id: &str,
        client_secret: &str,
        refresh_token: &str,
        openid: bool,
    ) -> Result<GameTokenResponse, NebulaError> {
        let mut url = Url::parse(&format!("{}/token", self.auth_base_url))
            .map_err(|e| NebulaError::Auth(format!("invalid auth base URL: {e}")))?;
        {
            let mut q = url.query_pairs_mut();
            q.append_pair("grant_type", "refresh_token")
                .append_pair("without_new_session", "1")
                .append_pair("client_id", client_id)
                .append_pair("client_secret", client_secret)
                .append_pair("refresh_token", refresh_token);
            if openid {
                q.append_pair("scope", "openid");
            }
        }
        self.get_json_sanitized(url, None).await
    }

    async fn fetch_username(
        &self,
        user_id: &str,
        access_token: &str,
    ) -> Result<String, NebulaError> {
        let url = Url::parse(&format!("{}/users/{user_id}", self.users_base_url))
            .map_err(|e| NebulaError::Auth(format!("invalid users base URL: {e}")))?;
        let profile: GogUserProfile = self.get_json_sanitized(url, Some(access_token)).await?;
        Ok(profile.username)
    }

    async fn get_json_sanitized<T: for<'de> Deserialize<'de>>(
        &self,
        url: Url,
        bearer_token: Option<&str>,
    ) -> Result<T, NebulaError> {
        let mut req = self.client.get(url);
        if let Some(token) = bearer_token {
            req = req.bearer_auth(token);
        }
        let resp = req
            .send()
            .await
            .map_err(|e| NebulaError::Http(e.without_url()))?;
        let status = resp.status();
        if !status.is_success() {
            let reason = status.canonical_reason().unwrap_or("request failed");
            let message = resp
                .json::<OAuthErrorBody>()
                .await
                .ok()
                .and_then(|body| body.error)
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| reason.to_string());
            return Err(NebulaError::AuthHttp {
                status: status.as_u16(),
                message,
            });
        }
        let parsed = resp
            .json::<T>()
            .await
            .map_err(|e| NebulaError::Http(e.without_url()))?;
        Ok(parsed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::unique_test_dir;
    use std::sync::{Arc, Mutex};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    fn sample_tokens(expires_at: u64) -> AuthTokens {
        AuthTokens {
            user_id: "46988776515139971".into(),
            username: "cantfind".into(),
            access_token: "acc_token_1".into(),
            refresh_token: "ref_token_1".into(),
            expires_at,
        }
    }

    async fn spawn_mock_http(responses: Vec<(u16, String)>) -> (String, Arc<Mutex<Vec<String>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let recorded = Arc::new(Mutex::new(Vec::new()));
        let recorded_clone = recorded.clone();
        tokio::spawn(async move {
            for (status, body) in responses {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let mut buf = vec![0u8; 4096];
                let n = stream.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]);
                let req_line = req.lines().next().unwrap_or("").to_string();
                recorded_clone.lock().unwrap().push(req_line);

                let reason = match status {
                    200 => "OK",
                    403 => "Forbidden",
                    _ => "Error",
                };
                let resp = format!(
                    "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
                let _ = stream.shutdown().await;
            }
        });
        (format!("http://{addr}"), recorded)
    }

    #[test]
    fn test_extract_auth_code_handles_urls_whitespace_and_rejects_invalid() {
        let full =
            "  https://embed.gog.com/on_login_success?origin=client&code=ABC_123-xyz&foo=bar \n";
        assert_eq!(extract_auth_code(full).unwrap(), "ABC_123-xyz");
        assert_eq!(extract_auth_code("  RAW_CODE_99  ").unwrap(), "RAW_CODE_99");
        assert!(matches!(
            extract_auth_code("   "),
            Err(NebulaError::InvalidAuthCode(_))
        ));
        assert!(matches!(
            extract_auth_code(
                "https://embed.gog.com/on_login_success?origin=client&error=cancelled"
            ),
            Err(NebulaError::InvalidAuthCode(_))
        ));
    }

    #[test]
    fn test_extract_auth_code_handles_schemeless_urls() {
        assert_eq!(
            extract_auth_code("embed.gog.com/on_login_success?origin=client&code=NO_SCHEME_42")
                .unwrap(),
            "NO_SCHEME_42"
        );
        assert_eq!(
            extract_auth_code("?origin=client&code=QUERY_ONLY_7").unwrap(),
            "QUERY_ONLY_7"
        );
        assert!(matches!(
            extract_auth_code("embed.gog.com/on_login_success?origin=client&error=cancelled"),
            Err(NebulaError::InvalidAuthCode(_))
        ));
    }

    #[test]
    fn test_load_tokens_corrupt_json_suggests_relogin() {
        let dir = unique_test_dir("auth_corrupt");
        let path = dir.join("auth.json");
        std::fs::write(&path, "{ not valid json").unwrap();
        let err = load_tokens(&path).unwrap_err();
        assert!(
            matches!(err, NebulaError::Auth(_)),
            "expected NebulaError::Auth, got: {err:?}"
        );
        let msg = err.to_string();
        assert!(msg.contains("gog-nebula login"), "error message: {msg}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn test_exchange_code_sends_bearer_auth_when_fetching_username() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let captured_headers = Arc::new(Mutex::new(Vec::<String>::new()));
        let captured_clone = captured_headers.clone();

        tokio::spawn(async move {
            let responses = [
                (
                    200,
                    r#"{"access_token":"secret_acc_tok","refresh_token":"ref1","expires_in":3600,"user_id":"46988776515139971"}"#,
                ),
                (
                    200,
                    r#"{"id":"46988776515139971","username":"private_user"}"#,
                ),
            ];
            for (status, body) in responses {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let mut buf = vec![0u8; 4096];
                let n = stream.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]).to_string();
                captured_clone.lock().unwrap().push(req);
                let resp = format!(
                    "HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
                let _ = stream.shutdown().await;
            }
        });

        let base = format!("http://{addr}");
        let client = AuthClient::with_base_urls(base.clone(), base).unwrap();
        let tokens = client.exchange_code("CODE_PRIVATE").await.unwrap();
        assert_eq!(tokens.username, "private_user");

        let reqs = captured_headers.lock().unwrap();
        assert_eq!(reqs.len(), 2);
        let user_req_lower = reqs[1].to_ascii_lowercase();
        assert!(
            user_req_lower.contains("authorization: bearer secret_acc_tok"),
            "expected Bearer header on users request, got:\n{}",
            reqs[1]
        );
    }

    #[test]
    fn test_auth_tokens_redacted_in_debug() {
        let t = AuthTokens {
            user_id: "46988776515139971".into(),
            username: "cantfind".into(),
            access_token: "SUPER_SECRET_ACCESS".into(),
            refresh_token: "SUPER_SECRET_REFRESH".into(),
            expires_at: 9_999_999_999,
        };
        let dbg = format!("{t:?}");
        assert!(!dbg.contains("SUPER_SECRET_ACCESS"));
        assert!(!dbg.contains("SUPER_SECRET_REFRESH"));
        assert!(dbg.contains("[REDACTED]"));
        assert!(dbg.contains("cantfind"));
    }

    #[test]
    fn test_save_and_load_tokens_atomic_sets_0600_permissions() {
        use std::os::unix::fs::PermissionsExt;
        let dir = unique_test_dir("auth_perm");
        let path = dir.join("auth.json");
        let t = sample_tokens(9_999_999_999);
        save_tokens_atomic(&path, &t).unwrap();
        let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
        let loaded = load_tokens(&path).unwrap();
        assert_eq!(loaded.user_id, t.user_id);
        assert_eq!(loaded.refresh_token, t.refresh_token);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Runs `setup`, then runs `op` on a single-thread runtime next to a 5 ms
    /// ticker and returns the longest gap the ticker saw, i.e. how long `op`
    /// starved the runtime.
    fn max_ticker_gap_during<S, SFut, T, F, Fut>(setup: S, op: F) -> Duration
    where
        S: FnOnce() -> SFut,
        SFut: std::future::Future<Output = T>,
        F: FnOnce(T) -> Fut,
        Fut: std::future::Future<Output = ()>,
    {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let state = setup().await;
            let max_gap = Arc::new(Mutex::new(Duration::ZERO));
            let gap = max_gap.clone();
            let ticker = tokio::spawn(async move {
                let mut last = std::time::Instant::now();
                loop {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                    let now = std::time::Instant::now();
                    let mut g = gap.lock().unwrap();
                    *g = (*g).max(now - last);
                    last = now;
                }
            });
            tokio::task::yield_now().await;
            op(state).await;
            // Let the ticker wake once more so it records a gap that ended
            // only when `op` finished.
            tokio::time::sleep(Duration::from_millis(20)).await;
            ticker.abort();
            let gap = *max_gap.lock().unwrap();
            gap
        })
    }

    #[test]
    fn test_token_refresh_save_does_not_block_current_thread_runtime() {
        const SAVE_DELAY: Duration = Duration::from_millis(400);
        let refresh_body: String =
            r#"{"access_token":"acc2","refresh_token":"ref2","expires_in":3600,"user_id":"46988776515139971"}"#
                .into();
        let tokens = AuthTokens {
            user_id: "46988776515139971".into(),
            username: "cantfind".into(),
            access_token: "acc1".into(),
            refresh_token: "ref1".into(),
            expires_at: current_unix_secs() + 60,
        };

        // refresh_and_persist: the path the comm server takes mid-game.
        let dir = unique_test_dir("refresh_nonblocking");
        let path = dir.join("auth.json");
        save_tokens_atomic(&path, &tokens).unwrap();
        save_delay_hook::set(&path, SAVE_DELAY);
        let (body, toks, p) = (refresh_body.clone(), tokens.clone(), path.clone());
        let gap = max_ticker_gap_during(
            || async move {
                let (base, _) = spawn_mock_http(vec![(200, body)]).await;
                AuthClient::with_base_urls(base.clone(), base).unwrap()
            },
            |client| async move {
                let refreshed = refresh_and_persist(&client, &toks, Some(&p)).await.unwrap();
                assert_eq!(refreshed.refresh_token, "ref2");
            },
        );
        assert_eq!(load_tokens(&path).unwrap().refresh_token, "ref2");
        assert!(
            gap < SAVE_DELAY / 2,
            "refresh_and_persist blocked the runtime for {gap:?}"
        );

        // ensure_fresh_tokens: same save, used at launch and by `daemon`.
        let dir = unique_test_dir("ensure_fresh_nonblocking");
        let path = dir.join("auth.json");
        save_tokens_atomic(&path, &tokens).unwrap();
        save_delay_hook::set(&path, SAVE_DELAY);
        let (body, p) = (refresh_body, path.clone());
        let gap = max_ticker_gap_during(
            || async move {
                let (base, _) = spawn_mock_http(vec![(200, body)]).await;
                AuthClient::with_base_urls(base.clone(), base).unwrap()
            },
            |client| async move {
                let refreshed = client.ensure_fresh_tokens(&p).await.unwrap();
                assert_eq!(refreshed.refresh_token, "ref2");
            },
        );
        assert_eq!(load_tokens(&path).unwrap().refresh_token, "ref2");
        assert!(
            gap < SAVE_DELAY / 2,
            "ensure_fresh_tokens blocked the runtime for {gap:?}"
        );
    }

    #[tokio::test]
    async fn test_exchange_code_refresh_and_game_token_against_mock_http() {
        let responses = vec![
            (
                200,
                r#"{"access_token":"acc1","refresh_token":"ref1","expires_in":3600,"user_id":"46988776515139971"}"#
                    .into(),
            ),
            (
                200,
                r#"{"id":"46988776515139971","username":"cantfind"}"#.into(),
            ),
            (
                200,
                r#"{"access_token":"acc2","refresh_token":"ref2","expires_in":3600,"user_id":"46988776515139971"}"#
                    .into(),
            ),
            (
                200,
                r#"{"access_token":"game_acc","refresh_token":"game_ref","expires_in":3600}"#
                    .into(),
            ),
            (403, r#"{"error":"access_denied"}"#.into()),
        ];
        let (base, recorded) = spawn_mock_http(responses).await;
        let client = AuthClient::with_base_urls(base.clone(), base).unwrap();

        // 1. exchange_code fetches token + username
        let tokens = client.exchange_code("CODE123").await.unwrap();
        assert_eq!(tokens.user_id, "46988776515139971");
        assert_eq!(tokens.username, "cantfind");
        assert_eq!(tokens.refresh_token, "ref1");
        assert!(!tokens.is_expired_or_near(current_unix_secs()));

        // 2. ensure_fresh_tokens skips HTTP when valid (> now + 300)
        let dir = unique_test_dir("auth_refresh");
        let auth_path = dir.join("auth.json");
        save_tokens_atomic(&auth_path, &tokens).unwrap();
        let cached = client.ensure_fresh_tokens(&auth_path).await.unwrap();
        assert_eq!(cached.refresh_token, "ref1");
        assert_eq!(recorded.lock().unwrap().len(), 2);

        // 3. ensure_fresh_tokens refreshes and atomically persists when near expiry
        let mut near_expiry = tokens.clone();
        near_expiry.expires_at = current_unix_secs() + 60;
        save_tokens_atomic(&auth_path, &near_expiry).unwrap();
        let refreshed = client.ensure_fresh_tokens(&auth_path).await.unwrap();
        assert_eq!(refreshed.refresh_token, "ref2");
        assert_eq!(load_tokens(&auth_path).unwrap().refresh_token, "ref2");

        // 4. exchange_game_token sends without_new_session=1 and scope=openid when openid=true
        let game_tok = client
            .exchange_game_token("52906781386098560", "bg3_sec", "ref2", true)
            .await
            .unwrap();
        assert_eq!(game_tok.refresh_token, "game_ref");
        let reqs = recorded.lock().unwrap().clone();
        assert!(reqs[3].contains("without_new_session=1"));
        assert!(reqs[3].contains("client_id=52906781386098560"));
        assert!(reqs[3].contains("scope=openid"));

        // 5. HTTP 403 maps to NebulaError::AuthHttp { status: 403, .. }
        let err = client
            .exchange_game_token("52906781386098560", "bg3_sec", "bad_ref", false)
            .await
            .unwrap_err();
        assert!(matches!(err, NebulaError::AuthHttp { status: 403, .. }));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn test_concurrent_refresh_deduplicates_http_calls() {
        use std::sync::atomic::AtomicUsize;

        let hits = Arc::new(AtomicUsize::new(0));
        let hits_clone = hits.clone();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let base = format!("http://{addr}");

        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let hits_inner = hits_clone.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 4096];
                    let _ = stream.read(&mut buf).await;
                    let n = hits_inner.fetch_add(1, Ordering::SeqCst) + 1;
                    tokio::time::sleep(Duration::from_millis(120)).await;
                    let body = format!(
                        r#"{{"access_token":"acc_{n}","refresh_token":"ref_{n}","expires_in":3600,"user_id":"42"}}"#
                    );
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                });
            }
        });

        let dir = unique_test_dir("auth_concurrent_refresh");
        let auth_path = dir.join("auth.json");
        let stale = AuthTokens {
            user_id: "42".into(),
            username: "cantfind".into(),
            access_token: "old_acc".into(),
            refresh_token: "old_ref".into(),
            expires_at: 1,
        };
        save_tokens_atomic(&auth_path, &stale).unwrap();

        // 1. Two concurrent ensure_fresh_tokens calls on cloned AuthClients -> exactly 1 HTTP hit
        let client = AuthClient::with_base_urls(base.clone(), base).unwrap();
        let c1 = client.clone();
        let c2 = client.clone();
        let p1 = auth_path.clone();
        let p2 = auth_path.clone();
        let (r1, r2) = tokio::join!(
            async move { c1.ensure_fresh_tokens(&p1).await.unwrap() },
            async move { c2.ensure_fresh_tokens(&p2).await.unwrap() }
        );
        assert_eq!(r1.access_token, "acc_1");
        assert_eq!(r2.access_token, "acc_1");
        assert_eq!(r1.refresh_token, "ref_1");
        assert_eq!(r2.refresh_token, "ref_1");
        assert_eq!(hits.load(Ordering::SeqCst), 1);

        // 2. Two concurrent refresh_and_persist calls from the same stale token -> exactly 1 more HTTP hit
        let stale2 = r1.clone();
        let c3 = client.clone();
        let c4 = client.clone();
        let p3 = auth_path.clone();
        let p4 = auth_path.clone();
        let s3 = stale2.clone();
        let s4 = stale2.clone();
        let (r3, r4) = tokio::join!(
            async move { refresh_and_persist(&c3, &s3, Some(&p3)).await.unwrap() },
            async move { refresh_and_persist(&c4, &s4, Some(&p4)).await.unwrap() }
        );
        assert_eq!(r3.access_token, "acc_2");
        assert_eq!(r4.access_token, "acc_2");
        assert_eq!(r3.refresh_token, "ref_2");
        assert_eq!(r4.refresh_token, "ref_2");
        assert_eq!(hits.load(Ordering::SeqCst), 2);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn test_refresh_and_persist_refreshes_expired_rotated_token_using_saved_refresh_token() {
        let seen_reqs = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let seen_clone = seen_reqs.clone();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let base = format!("http://{addr}");

        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let seen_inner = seen_clone.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 4096];
                    let n = stream.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]).into_owned();
                    seen_inner.lock().unwrap().push(req);
                    let body = r#"{"access_token":"acc_fresh","refresh_token":"ref_fresh","expires_in":3600,"user_id":"42"}"#;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                });
            }
        });

        let dir = unique_test_dir("auth_expired_rotated");
        let auth_path = dir.join("auth.json");

        // On-disk auth.json was rotated earlier to (A1, R1), and A1 has now expired!
        let saved_expired = AuthTokens {
            user_id: "42".into(),
            username: "cantfind".into(),
            access_token: "acc_1".into(),
            refresh_token: "ref_1".into(),
            expires_at: 1,
        };
        save_tokens_atomic(&auth_path, &saved_expired).unwrap();

        // Caller still holds older in-memory (A0, R0)
        let stale_caller = AuthTokens {
            user_id: "42".into(),
            username: "cantfind".into(),
            access_token: "acc_0".into(),
            refresh_token: "ref_0".into(),
            expires_at: 1,
        };

        let client = AuthClient::with_base_urls(base.clone(), base).unwrap();
        let refreshed = refresh_and_persist(&client, &stale_caller, Some(&auth_path))
            .await
            .unwrap();
        assert_eq!(refreshed.access_token, "acc_fresh");
        assert_eq!(refreshed.refresh_token, "ref_fresh");
        let reqs = seen_reqs.lock().unwrap().clone();
        assert_eq!(
            reqs.len(),
            1,
            "expired rotated disk token must still trigger refresh"
        );
        assert!(
            reqs[0].contains("refresh_token=ref_1"),
            "must refresh with newer on-disk refresh_token ref_1, got: {}",
            reqs[0]
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn test_sign_out_prevents_inflight_refresh_from_recreating_auth_json() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;
        use tokio::sync::Notify;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let req_started = Arc::new(Notify::new());
        let release_resp = Arc::new(Notify::new());
        let started_srv = req_started.clone();
        let release_srv = release_resp.clone();

        tokio::spawn(async move {
            if let Ok((mut stream, _)) = listener.accept().await {
                let mut buf = [0u8; 2048];
                let _ = stream.read(&mut buf).await;
                started_srv.notify_one();
                release_srv.notified().await;
                let body = r#"{"access_token":"acc_new","refresh_token":"ref_new","expires_in":3600,"user_id":"42"}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            }
        });

        let dir = unique_test_dir("signout_race");
        let auth_path = dir.join("auth.json");
        save_tokens_atomic(
            &auth_path,
            &AuthTokens {
                user_id: "42".into(),
                username: "cantfind".into(),
                access_token: "acc_old".into(),
                refresh_token: "ref_old".into(),
                expires_at: 1,
            },
        )
        .unwrap();

        let base = format!("http://{addr}");
        let client = AuthClient::with_base_urls(base.clone(), base).unwrap();

        let c1 = client.clone();
        let p1 = auth_path.clone();
        let refresh_task = tokio::spawn(async move { c1.ensure_fresh_tokens(&p1).await });

        req_started.notified().await;

        // Sign out while the refresh HTTP request is still in flight
        client.sign_out(&auth_path).await.unwrap();
        assert!(!auth_path.exists());

        // Let the mock GOG server finish returning the refreshed token
        release_resp.notify_one();
        let res = refresh_task.await.unwrap();
        assert!(matches!(res, Err(NebulaError::NotLoggedIn)));
        assert!(
            !auth_path.exists(),
            "in-flight refresh must not recreate auth.json after sign_out"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn test_ensure_fresh_tokens_persists_rotated_token_even_if_caller_cancelled() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;
        use tokio::sync::Notify;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let req_started = Arc::new(Notify::new());
        let release_resp = Arc::new(Notify::new());
        let started_srv = req_started.clone();
        let release_srv = release_resp.clone();

        tokio::spawn(async move {
            if let Ok((mut stream, _)) = listener.accept().await {
                let mut buf = [0u8; 2048];
                let _ = stream.read(&mut buf).await;
                started_srv.notify_one();
                release_srv.notified().await;
                let body = r#"{"access_token":"acc_rotated","refresh_token":"ref_rotated","expires_in":3600,"user_id":"42"}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            }
        });

        let dir = unique_test_dir("cancel_shielded_refresh");
        let auth_path = dir.join("auth.json");
        save_tokens_atomic(
            &auth_path,
            &AuthTokens {
                user_id: "42".into(),
                username: "cantfind".into(),
                access_token: "acc_old".into(),
                refresh_token: "ref_old".into(),
                expires_at: 1,
            },
        )
        .unwrap();

        let base = format!("http://{addr}");
        let client = AuthClient::with_base_urls(base.clone(), base).unwrap();

        let c1 = client.clone();
        let p1 = auth_path.clone();
        let caller = tokio::spawn(async move { c1.ensure_fresh_tokens(&p1).await });

        req_started.notified().await;
        // Simulate caller being cancelled (e.g. Ctrl+C / Stop Game) while GOG is issuing the new token
        caller.abort();
        let _ = caller.await;

        release_resp.notify_one();

        // Wait for the shielded background refresh task to finish persisting the rotated token
        let mut persisted = None;
        for _ in 0..100 {
            if let Ok(tok) = load_tokens(&auth_path) {
                if tok.refresh_token == "ref_rotated" {
                    persisted = Some(tok);
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        assert_eq!(
            persisted.map(|t| t.refresh_token),
            Some("ref_rotated".to_string()),
            "rotated refresh token must still be persisted even when caller is cancelled"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn test_refresh_and_persist_refuses_to_recreate_auth_json_removed_by_another_process() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;
        use tokio::sync::Notify;

        let dir = unique_test_dir("cross_process_signout");
        let auth_path = dir.join("auth.json");
        let caller_tokens = AuthTokens {
            user_id: "111".into(),
            username: "acct_a".into(),
            access_token: "acc_a".into(),
            refresh_token: "ref_a".into(),
            expires_at: 1,
        };

        // Case 1: auth.json was already deleted by another process before refresh starts
        let client_before =
            AuthClient::with_base_urls("http://127.0.0.1:1".into(), "http://127.0.0.1:1".into())
                .unwrap();
        let err = refresh_and_persist(&client_before, &caller_tokens, Some(&auth_path))
            .await
            .unwrap_err();
        assert!(matches!(err, NebulaError::NotLoggedIn));
        assert!(!auth_path.exists());

        // Case 2: auth.json exists at start, then another process deletes it mid-refresh
        save_tokens_atomic(&auth_path, &caller_tokens).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let req_started = Arc::new(Notify::new());
        let release_resp = Arc::new(Notify::new());
        let started_srv = req_started.clone();
        let release_srv = release_resp.clone();
        tokio::spawn(async move {
            if let Ok((mut stream, _)) = listener.accept().await {
                let mut buf = [0u8; 2048];
                let _ = stream.read(&mut buf).await;
                started_srv.notify_one();
                release_srv.notified().await;
                let body = r#"{"access_token":"acc_a2","refresh_token":"ref_a2","expires_in":3600,"user_id":"111"}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            }
        });

        let base = format!("http://{addr}");
        let client_mid = AuthClient::with_base_urls(base.clone(), base).unwrap();
        let p = auth_path.clone();
        let tok = caller_tokens.clone();
        let task =
            tokio::spawn(async move { refresh_and_persist(&client_mid, &tok, Some(&p)).await });

        req_started.notified().await;
        // Another process deletes auth.json directly (never touching client_mid)
        std::fs::remove_file(&auth_path).unwrap();
        release_resp.notify_one();

        let res = task.await.unwrap();
        assert!(matches!(res, Err(NebulaError::NotLoggedIn)));
        assert!(
            !auth_path.exists(),
            "cross-process sign-out must not be undone by an in-flight refresh"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_default_refresh_lock_wait_covers_http_and_save_lock_wait() {
        let t = AuthLockTimeouts::default();
        assert_eq!(t.save_lock, Duration::from_secs(5));
        assert_eq!(t.refresh_lock, Duration::from_secs(17));
    }

    #[test]
    fn test_inflight_refresh_wait_limit_matches_refresh_lock_wait() {
        let client = AuthClient::new().unwrap();
        assert_eq!(
            client.inflight_refresh_wait_limit(),
            Duration::from_secs(17)
        );
        let ms = Duration::from_millis;
        let client = client.with_lock_timeouts(AuthLockTimeouts::new(ms(3), ms(2), ms(1)));
        assert_eq!(client.inflight_refresh_wait_limit(), ms(6));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn test_refresh_lock_waiter_outlasts_holder_http_and_save_lock_wait() {
        // Timeouts scaled to milliseconds: HTTP 300 ms, save lock 300 ms, margin 100 ms,
        // so the waiter allows 700 ms against a 500 ms holder (HTTP + margin alone,
        // 400 ms, would give up first).
        let ms = Duration::from_millis;
        let timeouts = AuthLockTimeouts::new(ms(300), ms(300), ms(100));
        let (base, requests) = spawn_mock_http(vec![(
            200,
            r#"{"access_token":"acc_mine","refresh_token":"ref_mine","expires_in":3600,"user_id":"42"}"#
                .into(),
        )])
        .await;
        let dir = unique_test_dir("auth_refresh_lock_wait");
        let auth_path = dir.join("auth.json");
        let expired = AuthTokens {
            user_id: "42".into(),
            username: "user".into(),
            access_token: "acc_old".into(),
            refresh_token: "ref_old".into(),
            expires_at: 1,
        };
        save_tokens_atomic(&auth_path, &expired).unwrap();

        // Another process holds the refresh lock through its HTTP call and a
        // contended save-lock wait (500 ms, within HTTP + save-lock timeouts),
        // then saves its rotated tokens and releases the lock.
        let holder_path = auth_path.clone();
        let (locked_tx, locked_rx) = std::sync::mpsc::channel();
        let holder = std::thread::spawn(move || {
            let lock =
                acquire_sibling_file_lock(&holder_path, "refresh.lock", ms(1000), None).unwrap();
            locked_tx.send(()).unwrap();
            std::thread::sleep(ms(500));
            let rotated = AuthTokens {
                user_id: "42".into(),
                username: "user".into(),
                access_token: "acc_other".into(),
                refresh_token: "ref_other".into(),
                expires_at: current_unix_secs() + 3600,
            };
            save_tokens_atomic(&holder_path, &rotated).unwrap();
            drop(lock);
        });
        locked_rx.recv().unwrap();

        let client = AuthClient::with_base_urls(base.clone(), base)
            .unwrap()
            .with_lock_timeouts(timeouts);
        let got = client
            .ensure_fresh_tokens(&auth_path)
            .await
            .expect("the waiter must outlast a holder within HTTP + save-lock time");
        assert_eq!(got.refresh_token, "ref_other", "reuse the holder's token");
        assert!(
            requests.lock().unwrap().is_empty(),
            "no second HTTP refresh"
        );
        holder.join().unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn test_refresh_keeps_rotated_tokens_when_reread_under_lock_fails() {
        let (base, _) = spawn_mock_http(vec![(
            200,
            r#"{"access_token":"acc_new","refresh_token":"ref_new","expires_in":3600,"user_id":"42"}"#
                .into(),
        )])
        .await;
        let dir = unique_test_dir("auth_reread_fails");
        let auth_path = dir.join("auth.json");
        let saved = AuthTokens {
            user_id: "42".into(),
            username: "user".into(),
            access_token: "acc_old".into(),
            refresh_token: "ref_old".into(),
            expires_at: 1,
        };
        save_tokens_atomic(&auth_path, &saved).unwrap();
        reread_fail_hook::set(&auth_path);

        // The HTTP refresh succeeds (GOG has rotated the refresh token); a passing
        // read error under the lock must not be taken as "signed out".
        let client = AuthClient::with_base_urls(base.clone(), base).unwrap();
        let refreshed = refresh_and_persist(&client, &saved, Some(&auth_path))
            .await
            .expect("a failed re-read is a save error, not a sign-out");
        assert_eq!(refreshed.access_token, "acc_new");
        assert_eq!(refreshed.refresh_token, "ref_new");
        // Nothing was written: the file could not be checked.
        assert_eq!(load_tokens(&auth_path).unwrap().refresh_token, "ref_old");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn test_refresh_and_persist_does_not_switch_running_session_to_different_account() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;
        use tokio::sync::Notify;

        let dir = unique_test_dir("account_switch_guard");
        let auth_path = dir.join("auth.json");
        let acct_a = AuthTokens {
            user_id: "111".into(),
            username: "acct_a".into(),
            access_token: "acc_a".into(),
            refresh_token: "ref_a".into(),
            expires_at: 1,
        };
        let acct_b = AuthTokens {
            user_id: "222".into(),
            username: "acct_b".into(),
            access_token: "acc_b".into(),
            refresh_token: "ref_b".into(),
            expires_at: current_unix_secs() + 3600,
        };

        // Case 1: Account B already replaced Account A on disk before refresh
        save_tokens_atomic(&auth_path, &acct_b).unwrap();
        let client_before =
            AuthClient::with_base_urls("http://127.0.0.1:1".into(), "http://127.0.0.1:1".into())
                .unwrap();
        let err = refresh_and_persist(&client_before, &acct_a, Some(&auth_path))
            .await
            .unwrap_err();
        assert!(matches!(err, NebulaError::NotLoggedIn));
        assert_eq!(load_tokens(&auth_path).unwrap().user_id, "222");

        // Case 2: Account B replaces Account A on disk while Account A's refresh is in flight
        save_tokens_atomic(&auth_path, &acct_a).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let req_started = Arc::new(Notify::new());
        let release_resp = Arc::new(Notify::new());
        let started_srv = req_started.clone();
        let release_srv = release_resp.clone();
        tokio::spawn(async move {
            if let Ok((mut stream, _)) = listener.accept().await {
                let mut buf = [0u8; 2048];
                let _ = stream.read(&mut buf).await;
                started_srv.notify_one();
                release_srv.notified().await;
                let body = r#"{"access_token":"acc_a2","refresh_token":"ref_a2","expires_in":3600,"user_id":"111"}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            }
        });

        let base = format!("http://{addr}");
        let client_mid = AuthClient::with_base_urls(base.clone(), base).unwrap();
        let p = auth_path.clone();
        let tok_a = acct_a.clone();
        let task =
            tokio::spawn(async move { refresh_and_persist(&client_mid, &tok_a, Some(&p)).await });

        req_started.notified().await;
        save_tokens_atomic(&auth_path, &acct_b).unwrap();
        release_resp.notify_one();

        let res = task.await.unwrap();
        assert!(matches!(res, Err(NebulaError::NotLoggedIn)));
        let disk_after = load_tokens(&auth_path).unwrap();
        assert_eq!(
            disk_after.user_id, "222",
            "Account A's refresh must not overwrite Account B's auth.json"
        );
        assert_eq!(disk_after.refresh_token, "ref_b");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn test_refresh_and_persist_serializes_with_cross_process_file_lock() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let dir = unique_test_dir("cross_process_flock");
        let auth_path = dir.join("auth.json");
        let tokens = AuthTokens {
            user_id: "111".into(),
            username: "acct_a".into(),
            access_token: "acc_old".into(),
            refresh_token: "ref_old".into(),
            expires_at: 1,
        };
        save_tokens_atomic(&auth_path, &tokens).unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let resp_sent = Arc::new(tokio::sync::Notify::new());
        let resp_sent_srv = resp_sent.clone();
        tokio::spawn(async move {
            if let Ok((mut stream, _)) = listener.accept().await {
                let mut buf = [0u8; 2048];
                let _ = stream.read(&mut buf).await;
                let body = r#"{"access_token":"acc_new","refresh_token":"ref_new","expires_in":3600,"user_id":"111"}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
                let _ = stream.shutdown().await;
                resp_sent_srv.notify_one();
            }
        });

        // Simulate another process holding the cross-process auth file lock
        // while signing out right as the refresh response returns.
        let external_lock = acquire_auth_file_lock(&auth_path, AUTH_SAVE_LOCK_TIMEOUT).unwrap();

        let base = format!("http://{addr}");
        let client = AuthClient::with_base_urls(base.clone(), base).unwrap();
        let p = auth_path.clone();
        let tok = tokens.clone();
        let task = tokio::spawn(async move { refresh_and_persist(&client, &tok, Some(&p)).await });

        resp_sent.notified().await;
        // Give the refresh task time to reach the file lock after HTTP completes.
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert!(
            !task.is_finished(),
            "refresh save must wait while another process holds the auth file lock"
        );

        // Other process deletes auth.json while holding the lock, then releases it.
        std::fs::remove_file(&auth_path).unwrap();
        drop(external_lock);

        let res = tokio::time::timeout(Duration::from_secs(3), task)
            .await
            .expect("refresh task should complete once lock is released")
            .unwrap();
        assert!(matches!(res, Err(NebulaError::NotLoggedIn)));
        assert!(
            !auth_path.exists(),
            "refresh must not recreate auth.json after cross-process sign-out under file lock"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn test_two_independent_auth_clients_serialize_refresh_across_file_lock() {
        use std::sync::atomic::AtomicUsize;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let dir = unique_test_dir("cross_process_refresh_dedup");
        let auth_path = dir.join("auth.json");
        let tokens = AuthTokens {
            user_id: "111".into(),
            username: "acct_a".into(),
            access_token: "acc_old".into(),
            refresh_token: "ref_old".into(),
            expires_at: 1,
        };
        save_tokens_atomic(&auth_path, &tokens).unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_srv = hits.clone();
        let srv = tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let n = hits_srv.fetch_add(1, Ordering::SeqCst) + 1;
                let mut buf = [0u8; 2048];
                let _ = stream.read(&mut buf).await;
                // Delay slightly so both independent clients overlap on the file lock.
                tokio::time::sleep(Duration::from_millis(80)).await;
                let body = format!(
                    r#"{{"access_token":"acc_{n}","refresh_token":"ref_{n}","expires_in":3600,"user_id":"111"}}"#
                );
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
                let _ = stream.shutdown().await;
            }
        });

        let base = format!("http://{addr}");
        // Two independent AuthClient instances do NOT share in-process refresh_lock
        // (simulating GUI and CLI running concurrently against the same auth.json).
        let client_a = AuthClient::with_base_urls(base.clone(), base.clone()).unwrap();
        let client_b = AuthClient::with_base_urls(base.clone(), base).unwrap();

        let (res_a, res_b) = tokio::join!(
            client_a.ensure_fresh_tokens(&auth_path),
            client_b.ensure_fresh_tokens(&auth_path),
        );
        let tok_a = res_a.unwrap();
        let tok_b = res_b.unwrap();
        assert_eq!(tok_a.refresh_token, "ref_1");
        assert_eq!(tok_b.refresh_token, "ref_1");
        assert_eq!(
            hits.load(Ordering::SeqCst),
            1,
            "independent clients sharing auth.json must serialize refresh via .auth.json.refresh.lock"
        );

        // Verify sign_out never blocks on .auth.json.refresh.lock.
        let held_refresh_lock =
            acquire_sibling_file_lock(&auth_path, "refresh.lock", Duration::from_secs(1), None)
                .unwrap();
        tokio::time::timeout(Duration::from_secs(1), client_a.sign_out(&auth_path))
            .await
            .expect("sign_out must not block while refresh.lock is held")
            .unwrap();
        assert!(!auth_path.exists());
        drop(held_refresh_lock);

        srv.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn test_file_lock_times_out_and_aborts_promptly_on_shutdown() {
        let dir = unique_test_dir("flock_timeout_and_shutdown");
        let auth_path = dir.join("auth.json");
        let tokens = AuthTokens {
            user_id: "111".into(),
            username: "acct_a".into(),
            access_token: "acc_old".into(),
            refresh_token: "ref_old".into(),
            expires_at: 1,
        };
        save_tokens_atomic(&auth_path, &tokens).unwrap();

        // Hold .auth.json.refresh.lock as if another process were suspended (Ctrl+Z).
        let held =
            acquire_sibling_file_lock(&auth_path, "refresh.lock", Duration::from_secs(1), None)
                .unwrap();

        // 1. Direct timeout test (short deadline) returns a clear timeout error.
        let err =
            acquire_sibling_file_lock(&auth_path, "refresh.lock", Duration::from_millis(80), None)
                .err()
                .expect("should time out while lock is held");
        assert!(
            err.to_string().contains("timed out"),
            "unexpected error: {err}"
        );

        // 2. Refresh waiting on refresh.lock aborts promptly when begin_shutdown() is called,
        //    and wait_for_inflight_refresh() returns right away without starting an HTTP call.
        let client =
            AuthClient::with_base_urls("http://127.0.0.1:1".into(), "http://127.0.0.1:1".into())
                .unwrap();
        let c = client.clone();
        let p = auth_path.clone();
        let task = tokio::spawn(async move { c.ensure_fresh_tokens(&p).await });
        tokio::time::sleep(Duration::from_millis(60)).await;
        client.begin_shutdown();
        tokio::time::timeout(Duration::from_secs(1), client.wait_for_inflight_refresh())
            .await
            .expect("wait_for_inflight_refresh must return promptly on shutdown");
        let res = task.await.unwrap();
        assert!(res.is_err());

        drop(held);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn test_same_account_relogin_is_not_overwritten_by_older_refresh() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;
        use tokio::sync::Notify;

        let dir = unique_test_dir("same_account_relogin");
        let auth_path = dir.join("auth.json");
        let old_tokens = AuthTokens {
            user_id: "111".into(),
            username: "acct_a".into(),
            access_token: "acc_old".into(),
            refresh_token: "ref_old".into(),
            expires_at: 1,
        };
        let relogin_tokens = AuthTokens {
            user_id: "111".into(),
            username: "acct_a".into(),
            access_token: "acc_relogin".into(),
            refresh_token: "ref_relogin".into(),
            expires_at: current_unix_secs() + 3600,
        };
        save_tokens_atomic(&auth_path, &old_tokens).unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let req_started = Arc::new(Notify::new());
        let release_resp = Arc::new(Notify::new());
        let started_srv = req_started.clone();
        let release_srv = release_resp.clone();
        tokio::spawn(async move {
            if let Ok((mut stream, _)) = listener.accept().await {
                let mut buf = [0u8; 2048];
                let _ = stream.read(&mut buf).await;
                started_srv.notify_one();
                release_srv.notified().await;
                let body = r#"{"access_token":"acc_from_old_refresh","refresh_token":"ref_from_old_refresh","expires_in":3600,"user_id":"111"}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            }
        });

        let base = format!("http://{addr}");
        let client = AuthClient::with_base_urls(base.clone(), base).unwrap();
        let p = auth_path.clone();
        let task = tokio::spawn(async move { client.ensure_fresh_tokens(&p).await });

        req_started.notified().await;
        // Another process re-logs in as the same account while refresh is in flight.
        save_tokens_atomic(&auth_path, &relogin_tokens).unwrap();
        release_resp.notify_one();

        let returned = task.await.unwrap().unwrap();
        assert_eq!(returned.refresh_token, "ref_relogin");
        let on_disk = load_tokens(&auth_path).unwrap();
        assert_eq!(
            on_disk.refresh_token, "ref_relogin",
            "older refresh must not overwrite a newer same-account re-login"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn test_failed_sign_out_does_not_invalidate_inflight_refresh() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;
        use tokio::sync::Notify;

        let dir = unique_test_dir("failed_signout_preserves_refresh");
        let auth_path = dir.join("auth.json");
        let old_tokens = AuthTokens {
            user_id: "111".into(),
            username: "acct_a".into(),
            access_token: "acc_old".into(),
            refresh_token: "ref_old".into(),
            expires_at: 1,
        };
        save_tokens_atomic(&auth_path, &old_tokens).unwrap();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let req_started = Arc::new(Notify::new());
        let release_resp = Arc::new(Notify::new());
        let started_srv = req_started.clone();
        let release_srv = release_resp.clone();
        tokio::spawn(async move {
            if let Ok((mut stream, _)) = listener.accept().await {
                let mut buf = [0u8; 2048];
                let _ = stream.read(&mut buf).await;
                started_srv.notify_one();
                release_srv.notified().await;
                let body = r#"{"access_token":"acc_new","refresh_token":"ref_new","expires_in":3600,"user_id":"111"}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            }
        });

        let base = format!("http://{addr}");
        let client = AuthClient::with_base_urls(base.clone(), base).unwrap();
        let client_ref = client.clone();
        let p = auth_path.clone();
        let refresh_task = tokio::spawn(async move { client_ref.ensure_fresh_tokens(&p).await });

        req_started.notified().await;

        // Hold .auth.json.lock externally so sign_out times out and fails.
        let held_lock =
            acquire_sibling_file_lock(&auth_path, "lock", Duration::from_secs(1), None).unwrap();
        let sign_out_err = client
            .sign_out_with_lock_timeout(&auth_path, Duration::from_millis(80))
            .await
            .unwrap_err();
        assert!(
            sign_out_err.to_string().contains("timed out"),
            "unexpected sign_out error: {sign_out_err}"
        );
        drop(held_lock);

        release_resp.notify_one();
        let refreshed = refresh_task
            .await
            .unwrap()
            .expect("in-flight refresh must succeed after a failed sign_out");
        assert_eq!(refreshed.refresh_token, "ref_new");
        let saved = load_tokens(&auth_path).unwrap();
        assert_eq!(
            saved.refresh_token, "ref_new",
            "failed sign_out must not discard a newly rotated refresh token"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }
}
