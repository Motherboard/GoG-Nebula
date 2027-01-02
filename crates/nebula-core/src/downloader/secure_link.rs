use std::cmp::Reverse;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use serde::Deserialize;
use tokio::sync::Mutex;
use tokio::time::Instant;
use tracing::{debug, warn};

use crate::auth::{current_unix_secs, refresh_and_persist, AuthClient, AuthTokens};
use crate::error::NebulaError;
use crate::library::LibraryClient;

/// Where GOG keeps the chunks of patches.
const PATCH_STORE: &str = "/patches/store";
/// How long to go on asking for a link after the first temporary failure.
const LINK_RETRY_TIME: Duration = Duration::from_secs(120);

#[derive(Debug, Clone, Deserialize)]
struct SecureLinkResponse {
    #[serde(default)]
    urls: Vec<SecureLinkEntry>,
}

#[derive(Debug, Clone, Deserialize)]
struct SecureLinkEntry {
    url_format: String,
    #[serde(default)]
    parameters: HashMap<String, serde_json::Value>,
    #[serde(default)]
    priority: i32,
    #[serde(default)]
    supports_generation: Vec<u32>,
    #[serde(default)]
    fallback_only: bool,
}

impl SecureLinkEntry {
    fn format_chunk_url(&self, compressed_md5: &str) -> Result<String, NebulaError> {
        if compressed_md5.len() < 4 || !compressed_md5.is_ascii() {
            return Err(NebulaError::Download(format!(
                "invalid chunk hash: {compressed_md5}"
            )));
        }
        let base_path = self
            .parameters
            .get("path")
            .and_then(json_val_to_string)
            .unwrap_or_default();
        let trimmed_path = base_path.trim_end_matches('/');
        let chunk_subpath = if trimmed_path.is_empty() {
            format!(
                "{}/{}/{}",
                &compressed_md5[0..2],
                &compressed_md5[2..4],
                compressed_md5
            )
        } else {
            format!(
                "{trimmed_path}/{}/{}/{}",
                &compressed_md5[0..2],
                &compressed_md5[2..4],
                compressed_md5
            )
        };

        let mut url = self.url_format.replace("{path}", &chunk_subpath);
        for (k, v) in &self.parameters {
            if k == "path" {
                continue;
            }
            if let Some(val_str) = json_val_to_string(v) {
                let cleaned = if k == "base_url" {
                    val_str.trim_end_matches('/').to_string()
                } else {
                    val_str
                };
                url = url.replace(&format!("{{{k}}}"), &cleaned);
            }
        }
        Ok(url)
    }
}

fn json_val_to_string(v: &serde_json::Value) -> Option<String> {
    match v {
        serde_json::Value::String(s) => Some(s.clone()),
        serde_json::Value::Number(n) => Some(n.to_string()),
        serde_json::Value::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}

/// The servers for a product, the one in use first. Never empty.
type Servers = Vec<SecureLinkEntry>;

#[derive(Clone)]
struct TokenRefresher {
    auth_client: AuthClient,
    tokens: Arc<Mutex<AuthTokens>>,
    auth_path: Option<PathBuf>,
}

#[derive(Clone)]
pub struct SecureLinkCache {
    http: reqwest::Client,
    content_base_url: String,
    access_token: Arc<Mutex<String>>,
    refresher: Option<TokenRefresher>,
    /// For each product, the generation of its link and its servers.
    cache: Arc<Mutex<HashMap<String, (u64, Servers)>>>,
    refresh_lock: Arc<Mutex<()>>,
    next_gen: Arc<AtomicU64>,
    /// The links lead there instead of to the chunks of builds.
    store: Option<&'static str>,
}

impl SecureLinkCache {
    pub fn new(http: reqwest::Client, content_base_url: String, access_token: String) -> Self {
        Self {
            http,
            content_base_url: content_base_url.trim_end_matches('/').to_string(),
            access_token: Arc::new(Mutex::new(access_token)),
            refresher: None,
            cache: Arc::new(Mutex::new(HashMap::new())),
            refresh_lock: Arc::new(Mutex::new(())),
            next_gen: Arc::new(AtomicU64::new(1)),
            store: None,
        }
    }

    pub fn with_auth_refresh(
        http: reqwest::Client,
        content_base_url: String,
        auth_client: AuthClient,
        tokens: AuthTokens,
        auth_path: Option<PathBuf>,
    ) -> Self {
        let initial_token = tokens.access_token.clone();
        Self {
            http,
            content_base_url: content_base_url.trim_end_matches('/').to_string(),
            access_token: Arc::new(Mutex::new(initial_token)),
            refresher: Some(TokenRefresher {
                auth_client,
                tokens: Arc::new(Mutex::new(tokens)),
                auth_path,
            }),
            cache: Arc::new(Mutex::new(HashMap::new())),
            refresh_lock: Arc::new(Mutex::new(())),
            next_gen: Arc::new(AtomicU64::new(1)),
            store: None,
        }
    }

    /// Links to chunks of patches, for the same account.
    pub(super) fn for_patches(&self) -> Self {
        Self {
            cache: Arc::default(),
            refresh_lock: Arc::default(),
            store: Some(PATCH_STORE),
            ..self.clone()
        }
    }

    pub async fn chunk_url(
        &self,
        product_id: &str,
        compressed_md5: &str,
    ) -> Result<String, NebulaError> {
        let (_, url) = self.chunk_url_with_gen(product_id, compressed_md5).await?;
        Ok(url)
    }

    pub async fn chunk_url_with_gen(
        &self,
        product_id: &str,
        compressed_md5: &str,
    ) -> Result<(u64, String), NebulaError> {
        {
            let guard = self.cache.lock().await;
            if let Some((gen, servers)) = guard.get(product_id) {
                return Ok((*gen, servers[0].format_chunk_url(compressed_md5)?));
            }
        }

        // Serialize concurrent refreshes so a thundering herd of workers only fetches once
        let _refresh_guard = self.refresh_lock.lock().await;
        {
            let guard = self.cache.lock().await;
            if let Some((gen, servers)) = guard.get(product_id) {
                return Ok((*gen, servers[0].format_chunk_url(compressed_md5)?));
            }
        }

        // The lock is held while this retries, so that all workers wait together.
        let servers = self.fetch_servers_with_retry(product_id).await?;
        let gen = self.next_gen.fetch_add(1, Ordering::SeqCst);
        let url = servers[0].format_chunk_url(compressed_md5)?;
        let mut guard = self.cache.lock().await;
        guard.insert(product_id.to_string(), (gen, servers));
        Ok((gen, url))
    }

    /// Uses GOG's next server for this product, and after the last one the first again,
    /// unless another download already moved on from `failed_gen`.
    pub(super) async fn leave_server(&self, product_id: &str, failed_gen: u64) {
        let mut guard = self.cache.lock().await;
        if let Some((gen, servers)) = guard.get_mut(product_id) {
            if *gen == failed_gen && servers.len() > 1 {
                servers.rotate_left(1);
                *gen = self.next_gen.fetch_add(1, Ordering::SeqCst);
                warn!(product_id, "GOG's server failed; using the next one");
            }
        }
    }

    pub async fn invalidate(&self, product_id: &str) {
        let mut guard = self.cache.lock().await;
        guard.remove(product_id);
    }

    pub async fn invalidate_if_generation(&self, product_id: &str, stale_gen: u64) {
        let mut guard = self.cache.lock().await;
        if let Some((current_gen, _)) = guard.get(product_id) {
            if *current_gen == stale_gen {
                guard.remove(product_id);
            }
        }
    }

    async fn current_bearer(&self, force_refresh: bool) -> Result<String, NebulaError> {
        if let Some(ref refresher) = self.refresher {
            let mut guard = refresher.tokens.lock().await;
            if force_refresh || guard.is_expired_or_near(current_unix_secs()) {
                debug!("refreshing GOG OAuth access token for secure_link");
                let refreshed = refresh_and_persist(
                    &refresher.auth_client,
                    &guard,
                    refresher.auth_path.as_deref(),
                )
                .await?;
                let new_access = refreshed.access_token.clone();
                *guard = refreshed;
                *self.access_token.lock().await = new_access.clone();
                return Ok(new_access);
            }
            return Ok(guard.access_token.clone());
        }
        Ok(self.access_token.lock().await.clone())
    }

    async fn fetch_servers_with_retry(&self, product_id: &str) -> Result<Servers, NebulaError> {
        let mut first_failure = None;
        let mut attempt = 0;
        loop {
            attempt += 1;
            let error = match self.fetch_servers(product_id).await {
                Err(error) if is_temporary(&error) => error,
                result => return result,
            };
            let since = *first_failure.get_or_insert_with(Instant::now);
            if since.elapsed() >= LINK_RETRY_TIME {
                return Err(error);
            }
            warn!(product_id, attempt, %error, "GOG gave no download link; retrying");
            tokio::time::sleep(Duration::from_millis(250 * attempt)).await;
        }
    }

    async fn fetch_servers(&self, product_id: &str) -> Result<Servers, NebulaError> {
        let mut url = format!(
            "{}/products/{product_id}/secure_link?_version=2&generation=2&path=/",
            self.content_base_url
        );
        if let Some(store) = self.store {
            url.push_str("&root=");
            url.push_str(store);
        }
        let mut refreshed_oauth = false;

        loop {
            let bearer = self.current_bearer(refreshed_oauth).await?;
            let resp = self
                .http
                .get(&url)
                .bearer_auth(&bearer)
                .send()
                .await
                .map_err(|e| NebulaError::Http(e.without_url()))?;
            let status = resp.status();
            if status.as_u16() == 401 && !refreshed_oauth && self.refresher.is_some() {
                debug!(
                    product_id,
                    "secure_link returned 401; refreshing OAuth token"
                );
                refreshed_oauth = true;
                continue;
            }
            if !status.is_success() {
                let reason = status.canonical_reason().unwrap_or("request failed");
                return Err(NebulaError::AuthHttp {
                    status: status.as_u16(),
                    message: format!("secure_link: {reason}"),
                });
            }
            let body: SecureLinkResponse = resp
                .json()
                .await
                .map_err(|e| NebulaError::Http(e.without_url()))?;

            let mut servers: Servers = body
                .urls
                .into_iter()
                .filter(|u| u.supports_generation.is_empty() || u.supports_generation.contains(&2))
                .collect();
            if servers.is_empty() {
                return Err(NebulaError::Download(
                    "no Gen 2 secure_link endpoint returned".into(),
                ));
            }
            servers.sort_by_key(|u| (u.fallback_only, Reverse(u.priority)));
            return Ok(servers);
        }
    }
}

/// Whether asking GOG again can help: the network failed, or GOG is busy or down.
fn is_temporary(error: &NebulaError) -> bool {
    matches!(
        error,
        NebulaError::Http(_)
            | NebulaError::AuthHttp {
                status: 429 | 500..=599,
                ..
            }
    )
}

pub(super) fn make_secure_link_cache(
    library_client: &LibraryClient,
    tokens: &AuthTokens,
    auth_refresher: Option<(&AuthClient, Option<&Path>)>,
) -> SecureLinkCache {
    match auth_refresher {
        Some((auth_client, auth_path)) => SecureLinkCache::with_auth_refresh(
            library_client.http_client().clone(),
            library_client.content_base_url().to_string(),
            auth_client.clone(),
            tokens.clone(),
            auth_path.map(Path::to_path_buf),
        ),
        None => SecureLinkCache::new(
            library_client.http_client().clone(),
            library_client.content_base_url().to_string(),
            tokens.access_token.clone(),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::downloader::test_support::{
        spawn_mock_cdn, spawn_route_server, unique_test_dir, RouteAction,
    };
    use std::fs;
    use std::sync::atomic::Ordering;
    use std::sync::Arc;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::task::JoinSet;

    #[tokio::test]
    async fn test_secure_link_cache_refreshes_expired_oauth_token_on_401() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let base = format!("http://{addr}");
        let base_clone = base.clone();

        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let mut buf = vec![0u8; 8192];
                let n = stream.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]);
                let req_line = req.lines().next().unwrap_or("");

                if req_line.contains("/token") {
                    let body = r#"{"access_token":"fresh_oauth_acc","refresh_token":"fresh_oauth_ref","expires_in":3600,"user_id":"12345678901234567"}"#;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                } else if req_line.contains("/secure_link") {
                    if req.contains("Bearer fresh_oauth_acc") {
                        let body = format!(
                            r#"{{"product_id":100,"urls":[{{"endpoint_name":"mock","url_format":"{{base_url}}/{{path}}","parameters":{{"base_url":"{base_clone}","path":"store/100"}},"priority":10,"supports_generation":[2],"fallback_only":false}}]}}"#
                        );
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        );
                        let _ = stream.write_all(resp.as_bytes()).await;
                    } else {
                        let resp = "HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                        let _ = stream.write_all(resp.as_bytes()).await;
                    }
                }
                let _ = stream.shutdown().await;
            }
        });

        let dir = unique_test_dir("sl_oauth_refresh");
        let auth_path = dir.join("auth.json");
        let auth_client =
            crate::auth::AuthClient::with_base_urls(base.clone(), base.clone()).unwrap();
        let stale_tokens = AuthTokens {
            user_id: "12345678901234567".into(),
            username: "test_user".into(),
            access_token: "expired_oauth_acc".into(),
            refresh_token: "old_ref".into(),
            expires_at: u64::MAX, // force 401 path even when local clock thinks unexpired
        };
        crate::auth::save_tokens_atomic(&auth_path, &stale_tokens).unwrap();
        let sl = SecureLinkCache::with_auth_refresh(
            reqwest::Client::new(),
            base,
            auth_client,
            stale_tokens,
            Some(auth_path.clone()),
        );
        let url = sl.chunk_url("100", "abcdef012345").await.unwrap();
        assert!(url.ends_with("/store/100/ab/cd/abcdef012345"));
        let persisted = crate::auth::load_tokens(&auth_path).unwrap();
        assert_eq!(persisted.access_token, "fresh_oauth_acc");
        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn test_secure_link_cache_deduplicates_concurrent_403_refreshes() {
        let (base, sl_calls, _) = spawn_mock_cdn(HashMap::new(), true).await;
        let http = reqwest::Client::new();
        let sl = Arc::new(SecureLinkCache::new(http, base, "tok".into()));

        // Initial fetch (call 1) -> gen 1 with expired_tok
        let (gen1, url1) = sl.chunk_url_with_gen("100", "abcdef012345").await.unwrap();
        assert!(url1.contains("expired_tok"));
        assert_eq!(sl_calls.load(Ordering::SeqCst), 1);

        // 6 workers simultaneously hit 403 on gen1 and invalidate + re-fetch
        let mut set = JoinSet::new();
        for _ in 0..6 {
            let sl = sl.clone();
            set.spawn(async move {
                sl.invalidate_if_generation("100", gen1).await;
                sl.chunk_url_with_gen("100", "abcdef012345").await.unwrap()
            });
        }
        while let Some(res) = set.join_next().await {
            let (gen2, url2) = res.unwrap();
            assert!(gen2 > gen1);
            assert!(url2.contains("fresh_tok"));
        }
        // Only ONE refresh should have occurred across all 6 concurrent workers
        assert_eq!(sl_calls.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn test_chunk_urls_follow_the_pattern_of_each_server() {
        let url = |server| {
            let server: SecureLinkEntry = serde_json::from_value(server).unwrap();
            server.format_chunk_url("abcdef").unwrap()
        };
        let gcore = serde_json::json!({
            "url_format": "{base_url}/{path}?wsSecret={token}&wsTime={time}&prefix={prefix}",
            "parameters": {
                "base_url": "https://gcore", "path": "v2/store/1", "token": "secret",
                "time": 7, "prefix": "/v2/store/1/",
            },
        });
        let expected = "https://gcore/v2/store/1/ab/cd/abcdef?wsSecret=secret&wsTime=7";
        assert_eq!(url(gcore), format!("{expected}&prefix=/v2/store/1/"));
        // Here the path brings its own slash.
        let fastly = serde_json::json!({
            "url_format": "{base_url}/token=nva={expires_at}~dirs={dirs}~token={token}{path}",
            "parameters": {
                "base_url": "https://fastly", "path": "/v2/store/1", "token": "secret",
                "expires_at": 7, "dirs": "4",
            },
        });
        let expected = "https://fastly/token=nva=7~dirs=4~token=secret/v2/store/1/ab/cd/abcdef";
        assert_eq!(url(fastly), expected);
    }

    #[tokio::test]
    async fn test_servers_take_turns_in_gogs_order_and_move_once_for_downloads_that_fail_together()
    {
        let server = |host, priority, fallback_only, generation| {
            serde_json::json!({
                "url_format": format!("https://{host}/{{path}}"), "priority": priority,
                "fallback_only": fallback_only, "supports_generation": [generation],
            })
        };
        let link = serde_json::json!({"urls": [
            server("spare", 20, true, 2), server("second", 5, false, 2),
            server("old", 99, false, 1), server("main", 10, false, 2),
        ]});
        let routes = HashMap::from([("/secure_link".into(), link.to_string().into_bytes())]);
        let base = spawn_route_server(|_| routes, |_| RouteAction::Serve).await;
        let links = SecureLinkCache::new(reqwest::Client::new(), base, "token".into());

        for host in ["main", "second", "spare", "main"] {
            let (gen, url) = links.chunk_url_with_gen("100", "abcdef").await.unwrap();
            assert_eq!(url, format!("https://{host}/ab/cd/abcdef"));
            for _ in 0..2 {
                links.leave_server("100", gen).await;
            }
        }
    }
}
