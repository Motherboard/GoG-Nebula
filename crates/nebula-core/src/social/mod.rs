//! GOG friends, friend requests, user lookup and presence over REST.

pub mod games;
pub mod heartbeat;
pub mod invites;
pub mod models;
mod presence;
mod users;

use std::path::{Path, PathBuf};
use std::time::Duration;

use reqwest::{RequestBuilder, Response, StatusCode};
use serde::de::DeserializeOwned;
use serde::Deserialize;
use tracing::debug;

use crate::auth::{refresh_and_persist, AuthClient, AuthTokens};
use crate::error::{NebulaError, SocialErrorCode};

const USERS_BASE_URL: &str = "https://users.gog.com";
const PRESENCE_BASE_URL: &str = "https://presence.gog.com";
const CHAT_BASE_URL: &str = "https://chat.gog.com";
const NOTIFICATIONS_BASE_URL: &str = "https://notifications.gog.com";
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(15);
/// GOG caps `/users` and `/statuses` at 250 IDs per request.
const MAX_IDS_PER_REQUEST: usize = 200;

/// Client for GOG's social services. It holds no session: every call takes the
/// caller's [`SocialAuth`].
#[derive(Clone)]
pub struct SocialClient {
    client: reqwest::Client,
    users_base_url: String,
    presence_base_url: String,
    chat_base_url: String,
    notifications_base_url: String,
}

/// The session a social call runs as. If GOG rejects the access token, `tokens`
/// is refreshed in place (and saved to `auth_path`), so the caller keeps the
/// newest ones.
pub struct SocialAuth<'a> {
    pub auth_client: &'a AuthClient,
    pub auth_path: Option<&'a Path>,
    pub tokens: &'a mut AuthTokens,
}

/// Everything that requests for one GOG account need. It uses the saved tokens.
#[derive(Clone)]
pub struct AccountClient {
    pub social: SocialClient,
    pub auth_client: AuthClient,
    pub auth_path: PathBuf,
    pub user_id: String,
}

impl AccountClient {
    /// The saved tokens, refreshed if needed. An error if they are of another
    /// account by now.
    pub async fn tokens(&self) -> Result<AuthTokens, NebulaError> {
        self.auth_client
            .ensure_fresh_tokens_for_user(&self.auth_path, &self.user_id)
            .await
    }

    /// The session to make requests with.
    pub fn auth<'a>(&'a self, tokens: &'a mut AuthTokens) -> SocialAuth<'a> {
        SocialAuth {
            auth_client: &self.auth_client,
            auth_path: Some(&self.auth_path),
            tokens,
        }
    }
}

#[derive(Deserialize)]
struct Items<T> {
    items: Vec<T>,
}

#[derive(Deserialize)]
struct ErrorBody {
    error: String,
}

impl SocialClient {
    pub fn new() -> Result<Self, NebulaError> {
        Self::with_base_urls(
            USERS_BASE_URL,
            PRESENCE_BASE_URL,
            CHAT_BASE_URL,
            NOTIFICATIONS_BASE_URL,
        )
    }

    pub fn with_base_urls(
        users: &str,
        presence: &str,
        chat: &str,
        notifications: &str,
    ) -> Result<Self, NebulaError> {
        let client = crate::http::client_builder()
            .connect_timeout(CONNECT_TIMEOUT)
            .timeout(REQUEST_TIMEOUT)
            .build()?;
        let base = |url: &str| url.trim_end_matches('/').to_string();
        Ok(Self {
            client,
            users_base_url: base(users),
            presence_base_url: base(presence),
            chat_base_url: base(chat),
            notifications_base_url: base(notifications),
        })
    }

    /// Sends `request` with the session's access token, refreshing the token and
    /// retrying once if GOG answers 401. Any other failure status is an error.
    async fn send_with_retry(
        &self,
        auth: &mut SocialAuth<'_>,
        request: RequestBuilder,
    ) -> Result<Response, NebulaError> {
        let retry = request.try_clone();
        let response = send(request, &auth.tokens.access_token).await?;
        let response = match retry {
            Some(retry) if response.status() == StatusCode::UNAUTHORIZED => {
                *auth.tokens =
                    refresh_and_persist(auth.auth_client, auth.tokens, auth.auth_path).await?;
                send(retry, &auth.tokens.access_token).await?
            }
            _ => response,
        };
        check_status(response).await
    }

    async fn get_json<T: DeserializeOwned>(
        &self,
        auth: &mut SocialAuth<'_>,
        url: &str,
    ) -> Result<T, NebulaError> {
        let response = self.send_with_retry(auth, self.client.get(url)).await?;
        response
            .json()
            .await
            .map_err(|e| NebulaError::Http(e.without_url()))
    }
}

async fn send(request: RequestBuilder, access_token: &str) -> Result<Response, NebulaError> {
    request
        .bearer_auth(access_token)
        .send()
        .await
        .map_err(|e| NebulaError::Http(e.without_url()))
}

async fn check_status(response: Response) -> Result<Response, NebulaError> {
    let status = response.status();
    if status.is_success() {
        return Ok(response);
    }
    let body = response.json::<ErrorBody>().await.ok();
    let status = status.as_u16();
    if let Some(ErrorBody { error }) = &body {
        debug!("GOG social request failed: HTTP {status}, {error:?}");
    }
    // A 401 stays `SocialHttp` whatever its body says:
    // `auth::is_terminal_auth_error` looks for exactly that.
    let code = body
        .filter(|_| status != 401)
        .and_then(|body| SocialErrorCode::from_gog(&body.error));
    Err(match code {
        Some(code) => NebulaError::SocialApi { status, code },
        None => NebulaError::SocialHttp { status },
    })
}

/// `user_id` if it can be put in a URL as it is: GOG user IDs are plain numbers.
fn checked_id(user_id: &str) -> Result<&str, NebulaError> {
    if !user_id.is_empty() && user_id.bytes().all(|b| b.is_ascii_digit()) {
        Ok(user_id)
    } else {
        Err(NebulaError::Protocol("invalid GOG user ID".into()))
    }
}

#[cfg(test)]
pub(crate) mod test_util {
    use std::path::PathBuf;

    use crate::auth::{save_tokens_atomic, AuthClient, AuthTokens};
    use crate::social::{AccountClient, SocialAuth, SocialClient};
    use crate::test_support::{
        spawn_mock_token_server, spawn_route_server, unique_test_dir, MockTokenServer, RouteServer,
    };

    /// A signed-in user `111` with access token `a` that refreshes to `acc2`,
    /// talking to a mock server for all four social services.
    pub(crate) struct Harness {
        pub(crate) server: RouteServer,
        pub(crate) token_server: MockTokenServer,
        pub(crate) social: SocialClient,
        pub(crate) auth_client: AuthClient,
        pub(crate) auth_path: PathBuf,
        pub(crate) tokens: AuthTokens,
    }

    impl Harness {
        pub(crate) async fn new(routes: Vec<(&str, &str, u16, &str)>) -> Self {
            let server = spawn_route_server(routes).await;
            let token_server = spawn_mock_token_server(
                200,
                r#"{"access_token":"acc2","refresh_token":"ref2","expires_in":3600,"user_id":"111"}"#,
            )
            .await;
            let url = token_server.base_url.clone();
            let base = &server.base_url;
            let tokens = AuthTokens {
                user_id: "111".into(),
                username: "me".into(),
                access_token: "a".into(),
                refresh_token: "r".into(),
                expires_at: u64::MAX,
            };
            let auth_path = unique_test_dir("social").join("auth.json");
            save_tokens_atomic(&auth_path, &tokens).unwrap();
            Self {
                social: SocialClient::with_base_urls(base, base, base, base).unwrap(),
                auth_client: AuthClient::with_base_urls(url.clone(), url).unwrap(),
                server,
                token_server,
                auth_path,
                tokens,
            }
        }

        pub(crate) fn account(&self) -> AccountClient {
            AccountClient {
                social: self.social.clone(),
                auth_client: self.auth_client.clone(),
                auth_path: self.auth_path.clone(),
                user_id: self.tokens.user_id.clone(),
            }
        }

        pub(crate) fn auth(&mut self) -> SocialAuth<'_> {
            SocialAuth {
                auth_client: &self.auth_client,
                auth_path: Some(&self.auth_path),
                tokens: &mut self.tokens,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;

    use super::test_util::Harness;
    use crate::auth::load_tokens;
    use crate::error::NebulaError;

    const FRIENDS: &str = "/users/111/friends";

    #[tokio::test]
    async fn test_401_refreshes_once_then_retries() {
        let mut h = Harness::new(vec![
            ("GET", FRIENDS, 401, "{}"),
            ("GET", FRIENDS, 200, r#"{"items":[]}"#),
        ])
        .await;
        let social = h.social.clone();
        assert!(social
            .fetch_friends(&mut h.auth())
            .await
            .unwrap()
            .is_empty());
        let bearers: Vec<_> = h.server.recorded().into_iter().map(|r| r.bearer).collect();
        assert_eq!(bearers, ["a", "acc2"]);
        assert_eq!(h.tokens.access_token, "acc2");
        assert_eq!(load_tokens(&h.auth_path).unwrap().access_token, "acc2");
    }

    #[tokio::test]
    async fn test_second_401_is_terminal_even_with_an_error_body() {
        let mut h = Harness::new(vec![("GET", FRIENDS, 401, r#"{"error":"invalid_token"}"#)]).await;
        let social = h.social.clone();
        let err = social.fetch_friends(&mut h.auth()).await.unwrap_err();
        assert!(
            matches!(err, NebulaError::SocialHttp { status: 401 }),
            "{err}"
        );
        assert_eq!(h.server.recorded().len(), 2);
        assert_eq!(h.token_server.hits.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_html_error_page_is_a_plain_http_error() {
        let mut h = Harness::new(vec![
            ("GET", FRIENDS, 502, "<html>Bad gateway</html>"),
            ("GET", FRIENDS, 200, "<html>Maintenance</html>"),
        ])
        .await;
        let social = h.social.clone();
        let err = social.fetch_friends(&mut h.auth()).await.unwrap_err();
        assert!(
            matches!(err, NebulaError::SocialHttp { status: 502 }),
            "{err}"
        );
        let err = social.fetch_friends(&mut h.auth()).await.unwrap_err();
        assert!(!err.to_string().contains("http://"), "{err}");
    }

    #[tokio::test]
    async fn test_only_a_known_reason_replaces_the_status() {
        for (status, body, message) in [
            (
                409,
                r#"{"error":"friend_exists"}"#,
                "You are already friends.",
            ),
            (
                409,
                r#"{"error":"something_new"}"#,
                "GOG request failed (HTTP 409)",
            ),
            (
                503,
                r#"{"error":"unavailable"}"#,
                "GOG request failed (HTTP 503)",
            ),
        ] {
            let mut h = Harness::new(vec![("GET", FRIENDS, status, body)]).await;
            let social = h.social.clone();
            let error = social.fetch_friends(&mut h.auth()).await.unwrap_err();
            assert_eq!(error.to_string(), message);
        }
    }
}
