//! Friends, friend requests and user lookup.

use std::collections::HashMap;

use reqwest::Response;
use serde::Deserialize;
use serde_json::json;
use url::Url;

use super::models::{
    gog_id, AddFriendOutcome, Friend, FriendRequest, Relationship, UserSearchResult,
};
use super::{checked_id, Items, SocialAuth, SocialClient, MAX_IDS_PER_REQUEST};
use crate::error::{NebulaError, SocialErrorCode};

#[derive(Deserialize)]
struct FriendItem {
    #[serde(deserialize_with = "gog_id")]
    user_id: String,
    username: String,
    #[serde(default)]
    friend_status: String,
}

#[derive(Deserialize)]
struct IncomingItem {
    #[serde(deserialize_with = "gog_id")]
    friend_user_id: String,
    friend_username: String,
}

/// A friendship or a request, seen from our side. `status` is only read for a
/// single relationship.
/// A request we sent. `user_id` is the other user.
#[derive(Deserialize)]
struct SentItem {
    #[serde(deserialize_with = "gog_id")]
    user_id: String,
}

#[derive(Deserialize)]
struct RelationshipItem {
    #[serde(default)]
    status: u8,
}

#[derive(Deserialize)]
struct UserProfile {
    #[serde(deserialize_with = "gog_id")]
    id: String,
    username: String,
}

impl SocialClient {
    pub async fn fetch_friends(
        &self,
        auth: &mut SocialAuth<'_>,
    ) -> Result<Vec<Friend>, NebulaError> {
        let me = checked_id(&auth.tokens.user_id)?;
        let url = format!("{}/users/{me}/friends", self.chat_base_url);
        let list: Items<FriendItem> = self.get_json(auth, &url).await?;
        Ok(list
            .items
            .into_iter()
            .filter(|i| i.friend_status == "friend")
            .map(|i| Friend {
                user_id: i.user_id,
                username: i.username,
            })
            .collect())
    }

    pub async fn fetch_incoming_requests(
        &self,
        auth: &mut SocialAuth<'_>,
    ) -> Result<Vec<FriendRequest>, NebulaError> {
        let me = checked_id(&auth.tokens.user_id)?;
        let url = format!("{}/users/{me}/invitations", self.chat_base_url);
        let list: Items<IncomingItem> = self.get_json(auth, &url).await?;
        Ok(list
            .items
            .into_iter()
            .map(|i| FriendRequest {
                user_id: i.friend_user_id,
                username: i.friend_username,
            })
            .collect())
    }

    pub async fn fetch_outgoing_requests(
        &self,
        auth: &mut SocialAuth<'_>,
    ) -> Result<Vec<FriendRequest>, NebulaError> {
        let me = checked_id(&auth.tokens.user_id)?;
        let url = format!("{}/users/{me}/sent_invites", self.users_base_url);
        let list: Items<SentItem> = self.get_json(auth, &url).await?;
        let ids: Vec<String> = list.items.into_iter().map(|i| i.user_id).collect();
        let mut names = self.fetch_usernames(auth, &ids).await?;
        Ok(ids
            .into_iter()
            .map(|user_id| FriendRequest {
                username: names
                    .remove(&user_id)
                    .unwrap_or_else(|| "Unknown user".into()),
                user_id,
            })
            .collect())
    }

    /// Usernames by user ID. IDs GOG does not know are missing.
    async fn fetch_usernames(
        &self,
        auth: &mut SocialAuth<'_>,
        user_ids: &[String],
    ) -> Result<HashMap<String, String>, NebulaError> {
        let mut names = HashMap::new();
        for chunk in user_ids.chunks(MAX_IDS_PER_REQUEST) {
            let url = format!("{}/users?ids={}", self.users_base_url, chunk.join(","));
            let list: Items<UserProfile> = self.get_json(auth, &url).await?;
            names.extend(list.items.into_iter().map(|u| (u.id, u.username)));
        }
        Ok(names)
    }

    /// The user with exactly this username, or `None` if there is none or they
    /// do not allow being found.
    pub async fn find_user(
        &self,
        auth: &mut SocialAuth<'_>,
        username: &str,
    ) -> Result<Option<UserSearchResult>, NebulaError> {
        let mut url = Url::parse(&format!("{}/users", self.users_base_url))
            .map_err(|e| NebulaError::Protocol(format!("invalid users base URL: {e}")))?;
        url.query_pairs_mut()
            .append_pair("username", username)
            .append_pair("use_privacy_settings", "true");
        match self.get_json::<UserProfile>(auth, url.as_str()).await {
            Ok(user) => Ok(Some(UserSearchResult {
                user_id: user.id,
                username: user.username,
            })),
            Err(
                NebulaError::SocialHttp { status: 404 }
                | NebulaError::SocialApi { status: 404, .. },
            ) => Ok(None),
            Err(e) => Err(e),
        }
    }

    pub async fn fetch_relationship(
        &self,
        auth: &mut SocialAuth<'_>,
        user_id: &str,
    ) -> Result<Relationship, NebulaError> {
        let url = self.relation_url(auth, "friends", user_id)?;
        let item: RelationshipItem = self.get_json(auth, &url).await?;
        Ok(match item.status {
            1 => Relationship::RequestSent,
            2 => Relationship::RequestReceived,
            3 => Relationship::Friends,
            _ => Relationship::None,
        })
    }

    /// Asks `user_id` to be friends. Having asked before is success. If they
    /// asked us first, this is `OppositeInviteExists`; see [`Self::add_friend`].
    async fn send_friend_request(
        &self,
        auth: &mut SocialAuth<'_>,
        user_id: &str,
    ) -> Result<(), NebulaError> {
        let url = self.relation_url(auth, "friends", user_id)?;
        let request = self.client.put(url).json(&json!({}));
        let sent = self.send_with_retry(auth, request).await;
        already_done(sent, SocialErrorCode::InviteExists)
    }

    /// Accepts the request `user_id` sent. Being friends already is success.
    pub async fn accept_friend_request(
        &self,
        auth: &mut SocialAuth<'_>,
        user_id: &str,
    ) -> Result<(), NebulaError> {
        let url = self.relation_url(auth, "friends", user_id)?;
        let request = self.client.post(url).json(&json!({}));
        let sent = self.send_with_retry(auth, request).await;
        already_done(sent, SocialErrorCode::FriendExists)
    }

    pub async fn decline_friend_request(
        &self,
        auth: &mut SocialAuth<'_>,
        user_id: &str,
    ) -> Result<(), NebulaError> {
        let url = self.relation_url(auth, "invites", user_id)?;
        self.send_with_retry(auth, self.client.delete(url)).await?;
        Ok(())
    }

    pub async fn remove_friend(
        &self,
        auth: &mut SocialAuth<'_>,
        user_id: &str,
    ) -> Result<(), NebulaError> {
        let url = self.relation_url(auth, "friends", user_id)?;
        self.send_with_retry(auth, self.client.delete(url)).await?;
        Ok(())
    }

    /// Sends a friend request, or accepts the one `user_id` already sent us.
    pub async fn add_friend(
        &self,
        auth: &mut SocialAuth<'_>,
        user_id: &str,
    ) -> Result<AddFriendOutcome, NebulaError> {
        match self.send_friend_request(auth, user_id).await {
            Err(NebulaError::SocialApi {
                code: SocialErrorCode::OppositeInviteExists,
                ..
            }) => {
                self.accept_friend_request(auth, user_id).await?;
                Ok(AddFriendOutcome::Accepted)
            }
            result => result.map(|()| AddFriendOutcome::RequestSent),
        }
    }

    /// `/users/{me}/{list}/{user_id}`
    fn relation_url(
        &self,
        auth: &SocialAuth<'_>,
        list: &str,
        user_id: &str,
    ) -> Result<String, NebulaError> {
        let me = checked_id(&auth.tokens.user_id)?;
        let them = checked_id(user_id)?;
        Ok(format!("{}/users/{me}/{list}/{them}", self.users_base_url))
    }
}

/// Success if GOG refused only because `code`: what was asked for is already so.
fn already_done(
    result: Result<Response, NebulaError>,
    code: SocialErrorCode,
) -> Result<(), NebulaError> {
    match result {
        Err(NebulaError::SocialApi { code: c, .. }) if c == code => Ok(()),
        result => result.map(|_| ()),
    }
}

#[cfg(test)]
mod tests {
    use crate::error::{NebulaError, SocialErrorCode};
    use crate::social::models::{
        AddFriendOutcome, Friend, FriendRequest, Relationship, UserSearchResult,
    };
    use crate::social::test_util::Harness;

    #[tokio::test]
    async fn test_fetch_friends_keeps_only_friends() {
        let mut h = Harness::new(vec![(
            "GET",
            "/users/111/friends",
            200,
            r#"{"items":[
                {"user_id":"7","username":"alice","friend_status":"friend","images":{}},
                {"user_id":"8","username":"bob","friend_status":"invited"}]}"#,
        )])
        .await;
        let social = h.social.clone();
        let friends = social.fetch_friends(&mut h.auth()).await.unwrap();
        let alice = Friend {
            user_id: "7".into(),
            username: "alice".into(),
        };
        assert_eq!(friends, [alice]);
        assert_eq!(h.server.lines(), ["GET /users/111/friends"]);
        assert_eq!(h.server.recorded()[0].bearer, "a");
    }

    #[tokio::test]
    async fn test_ids_may_be_strings_or_numbers() {
        let mut h = Harness::new(vec![(
            "GET",
            "/users/111/invitations",
            200,
            r#"{"items":[{"id":"1","friend_user_id":42,"friend_username":"x"},
                         {"id":"2","friend_user_id":"42","friend_username":"x"}]}"#,
        )])
        .await;
        let social = h.social.clone();
        let requests = social.fetch_incoming_requests(&mut h.auth()).await.unwrap();
        let x = FriendRequest {
            user_id: "42".into(),
            username: "x".into(),
        };
        assert_eq!(requests, [x.clone(), x]);
    }

    #[tokio::test]
    async fn test_outgoing_requests_resolve_usernames() {
        let mut h = Harness::new(vec![
            (
                "GET",
                "/users/111/sent_invites",
                200,
                r#"{"total_count":1,"items":[{"id":"7","user_id":"7","date_created":"2026-12-25T16:38:35+00:00"}]}"#,
            ),
            (
                "GET",
                "/users?ids=7",
                200,
                r#"{"items":[{"id":"7","username":"alice"}]}"#,
            ),
        ])
        .await;
        let social = h.social.clone();
        let requests = social.fetch_outgoing_requests(&mut h.auth()).await.unwrap();
        let alice = FriendRequest {
            user_id: "7".into(),
            username: "alice".into(),
        };
        assert_eq!(requests, [alice]);
    }

    #[tokio::test]
    async fn test_no_outgoing_requests_needs_no_profile_lookup() {
        let mut h = Harness::new(vec![(
            "GET",
            "/users/111/sent_invites",
            200,
            r#"{"total_count":0,"items":[]}"#,
        )])
        .await;
        let social = h.social.clone();
        let requests = social.fetch_outgoing_requests(&mut h.auth()).await.unwrap();
        assert!(requests.is_empty());
        assert_eq!(h.server.lines(), ["GET /users/111/sent_invites"]);
    }

    #[tokio::test]
    async fn test_find_user_single_object_and_404() {
        let mut h = Harness::new(vec![
            ("GET", "/users", 200, r#"{"id":"7","username":"a b&c"}"#),
            ("GET", "/users", 404, r#"{"error":"not_found"}"#),
        ])
        .await;
        let social = h.social.clone();
        let found = social.find_user(&mut h.auth(), "a b&c").await.unwrap();
        let expected = UserSearchResult {
            user_id: "7".into(),
            username: "a b&c".into(),
        };
        assert_eq!(found, Some(expected));
        assert_eq!(
            h.server.lines(),
            ["GET /users?username=a+b%26c&use_privacy_settings=true"]
        );
        assert_eq!(social.find_user(&mut h.auth(), "x").await.unwrap(), None);
    }

    #[tokio::test]
    async fn test_relationship_status_numbers() {
        for (status, expected) in [
            (0, Relationship::None),
            (1, Relationship::RequestSent),
            (2, Relationship::RequestReceived),
            (3, Relationship::Friends),
        ] {
            let body = format!(r#"{{"id":"1","user":{{"id":"7"}},"status":{status}}}"#);
            let mut h =
                Harness::new(vec![("GET", "/users/111/friends/7", 200, body.as_str())]).await;
            let social = h.social.clone();
            let got = social.fetch_relationship(&mut h.auth(), "7").await.unwrap();
            assert_eq!(got, expected, "status {status}");
        }
    }

    #[tokio::test]
    async fn test_a_malformed_user_id_is_never_put_in_a_path() {
        let mut h = Harness::new(vec![]).await;
        let social = h.social.clone();
        for bad in ["", "7/../8", "7?x=1", "bob"] {
            assert!(social.fetch_relationship(&mut h.auth(), bad).await.is_err());
        }
        assert!(h.server.recorded().is_empty());
    }

    #[tokio::test]
    async fn test_friend_writes_use_exact_verbs_paths_and_bodies() {
        let mut h = Harness::new(vec![
            ("PUT", "/users/111/friends/7", 201, ""),
            ("POST", "/users/111/friends/7", 200, ""),
            ("DELETE", "/users/111/invites/7", 204, ""),
            ("DELETE", "/users/111/friends/7", 204, ""),
        ])
        .await;
        let social = h.social.clone();
        let auth = &mut h.auth();
        social.send_friend_request(auth, "7").await.unwrap();
        social.accept_friend_request(auth, "7").await.unwrap();
        social.decline_friend_request(auth, "7").await.unwrap();
        social.remove_friend(auth, "7").await.unwrap();

        let recorded = h.server.recorded();
        let got: Vec<_> = recorded
            .iter()
            .map(|r| (r.method.as_str(), r.path.as_str(), r.body.as_str()))
            .collect();
        assert_eq!(
            got,
            [
                ("PUT", "/users/111/friends/7", "{}"),
                ("POST", "/users/111/friends/7", "{}"),
                ("DELETE", "/users/111/invites/7", ""),
                ("DELETE", "/users/111/friends/7", ""),
            ]
        );
    }

    #[tokio::test]
    async fn test_already_done_conflicts_are_success() {
        let conflict = |error: &str| format!(r#"{{"error":"{error}"}}"#);
        let (sent, friends) = (conflict("invite_exists"), conflict("friend_exists"));
        let mut h = Harness::new(vec![
            ("PUT", "/users/111/friends/7", 409, &sent),
            ("PUT", "/users/111/friends/7", 409, &friends),
            ("POST", "/users/111/friends/7", 409, &friends),
        ])
        .await;
        let social = h.social.clone();
        let auth = &mut h.auth();
        social.send_friend_request(auth, "7").await.unwrap();
        let err = social.send_friend_request(auth, "7").await.unwrap_err();
        assert_eq!(err.to_string(), "You are already friends.");
        social.accept_friend_request(auth, "7").await.unwrap();
    }

    #[tokio::test]
    async fn test_add_friend_accepts_a_request_waiting_the_other_way() {
        let mut h = Harness::new(vec![
            (
                "PUT",
                "/users/111/friends/7",
                409,
                r#"{"error":"opposite_invite_exists"}"#,
            ),
            ("POST", "/users/111/friends/7", 200, ""),
            ("PUT", "/users/111/friends/8", 201, ""),
        ])
        .await;
        let social = h.social.clone();
        let auth = &mut h.auth();
        let err = social.send_friend_request(auth, "7").await.unwrap_err();
        assert!(matches!(
            err,
            NebulaError::SocialApi {
                code: SocialErrorCode::OppositeInviteExists,
                ..
            }
        ));

        let accepted = social.add_friend(auth, "7").await.unwrap();
        assert_eq!(accepted, AddFriendOutcome::Accepted);
        let sent = social.add_friend(auth, "8").await.unwrap();
        assert_eq!(sent, AddFriendOutcome::RequestSent);
    }
}
