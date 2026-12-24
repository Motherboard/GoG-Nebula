//! Friends, friend requests and user lookup.

use std::collections::HashMap;

use serde::Deserialize;
use url::Url;

use super::models::{gog_id, Friend, FriendRequest, Relationship, UserSearchResult};
use super::{checked_id, Items, SocialAuth, SocialClient, MAX_IDS_PER_REQUEST};
use crate::error::NebulaError;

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
#[derive(Deserialize)]
struct RelationshipItem {
    user: UserRef,
    #[serde(default)]
    status: u8,
}

#[derive(Deserialize)]
struct UserRef {
    #[serde(deserialize_with = "gog_id")]
    id: String,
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
        let list: Items<RelationshipItem> = self.get_json(auth, &url).await?;
        let ids: Vec<String> = list.items.into_iter().map(|i| i.user.id).collect();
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
        let me = checked_id(&auth.tokens.user_id)?;
        let them = checked_id(user_id)?;
        let url = format!("{}/users/{me}/friends/{them}", self.users_base_url);
        let item: RelationshipItem = self.get_json(auth, &url).await?;
        Ok(match item.status {
            1 => Relationship::RequestSent,
            2 => Relationship::RequestReceived,
            3 => Relationship::Friends,
            _ => Relationship::None,
        })
    }
}

#[cfg(test)]
mod tests {
    use crate::social::models::{Friend, FriendRequest, Relationship, UserSearchResult};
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
                r#"{"total_count":1,"items":[{"id":"99","user":{"id":"7"},"status":1}]}"#,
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
}
