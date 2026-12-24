//! Online status of other users.

use std::collections::HashMap;

use serde::Deserialize;

use super::models::{gog_id, merge_presence, optional_gog_id, FriendPresence, PresenceEntry};
use super::{Items, SocialAuth, SocialClient, MAX_IDS_PER_REQUEST};
use crate::error::NebulaError;

#[derive(Deserialize)]
struct StatusItem {
    #[serde(deserialize_with = "gog_id")]
    user_id: String,
    #[serde(default, deserialize_with = "optional_gog_id")]
    client_id: Option<String>,
    #[serde(default, deserialize_with = "optional_gog_id")]
    game_id: Option<String>,
    #[serde(default)]
    data: Option<StatusData>,
}

#[derive(Default, Deserialize)]
struct StatusData {
    status: Option<String>,
    connect: Option<String>,
}

impl SocialClient {
    /// Presence of every user in `user_ids`. Users GOG has no status for are
    /// `Offline`.
    pub async fn fetch_presence(
        &self,
        auth: &mut SocialAuth<'_>,
        user_ids: &[String],
    ) -> Result<HashMap<String, FriendPresence>, NebulaError> {
        let mut entries: HashMap<String, Vec<PresenceEntry>> = HashMap::new();
        for chunk in user_ids.chunks(MAX_IDS_PER_REQUEST) {
            let ids = chunk.join(",");
            let url = format!("{}/statuses?user_id={ids}", self.presence_base_url);
            let list: Items<StatusItem> = self.get_json(auth, &url).await?;
            for item in list.items {
                let data = item.data.unwrap_or_default();
                entries
                    .entry(item.user_id)
                    .or_default()
                    .push(PresenceEntry {
                        client_id: item.client_id,
                        game_id: item.game_id,
                        status: data.status,
                        connect: data.connect,
                    });
            }
        }
        Ok(user_ids
            .iter()
            .map(|id| {
                let user_entries = entries.get(id).map_or(&[][..], Vec::as_slice);
                (id.clone(), merge_presence(user_entries))
            })
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use crate::social::models::PresenceState;
    use crate::social::test_util::Harness;

    #[tokio::test]
    async fn test_presence_is_chunked_and_covers_everyone() {
        let first = r#"{"items":[
            {"user_id":"1000","client_id":"46899977096215655","version":"2","data":{}},
            {"user_id":"1001","client_id":"555","game_id":"9","data":{"status":"Act 2","connect":"lobby"}}]}"#;
        let mut h = Harness::new(vec![
            ("GET", "/statuses", 200, first),
            ("GET", "/statuses", 200, r#"{"items":[]}"#),
        ])
        .await;
        let social = h.social.clone();
        let ids: Vec<String> = (1000..1201).map(|i| i.to_string()).collect();
        let presence = social.fetch_presence(&mut h.auth(), &ids).await.unwrap();

        assert_eq!(presence.len(), 201);
        assert_eq!(presence["1000"].state, PresenceState::Online);
        let in_game = &presence["1001"];
        assert_eq!(in_game.state, PresenceState::InGame);
        assert_eq!(in_game.game_id.as_deref(), Some("9"));
        assert_eq!(in_game.status_text.as_deref(), Some("Act 2"));
        assert_eq!(in_game.connect.as_deref(), Some("lobby"));
        assert_eq!(presence["1200"].state, PresenceState::Offline);

        let expected = [ids[..200].join(","), ids[200..].join(",")]
            .map(|list| format!("GET /statuses?user_id={list}"));
        assert_eq!(h.server.lines(), expected);
    }

    #[tokio::test]
    async fn test_presence_of_nobody_sends_nothing() {
        let mut h = Harness::new(vec![]).await;
        let social = h.social.clone();
        let presence = social.fetch_presence(&mut h.auth(), &[]).await.unwrap();
        assert!(presence.is_empty());
        assert!(h.server.recorded().is_empty());
    }
}
