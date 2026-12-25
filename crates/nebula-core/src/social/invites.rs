//! Game invites: reading them, and keeping track of the ones to show.

use std::collections::HashMap;
use std::fmt;

use serde::Deserialize;

use super::models::optional_gog_id;
use super::{checked_id, Items, SocialAuth, SocialClient};
use crate::auth::GALAXY_CLIENT_ID;
use crate::error::NebulaError;

/// How long an invite is shown, in seconds.
const INVITE_LIFETIME: u64 = 15 * 60;
const MAX_INVITES: usize = 10;

/// An invite from a friend to join their game.
#[derive(Clone, PartialEq, Eq)]
pub struct GameInvite {
    pub sender_id: String,
    /// Empty if GOG left it out.
    pub sender_username: String,
    pub client_id: String,
    pub connection_string: String,
    /// The game's GOG product ID.
    pub game_id: Option<String>,
    pub game_title: Option<String>,
    /// When it was sent, in seconds since 1970.
    pub published_at: Option<u64>,
}

// `connection_string` lets anyone join the session, so `Debug` never prints it.
impl fmt::Debug for GameInvite {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GameInvite")
            .field("sender_id", &self.sender_id)
            .field("sender_username", &self.sender_username)
            .field("client_id", &self.client_id)
            .field("connection_string", &"[REDACTED]")
            .field("game_id", &self.game_id)
            .field("game_title", &self.game_title)
            .field("published_at", &self.published_at)
            .finish()
    }
}

/// Names a listed invite, in this process only.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct InviteKey(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InviteSource {
    /// Pushed as it was sent.
    Push,
    /// Read later, from the list GOG keeps.
    Inbox,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NewInvite {
    pub key: InviteKey,
    /// Whether to show a desktop notification.
    pub notify: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedInvite {
    pub key: InviteKey,
    pub invite: GameInvite,
    /// When it was sent, or came if that is not known.
    sent: u64,
    expires: u64,
}

/// The invites to show. GOG delivers most of them twice, pushed and in the
/// inbox, and the inbox keeps those that were answered. All times are in
/// seconds since 1970.
pub struct InviteTracker {
    session_start: u64,
    last_key: u64,
    /// The newest date seen for each sender and client ID. It outlives the
    /// invite, so that one which is gone does not come back.
    newest: HashMap<(String, String), u64>,
    listed: Vec<ListedInvite>,
}

impl InviteTracker {
    pub fn new(session_start: u64) -> Self {
        Self {
            session_start,
            last_key: 0,
            newest: HashMap::new(),
            listed: Vec::new(),
        }
    }

    /// Lists `invite` if it is a new one. It replaces an older one from the same
    /// sender for the same game.
    pub fn observe(
        &mut self,
        invite: GameInvite,
        source: InviteSource,
        now: u64,
    ) -> Option<NewInvite> {
        self.expire(now);
        let sent = match source {
            InviteSource::Push => invite.published_at.unwrap_or(now),
            InviteSource::Inbox => invite.published_at?,
        };
        // Our clock may be wrong, so a push counts from when it came.
        let expires = INVITE_LIFETIME
            + match source {
                InviteSource::Push => now,
                InviteSource::Inbox => sent,
            };
        if expires <= now {
            return None;
        }
        let game = (invite.sender_id.clone(), invite.client_id.clone());
        if let Some(date) = invite.published_at {
            let newest = self.newest.entry(game).or_default();
            if date <= *newest {
                return None;
            }
            *newest = date;
        }
        self.listed.retain(|l| {
            (&l.invite.sender_id, &l.invite.client_id) != (&invite.sender_id, &invite.client_id)
        });
        self.last_key += 1;
        let key = InviteKey(self.last_key);
        let place = self.listed.partition_point(|l| l.sent > sent);
        let invite = ListedInvite {
            key,
            invite,
            sent,
            expires,
        };
        self.listed.insert(place, invite);
        self.listed.truncate(MAX_INVITES);
        (place < MAX_INVITES).then_some(NewInvite {
            key,
            notify: source == InviteSource::Push || sent >= self.session_start,
        })
    }

    pub fn remove(&mut self, key: InviteKey) -> Option<GameInvite> {
        let place = self.listed.iter().position(|l| l.key == key)?;
        Some(self.listed.remove(place).invite)
    }

    pub fn expire(&mut self, now: u64) {
        self.listed.retain(|l| l.expires > now);
    }

    /// Newest first, at most ten.
    pub fn invites(&self) -> &[ListedInvite] {
        &self.listed
    }
}

/// Reads a date like `2026-12-24T17:00:00+00:00`, as seconds since 1970.
pub fn parse_gog_date(raw: &str) -> Option<u64> {
    let (date_time, zone) = raw.split_at_checked(19)?;
    let number = |digits: &str| {
        let plain = !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit());
        plain.then(|| digits.parse::<i64>().ok()).flatten()
    };
    let (date, time) = date_time.split_once('T')?;
    let mut date = date.splitn(3, '-').map(number);
    let mut time = time.splitn(3, ':').map(number);
    let (year, month, day) = (date.next()??, date.next()??, date.next()??);
    let (hour, minute, second) = (time.next()??, time.next()??, time.next()??);
    let offset_minutes = if zone == "Z" {
        0
    } else {
        let (sign, zone) = zone.split_at_checked(1)?;
        let zone = zone.replacen(':', "", 1);
        let (hours, minutes) = zone.split_at_checked(2).filter(|_| zone.len() == 4)?;
        let offset = number(hours)? * 60 + number(minutes)?;
        match sign {
            "+" => offset,
            "-" => -offset,
            _ => return None,
        }
    };
    let valid = (1..=12).contains(&month)
        && (1..=31).contains(&day)
        && hour < 24
        && minute < 60
        && second <= 60;
    if !valid {
        return None;
    }
    // Days since 1970, counting years from March so that a leap day comes last.
    let year = if month <= 2 { year - 1 } else { year };
    let day_of_year = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    let days = 365 * year + year / 4 - year / 100 + year / 400 + day_of_year - 719_468;
    let seconds = ((days * 24 + hour) * 60 + minute - offset_minutes) * 60 + second;
    u64::try_from(seconds).ok()
}

#[derive(Deserialize)]
struct Message {
    key: String,
    data: serde_json::Value,
}

#[derive(Deserialize)]
struct InviteData {
    #[serde(default, deserialize_with = "optional_gog_id")]
    sender_id: Option<String>,
    sender_username: Option<String>,
    #[serde(default, deserialize_with = "optional_gog_id")]
    client_id: Option<String>,
    connection_string: Option<String>,
    #[serde(default, deserialize_with = "optional_gog_id")]
    product_id: Option<String>,
    product_name: Option<String>,
    publish_date: Option<String>,
}

/// The invite in a chat message, pushed or from the inbox. `None` for any other
/// message, and for an invite that nobody could join.
pub fn parse_invite_message(content: &str) -> Option<GameInvite> {
    let Message { key, data } = serde_json::from_str(content).ok()?;
    if key != "gameInvitation" {
        return None;
    }
    let data = InviteData::deserialize(data).ok()?;
    let filled = |text: Option<String>| text.filter(|t| !t.trim().is_empty());
    Some(GameInvite {
        sender_id: filled(data.sender_id)?,
        sender_username: data.sender_username.unwrap_or_default(),
        client_id: filled(data.client_id)?,
        connection_string: filled(data.connection_string)?,
        game_id: filled(data.product_id),
        game_title: filled(data.product_name),
        published_at: data.publish_date.as_deref().and_then(parse_gog_date),
    })
}

#[derive(Deserialize)]
struct InboxItem {
    #[serde(default)]
    consumed: bool,
    payload: Option<String>,
}

impl SocialClient {
    /// The invites GOG kept for the user, whether they were pushed or not.
    pub async fn fetch_invite_inbox(
        &self,
        auth: &mut SocialAuth<'_>,
    ) -> Result<Vec<GameInvite>, NebulaError> {
        let user_id = checked_id(&auth.tokens.user_id)?;
        let url = format!(
            "{}/clients/{GALAXY_CLIENT_ID}/users/{user_id}/notifications?types=chat",
            self.notifications_base_url
        );
        let list: Items<InboxItem> = self.get_json(auth, &url).await?;
        let open = list.items.into_iter().filter(|item| !item.consumed);
        Ok(open
            .filter_map(|item| parse_invite_message(&item.payload?))
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::social::test_util::Harness;

    const START: u64 = 1000;

    fn inv(sender: &str, published_at: u64) -> GameInvite {
        GameInvite {
            sender_id: sender.into(),
            sender_username: sender.to_uppercase(),
            client_id: "555".into(),
            connection_string: "lobby".into(),
            game_id: Some("9".into()),
            game_title: Some("Some Game".into()),
            published_at: Some(published_at),
        }
    }

    /// Observes `invite` just after it was sent.
    fn observe(t: &mut InviteTracker, invite: &GameInvite, source: InviteSource) -> Option<bool> {
        let now = invite.published_at.unwrap_or(START) + 1;
        t.observe(invite.clone(), source, now).map(|new| new.notify)
    }

    fn senders(t: &InviteTracker) -> Vec<&str> {
        let listed = t.invites().iter();
        listed.map(|l| l.invite.sender_id.as_str()).collect()
    }

    #[test]
    fn test_push_and_inbox_copy_show_once() {
        let mut t = InviteTracker::new(START);
        let invite = inv("a", 1010);
        assert_eq!(observe(&mut t, &invite, InviteSource::Push), Some(true));
        assert_eq!(observe(&mut t, &invite, InviteSource::Inbox), None);
        assert_eq!(senders(&t), ["a"]);
    }

    #[test]
    fn test_newer_invite_replaces_and_old_one_never_returns() {
        let mut t = InviteTracker::new(START);
        let (old, new) = (inv("a", 1010), inv("a", 1020));
        observe(&mut t, &old, InviteSource::Push);
        observe(&mut t, &inv("b", 1015), InviteSource::Push);
        assert_eq!(observe(&mut t, &new, InviteSource::Push), Some(true));
        assert_eq!(senders(&t), ["a", "b"], "newest first, one per sender");
        let listed = &t.invites()[0];
        assert_eq!(listed.invite, new);
        let key = listed.key;
        assert_eq!(t.remove(key), Some(new.clone()));
        assert_eq!(t.remove(key), None);
        for invite in [&old, &new] {
            assert_eq!(observe(&mut t, invite, InviteSource::Inbox), None);
        }
        assert_eq!(senders(&t), ["b"]);
    }

    #[test]
    fn test_invites_to_other_games_are_separate() {
        let mut t = InviteTracker::new(START);
        observe(&mut t, &inv("a", 1010), InviteSource::Push);
        let mut other_game = inv("a", 1010);
        other_game.client_id = "666".into();
        assert_eq!(observe(&mut t, &other_game, InviteSource::Push), Some(true));
        assert_eq!(senders(&t), ["a", "a"]);
    }

    #[test]
    fn test_reinvite_to_the_same_lobby_is_new() {
        let mut t = InviteTracker::new(START);
        observe(&mut t, &inv("a", 1010), InviteSource::Push);
        let first = t.invites()[0].key;
        t.remove(first);
        let again = inv("a", 1030);
        assert_eq!(observe(&mut t, &again, InviteSource::Push), Some(true));
        assert_ne!(t.invites()[0].key, first);
    }

    #[test]
    fn test_notify_rule() {
        let mut t = InviteTracker::new(START);
        let old = inv("a", 990);
        assert_eq!(observe(&mut t, &old, InviteSource::Inbox), Some(false));
        let missed = inv("b", 1005);
        assert_eq!(observe(&mut t, &missed, InviteSource::Inbox), Some(true));
    }

    #[test]
    fn test_missing_date() {
        let mut t = InviteTracker::new(START);
        let mut invite = inv("a", 0);
        invite.published_at = None;
        assert_eq!(observe(&mut t, &invite, InviteSource::Inbox), None);
        assert_eq!(observe(&mut t, &invite, InviteSource::Push), Some(true));
        assert_eq!(senders(&t), ["a"]);
    }

    #[test]
    fn test_expiry() {
        let mut t = InviteTracker::new(START);
        // Our clock may be wrong, so a push counts from when it came.
        t.observe(inv("pushed", 1010), InviteSource::Push, 5000);
        t.expire(5899);
        assert_eq!(senders(&t), ["pushed"]);
        t.expire(5900);
        assert!(t.invites().is_empty());

        t.observe(inv("missed", 1010), InviteSource::Inbox, 1100);
        t.expire(1909);
        assert_eq!(senders(&t), ["missed"]);
        t.expire(1910);
        assert!(t.invites().is_empty());
        let late = t.observe(inv("late", 1010), InviteSource::Inbox, 1910);
        assert!(late.is_none() && t.invites().is_empty());
    }

    #[test]
    fn test_cap_keeps_the_ten_newest() {
        let mut t = InviteTracker::new(START);
        for i in 0..12 {
            observe(&mut t, &inv(&format!("s{i}"), 1100 + i), InviteSource::Push);
        }
        let expected: Vec<_> = (2..12).rev().map(|i| format!("s{i}")).collect();
        assert_eq!(senders(&t), expected);
        // An inbox read can bring one that is older than all of them.
        let older = inv("older", 1050);
        assert!(t.observe(older, InviteSource::Inbox, 1200).is_none());
        assert_eq!(senders(&t), expected);
    }

    #[test]
    fn test_parse_gog_date() {
        // 2026-12-24 17:00 UTC.
        let expected = Some(1_798_131_600);
        for raw in [
            "2026-12-24T17:00:00+00:00",
            "2026-12-24T17:00:00+0000",
            "2026-12-24T17:00:00Z",
            "2026-12-24T19:00:00+02:00",
            "2026-12-24T11:30:00-05:30",
        ] {
            assert_eq!(parse_gog_date(raw), expected, "{raw}");
        }
        assert_eq!(parse_gog_date("1970-01-01T00:00:00Z"), Some(0));
        assert_eq!(parse_gog_date("2024-02-29T00:00:00Z"), Some(1_709_164_800));
        for raw in [
            "",
            "yesterday",
            "2026-12-24",
            "2026-12-24T17:00:00",
            "2026-13-24T17:00:00Z",
            "2026-12-24T25:00:00Z",
            "2026-12-24T17:00:00+0",
            "2026-12-24T17:00:00+\u{20ac}0",
            "+026-12-24T17:00:00Z",
            "1969-12-31T23:59:59Z",
        ] {
            assert_eq!(parse_gog_date(raw), None, "{raw}");
        }
    }

    /// An invite as GOG sent it on 2026-12-25, with other people and games.
    fn message() -> serde_json::Value {
        json!({"key": "gameInvitation", "data": {
            "id": "1", "sender_id": "222", "sender_username": "Ann", "from_user_id": "222",
            "room_id": "3", "client_id": "555", "connection_string": "lobby-secret",
            "product_id": "9", "product_name": "Some Game", "product_images": {},
            "publish_date": "2026-12-24T17:00:00+00:00"
        }})
    }

    #[test]
    fn test_parse_invite_message() {
        let invite = parse_invite_message(&message().to_string()).unwrap();
        assert_eq!(invite.sender_id, "222");
        assert_eq!(invite.sender_username, "Ann");
        assert_eq!(invite.client_id, "555");
        assert_eq!(invite.connection_string, "lobby-secret");
        assert_eq!(invite.game_id.as_deref(), Some("9"));
        assert_eq!(invite.game_title.as_deref(), Some("Some Game"));
        assert_eq!(invite.published_at, Some(1_798_131_600));
        let debug = format!("{invite:?}");
        assert!(debug.contains("555") && !debug.contains("lobby-secret"));

        for optional in [
            "sender_username",
            "product_id",
            "product_name",
            "publish_date",
        ] {
            let mut message = message();
            message["data"][optional] = json!(null);
            assert!(parse_invite_message(&message.to_string()).is_some());
        }
        // Without these there is nobody to answer, or nothing to join.
        for needed in ["sender_id", "client_id", "connection_string"] {
            let mut message = message();
            message["data"][needed] = json!("");
            assert!(parse_invite_message(&message.to_string()).is_none());
        }
        let mut other = message();
        other["key"] = json!("gameInvitationAccepted");
        assert!(parse_invite_message(&other.to_string()).is_none());
    }

    #[tokio::test]
    async fn test_inbox_skips_what_is_not_an_open_invite() {
        let item = |consumed: bool, payload: &str| json!({"id": "1", "type": "chat", "consumed": consumed, "payload": payload});
        let mut newer = message();
        newer["data"]["sender_id"] = json!(333);
        let items = json!({"items": [
            item(false, &message().to_string()),
            item(true, &message().to_string()),
            item(false, r#"{"key":"message","data":{"text":"hi"}}"#),
            item(false, "not json"),
            {"id": "2", "type": "chat", "payload": null},
            item(false, &newer.to_string()),
        ]});
        let path = "/clients/46899977096215655/users/111/notifications";
        let mut h = Harness::new(vec![("GET", path, 200, &items.to_string())]).await;
        let social = h.social.clone();
        let invites = social.fetch_invite_inbox(&mut h.auth()).await.unwrap();
        let from: Vec<_> = invites.iter().map(|i| i.sender_id.as_str()).collect();
        assert_eq!(from, ["222", "333"]);
        assert_eq!(h.server.lines(), [format!("GET {path}?types=chat")]);
    }
}
