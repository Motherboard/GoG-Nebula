//! The pusher's messages, without I/O: `GogPb` frames of the `webbroker`
//! service, and the JSON events inside them.

use std::fmt;

use prost::Message;
use serde::Deserialize;

use crate::error::NebulaError;
use crate::gogpb::{decode_frame_exact, encode_frame, is_ok};
use crate::proto::pb;
use crate::proto::webbroker::{self, MessageSort, MessageType};
use crate::social::invites::{parse_invite_message, GameInvite};
use crate::social::models::optional_gog_id;

const SORT: u32 = MessageSort::MessageSort as u32;

pub fn auth_request(oseq: u32, access_token: &str) -> Result<Vec<u8>, NebulaError> {
    let request = webbroker::AuthRequest {
        auth_token: Some(format!("Bearer {access_token}")),
    };
    request_frame(oseq, MessageType::AuthRequest, &request)
}

pub fn subscribe_request(oseq: u32, topic: &str) -> Result<Vec<u8>, NebulaError> {
    let request = webbroker::SubscribeTopicRequest {
        topic: Some(topic.to_string()),
    };
    request_frame(oseq, MessageType::SubscribeTopicRequest, &request)
}

fn request_frame(
    oseq: u32,
    msg_type: MessageType,
    message: &impl Message,
) -> Result<Vec<u8>, NebulaError> {
    let payload = message.encode_to_vec();
    let header = pb::Header {
        sort: SORT,
        r#type: msg_type as u32,
        size: Some(payload.len() as u32),
        oseq: Some(oseq),
        rseq: None,
        code: None,
        description: None,
        retry_after: None,
    };
    encode_frame(&header, &payload)
}

#[derive(Clone, PartialEq, Eq)]
pub enum ServerMessage {
    AuthResponse {
        ok: bool,
        code: i32,
    },
    SubscribeResponse {
        topic: String,
        ok: bool,
    },
    Topic {
        topic: String,
        content: String,
        id: u64,
    },
    /// Anything we have no use for.
    Other,
}

// `content` can hold a game invite's join string, so `Debug` never prints it.
impl fmt::Debug for ServerMessage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AuthResponse { ok, code } => f
                .debug_struct("AuthResponse")
                .field("ok", ok)
                .field("code", code)
                .finish(),
            Self::SubscribeResponse { topic, ok } => f
                .debug_struct("SubscribeResponse")
                .field("topic", topic)
                .field("ok", ok)
                .finish(),
            Self::Topic { topic, id, .. } => f
                .debug_struct("Topic")
                .field("topic", topic)
                .field("content", &"[REDACTED]")
                .field("id", id)
                .finish(),
            Self::Other => f.write_str("Other"),
        }
    }
}

/// Decodes one binary WebSocket message, which holds exactly one frame.
pub fn decode_server_message(bytes: &[u8]) -> Result<ServerMessage, NebulaError> {
    let frame = decode_frame_exact(bytes)?;
    let header = &frame.header;
    if header.sort != SORT {
        return Ok(ServerMessage::Other);
    }
    let payload = frame.payload.as_slice();
    let unreadable = |e| NebulaError::Pusher(format!("unreadable message: {e}"));
    Ok(match MessageType::try_from(header.r#type as i32) {
        Ok(MessageType::AuthResponse) => ServerMessage::AuthResponse {
            ok: is_ok(header),
            code: header.code.unwrap_or(pb::ResponseStatus::Ok as i32),
        },
        Ok(MessageType::SubscribeTopicResponse) => {
            let response =
                webbroker::SubscribeTopicResponse::decode(payload).map_err(unreadable)?;
            ServerMessage::SubscribeResponse {
                topic: response.topic.unwrap_or_default(),
                ok: is_ok(header),
            }
        }
        Ok(MessageType::MessageFromTopic) => {
            let message = webbroker::MessageFromTopic::decode(payload).map_err(unreadable)?;
            ServerMessage::Topic {
                topic: message.topic.unwrap_or_default(),
                content: message.content.unwrap_or_default(),
                id: message.id.unwrap_or_default(),
            }
        }
        _ => ServerMessage::Other,
    })
}

/// A pushed event Nebula acts on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParsedTopicEvent {
    /// Friends or friend requests changed; fetch them again.
    FriendListChanged,
    /// Someone asked to be friends. `username` is empty if GOG left it out.
    FriendRequestReceived {
        user_id: String,
        username: String,
    },
    PresenceUpdated {
        user_id: String,
    },
    GameInviteReceived(Box<GameInvite>),
}

impl ParsedTopicEvent {
    /// For the log, which must not show whom an event is about.
    pub(super) fn kind(&self) -> &'static str {
        match self {
            Self::FriendListChanged => "friend list changed",
            Self::FriendRequestReceived { .. } => "friend request",
            Self::PresenceUpdated { .. } => "presence",
            Self::GameInviteReceived(_) => "game invite",
        }
    }
}

#[derive(Deserialize)]
struct Envelope {
    key: String,
    #[serde(default)]
    data: EventData,
}

#[derive(Default, Deserialize)]
struct EventData {
    #[serde(default, deserialize_with = "optional_gog_id")]
    user_id: Option<String>,
    #[serde(default)]
    status: serde_json::Value,
    #[serde(default)]
    user: Option<EventUser>,
}

#[derive(Deserialize)]
struct EventUser {
    #[serde(default)]
    username: String,
}

/// The event in a topic message's JSON `content`, or `None` if it is one we do
/// not use or cannot read.
pub fn parse_topic_event(topic: &str, content: &str) -> Option<ParsedTopicEvent> {
    if topic == "chat" {
        let invite = parse_invite_message(content)?;
        return Some(ParsedTopicEvent::GameInviteReceived(Box::new(invite)));
    }
    let Envelope { key, data } = serde_json::from_str(content).ok()?;
    match (topic, key.as_str()) {
        ("friends", "new_invite") => Some(match data.user_id {
            Some(user_id) if data.status == "invited" => ParsedTopicEvent::FriendRequestReceived {
                user_id,
                username: data.user.map(|u| u.username).unwrap_or_default(),
            },
            // Our own request, or one too incomplete to announce.
            _ => ParsedTopicEvent::FriendListChanged,
        }),
        ("friends", "invite_removed" | "new_friend" | "friend_removed") => {
            Some(ParsedTopicEvent::FriendListChanged)
        }
        ("presence", "new_presence_status" | "delete_presence_status") => {
            let user_id = data.user_id?;
            Some(ParsedTopicEvent::PresenceUpdated { user_id })
        }
        _ => None,
    }
}

/// A frame as GOG would send it.
#[cfg(test)]
pub(super) fn server_frame(msg_type: u32, code: Option<i32>, payload: Vec<u8>) -> Vec<u8> {
    let header = pb::Header {
        sort: 2,
        r#type: msg_type,
        size: Some(payload.len() as u32),
        oseq: None,
        rseq: Some(1),
        code,
        description: None,
        retry_after: None,
    };
    encode_frame(&header, &payload).unwrap()
}

#[cfg(test)]
mod tests {
    use prost::Message;

    use super::*;
    use crate::gogpb::{decode_frame_exact, encode_frame};
    use crate::proto::webbroker;

    #[test]
    fn test_auth_and_subscribe_frames() {
        let frame = decode_frame_exact(&auth_request(1, "tok").unwrap()).unwrap();
        let header = &frame.header;
        assert_eq!((header.sort, header.r#type, header.oseq), (2, 1, Some(1)));
        let auth = webbroker::AuthRequest::decode(&frame.payload[..]).unwrap();
        assert_eq!(auth.auth_token.as_deref(), Some("Bearer tok"));

        let frame = decode_frame_exact(&subscribe_request(2, "friends").unwrap()).unwrap();
        let header = &frame.header;
        assert_eq!((header.sort, header.r#type, header.oseq), (2, 3, Some(2)));
        let subscribe = webbroker::SubscribeTopicRequest::decode(&frame.payload[..]).unwrap();
        assert_eq!(subscribe.topic.as_deref(), Some("friends"));
    }

    #[test]
    fn test_decode_server_messages() {
        for (code, ok, number) in [
            (None, true, 200),
            (Some(200), true, 200),
            (Some(401), false, 401),
            (Some(429), false, 429),
        ] {
            let message = decode_server_message(&server_frame(2, code, vec![])).unwrap();
            assert_eq!(message, ServerMessage::AuthResponse { ok, code: number });
        }

        let subscribed = webbroker::SubscribeTopicResponse {
            topic: Some("chat".into()),
        };
        for (code, ok) in [(None, true), (Some(403), false)] {
            let bytes = server_frame(4, code, subscribed.encode_to_vec());
            let topic = "chat".to_string();
            assert_eq!(
                decode_server_message(&bytes).unwrap(),
                ServerMessage::SubscribeResponse { topic, ok }
            );
        }

        let pushed = webbroker::MessageFromTopic {
            topic: Some("friends".into()),
            content: Some("{}".into()),
            id: Some(9),
        };
        assert_eq!(
            decode_server_message(&server_frame(5, None, pushed.encode_to_vec())).unwrap(),
            ServerMessage::Topic {
                topic: "friends".into(),
                content: "{}".into(),
                id: 9
            }
        );
    }

    #[test]
    fn test_decode_ignores_unknown_messages_and_rejects_damaged_ones() {
        let unknown_type = server_frame(77, None, vec![1, 2, 3]);
        assert_eq!(
            decode_server_message(&unknown_type).unwrap(),
            ServerMessage::Other
        );
        // The same type number in another service is another message.
        let mut frame = decode_frame_exact(&server_frame(2, None, vec![])).unwrap();
        frame.header.sort = 1;
        let other_sort = encode_frame(&frame.header, &[]).unwrap();
        assert_eq!(
            decode_server_message(&other_sort).unwrap(),
            ServerMessage::Other
        );

        assert!(decode_server_message(&[]).is_err());
        assert!(decode_server_message(&server_frame(5, None, vec![0xff; 3])).is_err());
    }

    #[test]
    fn test_debug_hides_pushed_content() {
        // A game invite's content holds the string that joins the session.
        let message = ServerMessage::Topic {
            topic: "chat".into(),
            content: "lobby-secret".into(),
            id: 1,
        };
        let debug = format!("{message:?}");
        assert!(debug.contains("chat"), "{debug}");
        assert!(!debug.contains("lobby-secret"), "{debug}");
    }

    #[test]
    fn test_parse_topic_event() {
        use ParsedTopicEvent::*;
        let event = |topic, key, data: &str| {
            parse_topic_event(topic, &format!(r#"{{"key":"{key}","data":{data}}}"#))
        };
        let user = r#"{"user_id":"7"}"#;

        let request = r#"{"user_id":"7","status":"invited","user":{"username":"alice"}}"#;
        let alice = FriendRequestReceived {
            user_id: "7".into(),
            username: "alice".into(),
        };
        assert_eq!(event("friends", "new_invite", request), Some(alice));
        let ours = r#"{"user_id":"7","status":"inviting","user":{"username":"alice"}}"#;
        assert_eq!(
            event("friends", "new_invite", ours),
            Some(FriendListChanged)
        );
        for key in ["invite_removed", "new_friend", "friend_removed"] {
            assert_eq!(event("friends", key, user), Some(FriendListChanged));
        }
        for key in ["new_presence_status", "delete_presence_status"] {
            for data in [user, r#"{"user_id":7}"#] {
                let updated = PresenceUpdated {
                    user_id: "7".into(),
                };
                assert_eq!(event("presence", key, data), Some(updated));
            }
        }
        // Our own status: nothing needs it.
        assert_eq!(event("presence", "new_own_presence_status", user), None);

        let invite = r#"{"sender_id":"7","client_id":"555","connection_string":"lobby"}"#;
        let Some(GameInviteReceived(invite)) = event("chat", "gameInvitation", invite) else {
            panic!("no invite");
        };
        assert_eq!(invite.sender_id, "7");

        assert_eq!(event("chat", "message", r#"{"text":"hi"}"#), None);
        assert_eq!(event("friends", "brand_new_key", user), None);
        assert_eq!(event("other_topic", "new_friend", user), None);
        assert_eq!(event("presence", "new_presence_status", "{}"), None);
        for broken in ["not json", "[]", "{}", r#"{"key":"new_friend"}"#] {
            assert_eq!(parse_topic_event("presence", broken), None, "{broken}");
        }
    }

    #[test]
    fn test_incomplete_friend_events_still_refresh_the_list() {
        use ParsedTopicEvent::*;
        let event = |content| parse_topic_event("friends", content);
        assert_eq!(
            event(r#"{"key":"new_invite","data":{"status":"invited"}}"#),
            Some(FriendListChanged)
        );
        assert_eq!(event(r#"{"key":"new_friend"}"#), Some(FriendListChanged));
        // A request without a name is still a request.
        let nameless = FriendRequestReceived {
            user_id: "7".into(),
            username: String::new(),
        };
        assert_eq!(
            event(r#"{"key":"new_invite","data":{"status":"invited","user_id":"7"}}"#),
            Some(nameless)
        );
    }
}
