use std::path::PathBuf;
use std::sync::Arc;

use prost::Message;
use tokio::sync::{broadcast, Mutex};
use tracing::{debug, info, warn};

use crate::auth::{
    current_unix_secs, is_oauth_unauthorized, refresh_and_persist, AuthClient, AuthTokens,
    GameCredentials,
};
use crate::comm::framing::{response_header, Frame};
use crate::comm::handle::{notification_frame, Registration};
use crate::comm::CommEvent;
use crate::encode_galaxy_user_id;
use crate::error::NebulaError;
use crate::proto::{comm_service, overlay, pb, webbroker};

pub struct HandlerState {
    pub auth_client: AuthClient,
    pub tokens: Arc<Mutex<AuthTokens>>,
    pub auth_path: Option<PathBuf>,
    pub events: broadcast::Sender<CommEvent>,
}

pub struct ConnectionState {
    game_pid: Option<u32>,
    registration: Registration,
}

impl ConnectionState {
    pub fn new(registration: Registration) -> Self {
        Self {
            game_pid: None,
            registration,
        }
    }
}

/// Handles a message from a game. Returns what to write to it, in order.
pub async fn dispatch_frame(
    frame: Frame,
    state: &HandlerState,
    conn: &mut ConnectionState,
) -> Vec<Frame> {
    let sort = frame.header.sort;
    let msg_type = frame.header.r#type;
    debug!(sort, msg_type, oseq = ?frame.header.oseq, "received Galaxy comm frame");

    match sort {
        1 => {
            let answer = handle_comm_service(frame, state, conn).await;
            let signed_in =
                answer.header.r#type == comm_service::MessageType::AuthInfoResponse as u32;
            if signed_in && conn.registration.overlay_announced() {
                debug!("told the game that an overlay is ready");
                vec![overlay_ready_frame(), answer]
            } else {
                vec![answer]
            }
        }
        2 => vec![handle_webbroker(frame, state, conn)],
        6 => {
            handle_overlay(&frame, state, conn);
            vec![]
        }
        _ => {
            warn!(sort, msg_type, "unhandled Galaxy message sort");
            vec![error_frame(
                &frame.header,
                pb::ResponseStatus::NotImplemented,
                format!("unsupported message sort {sort}"),
            )]
        }
    }
}

/// Goes right before the answer to a sign-in. Without it, inviting friends in a
/// game was seen to do nothing.
fn overlay_ready_frame() -> Frame {
    use comm_service::overlay_state_change_notification::OverlayState;
    let payload = comm_service::OverlayStateChangeNotification {
        overlay_state: Some(OverlayState::Initialized as i32),
    }
    .encode_to_vec();
    notification_frame(
        comm_service::MessageSort::MessageSort as u32,
        comm_service::MessageType::OverlayStateChangeNotification as u32,
        payload,
    )
}

/// Games expect no answer to these.
fn handle_overlay(frame: &Frame, state: &HandlerState, conn: &ConnectionState) {
    if frame.header.r#type != overlay::MessageType::ShowInvitationDialog as u32 {
        debug!(msg_type = frame.header.r#type, "ignored an overlay message");
        return;
    }
    let request = overlay::ShowInvitationDialog::decode(frame.payload.as_slice());
    let connection_string = request.ok().and_then(|r| r.connection_string);
    let connection_string = connection_string.filter(|c| !c.is_empty());
    match (conn.registration.client_id(), connection_string) {
        (Some(client_id), Some(connection_string)) => {
            debug!(client_id, "the game asks which friends to invite");
            let _ = state.events.send(CommEvent::InviteDialogRequested {
                client_id,
                connection_string: connection_string.into(),
            });
        }
        _ => warn!("ignored an unusable invite request from a game"),
    }
}

async fn handle_comm_service(
    frame: Frame,
    state: &HandlerState,
    conn: &mut ConnectionState,
) -> Frame {
    let req_hdr = &frame.header;
    match comm_service::MessageType::try_from(req_hdr.r#type as i32) {
        Ok(comm_service::MessageType::LibraryInfoRequest) => {
            let body = comm_service::LibraryInfoResponse {
                location: None,
                update_status: Some(comm_service::UpdateStatus::UpdateComplete as i32),
            }
            .encode_to_vec();
            let header = response_header(
                req_hdr,
                comm_service::MessageType::LibraryInfoResponse as u32,
                body.len(),
                Some(pb::ResponseStatus::Ok),
                None,
            );
            Frame {
                header,
                payload: body,
            }
        }
        Ok(comm_service::MessageType::StartGameSessionRequest) => {
            match comm_service::StartGameSessionRequest::decode(frame.payload.as_slice()) {
                Ok(req) => {
                    let game_pid = req.game_pid.unwrap_or(0);
                    conn.game_pid = req.game_pid;
                    info!(game_pid, "established game session");
                    let _ = state
                        .events
                        .send(CommEvent::GameSessionStarted { game_pid });
                    let header = response_header(
                        req_hdr,
                        comm_service::MessageType::StartGameSessionResponse as u32,
                        0,
                        Some(pb::ResponseStatus::Ok),
                        None,
                    );
                    Frame {
                        header,
                        payload: Vec::new(),
                    }
                }
                Err(e) => {
                    warn!("failed to decode StartGameSessionRequest: {e}");
                    error_frame(
                        req_hdr,
                        pb::ResponseStatus::BadRequest,
                        "invalid StartGameSessionRequest".into(),
                    )
                }
            }
        }
        Ok(comm_service::MessageType::AuthInfoRequest) => {
            handle_auth_info_request(req_hdr, &frame.payload, state, conn).await
        }
        _ => {
            debug!(
                msg_type = req_hdr.r#type,
                "unhandled communication_service request; returning NOT_IMPLEMENTED"
            );
            error_frame(
                req_hdr,
                pb::ResponseStatus::NotImplemented,
                format!("message type {} not implemented", req_hdr.r#type),
            )
        }
    }
}

async fn handle_auth_info_request(
    req_hdr: &pb::Header,
    payload: &[u8],
    state: &HandlerState,
    conn: &mut ConnectionState,
) -> Frame {
    let req = match comm_service::AuthInfoRequest::decode(payload) {
        Ok(r) => r,
        Err(e) => {
            warn!("failed to decode AuthInfoRequest: {e}");
            return error_frame(
                req_hdr,
                pb::ResponseStatus::BadRequest,
                "invalid AuthInfoRequest".into(),
            );
        }
    };

    let (Some(client_id), Some(client_secret)) = (req.client_id, req.client_secret) else {
        return error_frame(
            req_hdr,
            pb::ResponseStatus::BadRequest,
            "AuthInfoRequest missing client_id or client_secret".into(),
        );
    };
    let game = GameCredentials {
        client_id: client_id.clone(),
        client_secret: client_secret.into(),
    };

    let game_pid = req.game_pid.or(conn.game_pid);
    if req.game_pid.is_some() {
        conn.game_pid = req.game_pid;
    }

    // Lazily refresh the Galaxy token if within 5 minutes of expiry
    let snapshot = {
        let mut guard = state.tokens.lock().await;
        if guard.is_expired_or_near(current_unix_secs()) {
            debug!("Galaxy token near expiry during AuthInfoRequest; refreshing");
            match refresh_and_persist(&state.auth_client, &guard, state.auth_path.as_deref()).await
            {
                Ok(refreshed) => {
                    *guard = refreshed;
                }
                Err(NebulaError::NotLoggedIn) => {
                    warn!("GOG account signed out or switched while game was running");
                    return error_frame(
                        req_hdr,
                        pb::ResponseStatus::Unauthorized,
                        "GOG session signed out; run `gog-nebula login`".into(),
                    );
                }
                Err(ref e) if is_oauth_unauthorized(e) => {
                    warn!("Galaxy token refresh unauthorized: {e}");
                    return error_frame(
                        req_hdr,
                        pb::ResponseStatus::Unauthorized,
                        "GOG session expired; run `gog-nebula login`".into(),
                    );
                }
                Err(e) => {
                    warn!("Galaxy token refresh failed: {e}");
                    return error_frame(
                        req_hdr,
                        pb::ResponseStatus::InternalError,
                        "failed to refresh GOG session".into(),
                    );
                }
            }
        }
        guard.clone()
    };

    let numeric_uid = match snapshot.numeric_user_id() {
        Ok(id) => id,
        Err(e) => {
            warn!("invalid stored user_id: {e}");
            return error_frame(
                req_hdr,
                pb::ResponseStatus::InternalError,
                "invalid stored GOG user_id".into(),
            );
        }
    };

    let openid = req.openid.unwrap_or(false);
    match state
        .auth_client
        .exchange_game_token(&game, &snapshot.refresh_token, openid)
        .await
    {
        Ok(game_tok) => {
            info!(
                client_id,
                game_pid = ?game_pid,
                user = %snapshot.username,
                "authenticated game client with GOG"
            );
            // Before the event: whoever gets it may send something to the game.
            conn.registration.set_credentials(game);
            let _ = state.events.send(CommEvent::ClientAuthenticated {
                client_id,
                game_pid,
            });
            let body = comm_service::AuthInfoResponse {
                refresh_token: Some(game_tok.refresh_token),
                environment_type: Some(comm_service::EnvironmentType::EnvironmentProduction as i32),
                user_id: Some(encode_galaxy_user_id(numeric_uid)),
                user_name: Some(snapshot.username),
                region: Some(comm_service::Region::WorldWide as i32),
            }
            .encode_to_vec();
            let header = response_header(
                req_hdr,
                comm_service::MessageType::AuthInfoResponse as u32,
                body.len(),
                Some(pb::ResponseStatus::Ok),
                None,
            );
            Frame {
                header,
                payload: body,
            }
        }
        Err(ref e) if is_oauth_unauthorized(e) => {
            warn!(client_id, "GOG rejected game token exchange: {e}");
            error_frame(
                req_hdr,
                pb::ResponseStatus::Unauthorized,
                "GOG rejected game authentication".into(),
            )
        }
        Err(e) => {
            warn!(client_id, "GOG game token exchange failed: {e}");
            error_frame(
                req_hdr,
                pb::ResponseStatus::InternalError,
                "GOG game token exchange failed".into(),
            )
        }
    }
}

fn handle_webbroker(frame: Frame, state: &HandlerState, conn: &mut ConnectionState) -> Frame {
    let req_hdr = &frame.header;
    match webbroker::MessageType::try_from(req_hdr.r#type as i32) {
        Ok(webbroker::MessageType::SubscribeTopicRequest) => {
            match webbroker::SubscribeTopicRequest::decode(frame.payload.as_slice()) {
                Ok(req) => {
                    let topic = req.topic.unwrap_or_default();
                    // Before the event: whoever gets it may look at the topics.
                    conn.registration.add_topic(&topic);
                    debug!(topic = %topic, "subscribed webbroker topic");
                    let _ = state.events.send(CommEvent::TopicSubscribed {
                        topic: topic.clone(),
                    });
                    let body =
                        webbroker::SubscribeTopicResponse { topic: Some(topic) }.encode_to_vec();
                    let header = response_header(
                        req_hdr,
                        webbroker::MessageType::SubscribeTopicResponse as u32,
                        body.len(),
                        Some(pb::ResponseStatus::Ok),
                        None,
                    );
                    Frame {
                        header,
                        payload: body,
                    }
                }
                Err(e) => {
                    warn!("failed to decode SubscribeTopicRequest: {e}");
                    error_frame(
                        req_hdr,
                        pb::ResponseStatus::BadRequest,
                        "invalid SubscribeTopicRequest".into(),
                    )
                }
            }
        }
        _ => {
            debug!(
                msg_type = req_hdr.r#type,
                "unhandled webbroker_service request; returning NOT_IMPLEMENTED"
            );
            error_frame(
                req_hdr,
                pb::ResponseStatus::NotImplemented,
                format!("webbroker message type {} not implemented", req_hdr.r#type),
            )
        }
    }
}

fn error_frame(req_hdr: &pb::Header, status: pb::ResponseStatus, description: String) -> Frame {
    let header = response_header(req_hdr, 0, 0, Some(status), Some(description));
    Frame {
        header,
        payload: Vec::new(),
    }
}
