use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::Arc;

use prost::Message;
use tokio::sync::{broadcast, Mutex};
use tracing::{debug, info, warn};

use crate::auth::{current_unix_secs, refresh_and_persist, AuthClient, AuthTokens};
use crate::comm::framing::{response_header, Frame};
use crate::comm::CommEvent;
use crate::encode_galaxy_user_id;
use crate::error::NebulaError;
use crate::proto::{comm_service, pb, webbroker};

pub struct HandlerState {
    pub auth_client: AuthClient,
    pub tokens: Arc<Mutex<AuthTokens>>,
    pub auth_path: Option<PathBuf>,
    pub events: broadcast::Sender<CommEvent>,
}

#[derive(Default)]
pub struct ConnectionState {
    pub game_pid: Option<u32>,
    pub subscribed_topics: HashSet<String>,
}

pub async fn dispatch_frame(
    frame: Frame,
    state: &HandlerState,
    conn: &mut ConnectionState,
) -> Frame {
    let sort = frame.header.sort;
    let msg_type = frame.header.r#type;
    debug!(sort, msg_type, oseq = ?frame.header.oseq, "received Galaxy comm frame");

    match sort {
        1 => handle_comm_service(frame, state, conn).await,
        2 => handle_webbroker(frame, state, conn),
        _ => {
            warn!(sort, msg_type, "unhandled Galaxy message sort");
            error_frame(
                &frame.header,
                pb::ResponseStatus::NotImplemented,
                format!("unsupported message sort {sort}"),
            )
        }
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

    let (Some(client_id), Some(client_secret)) =
        (req.client_id.as_deref(), req.client_secret.as_deref())
    else {
        return error_frame(
            req_hdr,
            pb::ResponseStatus::BadRequest,
            "AuthInfoRequest missing client_id or client_secret".into(),
        );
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
        .exchange_game_token(client_id, client_secret, &snapshot.refresh_token, openid)
        .await
    {
        Ok(game_tok) => {
            info!(
                client_id,
                game_pid = ?game_pid,
                user = %snapshot.username,
                "authenticated game client with GOG"
            );
            let _ = state.events.send(CommEvent::ClientAuthenticated {
                client_id: client_id.to_string(),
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
                    conn.subscribed_topics.insert(topic.clone());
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

fn is_oauth_unauthorized(err: &NebulaError) -> bool {
    match err {
        NebulaError::AuthHttp {
            status: 401 | 403, ..
        } => true,
        NebulaError::AuthHttp {
            status: 400,
            message,
        } => matches!(
            message.as_str(),
            "invalid_grant" | "invalid_client" | "unauthorized_client" | "access_denied"
        ),
        _ => false,
    }
}

fn error_frame(req_hdr: &pb::Header, status: pb::ResponseStatus, description: String) -> Frame {
    let header = response_header(req_hdr, 0, 0, Some(status), Some(description));
    Frame {
        header,
        payload: Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_only_real_oauth_errors_count_as_unauthorized() {
        let http = |status: u16, message: &str| NebulaError::AuthHttp {
            status,
            message: message.into(),
        };
        assert!(is_oauth_unauthorized(&http(401, "Unauthorized")));
        assert!(is_oauth_unauthorized(&http(400, "invalid_grant")));
        // A 400 without a recognizable OAuth error body is a bad request, not bad credentials
        assert!(!is_oauth_unauthorized(&http(400, "Bad Request")));
        assert!(!is_oauth_unauthorized(&http(400, "invalid_request")));
    }
}
