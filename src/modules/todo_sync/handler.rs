use std::collections::HashMap;

use axum::{
    body::Body,
    extract::{
        Multipart, Path, Query, State,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use tokio::sync::broadcast;
use uuid::Uuid;

use crate::{
    error::AppError,
    extractors::AuthUser,
    modules::todo_sync::dto::{SyncPushRequest, SyncResponse},
    state::AppState,
    util::jwt::verify_token,
};

/// GET /api/v1/todos/sync
pub async fn pull(
    State(state): State<AppState>,
    auth_user: AuthUser,
) -> Result<Json<SyncResponse>, AppError> {
    let resp = state.todo_sync_service.pull(auth_user.id).await?;
    Ok(Json(resp))
}

/// PUT /api/v1/todos/sync
pub async fn push(
    State(state): State<AppState>,
    auth_user: AuthUser,
    Json(req): Json<SyncPushRequest>,
) -> Result<Json<SyncResponse>, AppError> {
    let resp = state.todo_sync_service.push(auth_user.id, req).await?;
    Ok(Json(resp))
}

/// POST /api/v1/todos/sync/attachments/{id}
/// multipart 字段：file_name / mime / file
pub async fn upload_attachment(
    State(state): State<AppState>,
    auth_user: AuthUser,
    Path(id): Path<Uuid>,
    mut multipart: Multipart,
) -> Result<StatusCode, AppError> {
    let mut file_name = String::from("attachment");
    let mut mime = String::from("application/octet-stream");
    let mut data: Option<Vec<u8>> = None;

    while let Some(field) = multipart
        .next_field()
        .await
        .map_err(|e| AppError::BadRequest(format!("附件解析失败：{e}")))?
    {
        let name = field.name().unwrap_or_default().to_string();
        match name.as_str() {
            "file_name" => {
                file_name = field
                    .text()
                    .await
                    .map_err(|e| AppError::BadRequest(format!("文件名读取失败：{e}")))?;
            }
            "mime" => {
                mime = field
                    .text()
                    .await
                    .map_err(|e| AppError::BadRequest(format!("MIME 读取失败：{e}")))?;
            }
            "file" => {
                data = Some(
                    field
                        .bytes()
                        .await
                        .map_err(|e| AppError::BadRequest(format!("附件读取失败：{e}")))?
                        .to_vec(),
                );
            }
            _ => {}
        }
    }

    let data = data.ok_or_else(|| AppError::BadRequest("缺少 file 字段".to_string()))?;
    state
        .todo_sync_service
        .upload_attachment(auth_user.id, id, &file_name, &mime, &data)
        .await?;

    Ok(StatusCode::NO_CONTENT)
}

/// GET /api/v1/todos/sync/attachments/{id}
pub async fn download_attachment(
    State(state): State<AppState>,
    auth_user: AuthUser,
    Path(id): Path<Uuid>,
) -> Result<Response, AppError> {
    let (_file_name, mime, data) = state
        .todo_sync_service
        .download_attachment(auth_user.id, id)
        .await?;

    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, mime)
        .header(header::CACHE_CONTROL, "private, max-age=3600")
        .body(Body::from(data))
        .map_err(|e| AppError::Internal(format!("构建附件响应失败：{e}")))
        .map(|resp| resp.into_response())
}

/// GET /api/v1/todos/sync/ws?token=JWT
/// 实时同步通道：推送 / 附件上传后向该用户所有在线设备广播 sync 事件。
pub async fn ws(
    State(state): State<AppState>,
    Query(params): Query<HashMap<String, String>>,
    ws: WebSocketUpgrade,
) -> Result<Response, AppError> {
    let token = params
        .get("token")
        .ok_or_else(|| AppError::Unauthorized("缺少 token".to_string()))?;
    let claims = verify_token(token, &state.jwt_secret)?;
    let user_id = Uuid::parse_str(&claims.sub)
        .map_err(|_| AppError::Unauthorized("无效的用户凭证标识".to_string()))?;
    Ok(ws.on_upgrade(move |socket| handle_socket(state, user_id, socket)))
}

async fn handle_socket(state: AppState, user_id: Uuid, socket: WebSocket) {
    let (mut sender, mut receiver) = socket.split();
    let mut rx = state.todo_sync_service.subscribe(user_id);

    let version = state
        .todo_sync_service
        .latest_version(user_id)
        .await
        .unwrap_or(0);
    let hello = json!({ "type": "hello", "version": version }).to_string();
    if sender.send(Message::Text(hello.into())).await.is_err() {
        return;
    }

    let mut ping = tokio::time::interval(std::time::Duration::from_secs(25));
    ping.tick().await; // 跳过 interval 的立即触发
    loop {
        tokio::select! {
            event = rx.recv() => {
                match event {
                    Ok(event) => {
                        let msg = json!({ "type": "sync", "version": event.version }).to_string();
                        if sender.send(Message::Text(msg.into())).await.is_err() {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        let msg = json!({ "type": "sync" }).to_string();
                        if sender.send(Message::Text(msg.into())).await.is_err() {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
            incoming = receiver.next() => {
                match incoming {
                    Some(Ok(Message::Close(_))) | None => break,
                    Some(Ok(Message::Ping(payload))) => {
                        if sender.send(Message::Pong(payload)).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(_)) => {}
                    Some(Err(_)) => break,
                }
            }
            _ = ping.tick() => {
                if sender.send(Message::Ping(Default::default())).await.is_err() {
                    break;
                }
            }
        }
    }
}
