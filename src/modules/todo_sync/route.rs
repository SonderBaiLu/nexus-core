use axum::{
    extract::DefaultBodyLimit,
    routing::{get, post},
    Router,
};

use crate::state::AppState;

use super::handler;

/// 挂在 /api/v1/todos/sync 下：
///   GET  /            拉取
///   PUT  /            推送并合并
///   POST /attachments/{id}
///   GET  /attachments/{id}
///   GET  /ws?token=JWT 实时同步通道
pub fn todo_sync_routes() -> Router<AppState> {
    Router::new()
        .route("/", get(handler::pull).put(handler::push))
        .route(
            "/attachments/{id}",
            post(handler::upload_attachment).get(handler::download_attachment),
        )
        .route("/ws", get(handler::ws))
        .layer(DefaultBodyLimit::max(32 * 1024 * 1024))
}
