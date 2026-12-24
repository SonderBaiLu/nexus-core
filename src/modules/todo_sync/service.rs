use std::{collections::HashMap, sync::Arc};

use serde_json::{json, Value};
use uuid::Uuid;

use tokio::sync::broadcast;

use crate::{
    error::AppError,
    modules::todo_sync::{
        dto::{SyncPushRequest, SyncResponse},
        realtime::{SyncEvent, SyncHub},
        repository::TodoSyncRepository,
    },
};

const MAX_ATTACHMENT_BYTES: usize = 25 * 1024 * 1024;

#[derive(Clone)]
pub struct TodoSyncService {
    repo: Arc<dyn TodoSyncRepository>,
    hub: SyncHub,
}

impl TodoSyncService {
    pub fn new(repo: Arc<dyn TodoSyncRepository>) -> Self {
        Self {
            repo,
            hub: SyncHub::new(),
        }
    }

    pub fn subscribe(&self, user_id: Uuid) -> broadcast::Receiver<SyncEvent> {
        self.hub.subscribe(user_id)
    }

    pub async fn latest_version(&self, user_id: Uuid) -> Result<i64, AppError> {
        Ok(self
            .repo
            .get_state(user_id)
            .await?
            .map(|row| row.version)
            .unwrap_or(0))
    }

    pub async fn pull(&self, user_id: Uuid) -> Result<SyncResponse, AppError> {
        let stored = self.repo.get_state(user_id).await?;
        let attachment_ids = self.repo.list_attachment_ids(user_id).await?;
        match stored {
            Some(row) => Ok(SyncResponse {
                state: row.state,
                version: row.version,
                updated_at: Some(row.updated_at),
                attachment_ids,
            }),
            None => Ok(SyncResponse {
                state: empty_state(),
                version: 0,
                updated_at: None,
                attachment_ids,
            }),
        }
    }

    pub async fn push(
        &self,
        user_id: Uuid,
        req: SyncPushRequest,
    ) -> Result<SyncResponse, AppError> {
        validate_state(&req.state)?;
        let _ = req.base_version; // 当前采用 updatedAt 逐实体合并，base_version 仅保留给客户端

        let stored = self.repo.get_state(user_id).await?;
        let server_state = stored
            .as_ref()
            .map(|row| row.state.clone())
            .unwrap_or_else(empty_state);
        let merged = merge_state(&server_state, &req.state);
        let attachment_ids = self.repo.list_attachment_ids(user_id).await?;

        // 合并结果没有变化时不要写库，也不要广播，避免多端互相同步死循环。
        if merged == server_state {
            return Ok(match stored {
                Some(row) => SyncResponse {
                    state: row.state,
                    version: row.version,
                    updated_at: Some(row.updated_at),
                    attachment_ids,
                },
                None => SyncResponse {
                    state: merged,
                    version: 0,
                    updated_at: None,
                    attachment_ids,
                },
            });
        }

        let saved = self.repo.save_state(user_id, &merged).await?;
        self.hub.notify(user_id, saved.version);
        Ok(SyncResponse {
            state: saved.state,
            version: saved.version,
            updated_at: Some(saved.updated_at),
            attachment_ids,
        })
    }

    pub async fn upload_attachment(
        &self,
        user_id: Uuid,
        id: Uuid,
        file_name: &str,
        mime_type: &str,
        data: &[u8],
    ) -> Result<(), AppError> {
        if data.is_empty() {
            return Err(AppError::BadRequest("附件为空".to_string()));
        }
        if data.len() > MAX_ATTACHMENT_BYTES {
            return Err(AppError::BadRequest("附件超过 25MB 限制".to_string()));
        }
        let name = file_name.trim();
        if name.is_empty() || name.chars().count() > 255 {
            return Err(AppError::BadRequest("附件文件名无效".to_string()));
        }
        let mime = if mime_type.trim().is_empty() {
            "application/octet-stream"
        } else {
            mime_type.trim()
        };
        if mime.chars().count() > 120 {
            return Err(AppError::BadRequest("附件 MIME 类型过长".to_string()));
        }
        self.repo
            .put_attachment(
                user_id,
                id,
                name,
                mime,
                data.len() as i32,
                data,
            )
            .await?;
        let version = self.latest_version(user_id).await.unwrap_or(0);
        self.hub.notify(user_id, version);
        Ok(())
    }

    pub async fn download_attachment(
        &self,
        user_id: Uuid,
        id: Uuid,
    ) -> Result<(String, String, Vec<u8>), AppError> {
        self.repo
            .get_attachment(user_id, id)
            .await?
            .ok_or_else(|| AppError::NotFound("附件不存在".to_string()))
    }
}

fn empty_state() -> Value {
    json!({ "tasks": [], "lists": [], "tags": [] })
}

fn validate_state(state: &Value) -> Result<(), AppError> {
    let obj = state
        .as_object()
        .ok_or_else(|| AppError::BadRequest("state 必须是对象".to_string()))?;
    for key in ["tasks", "lists", "tags"] {
        if let Some(value) = obj.get(key) {
            if !value.is_array() {
                return Err(AppError::BadRequest(format!("state.{key} 必须是数组")));
            }
        }
    }
    Ok(())
}

fn entity_id(value: &Value) -> Option<String> {
    value
        .get("id")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
        .map(ToOwned::to_owned)
}

fn entity_timestamp(value: &Value) -> String {
    value
        .get("updatedAt")
        .or_else(|| value.get("createdAt"))
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string()
}

fn merge_entities(server: Option<&Value>, client: Option<&Value>) -> Vec<Value> {
    let mut map: HashMap<String, Value> = HashMap::new();
    let mut order: Vec<String> = Vec::new();

    for item in server.and_then(Value::as_array).into_iter().flatten() {
        if let Some(id) = entity_id(item) {
            if !map.contains_key(&id) {
                order.push(id.clone());
            }
            map.insert(id, item.clone());
        }
    }

    for item in client.and_then(Value::as_array).into_iter().flatten() {
        let Some(id) = entity_id(item) else { continue };
        match map.get(&id) {
            Some(existing) if entity_timestamp(item) < entity_timestamp(existing) => {
                // 服务端更新，保留服务端版本
            }
            _ => {
                if !map.contains_key(&id) {
                    order.push(id.clone());
                }
                map.insert(id, item.clone());
            }
        }
    }

    order
        .into_iter()
        .filter_map(|id| map.remove(&id))
        .collect()
}

/// 逐实体 Last-Write-Wins：
/// - 以 id 对齐
/// - 比较 updatedAt（缺失时用 createdAt），较新的版本胜出
/// - 软删除的实体也在数组里，通过 updatedAt 传播删除状态
fn merge_state(server: &Value, client: &Value) -> Value {
    json!({
        "tasks": merge_entities(server.get("tasks"), client.get("tasks")),
        "lists": merge_entities(server.get("lists"), client.get("lists")),
        "tags": merge_entities(server.get("tags"), client.get("tags")),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merge_keeps_newer_entity() {
        let server = json!({
            "tasks": [{"id":"a","title":"old","updatedAt":"2026-01-01T00:00:00Z"}],
            "lists": [],
            "tags": []
        });
        let client = json!({
            "tasks": [
                {"id":"a","title":"new","updatedAt":"2026-01-02T00:00:00Z"},
                {"id":"b","title":"added","updatedAt":"2026-01-02T00:00:00Z"}
            ],
            "lists": [],
            "tags": []
        });
        let merged = merge_state(&server, &client);
        let tasks = merged["tasks"].as_array().unwrap();
        assert_eq!(tasks.len(), 2);
        assert_eq!(tasks[0]["title"], "new");
        assert_eq!(tasks[1]["title"], "added");
    }

    #[test]
    fn merge_keeps_server_when_newer() {
        let server = json!({
            "tasks": [{"id":"a","title":"server","updatedAt":"2026-02-02T00:00:00Z"}],
            "lists": [],
            "tags": []
        });
        let client = json!({
            "tasks": [{"id":"a","title":"client","updatedAt":"2026-01-01T00:00:00Z"}],
            "lists": [],
            "tags": []
        });
        let merged = merge_state(&server, &client);
        assert_eq!(merged["tasks"][0]["title"], "server");
    }
}
