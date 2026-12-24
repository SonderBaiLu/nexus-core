use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use tokio::sync::broadcast;
use uuid::Uuid;

#[derive(Debug, Clone)]
pub struct SyncEvent {
    pub version: i64,
}

/// 进程内按用户分组的同步事件广播中心。
/// 推送 / 附件上传成功后，通知该用户所有在线设备立即拉取最新状态。
#[derive(Clone, Default)]
pub struct SyncHub {
    channels: Arc<Mutex<HashMap<Uuid, broadcast::Sender<SyncEvent>>>>,
}

impl SyncHub {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn subscribe(&self, user_id: Uuid) -> broadcast::Receiver<SyncEvent> {
        let mut channels = self.channels.lock().unwrap_or_else(|e| e.into_inner());
        let sender = channels
            .entry(user_id)
            .or_insert_with(|| broadcast::channel(64).0);
        sender.subscribe()
    }

    pub fn notify(&self, user_id: Uuid, version: i64) {
        let mut channels = self.channels.lock().unwrap_or_else(|e| e.into_inner());
        let Some(sender) = channels.get(&user_id) else {
            return;
        };
        if sender.receiver_count() == 0 {
            channels.remove(&user_id);
            return;
        }
        let _ = sender.send(SyncEvent { version });
    }
}
