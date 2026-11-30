use crate::models::ProviderChannel;
use serde::Serialize;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

const ACTIVE_SERVER_NONE: u8 = 0;
const ACTIVE_SERVER_PRIMARY: u8 = 1;
const ACTIVE_SERVER_BACKUP: u8 = 2;

/// 运行期多渠道连接与队列指标聚合器
#[derive(Clone, Default)]
pub struct RuntimeStatus {
    wolfx: Arc<ChannelMetrics>,
    fanstudio: Arc<ChannelMetrics>,
    jian: Arc<ChannelMetrics>,
}

/// 单个上游渠道的无锁运行指标
#[derive(Default)]
pub struct ChannelMetrics {
    connected: AtomicBool,
    /// 当前活跃主备节点标记（0=无/不适用, 1=primary, 2=backup）
    active_server: AtomicU8,
    last_message_epoch_ms: AtomicU64,
    reconnects: AtomicU64,
    messages: AtomicU64,
    parse_errors: AtomicU64,
    queue_depth: AtomicUsize,
    queue_backpressure: AtomicU64,
    notifications_succeeded: AtomicU64,
    notifications_failed: AtomicU64,
}

/// `/api/status` 返回的运行状态快照
#[derive(Serialize)]
pub struct RuntimeStatusSnapshot {
    pub wolfx: ChannelSnapshot,
    pub fanstudio: ChannelSnapshot,
    pub jian: ChannelSnapshot,
}

/// 单渠道序列化快照
#[derive(Serialize)]
pub struct ChannelSnapshot {
    pub connected: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub active_server: Option<&'static str>,
    pub last_message_epoch_ms: Option<u64>,
    pub reconnects: u64,
    pub messages: u64,
    pub parse_errors: u64,
    pub queue_depth: usize,
    pub queue_backpressure: u64,
    pub notifications_succeeded: u64,
    pub notifications_failed: u64,
}

impl RuntimeStatus {
    /// 按渠道标识获取对应指标实例
    pub fn channel(&self, channel: ProviderChannel) -> &ChannelMetrics {
        match channel {
            ProviderChannel::Wolfx => &self.wolfx,
            ProviderChannel::FanStudio => &self.fanstudio,
            ProviderChannel::JianProject => &self.jian,
        }
    }

    pub fn wolfx(&self) -> &ChannelMetrics {
        &self.wolfx
    }

    pub fn fanstudio(&self) -> &ChannelMetrics {
        &self.fanstudio
    }

    pub fn jian(&self) -> &ChannelMetrics {
        &self.jian
    }

    /// 导出全部渠道的当前状态快照
    pub fn snapshot(&self) -> RuntimeStatusSnapshot {
        RuntimeStatusSnapshot {
            wolfx: self.wolfx.snapshot(),
            fanstudio: self.fanstudio.snapshot(),
            jian: self.jian.snapshot(),
        }
    }
}

impl ChannelMetrics {
    pub fn set_connected(&self, connected: bool) {
        self.connected.store(connected, Ordering::Relaxed);
        if !connected {
            self.active_server
                .store(ACTIVE_SERVER_NONE, Ordering::Relaxed);
        }
    }

    /// 更新当前活跃节点（主服或备服）；断开时传 `None` 清除
    pub fn set_active_server(&self, server: Option<&str>) {
        let code = match server {
            Some("primary") => ACTIVE_SERVER_PRIMARY,
            Some("backup") => ACTIVE_SERVER_BACKUP,
            _ => ACTIVE_SERVER_NONE,
        };
        self.active_server.store(code, Ordering::Relaxed);
    }

    pub fn record_message(&self) {
        self.messages.fetch_add(1, Ordering::Relaxed);
        self.last_message_epoch_ms
            .store(current_epoch_ms(), Ordering::Relaxed);
    }

    pub fn record_reconnect(&self) {
        self.reconnects.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_parse_error(&self) {
        self.parse_errors.fetch_add(1, Ordering::Relaxed);
    }

    pub fn set_queue_depth(&self, depth: usize) {
        self.queue_depth.store(depth, Ordering::Relaxed);
    }

    pub fn record_queue_backpressure(&self) {
        self.queue_backpressure.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_notification(&self, succeeded: bool) {
        if succeeded {
            self.notifications_succeeded.fetch_add(1, Ordering::Relaxed);
        } else {
            self.notifications_failed.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn snapshot(&self) -> ChannelSnapshot {
        let last_message = self.last_message_epoch_ms.load(Ordering::Relaxed);
        let active_server = match self.active_server.load(Ordering::Relaxed) {
            ACTIVE_SERVER_PRIMARY => Some("primary"),
            ACTIVE_SERVER_BACKUP => Some("backup"),
            _ => None,
        };
        ChannelSnapshot {
            connected: self.connected.load(Ordering::Relaxed),
            active_server,
            last_message_epoch_ms: (last_message != 0).then_some(last_message),
            reconnects: self.reconnects.load(Ordering::Relaxed),
            messages: self.messages.load(Ordering::Relaxed),
            parse_errors: self.parse_errors.load(Ordering::Relaxed),
            queue_depth: self.queue_depth.load(Ordering::Relaxed),
            queue_backpressure: self.queue_backpressure.load(Ordering::Relaxed),
            notifications_succeeded: self.notifications_succeeded.load(Ordering::Relaxed),
            notifications_failed: self.notifications_failed.load(Ordering::Relaxed),
        }
    }
}

fn current_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| u64::try_from(duration.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}
