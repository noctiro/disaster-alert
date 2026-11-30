use super::jian_auth::{
    JianAuthConfig, JianAuthError, JianAuthManager, auth_error_description, redact_secrets,
};
use super::jian_protocol::{
    JianErrorFrame, jian_source_category, parse_jian_error_frame, parse_jian_snapshot,
    parse_jian_typhoons, parse_jian_update_value,
};
use crate::config::{Config, JianServerPreference};
use crate::services::{DisasterDispatcher, RuntimeStatus};
use anyhow::{Context, Result};
use futures_util::{SinkExt, StreamExt};
use std::collections::HashMap;
use std::time::{Duration, Instant};
use tokio::sync::watch;
use tokio_tungstenite::{
    connect_async_with_config,
    tungstenite::{
        Error as WsError, Message,
        client::IntoClientRequest,
        http::{HeaderValue, header},
        protocol::{WebSocketConfig, frame::coding::CloseCode},
    },
};
use url::Url;

const MAX_WEBSOCKET_MESSAGE_BYTES: usize = 8 * 1024 * 1024;
const MAX_TYPHOON_RESPONSE_BYTES: usize = 2 * 1024 * 1024;
/// WebSocket 心跳静默超时（Jian Project 约 30s 推一次 heartbeat，超过 90s 判定断链）
const HEARTBEAT_TIMEOUT: Duration = Duration::from_secs(90);
/// 触发连续鉴权失败熔断前的最大快速重试次数（严格低于官方 10 次触发 IP 封禁的阈值）
const MAX_CONSECUTIVE_AUTH_REJECTIONS: u32 = 3;
/// 连续鉴权失败保护性冷却时长
const AUTH_REJECTION_COOLDOWN: Duration = Duration::from_secs(600);
/// 连接并发超限（4005 / 1008）最小退避时长
const CONN_LIMIT_BACKOFF: Duration = Duration::from_secs(30);
/// IP 被临时封禁后的长冷却时长
const IP_BAN_COOLDOWN: Duration = Duration::from_secs(900);

/// Jian Project 主/备节点槽位
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ServerSlot {
    Primary,
    Backup,
}

impl ServerSlot {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Primary => "primary",
            Self::Backup => "backup",
        }
    }

    const fn is_backup(self) -> bool {
        matches!(self, Self::Backup)
    }

    const fn other(self) -> Self {
        match self {
            Self::Primary => Self::Backup,
            Self::Backup => Self::Primary,
        }
    }
}

#[derive(Clone)]
struct JianEndpoint {
    slot: ServerSlot,
    websocket_url: String,
    typhoon_url: Option<String>,
}

/// 单次连接尝试的结果分类，驱动主备切换、退避与防封禁状态机
enum ConnectOutcome {
    /// 收到优雅停机信号
    Shutdown,
    /// 未配置任何有效凭证，静默等待关停（避免无鉴权循环导致 IP 封禁）
    NotConfigured,
    /// 不可恢复的账号或长期令牌错误，停止重试等待人工更新配置
    TerminalStop { code: Option<u32>, message: String },
    /// 建链或读取失败，可立即切换对端节点；若整轮全部失败则按指数退避重试
    FailoverOrRetry {
        healthy_before_disconnect: bool,
        reason: String,
    },
    /// 短期访问令牌被拒（4001/4003/4004），需强制刷新后受控重试
    AccessTokenRejected { code: Option<u32>, reason: String },
    /// 服务端明确限流或 IP 封禁，需进入长退避而非高频切换
    RateLimited { cooldown: Duration, reason: String },
}

/// Jian Project 多源实时数据源：
/// - 支持主备服务器（`api.sismotide.top` / `api.jianproject.cloud`）自动切换
/// - 支持登录密钥兑换、长期 Token 持久化、短期访问令牌按主机自动刷新与到期前预刷新
/// - 并发执行 `/get/typhoon.json` 活跃台风轮询（同样支持主备回退）
#[derive(Clone)]
pub struct JianSource {
    enabled: bool,
    dispatcher: DisasterDispatcher,
    primary: JianEndpoint,
    backup: Option<JianEndpoint>,
    preference: JianServerPreference,
    auth: JianAuthManager,
    typhoon_client: reqwest::Client,
    typhoon_poll_interval: Option<Duration>,
    reconnect_min: Duration,
    reconnect_max: Duration,
    runtime_status: RuntimeStatus,
}

impl JianSource {
    /// 根据全局配置构建 Jian Project 数据源（包含鉴权管理器与台风 HTTP 客户端）
    pub fn new(
        config: &Config,
        dispatcher: DisasterDispatcher,
        runtime_status: RuntimeStatus,
    ) -> Result<Self> {
        let auth = JianAuthManager::new(JianAuthConfig {
            primary_auth_url: config.jian_primary_auth_url.clone(),
            backup_auth_url: config.jian_backup_auth_url.clone(),
            refresh_token: config.jian_refresh_token.clone(),
            login_key: config.jian_login_key.clone(),
            token_store_path: config.jian_token_store_path.clone(),
        })?;
        let typhoon_client = reqwest::Client::builder()
            .user_agent("DisasterAlert/1.0")
            .timeout(Duration::from_secs(15))
            .connect_timeout(Duration::from_secs(5))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .context("failed to build Jian Project typhoon HTTP client")?;
        let primary = JianEndpoint {
            slot: ServerSlot::Primary,
            typhoon_url: derive_typhoon_url(&config.jian_primary_websocket_url),
            websocket_url: config.jian_primary_websocket_url.clone(),
        };
        let backup = config
            .jian_backup_websocket_url
            .as_ref()
            .map(|url| JianEndpoint {
                slot: ServerSlot::Backup,
                typhoon_url: derive_typhoon_url(url),
                websocket_url: url.clone(),
            });
        let typhoon_poll_interval = (config.jian_typhoon_poll_seconds > 0)
            .then(|| Duration::from_secs(config.jian_typhoon_poll_seconds));

        Ok(Self {
            enabled: config.jian_enabled,
            dispatcher,
            primary,
            backup,
            preference: config.jian_server_preference,
            auth,
            typhoon_client,
            typhoon_poll_interval,
            reconnect_min: Duration::from_secs(config.reconnect_min_seconds),
            reconnect_max: Duration::from_secs(config.reconnect_max_seconds),
            runtime_status,
        })
    }

    /// 运行 Jian Project 数据源（并发运行 `/all` WebSocket 主备守护循环与活跃台风 HTTP 轮询）
    pub async fn run(&self, shutdown: watch::Receiver<bool>) -> Result<()> {
        if !self.enabled {
            tracing::info!(event = "jian.disabled", "jian.disabled");
            wait_for_shutdown(shutdown).await;
            return Ok(());
        }

        let ws_shutdown = shutdown.clone();
        let typhoon_shutdown = shutdown;
        let ((), ()) = tokio::join!(
            self.run_websocket_loop(ws_shutdown),
            self.run_typhoon_poll_loop(typhoon_shutdown),
        );
        self.runtime_status.jian().set_connected(false);
        Ok(())
    }

    async fn run_websocket_loop(&self, mut shutdown: watch::Receiver<bool>) {
        let mut delay = self.reconnect_min;
        let mut active_slot = match self.preference {
            JianServerPreference::BackupFirst if self.backup.is_some() => ServerSlot::Backup,
            _ => ServerSlot::Primary,
        };
        let mut force_refresh = false;
        let mut consecutive_auth_rejections: u32 = 0;

        loop {
            if *shutdown.borrow() {
                break;
            }
            let candidates = plan_round_slots(active_slot, self.preference, self.backup.is_some());
            let mut round_sleep = delay;
            let mut round_had_healthy_session = false;
            let mut should_double_delay = true;

            for (attempt_index, slot) in candidates.iter().copied().enumerate() {
                if *shutdown.borrow() {
                    self.runtime_status.jian().set_connected(false);
                    return;
                }
                let endpoint = self.endpoint_for(slot);
                let outcome = self
                    .connect_once(endpoint, force_refresh, &mut shutdown)
                    .await;
                self.runtime_status.jian().set_connected(false);

                match outcome {
                    ConnectOutcome::Shutdown => return,
                    ConnectOutcome::NotConfigured => {
                        tracing::warn!(
                            event = "jian.auth.not_configured",
                            auth_portal = %self.auth.auth_base_for_backup(false),
                            "未配置 JIAN_REFRESH_TOKEN 或 JIAN_LOGIN_KEY，且本地无已持久化长期 Token；Jian Project WebSocket 已暂停（避免无鉴权循环触发 IP 封禁），请前往 https://auth.sismotide.top/ 申请登录密钥后配置"
                        );
                        wait_for_shutdown(shutdown).await;
                        return;
                    }
                    ConnectOutcome::TerminalStop { code, message } => {
                        tracing::error!(
                            event = "jian.auth.terminal_stopped",
                            code = ?code,
                            error = %message,
                            "Jian Project 鉴权凭证已失效或受限，已停止自动重连以防触发 IP 封禁，请更新 JIAN_REFRESH_TOKEN / JIAN_LOGIN_KEY 后重启服务"
                        );
                        wait_for_shutdown(shutdown).await;
                        return;
                    }
                    ConnectOutcome::AccessTokenRejected { code, reason } => {
                        self.auth.invalidate_access_token().await;
                        self.runtime_status.jian().record_reconnect();
                        consecutive_auth_rejections = consecutive_auth_rejections.saturating_add(1);
                        force_refresh = true;
                        tracing::warn!(
                            event = "jian.auth.access_rejected",
                            server = slot.as_str(),
                            code = ?code,
                            consecutive = consecutive_auth_rejections,
                            reason = %reason,
                            "jian.auth.access_rejected"
                        );
                        if consecutive_auth_rejections >= MAX_CONSECUTIVE_AUTH_REJECTIONS {
                            tracing::error!(
                                event = "jian.auth.cooldown_triggered",
                                cooldown_seconds = AUTH_REJECTION_COOLDOWN.as_secs(),
                                "Jian Project 连续多次鉴权被拒，进入保护性长冷却以避免触发 10 次无鉴权 IP 封禁"
                            );
                            round_sleep = AUTH_REJECTION_COOLDOWN;
                            consecutive_auth_rejections = 0;
                        } else {
                            round_sleep = delay.max(Duration::from_secs(5));
                        }
                        break;
                    }
                    ConnectOutcome::RateLimited { cooldown, reason } => {
                        self.runtime_status.jian().record_reconnect();
                        tracing::warn!(
                            event = "jian.websocket.rate_limited",
                            server = slot.as_str(),
                            cooldown_seconds = cooldown.as_secs(),
                            reason = %reason,
                            "jian.websocket.rate_limited"
                        );
                        round_sleep = cooldown.max(delay);
                        should_double_delay = false;
                        break;
                    }
                    ConnectOutcome::FailoverOrRetry {
                        healthy_before_disconnect,
                        reason,
                    } => {
                        self.runtime_status.jian().record_reconnect();
                        force_refresh = false;
                        if healthy_before_disconnect {
                            round_had_healthy_session = true;
                            consecutive_auth_rejections = 0;
                            delay = self.reconnect_min;
                            round_sleep = self.reconnect_min;
                            should_double_delay = false;
                            // 在自动模式下，原活跃节点异常断开时优先切往对端节点，尽快恢复订阅流
                            if self.preference == JianServerPreference::Auto
                                && self.backup.is_some()
                            {
                                active_slot = slot.other();
                            }
                            tracing::warn!(
                                event = "jian.websocket.disconnected",
                                server = slot.as_str(),
                                next_server = active_slot.as_str(),
                                reason = %reason,
                                "jian.websocket.disconnected"
                            );
                            break;
                        }

                        let has_more_candidates = attempt_index + 1 < candidates.len();
                        tracing::error!(
                            event = "jian.websocket.error",
                            server = slot.as_str(),
                            will_failover = has_more_candidates,
                            error = %reason,
                            "jian.websocket.error"
                        );
                        if self.preference == JianServerPreference::Auto && self.backup.is_some() {
                            active_slot = slot.other();
                        }
                    }
                }
            }

            if !round_had_healthy_session && should_double_delay {
                delay = delay.saturating_mul(2).min(self.reconnect_max);
            }

            if sleep_or_shutdown(&mut shutdown, round_sleep).await {
                break;
            }
        }
    }

    async fn connect_once(
        &self,
        endpoint: &JianEndpoint,
        force_refresh: bool,
        shutdown: &mut watch::Receiver<bool>,
    ) -> ConnectOutcome {
        let auth_base = self.auth.auth_base_for_backup(endpoint.slot.is_backup());
        let access_token = match self.auth.get_access_token(auth_base, force_refresh).await {
            Ok(token) => token,
            Err(JianAuthError::NotConfigured) => return ConnectOutcome::NotConfigured,
            Err(JianAuthError::Terminal { code, message }) => {
                return ConnectOutcome::TerminalStop { code, message };
            }
            Err(JianAuthError::Transient(message)) => {
                return ConnectOutcome::FailoverOrRetry {
                    healthy_before_disconnect: false,
                    reason: message,
                };
            }
        };

        let request = match build_ws_request(&endpoint.websocket_url, &access_token.token) {
            Ok(request) => request,
            Err(error) => {
                return ConnectOutcome::FailoverOrRetry {
                    healthy_before_disconnect: false,
                    reason: redact_secrets(&format!("{error:#}")),
                };
            }
        };

        let connect = tokio::time::timeout(
            Duration::from_secs(10),
            connect_async_with_config(
                request,
                Some(
                    WebSocketConfig::default()
                        .max_message_size(Some(MAX_WEBSOCKET_MESSAGE_BYTES))
                        .max_frame_size(Some(MAX_WEBSOCKET_MESSAGE_BYTES)),
                ),
                false,
            ),
        );
        let socket = tokio::select! {
            biased;
            result = shutdown.changed() => {
                if result.is_err() || *shutdown.borrow() {
                    return ConnectOutcome::Shutdown;
                }
                return ConnectOutcome::FailoverOrRetry {
                    healthy_before_disconnect: false,
                    reason: "shutdown watch updated during connect".to_string(),
                };
            }
            result = connect => match result {
                Ok(Ok((socket, _response))) => socket,
                Ok(Err(ws_error)) => return classify_ws_connect_error(ws_error),
                Err(elapsed) => {
                    return ConnectOutcome::FailoverOrRetry {
                        healthy_before_disconnect: false,
                        reason: format!("Jian Project WebSocket connection timed out: {elapsed}"),
                    };
                }
            },
        };

        self.runtime_status.jian().set_connected(true);
        self.runtime_status
            .jian()
            .set_active_server(Some(endpoint.slot.as_str()));
        tracing::info!(
            event = "jian.connected",
            server = endpoint.slot.as_str(),
            websocket_url = %endpoint.websocket_url,
            "jian.connected"
        );

        let (mut write, mut read) = socket.split();
        let mut source_md5 = HashMap::new();
        let mut healthy_frame_seen = false;
        let refresh_sleep = tokio::time::sleep(access_token.next_refresh_delay(Instant::now()));
        tokio::pin!(refresh_sleep);

        loop {
            if *shutdown.borrow() {
                return ConnectOutcome::Shutdown;
            }
            let message = tokio::select! {
                biased;
                result = shutdown.changed() => {
                    if result.is_err() || *shutdown.borrow() {
                        return ConnectOutcome::Shutdown;
                    }
                    continue;
                }
                () = &mut refresh_sleep => {
                    match self.auth.get_access_token(auth_base, true).await {
                        Ok(fresh) => {
                            let next_delay = fresh.next_refresh_delay(Instant::now());
                            refresh_sleep
                                .as_mut()
                                .reset(tokio::time::Instant::now() + next_delay);
                        }
                        Err(JianAuthError::Terminal { code, message }) => {
                            tracing::error!(
                                event = "jian.auth.proactive_refresh_terminal",
                                server = endpoint.slot.as_str(),
                                code = ?code,
                                error = %message,
                                "Jian Project 长期 Token 已失效，后续断线将无法自动重连，请尽快更换凭证"
                            );
                            refresh_sleep
                                .as_mut()
                                .reset(tokio::time::Instant::now() + AUTH_REJECTION_COOLDOWN);
                        }
                        Err(error) => {
                            tracing::warn!(
                                event = "jian.auth.proactive_refresh_failed",
                                server = endpoint.slot.as_str(),
                                error = %error,
                                "jian.auth.proactive_refresh_failed"
                            );
                            refresh_sleep
                                .as_mut()
                                .reset(tokio::time::Instant::now() + Duration::from_secs(60));
                        }
                    }
                    continue;
                }
                result = tokio::time::timeout(HEARTBEAT_TIMEOUT, read.next()) => match result {
                    Ok(message) => message,
                    Err(elapsed) => {
                        return ConnectOutcome::FailoverOrRetry {
                            healthy_before_disconnect: healthy_frame_seen,
                            reason: format!("Jian Project heartbeat timed out: {elapsed}"),
                        };
                    }
                },
            };

            let Some(message) = message else {
                return ConnectOutcome::FailoverOrRetry {
                    healthy_before_disconnect: healthy_frame_seen,
                    reason: "Jian Project WebSocket stream ended".to_string(),
                };
            };

            match message {
                Ok(Message::Text(text)) => {
                    self.runtime_status.jian().record_message();
                    let envelope: serde_json::Value = match serde_json::from_str(&text) {
                        Ok(value) => value,
                        Err(error) => {
                            self.runtime_status.jian().record_parse_error();
                            tracing::warn!(
                                event = "jian.invalid_json",
                                server = endpoint.slot.as_str(),
                                error = ?error,
                                "jian.invalid_json"
                            );
                            continue;
                        }
                    };

                    if let Some(error_frame) = parse_jian_error_frame(&envelope) {
                        return classify_error_frame(error_frame);
                    }

                    healthy_frame_seen = true;
                    match envelope.get("type").and_then(serde_json::Value::as_str) {
                        Some("heartbeat") => {
                            let send = tokio::time::timeout(
                                Duration::from_secs(10),
                                write.send(Message::Text("ping".into())),
                            );
                            tokio::select! {
                                biased;
                                result = shutdown.changed() => {
                                    if result.is_err() || *shutdown.borrow() {
                                        return ConnectOutcome::Shutdown;
                                    }
                                }
                                result = send => match result {
                                    Ok(Ok(())) => {}
                                    Ok(Err(error)) => {
                                        return ConnectOutcome::FailoverOrRetry {
                                            healthy_before_disconnect: true,
                                            reason: redact_secrets(&format!(
                                                "Jian Project heartbeat ping failed: {error}"
                                            )),
                                        };
                                    }
                                    Err(elapsed) => {
                                        return ConnectOutcome::FailoverOrRetry {
                                            healthy_before_disconnect: true,
                                            reason: format!(
                                                "Jian Project heartbeat ping timed out: {elapsed}"
                                            ),
                                        };
                                    }
                                }
                            }
                        }
                        Some("pong") => {}
                        Some(kind) if kind.ends_with("list_response") => {}
                        Some("all") => {
                            self.submit_snapshot(&envelope, &mut source_md5).await;
                        }
                        Some(source) if jian_source_category(source).is_some() => {
                            if !is_new_update(source, &envelope, &source_md5) {
                                continue;
                            }
                            match parse_jian_update_value(&envelope) {
                                Ok(events) => {
                                    if !self.dispatcher.submit_nonblocking_batch(events).await {
                                        tracing::warn!(
                                            event = "jian.ingress_backpressure",
                                            source,
                                            "jian.ingress_backpressure"
                                        );
                                        continue;
                                    }
                                    commit_update_revision(source, &envelope, &mut source_md5);
                                }
                                Err(error) => {
                                    self.runtime_status.jian().record_parse_error();
                                    tracing::warn!(
                                        event = "jian.update_parse_failed",
                                        source,
                                        error = ?error,
                                        "jian.update_parse_failed"
                                    );
                                }
                            }
                        }
                        _ => {}
                    }
                }
                Ok(Message::Ping(payload)) => {
                    let _sent = tokio::time::timeout(
                        Duration::from_secs(5),
                        write.send(Message::Pong(payload)),
                    )
                    .await;
                }
                Ok(Message::Close(frame)) => {
                    if let Some(close_frame) = frame {
                        let reason = redact_secrets(close_frame.reason.as_ref());
                        if close_frame.code == CloseCode::Policy && !healthy_frame_seen {
                            return ConnectOutcome::RateLimited {
                                cooldown: CONN_LIMIT_BACKOFF,
                                reason: format!("WebSocket policy close (1008): {reason}"),
                            };
                        }
                        return ConnectOutcome::FailoverOrRetry {
                            healthy_before_disconnect: healthy_frame_seen,
                            reason: format!("WebSocket closed ({:?}): {reason}", close_frame.code),
                        };
                    }
                    return ConnectOutcome::FailoverOrRetry {
                        healthy_before_disconnect: healthy_frame_seen,
                        reason: "WebSocket closed by server".to_string(),
                    };
                }
                Ok(_) => {}
                Err(error) => {
                    return ConnectOutcome::FailoverOrRetry {
                        healthy_before_disconnect: healthy_frame_seen,
                        reason: redact_secrets(&format!("Jian Project read error: {error}")),
                    };
                }
            }
        }
    }

    async fn submit_snapshot(
        &self,
        envelope: &serde_json::Value,
        source_md5: &mut HashMap<String, String>,
    ) {
        for (source, parsed) in parse_jian_snapshot(envelope) {
            match parsed {
                Ok(batch) => {
                    let accepted = self.dispatcher.submit_snapshot_batch(batch.events).await;
                    if accepted && let Some(md5) = batch.md5 {
                        source_md5.insert(batch.source, md5);
                    } else if !accepted {
                        tracing::warn!(
                            event = "jian.snapshot_backpressure",
                            source,
                            "jian.snapshot_backpressure"
                        );
                    }
                }
                Err(error) => {
                    self.runtime_status.jian().record_parse_error();
                    tracing::warn!(
                        event = "jian.snapshot_parse_failed",
                        source,
                        error = ?error,
                        "jian.snapshot_parse_failed"
                    );
                }
            }
        }
    }

    /// 独立轮询 Jian Project 实时台风 GET 接口（`/get/typhoon.json`），支持主备回退与增量去重
    async fn run_typhoon_poll_loop(&self, mut shutdown: watch::Receiver<bool>) {
        let Some(interval) = self.typhoon_poll_interval else {
            return;
        };
        let mut last_revisions = HashMap::<String, String>::new();
        let mut is_initial = true;

        loop {
            if *shutdown.borrow() {
                break;
            }
            match self.fetch_typhoons_with_failover().await {
                Ok(events) => {
                    let mut active_ids = HashMap::with_capacity(events.len());
                    let mut changed = Vec::new();
                    for event in events {
                        let unchanged = last_revisions
                            .get(&event.event_id)
                            .is_some_and(|revision| revision == &event.revision);
                        active_ids.insert(event.event_id.clone(), event.revision.clone());
                        if !unchanged {
                            changed.push(event);
                        }
                    }
                    if !changed.is_empty() {
                        let accepted = if is_initial {
                            self.dispatcher.submit_snapshot_batch(changed).await
                        } else {
                            self.dispatcher.submit_nonblocking_batch(changed).await
                        };
                        if accepted {
                            last_revisions = active_ids;
                            is_initial = false;
                        } else {
                            tracing::warn!(
                                event = "jian.typhoon.ingress_backpressure",
                                "jian.typhoon.ingress_backpressure"
                            );
                        }
                    } else {
                        last_revisions = active_ids;
                        is_initial = false;
                    }
                }
                Err(error) => {
                    tracing::warn!(
                        event = "jian.typhoon.poll_failed",
                        error = %redact_secrets(&format!("{error:#}")),
                        "jian.typhoon.poll_failed"
                    );
                }
            }

            if sleep_or_shutdown(&mut shutdown, interval).await {
                break;
            }
        }
    }

    async fn fetch_typhoons_with_failover(&self) -> Result<Vec<crate::models::DisasterEvent>> {
        let preferred_start = match self.preference {
            JianServerPreference::BackupFirst if self.backup.is_some() => ServerSlot::Backup,
            _ => ServerSlot::Primary,
        };
        let slots = plan_round_slots(preferred_start, self.preference, self.backup.is_some());
        let mut last_error = None;

        for slot in slots {
            let endpoint = self.endpoint_for(slot);
            let Some(url) = endpoint.typhoon_url.as_deref() else {
                continue;
            };
            match self.fetch_typhoons_once(url).await {
                Ok(events) => return Ok(events),
                Err(error) => {
                    tracing::warn!(
                        event = "jian.typhoon.endpoint_failed",
                        server = slot.as_str(),
                        error = %redact_secrets(&format!("{error:#}")),
                        "jian.typhoon.endpoint_failed"
                    );
                    last_error = Some(error);
                }
            }
        }

        Err(last_error.unwrap_or_else(|| anyhow::anyhow!("no Jian Project typhoon URL available")))
    }

    async fn fetch_typhoons_once(&self, url: &str) -> Result<Vec<crate::models::DisasterEvent>> {
        let response = self
            .typhoon_client
            .get(url)
            .send()
            .await
            .with_context(|| format!("failed to request {url}"))?;
        let status = response.status();
        if !status.is_success() {
            anyhow::bail!("typhoon endpoint {url} returned HTTP {}", status.as_u16());
        }
        let body = read_limited_typhoon_body(response).await?;
        let payload: serde_json::Value =
            serde_json::from_str(&body).context("failed to parse Jian typhoon JSON")?;
        parse_jian_typhoons(&payload)
    }

    fn endpoint_for(&self, slot: ServerSlot) -> &JianEndpoint {
        match slot {
            ServerSlot::Primary => &self.primary,
            ServerSlot::Backup => self.backup.as_ref().unwrap_or(&self.primary),
        }
    }
}

/// 根据当前主备偏好计算本轮连接尝试顺序
fn plan_round_slots(
    active_slot: ServerSlot,
    preference: JianServerPreference,
    has_backup: bool,
) -> Vec<ServerSlot> {
    if !has_backup {
        return vec![ServerSlot::Primary];
    }
    match preference {
        JianServerPreference::PrimaryFirst => vec![ServerSlot::Primary, ServerSlot::Backup],
        JianServerPreference::BackupFirst => vec![ServerSlot::Backup, ServerSlot::Primary],
        JianServerPreference::Auto => vec![active_slot, active_slot.other()],
    }
}

/// 构造携带 `X-API-Key` 与 `Authorization: Bearer` 握手头的 WebSocket 请求，避免把令牌拼入 URL 查询串
fn build_ws_request(
    websocket_url: &str,
    access_token: &str,
) -> Result<tokio_tungstenite::tungstenite::handshake::client::Request> {
    let mut request = websocket_url
        .into_client_request()
        .context("failed to build Jian Project WebSocket request")?;
    let headers = request.headers_mut();
    headers.insert(
        "X-API-Key",
        HeaderValue::from_str(access_token).context("invalid Jian Project X-API-Key header")?,
    );
    headers.insert(
        header::AUTHORIZATION,
        HeaderValue::from_str(&format!("Bearer {access_token}"))
            .context("invalid Jian Project Authorization header")?,
    );
    headers.insert(
        header::USER_AGENT,
        HeaderValue::from_static("DisasterAlert/1.0"),
    );
    Ok(request)
}

/// 根据 Jian Project WebSocket 地址推导同源实时台风 HTTP 地址（`wss->https`、`ws->http`）
fn derive_typhoon_url(ws_url: &str) -> Option<String> {
    let mut parsed = Url::parse(ws_url).ok()?;
    let scheme = match parsed.scheme() {
        "wss" => "https",
        "ws" => "http",
        _ => return None,
    };
    parsed.set_scheme(scheme).ok()?;
    parsed.set_path("/get/typhoon.json");
    parsed.set_query(None);
    parsed.set_fragment(None);
    Some(parsed.into())
}

fn classify_ws_connect_error(error: WsError) -> ConnectOutcome {
    if let WsError::Http(response) = error {
        let status = response.status().as_u16();
        if let Some(body) = response.body()
            && let Ok(json) = serde_json::from_slice::<serde_json::Value>(body)
            && let Some(frame) = parse_jian_error_frame(&json)
        {
            return classify_error_frame(frame);
        }
        return ConnectOutcome::FailoverOrRetry {
            healthy_before_disconnect: false,
            reason: format!("Jian Project WebSocket handshake rejected with HTTP {status}"),
        };
    }
    ConnectOutcome::FailoverOrRetry {
        healthy_before_disconnect: false,
        reason: redact_secrets(&format!("Jian Project WebSocket connect failed: {error}")),
    }
}

fn classify_error_frame(frame: JianErrorFrame) -> ConnectOutcome {
    let raw_message = frame
        .message
        .as_deref()
        .or(frame.error.as_deref())
        .unwrap_or("unknown Jian Project error");
    let description = frame
        .code
        .and_then(auth_error_description)
        .unwrap_or(raw_message);
    let safe_reason = redact_secrets(description);

    if matches!(frame.code, Some(4002 | 4006 | 4101 | 4102 | 4201 | 4202)) {
        return ConnectOutcome::TerminalStop {
            code: frame.code,
            message: safe_reason,
        };
    }
    if matches!(frame.code, Some(4001 | 4003 | 4004)) {
        return ConnectOutcome::AccessTokenRejected {
            code: frame.code,
            reason: safe_reason,
        };
    }
    let lower_msg = raw_message.to_ascii_lowercase();
    if raw_message.contains("封禁")
        || lower_msg.contains("ip_banned")
        || lower_msg.contains("banned")
    {
        return ConnectOutcome::RateLimited {
            cooldown: IP_BAN_COOLDOWN,
            reason: safe_reason,
        };
    }
    if frame.code == Some(4005)
        || raw_message.contains("连接限制")
        || lower_msg.contains("conn_limit")
    {
        return ConnectOutcome::RateLimited {
            cooldown: CONN_LIMIT_BACKOFF,
            reason: safe_reason,
        };
    }
    ConnectOutcome::FailoverOrRetry {
        healthy_before_disconnect: false,
        reason: safe_reason,
    }
}

fn is_new_update(
    source: &str,
    envelope: &serde_json::Value,
    source_md5: &HashMap<String, String>,
) -> bool {
    let md5 = envelope
        .get("md5")
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default();
    if !md5.is_empty() && source_md5.get(source).is_some_and(|current| current == md5) {
        return false;
    }
    true
}

fn commit_update_revision(
    source: &str,
    envelope: &serde_json::Value,
    source_md5: &mut HashMap<String, String>,
) {
    if let Some(md5) = envelope.get("md5").and_then(serde_json::Value::as_str)
        && !source.is_empty()
        && !md5.is_empty()
    {
        source_md5.insert(source.to_string(), md5.to_string());
    }
}

async fn read_limited_typhoon_body(mut response: reqwest::Response) -> Result<String> {
    if response
        .content_length()
        .is_some_and(|len| len > MAX_TYPHOON_RESPONSE_BYTES as u64)
    {
        anyhow::bail!("Jian typhoon response exceeded size limit");
    }
    let mut buffer = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .context("failed to read Jian typhoon response chunk")?
    {
        if buffer.len().saturating_add(chunk.len()) > MAX_TYPHOON_RESPONSE_BYTES {
            anyhow::bail!("Jian typhoon response exceeded size limit");
        }
        buffer.extend_from_slice(&chunk);
    }
    Ok(String::from_utf8_lossy(&buffer).into_owned())
}

async fn wait_for_shutdown(mut shutdown: watch::Receiver<bool>) {
    while !*shutdown.borrow() {
        if shutdown.changed().await.is_err() {
            break;
        }
    }
}

/// 休眠指定时长，若期间收到关停信号则立即返回 `true`
async fn sleep_or_shutdown(shutdown: &mut watch::Receiver<bool>, duration: Duration) -> bool {
    tokio::select! {
        biased;
        result = shutdown.changed() => result.is_err() || *shutdown.borrow(),
        () = tokio::time::sleep(duration) => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::JianServerPreference;

    #[test]
    fn plans_failover_order_for_every_preference() {
        assert_eq!(
            plan_round_slots(ServerSlot::Primary, JianServerPreference::Auto, true),
            vec![ServerSlot::Primary, ServerSlot::Backup]
        );
        assert_eq!(
            plan_round_slots(ServerSlot::Backup, JianServerPreference::Auto, true),
            vec![ServerSlot::Backup, ServerSlot::Primary]
        );
        assert_eq!(
            plan_round_slots(ServerSlot::Backup, JianServerPreference::PrimaryFirst, true),
            vec![ServerSlot::Primary, ServerSlot::Backup]
        );
        assert_eq!(
            plan_round_slots(ServerSlot::Primary, JianServerPreference::BackupFirst, true),
            vec![ServerSlot::Backup, ServerSlot::Primary]
        );
        assert_eq!(
            plan_round_slots(ServerSlot::Primary, JianServerPreference::Auto, false),
            vec![ServerSlot::Primary]
        );
    }

    #[test]
    fn derives_typhoon_http_url_from_websocket_endpoint() {
        assert_eq!(
            derive_typhoon_url("wss://api.sismotide.top/all").as_deref(),
            Some("https://api.sismotide.top/get/typhoon.json")
        );
        assert_eq!(
            derive_typhoon_url("wss://api.jianproject.cloud/all").as_deref(),
            Some("https://api.jianproject.cloud/get/typhoon.json")
        );
        assert_eq!(
            derive_typhoon_url("ws://127.0.0.1:8080/all").as_deref(),
            Some("http://127.0.0.1:8080/get/typhoon.json")
        );
    }

    #[test]
    fn classifies_auth_and_rate_limit_error_frames_safely() {
        assert!(matches!(
            classify_error_frame(JianErrorFrame {
                code: Some(4004),
                error: Some("expired_access_token".to_string()),
                message: None,
            }),
            ConnectOutcome::AccessTokenRejected {
                code: Some(4004),
                ..
            }
        ));
        assert!(matches!(
            classify_error_frame(JianErrorFrame {
                code: Some(4006),
                error: Some("account_banned".to_string()),
                message: None,
            }),
            ConnectOutcome::TerminalStop {
                code: Some(4006),
                ..
            }
        ));
        assert!(matches!(
            classify_error_frame(JianErrorFrame {
                code: Some(4005),
                error: Some("conn_limit".to_string()),
                message: None,
            }),
            ConnectOutcome::RateLimited { cooldown, .. } if cooldown == CONN_LIMIT_BACKOFF
        ));
        assert!(matches!(
            classify_error_frame(JianErrorFrame {
                code: None,
                error: None,
                message: Some("您的IP已被封禁，请联系管理员进行处理".to_string()),
            }),
            ConnectOutcome::RateLimited { cooldown, .. } if cooldown == IP_BAN_COOLDOWN
        ));
    }

    #[test]
    fn suppresses_only_identical_md5_for_same_source() {
        let mut revisions = HashMap::new();
        let first = serde_json::json!({"type":"cenc","md5":"a"});
        let duplicate = serde_json::json!({"type":"cenc","md5":"a"});
        let next = serde_json::json!({"type":"cenc","md5":"b"});
        assert!(is_new_update("cenc", &first, &revisions));
        commit_update_revision("cenc", &first, &mut revisions);
        assert!(!is_new_update("cenc", &duplicate, &revisions));
        assert!(is_new_update("cenc", &next, &revisions));
    }

    #[tokio::test]
    async fn fails_over_to_backup_auth_and_websocket_with_header_token() -> anyhow::Result<()> {
        use crate::db::Database;
        use crate::services::{BarkNotifier, BarkPushConfig, EventAggregator};
        use axum::{Router, http::HeaderMap, routing::post};
        use std::sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        };
        use tokio_tungstenite::tungstenite::handshake::server::{ErrorResponse, Request, Response};

        // 1. 申请一个随即释放的端口模拟不可达主服
        let dead_primary_port = {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
            listener.local_addr()?.port()
        };

        // 2. 启动备服模拟鉴权服务（仅接受 rt_failover_test，签发 at_backup_token）
        async fn backup_access(headers: HeaderMap) -> axum::Json<serde_json::Value> {
            let auth = headers
                .get(reqwest::header::AUTHORIZATION)
                .and_then(|value| value.to_str().ok())
                .unwrap_or_default();
            if auth == "Bearer rt_failover_test" {
                axum::Json(serde_json::json!({
                    "ok": true,
                    "token": "at_backup_token",
                    "expires_after_sec": 3600,
                    "max_connections": 3
                }))
            } else {
                axum::Json(serde_json::json!({
                    "ok": false,
                    "code": 4201,
                    "error": "invalid_refresh_token"
                }))
            }
        }
        let auth_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let auth_addr = auth_listener.local_addr()?;
        let auth_server = tokio::spawn(async move {
            let app = Router::new().route("/api/access", post(backup_access));
            let _result = axum::serve(auth_listener, app).await;
        });

        // 3. 启动备服模拟 WebSocket 节点，校验握手头携带 X-API-Key 与 Authorization
        let header_verified = Arc::new(AtomicBool::new(false));
        let ws_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let ws_addr = ws_listener.local_addr()?;
        let header_flag = Arc::clone(&header_verified);
        let ws_server = tokio::spawn(async move {
            if let Ok((stream, _peer)) = ws_listener.accept().await {
                #[expect(
                    clippy::result_large_err,
                    reason = "tokio-tungstenite accept_hdr_async callback requires tungstenite ErrorResponse"
                )]
                let callback =
                    move |request: &Request,
                          response: Response|
                          -> std::result::Result<Response, ErrorResponse> {
                        let api_key = request
                            .headers()
                            .get("X-API-Key")
                            .and_then(|value| value.to_str().ok());
                        let bearer = request
                            .headers()
                            .get("Authorization")
                            .and_then(|value| value.to_str().ok());
                        if api_key == Some("at_backup_token")
                            && bearer == Some("Bearer at_backup_token")
                        {
                            header_flag.store(true, Ordering::SeqCst);
                        }
                        Ok(response)
                    };
                if let Ok(mut ws) = tokio_tungstenite::accept_hdr_async(stream, callback).await {
                    let _sent = ws
                        .send(Message::Text(
                            r#"{"type":"all","source：cenc":{"Data":{"id":"c1","originTime":1787116941000,"latitude":37.84,"longitude":95.62,"depth":10.0,"magnitude":3.7,"placeName":"青海海西州"},"md5":"m1"}}"#.into(),
                        ))
                        .await;
                    let _sent = ws
                        .send(Message::Text(
                            r#"{"type":"heartbeat","ver":"2.0.0","id":"hb1","timestamp":1787116950000}"#.into(),
                        ))
                        .await;
                    // 读取客户端 ping 回复后保持连接直至测试触发关闭
                    let _ping = tokio::time::timeout(Duration::from_secs(2), ws.next()).await;
                    tokio::time::sleep(Duration::from_secs(5)).await;
                }
            }
        });

        // 4. 构造隔离的测试配置与 JianSource，验证主服不可达时自动切备服
        let temp_dir = std::env::temp_dir().join(format!(
            "disaster-alert-jian-failover-test-{}",
            std::process::id()
        ));
        let db_path = temp_dir.join("db");
        let db = Database::open(&db_path)?;
        let runtime_status = RuntimeStatus::default();
        let config = Config {
            server_host: "127.0.0.1".to_string(),
            server_port: 30010,
            shutdown_timeout_seconds: 5,
            allowed_origins: Vec::new(),
            db_path: db_path.to_string_lossy().into_owned(),
            bark_url_allowlist: vec!["https://api.day.app".to_string()],
            bark_sound: None,
            bark_volume: 10,
            bark_group: "灾害预警".to_string(),
            bark_call: false,
            bark_icon_url: None,
            wolfx_websocket_url: "wss://ws-api.wolfx.jp/all_eew".to_string(),
            fanstudio_enabled: false,
            fanstudio_websocket_url: "wss://ws.fanstudio.tech/all".to_string(),
            jian_enabled: true,
            jian_primary_websocket_url: format!("ws://127.0.0.1:{dead_primary_port}/all"),
            jian_backup_websocket_url: Some(format!("ws://{ws_addr}/all")),
            jian_server_preference: JianServerPreference::Auto,
            jian_primary_auth_url: format!("http://127.0.0.1:{dead_primary_port}"),
            jian_backup_auth_url: format!("http://{auth_addr}"),
            jian_refresh_token: Some("rt_failover_test".to_string()),
            jian_login_key: None,
            jian_token_store_path: temp_dir.join("token.json"),
            jian_typhoon_poll_seconds: 0,
            reconnect_min_seconds: 1,
            reconnect_max_seconds: 5,
            push_updates: false,
            update_min_report_gap: 1,
            ignore_training: true,
            ignore_cancel: false,
            p_wave_km_s: 6.0,
            s_wave_km_s: 3.5,
            stale_origin_seconds: 600,
            dedup_keep_minutes: 120,
            max_concurrent_notifications: 10,
            http_pool_size: 10,
            reverse_geocoding_enabled: false,
            reverse_geocoding_url: "https://nominatim.openstreetmap.org/reverse".to_string(),
        };
        let notifier = BarkNotifier::new(
            config.bark_url_allowlist.clone(),
            config.http_pool_size,
            config.max_concurrent_notifications,
            db.subscriptions(),
            BarkPushConfig {
                sound: None,
                volume: 10,
                group: "灾害预警".to_string(),
                call: false,
                icon_url: None,
            },
        )?;
        let dispatcher = DisasterDispatcher::new(
            db,
            &config,
            notifier,
            EventAggregator::new(Duration::from_secs(60)),
            runtime_status.clone(),
        );
        let jian = JianSource::new(&config, dispatcher, runtime_status.clone())?;
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let runner = tokio::spawn(async move { jian.run(shutdown_rx).await });

        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            let snapshot = runtime_status.snapshot();
            if snapshot.jian.connected
                && snapshot.jian.active_server == Some("backup")
                && snapshot.jian.messages >= 2
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        let snapshot = runtime_status.snapshot();
        anyhow::ensure!(
            snapshot.jian.connected,
            "expected JianSource to fail over and connect to backup"
        );
        anyhow::ensure!(
            snapshot.jian.active_server == Some("backup"),
            "expected active_server=backup, got {:?}",
            snapshot.jian.active_server
        );
        anyhow::ensure!(snapshot.jian.messages >= 2);
        anyhow::ensure!(snapshot.jian.parse_errors == 0);
        anyhow::ensure!(
            header_verified.load(Ordering::SeqCst),
            "backup WebSocket must receive X-API-Key and Authorization Bearer headers"
        );

        let _sent = shutdown_tx.send(true);
        let run_result = tokio::time::timeout(Duration::from_secs(3), runner).await??;
        anyhow::ensure!(run_result.is_ok());

        ws_server.abort();
        auth_server.abort();
        let _removed = std::fs::remove_dir_all(&temp_dir);
        Ok(())
    }

    #[tokio::test]
    async fn typhoon_polling_fails_over_from_primary_to_backup() -> anyhow::Result<()> {
        use crate::db::Database;
        use crate::services::{BarkNotifier, BarkPushConfig, EventAggregator};
        use axum::{Router, routing::get};

        let dead_primary_port = {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
            listener.local_addr()?.port()
        };

        async fn backup_typhoon() -> axum::Json<serde_json::Value> {
            axum::Json(serde_json::json!([{
                "id": "202625",
                "name": "杜鹃",
                "latitude": 24.5,
                "longitude": 124.0,
                "power": 12,
                "type": "台风",
                "radius7": "350|280|260|300",
                "updateTime": "2026-09-22 08:00:00"
            }]))
        }
        let http_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let http_addr = http_listener.local_addr()?;
        let http_server = tokio::spawn(async move {
            let app = Router::new().route("/get/typhoon.json", get(backup_typhoon));
            let _result = axum::serve(http_listener, app).await;
        });

        let temp_dir = std::env::temp_dir().join(format!(
            "disaster-alert-jian-typhoon-test-{}",
            std::process::id()
        ));
        let db_path = temp_dir.join("db");
        let db = Database::open(&db_path)?;
        let runtime_status = RuntimeStatus::default();
        let config = Config {
            server_host: "127.0.0.1".to_string(),
            server_port: 30010,
            shutdown_timeout_seconds: 5,
            allowed_origins: Vec::new(),
            db_path: db_path.to_string_lossy().into_owned(),
            bark_url_allowlist: vec!["https://api.day.app".to_string()],
            bark_sound: None,
            bark_volume: 10,
            bark_group: "灾害预警".to_string(),
            bark_call: false,
            bark_icon_url: None,
            wolfx_websocket_url: "wss://ws-api.wolfx.jp/all_eew".to_string(),
            fanstudio_enabled: false,
            fanstudio_websocket_url: "wss://ws.fanstudio.tech/all".to_string(),
            jian_enabled: true,
            jian_primary_websocket_url: format!("ws://127.0.0.1:{dead_primary_port}/all"),
            jian_backup_websocket_url: Some(format!("ws://{http_addr}/all")),
            jian_server_preference: JianServerPreference::PrimaryFirst,
            jian_primary_auth_url: "http://127.0.0.1:1".to_string(),
            jian_backup_auth_url: "http://127.0.0.1:1".to_string(),
            jian_refresh_token: None,
            jian_login_key: None,
            jian_token_store_path: temp_dir.join("token.json"),
            jian_typhoon_poll_seconds: 10,
            reconnect_min_seconds: 1,
            reconnect_max_seconds: 5,
            push_updates: false,
            update_min_report_gap: 1,
            ignore_training: true,
            ignore_cancel: false,
            p_wave_km_s: 6.0,
            s_wave_km_s: 3.5,
            stale_origin_seconds: 600,
            dedup_keep_minutes: 120,
            max_concurrent_notifications: 10,
            http_pool_size: 10,
            reverse_geocoding_enabled: false,
            reverse_geocoding_url: "https://nominatim.openstreetmap.org/reverse".to_string(),
        };
        let notifier = BarkNotifier::new(
            config.bark_url_allowlist.clone(),
            config.http_pool_size,
            config.max_concurrent_notifications,
            db.subscriptions(),
            BarkPushConfig {
                sound: None,
                volume: 10,
                group: "灾害预警".to_string(),
                call: false,
                icon_url: None,
            },
        )?;
        let dispatcher = DisasterDispatcher::new(
            db,
            &config,
            notifier,
            EventAggregator::new(Duration::from_secs(60)),
            runtime_status.clone(),
        );
        let jian = JianSource::new(&config, dispatcher, runtime_status)?;
        let events = jian.fetch_typhoons_with_failover().await?;
        anyhow::ensure!(events.len() == 1);
        anyhow::ensure!(events[0].source == "jian.typhoon");
        anyhow::ensure!(events[0].event_id == "202625");
        anyhow::ensure!(events[0].radius_km == Some(350.0));

        http_server.abort();
        let _removed = std::fs::remove_dir_all(&temp_dir);
        Ok(())
    }
}
