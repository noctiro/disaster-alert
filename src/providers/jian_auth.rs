use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::Mutex;

/// 访问令牌提前刷新窗口：距离到期不足 5 分钟即触发换票
const ACCESS_TOKEN_REFRESH_LEAD: Duration = Duration::from_secs(300);
/// 短期访问令牌有效期的最小保护值，防止服务端返回异常小值导致刷屏换票
const MIN_ACCESS_TOKEN_TTL_SECS: u64 = 60;
/// 长期 Token 默认有效期（约 180 天 = 259200 分钟）
const DEFAULT_REFRESH_TOKEN_TTL_SECS: u64 = 180 * 24 * 3600;
/// 长期 Token 临近过期告警阈值（剩余不足 7 天打印警告）
const REFRESH_TOKEN_EXPIRY_WARN_SECS: u64 = 7 * 24 * 3600;
/// 鉴权接口最大响应字节数，避免异常响应占满内存
const MAX_AUTH_RESPONSE_BYTES: usize = 64 * 1024;
/// 鉴权 HTTP 请求超时时间
const AUTH_HTTP_TIMEOUT: Duration = Duration::from_secs(15);

/// Jian Project 鉴权模块配置
#[derive(Clone)]
pub struct JianAuthConfig {
    /// 主鉴权服务根地址（如 `https://auth.sismotide.top`）
    pub primary_auth_url: String,
    /// 备用鉴权服务根地址（如 `https://auth.jianproject.cloud`）
    pub backup_auth_url: String,
    /// 配置的长期 Token（`rt_...`）
    pub refresh_token: Option<String>,
    /// 配置的一次性登录密钥（`lk_...`）
    pub login_key: Option<String>,
    /// 长期 Token 本地持久化文件路径
    pub token_store_path: PathBuf,
}

/// 已换取的短期访问令牌（`at_...`）及其所属鉴权主机与到期时刻
#[derive(Clone)]
pub struct JianAccessToken {
    /// 访问令牌明文（仅用于当次连接握手头，严禁写入日志）
    pub token: String,
    /// 该令牌对应的鉴权服务根地址（主备切换时须重新按目标主机换票）
    pub auth_base: String,
    /// 本地单调时钟计算的失效时刻
    pub expires_at: Instant,
}

impl fmt::Debug for JianAccessToken {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("JianAccessToken")
            .field("token", &"[REDACTED]")
            .field("auth_base", &self.auth_base)
            .field("expires_at", &self.expires_at)
            .finish()
    }
}

impl JianAccessToken {
    /// 判断该访问令牌在目标鉴权主机上是否仍处于安全有效期内
    pub fn is_fresh_for(&self, auth_base: &str, now: Instant) -> bool {
        self.auth_base == auth_base
            && self
                .expires_at
                .checked_duration_since(now)
                .is_some_and(|remaining| remaining > ACCESS_TOKEN_REFRESH_LEAD)
    }

    /// 计算连接存活期间触发主动提前换票的等待时长
    pub fn next_refresh_delay(&self, now: Instant) -> Duration {
        let remaining = self.expires_at.saturating_duration_since(now);
        remaining
            .saturating_sub(ACCESS_TOKEN_REFRESH_LEAD)
            .max(Duration::from_secs(30))
    }
}

/// Jian Project 鉴权错误分类，决定重连状态机是否应停机、长退避或主备切换
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JianAuthError {
    /// 未配置任何有效凭证（既无环境变量，本地也无持久化长期 Token）
    NotConfigured,
    /// 不可通过自动重试恢复的凭证/账号错误（如 4002/4006/4101/4102/4201/4202）
    Terminal { code: Option<u32>, message: String },
    /// 临时性网络、5xx 或 4399 服务异常，允许切换对端节点或指数退避重试
    Transient(String),
}

impl fmt::Display for JianAuthError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotConfigured => formatter.write_str(
                "未配置 Jian Project 凭证（JIAN_REFRESH_TOKEN 或 JIAN_LOGIN_KEY），且本地无已持久化的长期 Token",
            ),
            Self::Terminal {
                code: Some(code),
                message,
            } => write!(formatter, "Jian Project 鉴权终止错误 [{code}]: {message}"),
            Self::Terminal {
                code: None,
                message,
            } => write!(formatter, "Jian Project 鉴权终止错误: {message}"),
            Self::Transient(message) => write!(formatter, "Jian Project 鉴权临时失败: {message}"),
        }
    }
}

impl std::error::Error for JianAuthError {}

/// 持久化到本地磁盘的长期 Token 元数据
#[derive(Debug, Clone, Serialize, Deserialize)]
struct PersistedToken {
    refresh_token: String,
    /// 长期 Token 过期时刻（Unix 秒，UTC；0 表示未知）
    #[serde(default)]
    refresh_expires_at: u64,
    #[serde(default = "default_max_connections")]
    max_connections: u32,
    /// 最近一次已兑换登录密钥的不可逆指纹，用于避免重复兑换同一把一次性密钥
    #[serde(default)]
    last_login_key_fingerprint: Option<String>,
}

const fn default_max_connections() -> u32 {
    3
}

/// 内存态鉴权缓存
#[derive(Default)]
struct AuthState {
    loaded: bool,
    persisted: Option<PersistedToken>,
    cached_access: Option<JianAccessToken>,
}

/// Jian Project 鉴权管理器：负责登录密钥兑换、长期 Token 持久化与短期访问令牌自动刷新
#[derive(Clone)]
pub struct JianAuthManager {
    client: reqwest::Client,
    config: JianAuthConfig,
    state: Arc<Mutex<AuthState>>,
}

#[derive(Deserialize)]
struct AuthApiResponse {
    #[serde(default)]
    ok: bool,
    token: Option<String>,
    expires_after_sec: Option<u64>,
    expires_after_min: Option<u64>,
    refresh_expires_at: Option<u64>,
    refresh_expires_after_min: Option<u64>,
    max_connections: Option<u32>,
    code: Option<u32>,
    error: Option<String>,
    message: Option<String>,
}

impl JianAuthManager {
    /// 创建鉴权管理器并初始化独立 HTTP 客户端
    pub fn new(config: JianAuthConfig) -> Result<Self> {
        let client = reqwest::Client::builder()
            .user_agent("DisasterAlert/1.0")
            .timeout(AUTH_HTTP_TIMEOUT)
            .connect_timeout(Duration::from_secs(5))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .context("failed to build Jian Project auth HTTP client")?;
        Ok(Self {
            client,
            config,
            state: Arc::new(Mutex::new(AuthState::default())),
        })
    }

    /// 根据当前连接的是主服还是备服返回对应的鉴权换票根地址
    pub fn auth_base_for_backup(&self, is_backup: bool) -> &str {
        if is_backup {
            &self.config.backup_auth_url
        } else {
            &self.config.primary_auth_url
        }
    }

    /// 获取适用于目标鉴权主机的短期访问令牌（`at_...`）；
    /// 当未缓存、主机切换、临近过期（<5 分钟）或 `force_refresh=true` 时自动调用 `/api/access` 刷新
    pub async fn get_access_token(
        &self,
        auth_base: &str,
        force_refresh: bool,
    ) -> std::result::Result<JianAccessToken, JianAuthError> {
        let mut state = self.state.lock().await;
        if !state.loaded {
            state.persisted = load_persisted_token(&self.config.token_store_path).await;
            state.loaded = true;
        }

        let (refresh_token, from_disk) = self.resolve_refresh_token(&mut state).await?;

        let now = Instant::now();
        if !force_refresh
            && let Some(cached) = &state.cached_access
            && cached.is_fresh_for(auth_base, now)
        {
            return Ok(cached.clone());
        }

        let access = match self.exchange_refresh_token(&refresh_token, auth_base).await {
            Ok((access, refreshed_expiry)) => {
                if let Some(expires_at) = refreshed_expiry {
                    warn_if_refresh_expiring_soon(expires_at);
                    if from_disk && let Some(persisted) = &mut state.persisted {
                        persisted.refresh_expires_at = expires_at;
                        let snapshot = persisted.clone();
                        save_persisted_token(&self.config.token_store_path, snapshot).await;
                    }
                }
                access
            }
            Err(error) => {
                // 磁盘持久化的长期 Token 失效时自动清理，防止后续重复触发无效换票
                if from_disk
                    && matches!(
                        error,
                        JianAuthError::Terminal {
                            code: Some(4201 | 4202),
                            ..
                        }
                    )
                {
                    state.persisted = None;
                    state.cached_access = None;
                    remove_persisted_token(&self.config.token_store_path).await;
                }
                return Err(error);
            }
        };

        state.cached_access = Some(access.clone());
        Ok(access)
    }

    /// 清除内存中的短期访问令牌缓存（在服务端返回 4003/4004 或握手失败时调用）
    pub async fn invalidate_access_token(&self) {
        let mut state = self.state.lock().await;
        state.cached_access = None;
    }

    /// 按优先级解析可用长期 Token：
    /// 1. 显式配置的 `JIAN_REFRESH_TOKEN`
    /// 2. 显式配置的 `JIAN_LOGIN_KEY`（必要时自动调用 `/api/refresh` 兑换并落盘）
    /// 3. 本地持久化且未过期的 `rt_...`
    async fn resolve_refresh_token(
        &self,
        state: &mut AuthState,
    ) -> std::result::Result<(String, bool), JianAuthError> {
        if let Some(configured_rt) = &self.config.refresh_token {
            return Ok((configured_rt.clone(), false));
        }

        let now_secs = current_epoch_secs();
        let persisted_valid = state.persisted.as_ref().is_some_and(|item| {
            !item.refresh_token.is_empty()
                && (item.refresh_expires_at == 0 || item.refresh_expires_at > now_secs)
        });

        if let Some(login_key) = &self.config.login_key {
            let fingerprint = fingerprint_secret(login_key);
            let same_key_already_exchanged = persisted_valid
                && state
                    .persisted
                    .as_ref()
                    .and_then(|item| item.last_login_key_fingerprint.as_deref())
                    == Some(fingerprint.as_str());
            if !same_key_already_exchanged {
                let exchanged = self
                    .exchange_login_key(login_key, fingerprint, persisted_valid, state)
                    .await?;
                state.cached_access = None;
                return Ok((exchanged, true));
            }
        }

        if persisted_valid && let Some(persisted) = &state.persisted {
            warn_if_refresh_expiring_soon(persisted.refresh_expires_at);
            return Ok((persisted.refresh_token.clone(), true));
        }

        Err(JianAuthError::NotConfigured)
    }

    /// 使用一次性登录密钥（`lk_...`）向主鉴权站换取长期 Token（`rt_...`）并持久化
    async fn exchange_login_key(
        &self,
        login_key: &str,
        fingerprint: String,
        has_valid_persisted: bool,
        state: &mut AuthState,
    ) -> std::result::Result<String, JianAuthError> {
        let url = format!("{}/api/refresh", self.config.primary_auth_url);
        tracing::info!(
            event = "jian.auth.exchanging_login_key",
            auth_base = %self.config.primary_auth_url,
            "jian.auth.exchanging_login_key"
        );
        let (status, payload) = self.post_auth_request(&url, login_key).await?;
        if status == 200 && payload.ok {
            let token = payload
                .token
                .as_deref()
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .ok_or_else(|| {
                    JianAuthError::Transient("换取长期 Token 响应缺少 token 字段".to_string())
                })?
                .to_string();
            let expires_at = resolve_refresh_expires_at(&payload);
            let max_connections = payload.max_connections.unwrap_or(3).max(1);
            let persisted = PersistedToken {
                refresh_token: token.clone(),
                refresh_expires_at: expires_at,
                max_connections,
                last_login_key_fingerprint: Some(fingerprint),
            };
            save_persisted_token(&self.config.token_store_path, persisted.clone()).await;
            state.persisted = Some(persisted);
            tracing::info!(
                event = "jian.auth.refresh_token_obtained",
                max_connections,
                refresh_expires_at = expires_at,
                token_store = %self.config.token_store_path.display(),
                "jian.auth.refresh_token_obtained"
            );
            return Ok(token);
        }

        // 兼容历史 4103：若本地已有未过期长期 Token 则继续沿用
        if payload.code == Some(4103)
            && has_valid_persisted
            && let Some(existing) = &state.persisted
        {
            tracing::warn!(
                event = "jian.auth.reusing_persisted_refresh_token",
                code = 4103,
                "jian.auth.reusing_persisted_refresh_token"
            );
            return Ok(existing.refresh_token.clone());
        }

        Err(classify_auth_api_error(status, &payload))
    }

    /// 使用长期 Token（`rt_...`）向目标鉴权站换取短期访问令牌（`at_...`）
    async fn exchange_refresh_token(
        &self,
        refresh_token: &str,
        auth_base: &str,
    ) -> std::result::Result<(JianAccessToken, Option<u64>), JianAuthError> {
        let url = format!("{auth_base}/api/access");
        let (status, payload) = self.post_auth_request(&url, refresh_token).await?;
        if status == 200 && payload.ok {
            let token = payload
                .token
                .as_deref()
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .ok_or_else(|| {
                    JianAuthError::Transient("换取访问令牌响应缺少 token 字段".to_string())
                })?
                .to_string();
            let ttl_secs = payload
                .expires_after_sec
                .unwrap_or(3600)
                .max(MIN_ACCESS_TOKEN_TTL_SECS);
            let expires_at = Instant::now() + Duration::from_secs(ttl_secs);
            let refresh_expiry = payload.refresh_expires_at.or_else(|| {
                payload
                    .refresh_expires_after_min
                    .map(|minutes| current_epoch_secs().saturating_add(minutes.saturating_mul(60)))
            });
            tracing::info!(
                event = "jian.auth.access_token_refreshed",
                auth_base,
                expires_after_sec = ttl_secs,
                "jian.auth.access_token_refreshed"
            );
            return Ok((
                JianAccessToken {
                    token,
                    auth_base: auth_base.to_string(),
                    expires_at,
                },
                refresh_expiry,
            ));
        }

        Err(classify_auth_api_error(status, &payload))
    }

    /// 向 Jian Project 鉴权接口发送不带 Body 的 POST 请求并限制响应体积
    async fn post_auth_request(
        &self,
        url: &str,
        bearer_token: &str,
    ) -> std::result::Result<(u16, AuthApiResponse), JianAuthError> {
        let response = self
            .client
            .post(url)
            .header(
                reqwest::header::AUTHORIZATION,
                format!("Bearer {bearer_token}"),
            )
            .send()
            .await
            .map_err(|error| {
                JianAuthError::Transient(redact_secrets(&format!("请求 {url} 失败: {error}")))
            })?;
        let status = response.status().as_u16();
        let body = read_limited_body(response).await.map_err(|error| {
            JianAuthError::Transient(redact_secrets(&format!(
                "读取 {url} 响应失败 (HTTP {status}): {error}"
            )))
        })?;
        let payload = serde_json::from_str::<AuthApiResponse>(&body).map_err(|error| {
            JianAuthError::Transient(redact_secrets(&format!(
                "解析 {url} 响应 JSON 失败 (HTTP {status}): {error}"
            )))
        })?;
        Ok((status, payload))
    }
}

/// 根据 Jian Project 官方四位数字错误码返回人类可读的中文说明
pub fn auth_error_description(code: u32) -> Option<&'static str> {
    match code {
        4001 => Some("未携带访问令牌 (missing_api_key)"),
        4002 => Some("令牌前缀或形态错误，请核对 rt_/lk_/at_ 凭证类型 (invalid_token_format)"),
        4003 => Some("访问令牌无效或已吊销 (invalid_api_key)"),
        4004 => Some("访问令牌已过期，需重新换票 (expired_access_token)"),
        4005 => Some("该长期 Token 并发连接已满（默认上限 3 条）(conn_limit)"),
        4006 => Some("账号已被封禁，无法发钥、换票或握手 (account_banned)"),
        4101 => Some(
            "登录密钥无效或已使用，请前往 https://auth.sismotide.top/ 重新申请 (invalid_login_key)",
        ),
        4102 => Some("登录密钥超过 5 分钟已过期，请重新申请 (expired_login_key)"),
        4103 => Some("邮箱已有未过期长期 Token (token_exists)"),
        4201 => Some("长期 Token 无效，请重新申请登录密钥换取新的 rt_ (invalid_refresh_token)"),
        4202 => {
            Some("长期 Token 已过期（约 180 天），请重新申请登录密钥换票 (expired_refresh_token)")
        }
        4301 => Some("发信冷却中，请稍后再试 (cooldown)"),
        4302 => Some("仅支持 QQ 邮箱域名 (qq_mail_only)"),
        4303 => Some("未勾选个人信息处理说明 (consent_required)"),
        4399 => Some("鉴权服务暂时不可用，稍后退避重试 (server_error)"),
        _ => None,
    }
}

/// 对任意日志或报错文本中的 Jian Project 令牌（`at_`/`rt_`/`lk_`）及 `key=` 参数做脱敏
pub fn redact_secrets(text: &str) -> String {
    let mut output = String::with_capacity(text.len());
    let bytes = text.as_bytes();
    let mut index = 0usize;
    while index < bytes.len() {
        let rest = &text[index..];
        let matched_prefix = ["at_", "rt_", "lk_"]
            .into_iter()
            .find(|prefix| rest.starts_with(prefix));
        if let Some(prefix) = matched_prefix
            && (index == 0 || !is_token_char(bytes[index - 1]))
        {
            let mut end = index + prefix.len();
            while end < bytes.len() && is_token_char(bytes[end]) {
                end += 1;
            }
            if end > index + prefix.len() {
                output.push_str(prefix);
                output.push_str("***");
                index = end;
                continue;
            }
        }
        if let Some(character) = rest.chars().next() {
            output.push(character);
            index += character.len_utf8();
        } else {
            break;
        }
    }
    output
}

fn is_token_char(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.')
}

fn classify_auth_api_error(status: u16, payload: &AuthApiResponse) -> JianAuthError {
    let code = payload.code;
    let detail = code
        .and_then(auth_error_description)
        .map(ToOwned::to_owned)
        .or_else(|| payload.message.clone())
        .or_else(|| payload.error.clone())
        .unwrap_or_else(|| format!("HTTP {status}"));
    let safe_detail = redact_secrets(&detail);
    match code {
        Some(4002 | 4006 | 4101 | 4102 | 4201 | 4202) => JianAuthError::Terminal {
            code,
            message: safe_detail,
        },
        _ => JianAuthError::Transient(match code {
            Some(code) => format!("[{code}] {safe_detail}"),
            None => format!("HTTP {status}: {safe_detail}"),
        }),
    }
}

fn resolve_refresh_expires_at(payload: &AuthApiResponse) -> u64 {
    if let Some(expires_at) = payload.refresh_expires_at
        && expires_at > 0
    {
        return expires_at;
    }
    let minutes = payload
        .refresh_expires_after_min
        .or(payload.expires_after_min);
    let ttl_secs = minutes
        .map(|value| value.saturating_mul(60))
        .unwrap_or(DEFAULT_REFRESH_TOKEN_TTL_SECS);
    current_epoch_secs().saturating_add(ttl_secs)
}

fn warn_if_refresh_expiring_soon(refresh_expires_at: u64) {
    if refresh_expires_at == 0 {
        return;
    }
    let remaining = refresh_expires_at.saturating_sub(current_epoch_secs());
    if remaining <= REFRESH_TOKEN_EXPIRY_WARN_SECS {
        tracing::warn!(
            event = "jian.auth.refresh_token_expiring_soon",
            remaining_hours = remaining / 3600,
            "jian.auth.refresh_token_expiring_soon"
        );
    }
}

/// FNV-1a 64 位不可逆指纹，用于在磁盘中记录已兑换的一次性登录密钥而不落盘明文
fn fingerprint_secret(secret: &str) -> String {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in secret.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    format!("{hash:016x}")
}

fn current_epoch_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs())
        .unwrap_or(0)
}

async fn read_limited_body(mut response: reqwest::Response) -> Result<String> {
    if response
        .content_length()
        .is_some_and(|len| len > MAX_AUTH_RESPONSE_BYTES as u64)
    {
        anyhow::bail!("auth response exceeded size limit");
    }
    let mut buffer = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .context("failed to read auth response chunk")?
    {
        if buffer.len().saturating_add(chunk.len()) > MAX_AUTH_RESPONSE_BYTES {
            anyhow::bail!("auth response exceeded size limit");
        }
        buffer.extend_from_slice(&chunk);
    }
    Ok(String::from_utf8_lossy(&buffer).into_owned())
}

async fn load_persisted_token(path: &Path) -> Option<PersistedToken> {
    let path = path.to_path_buf();
    let result = tokio::task::spawn_blocking(move || match std::fs::read_to_string(&path) {
        Ok(content) => match serde_json::from_str::<PersistedToken>(&content) {
            Ok(token) if token.refresh_token.starts_with("rt_") => Ok(Some(token)),
            Ok(_) => {
                tracing::warn!(
                    event = "jian.auth.persisted_token_invalid_prefix",
                    path = %path.display(),
                    "jian.auth.persisted_token_invalid_prefix"
                );
                Ok(None)
            }
            Err(error) => Err(anyhow::anyhow!(
                "failed to parse persisted Jian token at {}: {error}",
                path.display()
            )),
        },
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(anyhow::anyhow!(
            "failed to read persisted Jian token at {}: {error}",
            path.display()
        )),
    })
    .await;

    match result {
        Ok(Ok(token)) => token,
        Ok(Err(error)) => {
            tracing::warn!(
                event = "jian.auth.persisted_token_load_failed",
                error = %redact_secrets(&error.to_string()),
                "jian.auth.persisted_token_load_failed"
            );
            None
        }
        Err(error) => {
            tracing::warn!(
                event = "jian.auth.persisted_token_load_task_failed",
                error = ?error,
                "jian.auth.persisted_token_load_task_failed"
            );
            None
        }
    }
}

async fn save_persisted_token(path: &Path, token: PersistedToken) {
    let path = path.to_path_buf();
    let result = tokio::task::spawn_blocking(move || -> Result<()> {
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent).with_context(|| {
                format!("failed to create token directory {}", parent.display())
            })?;
        }
        let encoded = serde_json::to_string_pretty(&token)
            .context("failed to serialize Jian persisted token")?;
        let tmp_path = path.with_extension("json.tmp");
        std::fs::write(&tmp_path, encoded)
            .with_context(|| format!("failed to write {}", tmp_path.display()))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let permissions = std::fs::Permissions::from_mode(0o600);
            std::fs::set_permissions(&tmp_path, permissions)
                .with_context(|| format!("failed to chmod {}", tmp_path.display()))?;
        }
        std::fs::rename(&tmp_path, &path).with_context(|| {
            format!(
                "failed to replace token store {} -> {}",
                tmp_path.display(),
                path.display()
            )
        })?;
        Ok(())
    })
    .await;

    match result {
        Ok(Ok(())) => {}
        Ok(Err(error)) => {
            tracing::error!(
                event = "jian.auth.persisted_token_save_failed",
                error = %redact_secrets(&error.to_string()),
                "jian.auth.persisted_token_save_failed"
            );
        }
        Err(error) => {
            tracing::error!(
                event = "jian.auth.persisted_token_save_task_failed",
                error = ?error,
                "jian.auth.persisted_token_save_task_failed"
            );
        }
    }
}

async fn remove_persisted_token(path: &Path) {
    let path = path.to_path_buf();
    let result = tokio::task::spawn_blocking(move || match std::fs::remove_file(&path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    })
    .await;

    if let Ok(Err(error)) = result {
        tracing::warn!(
            event = "jian.auth.persisted_token_remove_failed",
            error = ?error,
            "jian.auth.persisted_token_remove_failed"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{Router, extract::State, http::HeaderMap, routing::post};
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn redacts_jian_tokens_without_altering_unrelated_text() {
        let message = "failed wss://api.sismotide.top/all?key=at_secret123 Bearer rt_longtoken-99 and lk_once_01";
        let redacted = redact_secrets(message);
        assert!(!redacted.contains("secret123"));
        assert!(!redacted.contains("longtoken-99"));
        assert!(!redacted.contains("once_01"));
        assert!(redacted.contains("at_***"));
        assert!(redacted.contains("rt_***"));
        assert!(redacted.contains("lk_***"));
        assert_eq!(
            redact_secrets("normal_format_text without_token"),
            "normal_format_text without_token"
        );
    }

    #[test]
    fn access_token_freshness_respects_host_and_lead_window() {
        let now = Instant::now();
        let token = JianAccessToken {
            token: "at_demo".to_string(),
            auth_base: "https://auth.sismotide.top".to_string(),
            expires_at: now + Duration::from_secs(600),
        };
        assert!(token.is_fresh_for("https://auth.sismotide.top", now));
        assert!(!token.is_fresh_for("https://auth.jianproject.cloud", now));
        assert!(!token.is_fresh_for("https://auth.sismotide.top", now + Duration::from_secs(301)));
    }

    #[tokio::test]
    async fn exchanges_login_key_persists_rt_and_caches_at_per_auth_host() -> anyhow::Result<()> {
        #[derive(Clone, Default)]
        struct MockState {
            refresh_calls: Arc<AtomicUsize>,
            access_calls: Arc<AtomicUsize>,
        }

        async fn handle_refresh(
            State(state): State<MockState>,
            headers: HeaderMap,
        ) -> axum::Json<serde_json::Value> {
            let count = state.refresh_calls.fetch_add(1, Ordering::SeqCst) + 1;
            let auth = headers
                .get(reqwest::header::AUTHORIZATION)
                .and_then(|value| value.to_str().ok())
                .unwrap_or_default();
            if auth == "Bearer lk_valid_once" {
                axum::Json(serde_json::json!({
                    "ok": true,
                    "token": format!("rt_persisted_{count}"),
                    "refresh_expires_after_min": 259200,
                    "max_connections": 3
                }))
            } else {
                axum::Json(serde_json::json!({
                    "ok": false,
                    "code": 4101,
                    "error": "invalid_login_key",
                    "message": "bad key"
                }))
            }
        }

        async fn handle_access(
            State(state): State<MockState>,
            headers: HeaderMap,
        ) -> axum::Json<serde_json::Value> {
            let count = state.access_calls.fetch_add(1, Ordering::SeqCst) + 1;
            let auth = headers
                .get(reqwest::header::AUTHORIZATION)
                .and_then(|value| value.to_str().ok())
                .unwrap_or_default();
            if auth.starts_with("Bearer rt_persisted_") {
                axum::Json(serde_json::json!({
                    "ok": true,
                    "token": format!("at_short_{count}"),
                    "expires_after_sec": 3600,
                    "refresh_expires_after_min": 259199,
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

        let state = MockState::default();
        let app = Router::new()
            .route("/api/refresh", post(handle_refresh))
            .route("/api/access", post(handle_access))
            .with_state(state.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let server = tokio::spawn(async move {
            let _result = axum::serve(listener, app).await;
        });

        let temp_dir = std::env::temp_dir().join(format!(
            "disaster-alert-jian-auth-test-{}-{}",
            std::process::id(),
            current_epoch_secs()
        ));
        let token_path = temp_dir.join("jian-token.json");
        let base_url = format!("http://{addr}");

        let manager = JianAuthManager::new(JianAuthConfig {
            primary_auth_url: base_url.clone(),
            backup_auth_url: base_url.clone(),
            refresh_token: None,
            login_key: Some("lk_valid_once".to_string()),
            token_store_path: token_path.clone(),
        })?;

        let first = manager.get_access_token(&base_url, false).await?;
        anyhow::ensure!(first.token == "at_short_1");
        anyhow::ensure!(state.refresh_calls.load(Ordering::SeqCst) == 1);
        anyhow::ensure!(state.access_calls.load(Ordering::SeqCst) == 1);

        // 有效期内再次获取应直接命中缓存
        let cached = manager.get_access_token(&base_url, false).await?;
        anyhow::ensure!(cached.token == "at_short_1");
        anyhow::ensure!(state.access_calls.load(Ordering::SeqCst) == 1);

        // 强制刷新应向 /api/access 换取新票，而不重复消费一次性登录密钥
        let refreshed = manager.get_access_token(&base_url, true).await?;
        anyhow::ensure!(refreshed.token == "at_short_2");
        anyhow::ensure!(state.refresh_calls.load(Ordering::SeqCst) == 1);
        anyhow::ensure!(state.access_calls.load(Ordering::SeqCst) == 2);

        // 模拟进程重启：保留同一把旧 lk_ 配置，应直接复用磁盘持久化的 rt_
        let restarted = JianAuthManager::new(JianAuthConfig {
            primary_auth_url: base_url.clone(),
            backup_auth_url: base_url.clone(),
            refresh_token: None,
            login_key: Some("lk_valid_once".to_string()),
            token_store_path: token_path.clone(),
        })?;
        let after_restart = restarted.get_access_token(&base_url, false).await?;
        anyhow::ensure!(after_restart.token == "at_short_3");
        anyhow::ensure!(state.refresh_calls.load(Ordering::SeqCst) == 1);

        server.abort();
        let _removed = std::fs::remove_dir_all(&temp_dir);
        Ok(())
    }

    #[tokio::test]
    async fn returns_not_configured_when_no_credentials_exist() -> anyhow::Result<()> {
        let token_path = std::env::temp_dir()
            .join(format!("disaster-alert-no-cred-{}", current_epoch_secs()))
            .join("missing.json");
        let manager = JianAuthManager::new(JianAuthConfig {
            primary_auth_url: "http://127.0.0.1:1".to_string(),
            backup_auth_url: "http://127.0.0.1:1".to_string(),
            refresh_token: None,
            login_key: None,
            token_store_path: token_path,
        })?;
        let result = manager.get_access_token("http://127.0.0.1:1", false).await;
        anyhow::ensure!(matches!(result, Err(JianAuthError::NotConfigured)));
        Ok(())
    }
}
