use anyhow::{Context, Result, bail};
use std::env;
use std::fmt;
use std::path::{Path, PathBuf};
use url::Url;

/// Jian Project 默认主 WebSocket 聚合地址
pub const DEFAULT_JIAN_PRIMARY_WEBSOCKET_URL: &str = "wss://api.sismotide.top/all";
/// Jian Project 默认备用 WebSocket 聚合地址
pub const DEFAULT_JIAN_BACKUP_WEBSOCKET_URL: &str = "wss://api.jianproject.cloud/all";
/// Jian Project 默认主鉴权服务地址
pub const DEFAULT_JIAN_PRIMARY_AUTH_URL: &str = "https://auth.sismotide.top";
/// Jian Project 默认备用鉴权服务地址
pub const DEFAULT_JIAN_BACKUP_AUTH_URL: &str = "https://auth.jianproject.cloud";
/// Jian Project 长期 Token 持久化默认文件名（存放在 DB_PATH 同级目录）
const DEFAULT_JIAN_TOKEN_FILENAME: &str = "jian-project-token.json";

/// Jian Project 主备服务器连接偏好
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum JianServerPreference {
    /// 自动模式：优先主服，断线或连接失败后自动切换至对端并维持可用连接
    #[default]
    Auto,
    /// 主服优先：每轮连接均优先尝试主服，主服失败时即时回退到备服
    PrimaryFirst,
    /// 备服优先：每轮连接均优先尝试备服，备服失败时即时回退到主服
    BackupFirst,
}

impl JianServerPreference {
    /// 返回稳定字符串表示，便于日志与配置展示
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::PrimaryFirst => "primary_first",
            Self::BackupFirst => "backup_first",
        }
    }

    /// 从环境变量文本解析主备偏好
    pub fn parse(value: &str) -> Result<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "" | "auto" => Ok(Self::Auto),
            "primary" | "primary_first" | "primary-first" => Ok(Self::PrimaryFirst),
            "backup" | "backup_first" | "backup-first" => Ok(Self::BackupFirst),
            other => bail!(
                "invalid JIAN_SERVER_PREFERENCE={other:?}, expected auto | primary_first | backup_first"
            ),
        }
    }
}

/// 从当前工作目录加载 `.env` 文件；进程已有环境变量优先级更高
pub fn load_dotenv() -> Result<Option<PathBuf>> {
    let path = PathBuf::from(".env");
    match dotenvy::from_path(&path) {
        Ok(()) => Ok(Some(path)),
        Err(error) if error.not_found() => Ok(None),
        Err(error) => Err(error).context("failed to read .env"),
    }
}

/// 应用全局运行配置
#[derive(Clone)]
pub struct Config {
    pub server_host: String,
    pub server_port: u16,
    pub shutdown_timeout_seconds: u64,
    pub allowed_origins: Vec<String>,
    pub db_path: String,
    /// 有序、已规范化的 Bark 服务根地址白名单
    pub bark_url_allowlist: Vec<String>,
    pub bark_sound: Option<String>,
    pub bark_volume: u8,
    pub bark_group: String,
    pub bark_call: bool,
    pub bark_icon_url: Option<String>,
    pub wolfx_websocket_url: String,
    /// 是否启用历史 FAN Studio 通道（上游多源已停运，默认关闭）
    pub fanstudio_enabled: bool,
    pub fanstudio_websocket_url: String,
    /// 是否启用 Jian Project 多源通道（默认开启）
    pub jian_enabled: bool,
    /// Jian Project 主 WebSocket 聚合地址（必须使用 `/all` 路径）
    pub jian_primary_websocket_url: String,
    /// Jian Project 备用 WebSocket 聚合地址（留空表示不启用备用节点）
    pub jian_backup_websocket_url: Option<String>,
    /// Jian Project 主备服务器连接偏好
    pub jian_server_preference: JianServerPreference,
    /// Jian Project 主鉴权服务根地址（用于登录密钥兑换及主服访问令牌刷新）
    pub jian_primary_auth_url: String,
    /// Jian Project 备用鉴权服务根地址（用于备服访问令牌刷新）
    pub jian_backup_auth_url: String,
    /// Jian Project 长期 Token（`rt_...`，有效期约 180 天）
    pub jian_refresh_token: Option<String>,
    /// Jian Project 一次性登录密钥（`lk_...`，首次启动自动兑换为 `rt_...` 并落盘）
    pub jian_login_key: Option<String>,
    /// Jian Project 长期 Token 本地持久化文件路径
    pub jian_token_store_path: PathBuf,
    /// Jian Project 活跃台风 HTTP 轮询间隔秒数（0 表示关闭；非 0 须 >= 10）
    pub jian_typhoon_poll_seconds: u64,
    pub reconnect_min_seconds: u64,
    pub reconnect_max_seconds: u64,
    pub push_updates: bool,
    pub update_min_report_gap: u32,
    pub ignore_training: bool,
    pub ignore_cancel: bool,
    pub p_wave_km_s: f64,
    pub s_wave_km_s: f64,
    pub stale_origin_seconds: i64,
    pub dedup_keep_minutes: u64,
    /// 并发推送的最大数量
    pub max_concurrent_notifications: usize,
    /// HTTP 连接池大小
    pub http_pool_size: usize,
    pub reverse_geocoding_enabled: bool,
    pub reverse_geocoding_url: String,
}

impl fmt::Debug for Config {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Config")
            .field("server_host", &self.server_host)
            .field("server_port", &self.server_port)
            .field("shutdown_timeout_seconds", &self.shutdown_timeout_seconds)
            .field("allowed_origins", &self.allowed_origins)
            .field("db_path", &self.db_path)
            .field("bark_url_allowlist", &self.bark_url_allowlist)
            .field("bark_sound", &self.bark_sound)
            .field("bark_volume", &self.bark_volume)
            .field("bark_group", &self.bark_group)
            .field("bark_call", &self.bark_call)
            .field("bark_icon_url", &self.bark_icon_url)
            .field("wolfx_websocket_url", &self.wolfx_websocket_url)
            .field("fanstudio_enabled", &self.fanstudio_enabled)
            .field("fanstudio_websocket_url", &self.fanstudio_websocket_url)
            .field("jian_enabled", &self.jian_enabled)
            .field(
                "jian_primary_websocket_url",
                &self.jian_primary_websocket_url,
            )
            .field("jian_backup_websocket_url", &self.jian_backup_websocket_url)
            .field("jian_server_preference", &self.jian_server_preference)
            .field("jian_primary_auth_url", &self.jian_primary_auth_url)
            .field("jian_backup_auth_url", &self.jian_backup_auth_url)
            .field(
                "jian_refresh_token",
                &self.jian_refresh_token.as_ref().map(|_| "[REDACTED]"),
            )
            .field(
                "jian_login_key",
                &self.jian_login_key.as_ref().map(|_| "[REDACTED]"),
            )
            .field("jian_token_store_path", &self.jian_token_store_path)
            .field("jian_typhoon_poll_seconds", &self.jian_typhoon_poll_seconds)
            .field("reconnect_min_seconds", &self.reconnect_min_seconds)
            .field("reconnect_max_seconds", &self.reconnect_max_seconds)
            .field("push_updates", &self.push_updates)
            .field("update_min_report_gap", &self.update_min_report_gap)
            .field("ignore_training", &self.ignore_training)
            .field("ignore_cancel", &self.ignore_cancel)
            .field("p_wave_km_s", &self.p_wave_km_s)
            .field("s_wave_km_s", &self.s_wave_km_s)
            .field("stale_origin_seconds", &self.stale_origin_seconds)
            .field("dedup_keep_minutes", &self.dedup_keep_minutes)
            .field(
                "max_concurrent_notifications",
                &self.max_concurrent_notifications,
            )
            .field("http_pool_size", &self.http_pool_size)
            .field("reverse_geocoding_enabled", &self.reverse_geocoding_enabled)
            .field("reverse_geocoding_url", &self.reverse_geocoding_url)
            .finish()
    }
}

impl Config {
    /// 从环境变量加载配置并执行启动期严格校验
    pub fn from_env() -> Result<Self> {
        let db_path = env_string("DB_PATH", "./data/disaster-alert.db");
        let jian_token_store_path = env_optional_string("JIAN_TOKEN_STORE_PATH")
            .map(PathBuf::from)
            .unwrap_or_else(|| default_jian_token_store_path(&db_path));
        let jian_backup_websocket_url = match env::var("JIAN_BACKUP_WEBSOCKET_URL") {
            Ok(value) => {
                let trimmed = value.trim();
                (!trimmed.is_empty()).then(|| trimmed.to_string())
            }
            Err(env::VarError::NotPresent) => Some(DEFAULT_JIAN_BACKUP_WEBSOCKET_URL.to_string()),
            Err(error) => {
                return Err(error).context("failed to read JIAN_BACKUP_WEBSOCKET_URL");
            }
        };
        let jian_primary_auth_url = normalize_http_base_url(
            "JIAN_PRIMARY_AUTH_URL",
            &env_string("JIAN_PRIMARY_AUTH_URL", DEFAULT_JIAN_PRIMARY_AUTH_URL),
        )?;
        let jian_backup_auth_url = normalize_http_base_url(
            "JIAN_BACKUP_AUTH_URL",
            &env_string("JIAN_BACKUP_AUTH_URL", DEFAULT_JIAN_BACKUP_AUTH_URL),
        )?;
        let jian_server_preference = match env::var("JIAN_SERVER_PREFERENCE") {
            Ok(value) => JianServerPreference::parse(&value)?,
            Err(env::VarError::NotPresent) => JianServerPreference::Auto,
            Err(error) => return Err(error).context("failed to read JIAN_SERVER_PREFERENCE"),
        };

        let config = Self {
            server_host: env_string("SERVER_HOST", "0.0.0.0"),
            server_port: env_parse("SERVER_PORT", 30010)?,
            shutdown_timeout_seconds: env_parse("SHUTDOWN_TIMEOUT_SECONDS", 15)?,
            allowed_origins: env_list("ALLOWED_ORIGINS"),
            db_path,
            bark_url_allowlist: bark_url_allowlist()?,
            bark_sound: env_optional_string("BARK_SOUND"),
            bark_volume: env_parse("BARK_VOLUME", 10)?,
            bark_group: env_string("BARK_GROUP", "灾害预警"),
            bark_call: env_bool("BARK_CALL", true)?,
            bark_icon_url: env_optional_string("BARK_ICON_URL"),
            wolfx_websocket_url: env_string("WOLFX_WEBSOCKET_URL", "wss://ws-api.wolfx.jp/all_eew"),
            fanstudio_enabled: env_bool("FANSTUDIO_ENABLED", false)?,
            fanstudio_websocket_url: env_string(
                "FANSTUDIO_WEBSOCKET_URL",
                "wss://ws.fanstudio.tech/all",
            ),
            jian_enabled: env_bool("JIAN_ENABLED", true)?,
            jian_primary_websocket_url: env_string(
                "JIAN_PRIMARY_WEBSOCKET_URL",
                DEFAULT_JIAN_PRIMARY_WEBSOCKET_URL,
            )
            .trim()
            .to_string(),
            jian_backup_websocket_url,
            jian_server_preference,
            jian_primary_auth_url,
            jian_backup_auth_url,
            jian_refresh_token: env_optional_string("JIAN_REFRESH_TOKEN"),
            jian_login_key: env_optional_string("JIAN_LOGIN_KEY"),
            jian_token_store_path,
            jian_typhoon_poll_seconds: env_parse("JIAN_TYPHOON_POLL_SECONDS", 120)?,
            reconnect_min_seconds: env_parse("RECONNECT_MIN_SECONDS", 1)?,
            reconnect_max_seconds: env_parse("RECONNECT_MAX_SECONDS", 30)?,
            push_updates: env_bool("PUSH_UPDATES", false)?,
            update_min_report_gap: env_parse("UPDATE_MIN_REPORT_GAP", 1)?,
            ignore_training: env_bool("IGNORE_TRAINING", true)?,
            ignore_cancel: env_bool("IGNORE_CANCEL", false)?,
            p_wave_km_s: env_parse("P_WAVE_KM_S", 6.0)?,
            s_wave_km_s: env_parse("S_WAVE_KM_S", 3.5)?,
            stale_origin_seconds: env_parse("STALE_ORIGIN_SECONDS", 600)?,
            dedup_keep_minutes: env_parse("DEDUP_KEEP_MINUTES", 120)?,
            max_concurrent_notifications: env_parse("MAX_CONCURRENT_NOTIFICATIONS", 200)?,
            http_pool_size: env_parse("HTTP_POOL_SIZE", 200)?,
            reverse_geocoding_enabled: env_bool("REVERSE_GEOCODING_ENABLED", true)?,
            reverse_geocoding_url: env_string(
                "REVERSE_GEOCODING_URL",
                "https://nominatim.openstreetmap.org/reverse",
            ),
        };
        config.validate()?;
        Ok(config)
    }

    fn validate(&self) -> Result<()> {
        validate_websocket_url("WOLFX_WEBSOCKET_URL", &self.wolfx_websocket_url, None)?;
        if self.fanstudio_enabled {
            validate_websocket_url(
                "FANSTUDIO_WEBSOCKET_URL",
                &self.fanstudio_websocket_url,
                Some("/all"),
            )?;
        }
        if self.jian_enabled {
            validate_websocket_url(
                "JIAN_PRIMARY_WEBSOCKET_URL",
                &self.jian_primary_websocket_url,
                Some("/all"),
            )?;
            if let Some(backup_url) = &self.jian_backup_websocket_url {
                validate_websocket_url("JIAN_BACKUP_WEBSOCKET_URL", backup_url, Some("/all"))?;
            }
            validate_http_url("JIAN_PRIMARY_AUTH_URL", &self.jian_primary_auth_url)?;
            validate_http_url("JIAN_BACKUP_AUTH_URL", &self.jian_backup_auth_url)?;
            if let Some(token) = &self.jian_refresh_token {
                validate_jian_credential("JIAN_REFRESH_TOKEN", token, "rt_")?;
            }
            if let Some(login_key) = &self.jian_login_key {
                validate_jian_credential("JIAN_LOGIN_KEY", login_key, "lk_")?;
            }
            if self.jian_typhoon_poll_seconds != 0 && self.jian_typhoon_poll_seconds < 10 {
                bail!("JIAN_TYPHOON_POLL_SECONDS must be 0 or >= 10");
            }
        }
        if self.reconnect_min_seconds == 0 {
            bail!("RECONNECT_MIN_SECONDS must be greater than 0");
        }
        if self.shutdown_timeout_seconds == 0 || self.shutdown_timeout_seconds > 300 {
            bail!("SHUTDOWN_TIMEOUT_SECONDS must be in 1..=300");
        }
        if self.reconnect_min_seconds > self.reconnect_max_seconds {
            bail!("RECONNECT_MIN_SECONDS must be <= RECONNECT_MAX_SECONDS");
        }
        if !(self.p_wave_km_s.is_finite() && self.p_wave_km_s > 0.0) {
            bail!("P_WAVE_KM_S must be a finite positive number");
        }
        if !(self.s_wave_km_s.is_finite() && self.s_wave_km_s > 0.0) {
            bail!("S_WAVE_KM_S must be a finite positive number");
        }
        if self.stale_origin_seconds < 0 {
            bail!("STALE_ORIGIN_SECONDS must be >= 0");
        }
        if self.dedup_keep_minutes == 0 {
            bail!("DEDUP_KEEP_MINUTES must be greater than 0");
        }
        if self.dedup_keep_minutes.checked_mul(60).is_none() {
            bail!("DEDUP_KEEP_MINUTES is too large");
        }
        if self.max_concurrent_notifications == 0 || self.max_concurrent_notifications > 10_000 {
            bail!("MAX_CONCURRENT_NOTIFICATIONS must be in 1..=10000");
        }
        if self.http_pool_size == 0 || self.http_pool_size > 10_000 {
            bail!("HTTP_POOL_SIZE must be in 1..=10000");
        }
        if self.bark_volume > 10 {
            bail!("BARK_VOLUME must be in 0..=10");
        }
        if self.bark_url_allowlist.is_empty() {
            bail!("BARK_URL_ALLOWLIST must contain at least one URL");
        }
        if let Some(icon_url) = &self.bark_icon_url {
            validate_http_url("BARK_ICON_URL", icon_url)?;
        }
        validate_http_url("REVERSE_GEOCODING_URL", &self.reverse_geocoding_url)?;
        Ok(())
    }
}

/// 根据数据库目录推导默认的 Jian Project 令牌持久化路径
fn default_jian_token_store_path(db_path: &str) -> PathBuf {
    let db = Path::new(db_path);
    match db.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent.join(DEFAULT_JIAN_TOKEN_FILENAME),
        _ => PathBuf::from(DEFAULT_JIAN_TOKEN_FILENAME),
    }
}

/// 校验并规范化 HTTP(S) 基础根地址（去除尾部斜杠）
fn normalize_http_base_url(name: &str, value: &str) -> Result<String> {
    let trimmed = value.trim();
    validate_http_url(name, trimmed)?;
    Ok(trimmed.trim_end_matches('/').to_string())
}

/// 校验 Jian Project 凭证前缀与字符合法性，避免误把短期令牌或登录密钥填错字段导致触发封禁
fn validate_jian_credential(name: &str, value: &str, expected_prefix: &str) -> Result<()> {
    if !value.starts_with(expected_prefix)
        || value.len() <= expected_prefix.len()
        || value
            .bytes()
            .any(|byte| byte.is_ascii_whitespace() || byte.is_ascii_control())
    {
        bail!(
            "{name} must start with {expected_prefix:?} and contain no whitespace or control characters"
        );
    }
    Ok(())
}

fn validate_http_url(name: &str, value: &str) -> Result<()> {
    let parsed = Url::parse(value).with_context(|| format!("invalid {name}"))?;
    if !matches!(parsed.scheme(), "http" | "https")
        || parsed.host_str().is_none()
        || parsed.username() != ""
        || parsed.password().is_some()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
    {
        bail!("{name} must be an HTTP(S) URL without credentials, query, or fragment");
    }
    Ok(())
}

fn validate_websocket_url(name: &str, value: &str, required_path: Option<&str>) -> Result<()> {
    let parsed = Url::parse(value).with_context(|| format!("invalid {name}"))?;
    if !matches!(parsed.scheme(), "ws" | "wss")
        || parsed.host_str().is_none()
        || parsed.username() != ""
        || parsed.password().is_some()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
    {
        bail!("{name} must be a WS(S) URL without credentials, query, or fragment");
    }
    if required_path.is_some_and(|path| parsed.path() != path) {
        bail!("{name} must use the /all endpoint");
    }
    Ok(())
}

fn bark_url_allowlist() -> Result<Vec<String>> {
    let raw = env::var("BARK_URL_ALLOWLIST").unwrap_or_else(|_| "https://api.day.app".to_string());
    let mut urls = Vec::new();

    for entry in raw
        .split(',')
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        let normalized = normalize_bark_url(entry)
            .with_context(|| format!("invalid BARK_URL_ALLOWLIST entry {entry:?}"))?;
        if !urls.contains(&normalized) {
            urls.push(normalized);
        }
    }

    if urls.is_empty() {
        bail!("BARK_URL_ALLOWLIST must contain at least one URL");
    }
    Ok(urls)
}

pub fn normalize_bark_url(value: &str) -> Result<String> {
    let parsed = Url::parse(value.trim()).context("must be an absolute URL")?;
    if !matches!(parsed.scheme(), "http" | "https")
        || parsed.host_str().is_none()
        || parsed.username() != ""
        || parsed.password().is_some()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
    {
        bail!("must be an HTTP(S) URL without credentials, query, or fragment");
    }
    Ok(parsed.as_str().trim_end_matches('/').to_string())
}

fn env_string(name: &str, default: &str) -> String {
    env::var(name).unwrap_or_else(|_| default.to_string())
}

fn env_optional_string(name: &str) -> Option<String> {
    env::var(name)
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

fn env_list(name: &str) -> Vec<String> {
    env::var(name)
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToOwned::to_owned)
        .collect()
}

fn env_parse<T>(name: &str, default: T) -> Result<T>
where
    T: std::str::FromStr + Copy,
    T::Err: std::error::Error + Send + Sync + 'static,
{
    match env::var(name) {
        Ok(value) => value
            .trim()
            .parse::<T>()
            .with_context(|| format!("failed to parse {name}={value:?}")),
        Err(env::VarError::NotPresent) => Ok(default),
        Err(error) => Err(error).with_context(|| format!("failed to read {name}")),
    }
}

fn env_bool(name: &str, default: bool) -> Result<bool> {
    match env::var(name) {
        Ok(value) => match value.trim().to_ascii_lowercase().as_str() {
            "1" | "true" | "yes" | "on" => Ok(true),
            "0" | "false" | "no" | "off" => Ok(false),
            _ => bail!("failed to parse {name}={value:?} as boolean"),
        },
        Err(env::VarError::NotPresent) => Ok(default),
        Err(error) => Err(error).with_context(|| format!("failed to read {name}")),
    }
}

#[cfg(test)]
mod tests {
    use super::{
        JianServerPreference, default_jian_token_store_path, normalize_bark_url,
        validate_jian_credential,
    };
    use std::path::PathBuf;

    #[test]
    fn normalizes_supported_bark_urls() -> anyhow::Result<()> {
        anyhow::ensure!(normalize_bark_url(" https://api.day.app/ ")? == "https://api.day.app");
        anyhow::ensure!(
            normalize_bark_url("https://BARK.EXAMPLE.COM")? == "https://bark.example.com"
        );
        anyhow::ensure!(
            normalize_bark_url("http://192.168.1.10:8080/")? == "http://192.168.1.10:8080"
        );
        anyhow::ensure!(normalize_bark_url("http://[::1]:8080/")? == "http://[::1]:8080");
        anyhow::ensure!(
            normalize_bark_url("https://example.com/bark///")? == "https://example.com/bark"
        );
        Ok(())
    }

    #[test]
    fn rejects_unsafe_or_unsupported_urls() {
        for value in [
            "https://api.day.app@evil.example",
            "https://api.day.app?target=localhost",
            "https://api.day.app/#fragment",
            "ftp://api.day.app",
            "not-a-url",
        ] {
            assert!(normalize_bark_url(value).is_err(), "accepted {value:?}");
        }
    }

    #[test]
    fn parses_jian_server_preferences_and_validates_credentials() -> anyhow::Result<()> {
        anyhow::ensure!(JianServerPreference::parse("auto")? == JianServerPreference::Auto);
        anyhow::ensure!(
            JianServerPreference::parse("primary_first")? == JianServerPreference::PrimaryFirst
        );
        anyhow::ensure!(
            JianServerPreference::parse("backup")? == JianServerPreference::BackupFirst
        );
        anyhow::ensure!(JianServerPreference::parse("invalid").is_err());

        anyhow::ensure!(validate_jian_credential("JIAN_REFRESH_TOKEN", "rt_abc123", "rt_").is_ok());
        anyhow::ensure!(validate_jian_credential("JIAN_LOGIN_KEY", "lk_abc123", "lk_").is_ok());
        anyhow::ensure!(validate_jian_credential("JIAN_REFRESH_TOKEN", "at_wrong", "rt_").is_err());
        anyhow::ensure!(validate_jian_credential("JIAN_REFRESH_TOKEN", "rt_", "rt_").is_err());
        anyhow::ensure!(
            validate_jian_credential("JIAN_REFRESH_TOKEN", "rt_has space", "rt_").is_err()
        );
        anyhow::ensure!(
            default_jian_token_store_path("./data/disaster-alert.db")
                == PathBuf::from("./data/jian-project-token.json")
        );
        Ok(())
    }
}
