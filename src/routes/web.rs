use crate::delivery::NotificationVerifyError;
use crate::models::IncidentId;
use crate::routes::AppState;
use crate::routes::detail_page::{
    detail_error, detail_not_found, detail_response, detail_unavailable, displayed_intensity,
    displayed_magnitude, latest_source_event, render_incident_page,
};
use axum::{
    Json,
    extract::{Path, State},
    http::{HeaderValue, header},
    response::{Html, IntoResponse, Response},
};
use serde::Serialize;
use std::sync::Arc;

const INDEX_HTML: &str = include_str!(concat!(env!("OUT_DIR"), "/index.min.html"));
const INSTANCE_NOTICE_MARKER: &str = "__DISASTER_ALERT_INSTANCE_NOTICE__";
const TIANDITU_KEY_MARKER: &str = "__TIANDITU_KEY__";
const INSTANCE_TERMS_NOTICE: &str = r#"
<dialog id="instance-terms-dialog" class="instance-terms-dialog" aria-labelledby="instance-terms-title" aria-describedby="instance-terms-summary" open>
  <div class="instance-terms-heading">
    <span class="instance-terms-icon" aria-hidden="true">!</span>
    <div>
      <span class="instance-terms-eyebrow">实例配置提醒</span>
      <h2 id="instance-terms-title">当前实例尚未确认部署责任声明</h2>
    </div>
  </div>
  <p id="instance-terms-summary">此实例未设置 <code>INSTANCE_TERMS_ACCEPTED=true</code>。服务仍在运行，但新增和覆盖订阅已在服务端禁用。</p>
  <ul>
    <li>项目维护者仅提供可自部署的软件，不运营、控制或认可本实例提供的实时灾害信息、订阅或通知服务。</li>
    <li>启用实时数据或向他人提供服务前，部署者应自行核查适用法律法规，并取得所需许可、数据授权和个人信息处理依据；自部署不等于获准公开发布预警。</li>
    <li>信息可能延迟、缺失或误报，不属于官方预警，也不应作为唯一的安全决策依据。</li>
    <li>已有订阅仍可取消；实例中已有的订阅和后台任务不会因本提示自动删除或停止。</li>
  </ul>
  <p class="instance-terms-note">本提示只反映环境变量状态，不能替代法律评估、主管部门许可或数据提供方授权。</p>
  <div class="instance-terms-actions">
    <a href="https://github.com/noctiro/disaster-alert#使用与部署责任" target="_blank" rel="noopener noreferrer">查看完整声明</a>
    <button id="dismiss-instance-terms" class="primary" type="button">继续查看</button>
  </div>
</dialog>
"#;
enum DetailLoadError {
    InvalidLink(anyhow::Error),
    Storage(anyhow::Error),
}

pub(crate) async fn index_handler(State(state): State<AppState>) -> Response {
    index_response(state.index_html.as_ref().to_owned())
}

fn index_response(html: String) -> Response {
    let mut response = Html(html).into_response();
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

pub(crate) fn render_index_html(
    instance_terms_accepted: bool,
    tianditu_key: Option<&str>,
) -> String {
    let notice = if instance_terms_accepted {
        ""
    } else {
        INSTANCE_TERMS_NOTICE
    };
    let key = tianditu_key.map(escape_attr).unwrap_or_default();
    INDEX_HTML
        .replace(INSTANCE_NOTICE_MARKER, notice)
        .replace(TIANDITU_KEY_MARKER, &key)
}

fn escape_attr(value: &str) -> String {
    let mut escaped = String::with_capacity(value.len());
    for ch in value.chars() {
        match ch {
            '&' => escaped.push_str("&amp;"),
            '<' => escaped.push_str("&lt;"),
            '>' => escaped.push_str("&gt;"),
            '"' => escaped.push_str("&quot;"),
            '\'' => escaped.push_str("&#39;"),
            _ => escaped.push(ch),
        }
    }
    escaped
}

pub(crate) async fn incident_detail_handler(
    State(state): State<AppState>,
    Path((incident_id, token)): Path<(String, String)>,
) -> Response {
    let Some(incident_id) = IncidentId::parse(&incident_id) else {
        return detail_not_found();
    };
    let (snapshot, incident) = match load_notification(&state, &incident_id, &token).await {
        Ok(loaded) => loaded,
        Err(error) => return error.into_response(),
    };
    detail_response(render_incident_page(
        &snapshot,
        incident.as_deref(),
        state.tianditu_key.as_deref(),
    ))
}

#[derive(Serialize)]
pub(crate) struct LiveMagnitudeResponse {
    magnitude: Option<f64>,
    estimated_intensity: Option<f64>,
    report_num: u32,
    final_report: bool,
    cancel: bool,
}

/// Live magnitude for an opened detail page.
///
/// The signed link already authorises reading this incident's notification
/// snapshot, so exposing the newest magnitude of the same source event adds no
/// new read surface: it returns scalar status fields, never positions or rules.
pub(crate) async fn incident_magnitude_handler(
    State(state): State<AppState>,
    Path((incident_id, token)): Path<(String, String)>,
) -> Response {
    let Some(incident_id) = IncidentId::parse(&incident_id) else {
        return detail_not_found();
    };
    let (snapshot, incident) = match load_notification(&state, &incident_id, &token).await {
        Ok(loaded) => loaded,
        Err(error) => return error.into_response(),
    };
    let latest = latest_source_event(&snapshot, incident.as_deref());
    let body = LiveMagnitudeResponse {
        magnitude: displayed_magnitude(&snapshot, incident.as_deref()),
        estimated_intensity: displayed_intensity(&snapshot, incident.as_deref()),
        report_num: latest.map_or(snapshot.event.report_num, |event| event.report_num),
        final_report: latest.map_or(snapshot.event.final_report, |event| event.final_report),
        cancel: latest.map_or(snapshot.event.cancel, |event| event.cancel),
    };
    let mut response = Json(body).into_response();
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

enum NotificationLoadError {
    NotFound,
    Unavailable,
    Internal,
}

impl NotificationLoadError {
    fn into_response(self) -> Response {
        match self {
            Self::NotFound => detail_not_found(),
            Self::Unavailable => detail_unavailable(),
            Self::Internal => detail_error(),
        }
    }
}

async fn load_notification(
    state: &AppState,
    incident_id: &IncidentId,
    token: &str,
) -> std::result::Result<
    (
        crate::delivery::NotificationSnapshot,
        Option<Arc<crate::models::IncidentRecord>>,
    ),
    NotificationLoadError,
> {
    let Ok(permit) = state.detail_concurrency.clone().try_acquire_owned() else {
        tracing::warn!(
            event = "incident.detail_overloaded",
            incident_id = %incident_id.as_str(),
            "incident.detail_overloaded"
        );
        return Err(NotificationLoadError::Unavailable);
    };
    let Ok(database_permit) = state.storage_concurrency.clone().try_acquire_owned() else {
        tracing::warn!(
            event = "incident.detail_storage_overloaded",
            incident_id = %incident_id.as_str(),
            "incident.detail_storage_overloaded"
        );
        return Err(NotificationLoadError::Unavailable);
    };
    let links = state.notification_links.clone();
    let verify_incident_id = incident_id.clone();
    let token = token.to_string();
    let storage = state.storage.clone();
    let loaded = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let _database_permit = database_permit;
        let snapshot = links
            .verify(&verify_incident_id, &token)
            .map_err(|error| match error {
                NotificationVerifyError::Invalid(error) => DetailLoadError::InvalidLink(error),
                NotificationVerifyError::Storage(error) => DetailLoadError::Storage(error),
            })?;
        let incident = storage
            .incident(&verify_incident_id)
            .map_err(DetailLoadError::Storage)?;
        Ok::<_, DetailLoadError>((snapshot, incident))
    })
    .await;
    match loaded {
        Ok(Ok(loaded)) => Ok(loaded),
        Ok(Err(DetailLoadError::InvalidLink(error))) => {
            tracing::warn!(
                event = "incident.invalid_notification_link",
                incident_id = %incident_id.as_str(),
                error = %error,
                "incident.invalid_notification_link"
            );
            Err(NotificationLoadError::NotFound)
        }
        Ok(Err(DetailLoadError::Storage(error))) => {
            tracing::error!(
                event = "incident.read_failed",
                incident_id = %incident_id.as_str(),
                error = ?error,
                "incident.read_failed"
            );
            Err(NotificationLoadError::Internal)
        }
        Err(error) => {
            tracing::error!(
                event = "incident.notification_verify_task_failed",
                incident_id = %incident_id.as_str(),
                error = ?error,
                "incident.notification_verify_task_failed"
            );
            Err(NotificationLoadError::Internal)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{INSTANCE_NOTICE_MARKER, index_response, render_index_html};
    use axum::http::header;

    #[test]
    fn accepted_instance_has_no_terms_dialog() {
        let html = render_index_html(true, Some("test-key"));
        assert!(!html.contains(INSTANCE_NOTICE_MARKER));
        assert!(!html.contains("id=\"instance-terms-dialog\""));
    }

    #[test]
    fn unaccepted_instance_has_terms_dialog() {
        let html = render_index_html(false, None);
        assert!(!html.contains(INSTANCE_NOTICE_MARKER));
        assert!(html.contains("id=\"instance-terms-dialog\""));
        assert!(html.contains("aria-describedby=\"instance-terms-summary\" open"));
        assert!(html.contains("INSTANCE_TERMS_ACCEPTED=true"));
        assert!(html.contains("新增和覆盖订阅已在服务端禁用"));
    }

    #[test]
    fn index_response_is_not_cached() {
        let response = index_response(render_index_html(false, Some("test-key")));
        assert_eq!(
            response
                .headers()
                .get(header::CACHE_CONTROL)
                .and_then(|value| value.to_str().ok()),
            Some("no-store")
        );
    }

    #[test]
    fn index_html_reflects_tianditu_key_and_escapes_attributes() {
        let without_key = render_index_html(true, None);
        let with_key = render_index_html(true, Some("key-123"));
        let escaped = render_index_html(true, Some("a\"b&c"));

        assert!(without_key.contains("data-tianditu-key=\"\""));
        assert!(with_key.contains("data-tianditu-key=\"key-123\""));
        assert!(escaped.contains("data-tianditu-key=\"a&quot;b&amp;c\""));
    }
}
