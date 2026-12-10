//! 手工演练工具：向真实数据库写入一条合成地震预警并走完整投递链路。
//!
//! 仅在 `--features drill` 构建时编译，不会进入正式镜像。运行前必须停止
//! 生产服务，否则 Fjall 的单写锁会拒绝打开数据库。

use crate::config::{Config, load_dotenv};
use crate::delivery::{BarkNotifier, BarkPushConfig, NotificationLinkService};
use crate::events::{EventCoordinator, EventPolicy};
use crate::models::{DisasterCategory, DisasterEvent, IntensityBand, MonitoringTarget};
use crate::runtime::EventRuntime;
use crate::storage::{Storage, try_now_millis};
use crate::utils::intensity::estimate_intensity;
use anyhow::{Context, Result};

const DEPTH_KM: f64 = 10.0;
const CORRECTION_DELTA: f64 = 0.3;

pub fn run_test_alert() -> Result<()> {
    let _dotenv = load_dotenv()?;
    let config = Config::from_env().context("failed to load configuration from .env")?;
    let storage = Storage::open(&config.db_path).context("failed to open the database")?;

    let subscriptions = storage
        .inner()
        .active_subscriptions()
        .context("failed to read subscriptions")?;
    anyhow::ensure!(
        !subscriptions.is_empty(),
        "数据库里没有启用的订阅，先把订阅保存好再演练"
    );

    let drill_targets = subscriptions
        .iter()
        .flat_map(|record| {
            record.subscription.targets.iter().filter_map(|target| {
                let rule = record
                    .subscription
                    .alerts
                    .iter()
                    .find(|rule| rule.category() == DisasterCategory::EarthquakeWarning)?;
                let source = accepted_eew_source(rule)?;
                Some((target.clone(), eew_bands(rule), source))
            })
        })
        .collect::<Vec<_>>();
    let (geometry, source) = drill_targets
        .iter()
        .find_map(|(target, bands, source)| {
            search_geometry(target, bands).map(|geometry| (geometry, *source))
        })
        .context("所选订阅的地震预警强度区间或来源规则无法用合成事件命中，请检查订阅规则")?;
    tracing::info!(
        event = "drill.geometry",
        source = source.id,
        latitude = geometry.latitude,
        longitude = geometry.longitude,
        magnitude = geometry.magnitude,
        intensity = geometry.intensity,
        subscriptions = subscriptions.len(),
        "drill.geometry"
    );

    let notifier = BarkNotifier::new(
        config.bark_url_allowlist.clone(),
        config.http_pool_size,
        config.max_concurrent_notifications,
        BarkPushConfig::new(
            config.bark_sound.clone(),
            config.bark_volume,
            config.bark_group.clone(),
            config.bark_call,
        ),
    )?;
    let links = NotificationLinkService::new(&config, &storage)?;
    let runtime = EventRuntime::for_test(storage.clone(), notifier, links)?;
    // 与线上一致的策略：常规更新不推，震级修正仍推。
    let coordinator = EventCoordinator::with_policy(
        storage.inner(),
        EventPolicy {
            push_updates: false,
            update_min_report_gap: 1,
            ignore_training: false,
            ignore_cancel: false,
            stale_origin_seconds: 0,
            magnitude_correction_min_delta: CORRECTION_DELTA,
        },
    );

    let runtime_handle = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("failed to build the drill runtime")?;
    runtime_handle.block_on(async {
        let event_id = format!("drill-{}", try_now_millis()?);
        let first = drill_event(
            source,
            &event_id,
            1,
            geometry.magnitude,
            &geometry,
            "地震预警 演练震中",
        );
        let delivered = deliver(&runtime, &storage, &coordinator, first).await?;
        tracing::info!(
            event = "drill.report_sent",
            report = 1,
            batches = delivered,
            "drill.report_sent"
        );

        let revised = drill_event(
            source,
            &event_id,
            2,
            geometry.magnitude + CORRECTION_DELTA,
            &geometry,
            "地震预警 演练震中",
        );
        let corrected = deliver(&runtime, &storage, &coordinator, revised).await?;
        tracing::info!(
            event = "drill.correction_sent",
            report = 2,
            batches = corrected,
            "drill.correction_sent"
        );
        anyhow::ensure!(delivered > 0, "第一条演练事件没有命中任何订阅，未发送通知");
        Ok::<_, anyhow::Error>(())
    })?;

    tracing::info!(event = "drill.finished", "drill.finished");
    Ok(())
}

struct DrillGeometry {
    latitude: f64,
    longitude: f64,
    magnitude: f64,
    intensity: f64,
}

fn accepted_eew_source(
    rule: &crate::models::AlertRule,
) -> Option<&'static crate::source_registry::SourceDefinition> {
    let crate::models::AlertRule::EarthquakeWarning { sources, .. } = rule else {
        return None;
    };
    match sources {
        crate::models::SourceSelection::All => crate::source_registry::find("wolfx.cenc_eew"),
        crate::models::SourceSelection::Include { ids } => ids.iter().find_map(|id| {
            crate::source_registry::find(id).filter(|source| {
                !source.hidden && source.category == DisasterCategory::EarthquakeWarning
            })
        }),
    }
}

fn eew_bands(rule: &crate::models::AlertRule) -> Vec<IntensityBand> {
    match rule {
        crate::models::AlertRule::EarthquakeWarning {
            estimated_intensity_bands,
            ..
        } => estimated_intensity_bands.clone(),
        _ => Vec::new(),
    }
}

fn search_geometry(target: &MonitoringTarget, bands: &[IntensityBand]) -> Option<DrillGeometry> {
    // 优先用较宽的区间，保证 +0.3 震级后强度仍落在同一段内。
    let mut ordered = bands.to_vec();
    ordered.sort_by_key(|band| std::cmp::Reverse(band.max.saturating_sub(band.min)));
    for band in ordered {
        for magnitude in [4.5_f64, 5.0, 5.5, 6.0, 6.5] {
            for distance in (5..=400).step_by(5) {
                let hypocentral = (f64::from(distance).powi(2) + DEPTH_KM * DEPTH_KM).sqrt();
                let intensity = estimate_intensity(magnitude, hypocentral);
                if intensity < f64::from(band.min) || intensity > f64::from(band.max) {
                    continue;
                }
                // 震级修正后强度会上移，保证仍落在同一区间内。
                let revised = estimate_intensity(magnitude + CORRECTION_DELTA, hypocentral);
                if revised > f64::from(band.max) {
                    continue;
                }
                let delta_lat = f64::from(distance) / 111.32;
                let latitude = if target.point.latitude + delta_lat <= 85.0 {
                    target.point.latitude + delta_lat
                } else {
                    (target.point.latitude - delta_lat).max(-85.0)
                };
                return Some(DrillGeometry {
                    latitude,
                    longitude: target.point.longitude,
                    magnitude,
                    intensity,
                });
            }
        }
    }
    None
}

fn drill_event(
    source: &crate::source_registry::SourceDefinition,
    event_id: &str,
    report_num: u32,
    magnitude: f64,
    geometry: &DrillGeometry,
    title: &str,
) -> DisasterEvent {
    DisasterEvent {
        category: DisasterCategory::EarthquakeWarning,
        channel: source.channel,
        source: source.id.to_string(),
        event_id: event_id.to_string(),
        revision: report_num.to_string(),
        report_num,
        title: title.to_string(),
        description: "这是一条演练数据".to_string(),
        latitude: Some(geometry.latitude),
        longitude: Some(geometry.longitude),
        magnitude: Some(magnitude),
        depth_km: Some(DEPTH_KM),
        affected_regions: vec!["演练区域".to_string()],
        radius_km: None,
        level: 2,
        occurred_at: current_utc_timestamp(),
        final_report: false,
        cancel: false,
        training: true,
    }
}

async fn deliver(
    runtime: &EventRuntime,
    storage: &Storage,
    coordinator: &EventCoordinator,
    event: DisasterEvent,
) -> Result<usize> {
    storage
        .inner()
        .ingest_with_cursor(event.channel, vec![event], None)
        .context("failed to ingest the drill event")?;
    let Some(job) = coordinator.process_next().context("coordinator failed")? else {
        return Ok(0);
    };
    let batch_ids = runtime.process_match_job(job).await?;
    let mut delivered = 0;
    for batch_id in batch_ids {
        let Some(batch) = storage.inner().pending_delivery_batch(batch_id)? else {
            continue;
        };
        runtime.process_delivery_batch(batch).await?;
        delivered += 1;
    }
    Ok(delivered)
}

fn current_utc_timestamp() -> String {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |duration| duration.as_secs());
    let days = i64::try_from(now / 86_400).unwrap_or_default();
    let seconds = i64::try_from(now % 86_400).unwrap_or_default();
    civil_from_days(days, seconds)
}

fn civil_from_days(days: i64, seconds: i64) -> String {
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let year = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if month <= 2 { year + 1 } else { year };
    let hour = seconds / 3_600;
    let minute = (seconds % 3_600) / 60;
    let second = seconds % 60;
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}Z")
}
