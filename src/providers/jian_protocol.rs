use crate::models::{DisasterCategory, DisasterEvent, ProviderChannel};
use crate::source_registry;

use super::value;

/// Jian Project 单个来源解析后的事件批次（用于 `/all` 快照分发与 md5 去重提交）
pub struct JianBatch {
    pub source: String,
    pub md5: Option<String>,
    pub events: Vec<DisasterEvent>,
}

/// Jian Project 服务端返回的控制/鉴权错误帧
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JianErrorFrame {
    pub code: Option<u32>,
    pub error: Option<String>,
    pub message: Option<String>,
}

/// 解析 Jian Project 服务端下发的错误帧（`type == "error"` 或 `ok == false`）
pub fn parse_jian_error_frame(root: &serde_json::Value) -> Option<JianErrorFrame> {
    let is_error_type = root.get("type").and_then(serde_json::Value::as_str) == Some("error");
    let is_ok_false = root.get("ok").and_then(serde_json::Value::as_bool) == Some(false);
    if !is_error_type && !is_ok_false {
        return None;
    }
    let code = root
        .get("code")
        .and_then(serde_json::Value::as_u64)
        .and_then(|number| u32::try_from(number).ok());
    let error = json_string(root, &["error"]);
    let message = json_string(root, &["message"]);
    Some(JianErrorFrame {
        code,
        error,
        message,
    })
}

/// 解析 `/all` 连接建立后的初始快照帧（`type == "all"`），兼容全角 `source：` 与半角 `source:` 前缀
pub fn parse_jian_snapshot(root: &serde_json::Value) -> Vec<(String, anyhow::Result<JianBatch>)> {
    root.as_object()
        .into_iter()
        .flatten()
        .filter_map(|(key, snapshot)| {
            let source = strip_snapshot_source_prefix(key)?;
            jian_source_category(source)?;
            let data = snapshot.get("Data")?;
            if data.is_null() {
                return None;
            }
            let md5 = snapshot
                .get("md5")
                .and_then(serde_json::Value::as_str)
                .filter(|md5| !md5.is_empty())
                .map(ToOwned::to_owned);
            let parsed = parse_jian_payload(source, data, md5.as_deref()).map(|events| JianBatch {
                source: source.to_string(),
                md5,
                events,
            });
            Some((source.to_string(), parsed))
        })
        .collect()
}

/// 解析 `/all` 增量推送单源信封（`{"type":"<source>","Data":{...},"md5":"..."}`）
pub fn parse_jian_update_value(root: &serde_json::Value) -> anyhow::Result<Vec<DisasterEvent>> {
    let Some(source) = root.get("type").and_then(serde_json::Value::as_str) else {
        return Ok(Vec::new());
    };
    if jian_source_category(source).is_none() {
        return Ok(Vec::new());
    }
    let data = root
        .get("Data")
        .filter(|value| !value.is_null())
        .ok_or_else(|| anyhow::anyhow!("Jian Project {source} update is missing Data"))?;
    parse_jian_payload(
        source,
        data,
        root.get("md5").and_then(serde_json::Value::as_str),
    )
}

#[cfg(test)]
pub fn parse_jian_update(message: &str) -> anyhow::Result<Vec<DisasterEvent>> {
    let root: serde_json::Value = serde_json::from_str(message)?;
    parse_jian_update_value(&root)
}

/// 解析 Jian Project 单个来源的数据载荷并附加 md5 修订号
pub fn parse_jian_payload(
    source: &str,
    data: &serde_json::Value,
    md5: Option<&str>,
) -> anyhow::Result<Vec<DisasterEvent>> {
    let mut events = parse_jian_source(source, data)?;
    if events.is_empty() && source != "typhoon" {
        anyhow::bail!("Jian Project {source} update does not match its documented schema");
    }
    if let Some(md5) = md5.filter(|md5| !md5.is_empty()) {
        for event in &mut events {
            event.revision = if event.revision.is_empty() {
                md5.to_string()
            } else {
                format!("{}:{md5}", event.revision)
            };
        }
    }
    Ok(events)
}

/// 解析 Jian Project 实时台风 GET 接口（`/get/typhoon.json`）返回的顶级数组
pub fn parse_jian_typhoons(data: &serde_json::Value) -> anyhow::Result<Vec<DisasterEvent>> {
    let items = data
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("Jian Project typhoon response must be a JSON array"))?;
    items
        .iter()
        .map(|item| {
            let id = json_string(item, &["id"])
                .ok_or_else(|| anyhow::anyhow!("Jian Project typhoon item is missing id"))?;
            let name = json_string(item, &["name", "name_en"]).unwrap_or_else(|| id.clone());
            let power = json_optional_u32(item, &["power"]);
            let pressure = json_optional_u32(item, &["pressure"]);
            let wind_speed = value::f64(item, &["windSpeed"]);
            let move_direction = json_string(item, &["moveDirection"]);
            let move_speed = value::f64(item, &["moveSpeed"]);
            let intensity_label = json_string(item, &["type"]).unwrap_or_default();
            let latitude =
                value::f64(item, &["latitude"]).filter(|lat| (-90.0..=90.0).contains(lat));
            let longitude =
                value::f64(item, &["longitude"]).filter(|lon| (-180.0..=180.0).contains(lon));
            let radius_km = parse_wind_radius(item.get("radius7"));
            let update_time = format_jian_time(item, &["updateTime"]).unwrap_or_default();

            let mut details = Vec::new();
            if !intensity_label.is_empty() {
                details.push(intensity_label.clone());
            }
            details.push(format!(
                "风力{}级",
                power.map_or_else(|| "未知".to_string(), |value| value.to_string())
            ));
            if let Some(speed) = wind_speed {
                details.push(format!("风速{speed:.0}m/s"));
            }
            if let Some(hpa) = pressure {
                details.push(format!("气压{hpa}hPa"));
            }
            if let Some(direction) = move_direction {
                if let Some(speed) = move_speed {
                    details.push(format!("移向{direction} {speed:.0}km/h"));
                } else {
                    details.push(format!("移向{direction}"));
                }
            }

            let revision =
                typhoon_revision(&update_time, latitude, longitude, power, &intensity_label);
            Ok(DisasterEvent {
                category: DisasterCategory::Typhoon,
                channel: ProviderChannel::JianProject,
                source: "jian.typhoon".to_string(),
                event_id: id,
                revision,
                report_num: 0,
                title: format!("台风 {name}"),
                description: details.join(" · "),
                latitude,
                longitude,
                magnitude: None,
                depth_km: None,
                affected_regions: Vec::new(),
                radius_km,
                level: if power.is_some_and(|value| value >= 14) {
                    4
                } else if power.is_some_and(|value| value >= 10) {
                    3
                } else {
                    1
                },
                occurred_at: update_time,
                final_report: false,
                cancel: false,
                training: false,
            })
        })
        .collect()
}

/// 查询 Jian Project 源键对应的灾种分类
pub fn jian_source_category(source: &str) -> Option<DisasterCategory> {
    source_registry::find_provider(ProviderChannel::JianProject, source)
        .map(|definition| definition.category)
}

fn strip_snapshot_source_prefix(key: &str) -> Option<&str> {
    if key == "type" {
        return None;
    }
    key.strip_prefix("source：")
        .or_else(|| key.strip_prefix("source:"))
        .map(str::trim)
        .filter(|source| !source.is_empty())
}

fn parse_jian_source(source: &str, data: &serde_json::Value) -> anyhow::Result<Vec<DisasterEvent>> {
    match jian_source_category(source) {
        Some(DisasterCategory::WeatherWarning) => Ok(parse_weather(data).into_iter().collect()),
        Some(DisasterCategory::Tsunami) => Ok(parse_tsunami(source, data).into_iter().collect()),
        Some(DisasterCategory::Typhoon) => parse_jian_typhoons(data),
        Some(
            category @ (DisasterCategory::EarthquakeWarning | DisasterCategory::EarthquakeReport),
        ) => Ok(parse_earthquake(source, data, category)
            .into_iter()
            .collect()),
        None => Ok(Vec::new()),
    }
}

fn parse_earthquake(
    source: &str,
    data: &serde_json::Value,
    category: DisasterCategory,
) -> Option<DisasterEvent> {
    let latitude =
        value::f64(data, &["latitude"]).filter(|latitude| (-90.0..=90.0).contains(latitude));
    let longitude =
        value::f64(data, &["longitude"]).filter(|longitude| (-180.0..=180.0).contains(longitude));
    let magnitude = data.get("magnitude").and_then(value::as_f64);
    let place = preferred_place_name(data);
    let occurred_at = format_jian_time(
        data,
        &[
            "originTime",
            "shockTime",
            "reportTime",
            "createTime",
            "updateTime",
        ],
    )
    .unwrap_or_default();

    let event_id = json_string(data, &["id", "eventId"])
        .or_else(|| fallback_earthquake_id(&occurred_at, latitude, longitude, magnitude))?;
    // 至少具备坐标、震级或地名之一，拒绝结构完全不符的脏载荷
    if latitude.zip(longitude).is_none() && magnitude.is_none() && place.is_empty() {
        return None;
    }

    let report_num = value::u32(data, &["number", "serial", "updates"]);
    let info_type = json_string(data, &["infoType"]).unwrap_or_default();
    let info_type_name = json_string(data, &["infoTypeName"]).unwrap_or_default();
    let intensity = json_string(data, &["intensity", "MaxIntensity"]);
    let final_report = value::bool(data, &["isFinal", "final", "Final"]);
    let cancel = value::bool(data, &["isCancel", "cancel", "Cancel"])
        || info_type == "取消"
        || info_type_name == "取消";
    let training = value::bool(data, &["isTraining", "training", "Training"]);

    let mut desc_parts = Vec::new();
    if let Some(mag) = magnitude {
        desc_parts.push(format!("M{mag:.1}"));
    }
    if !place.is_empty() {
        desc_parts.push(place.clone());
    }
    if let Some(max_intensity) = intensity {
        desc_parts.push(format!("最大震度{max_intensity}"));
    }
    if !info_type_name.is_empty() {
        desc_parts.push(info_type_name);
    }

    let revision = earthquake_revision(data, report_num, &occurred_at);
    let affected_regions = earthquake_regions(data);

    Some(DisasterEvent {
        category,
        channel: ProviderChannel::JianProject,
        source: format!("jian.{source}"),
        event_id,
        revision,
        report_num,
        title: match category {
            DisasterCategory::EarthquakeWarning => format!("地震预警 {place}").trim().to_string(),
            _ => format!("地震信息 {place}").trim().to_string(),
        },
        description: desc_parts.join(" "),
        latitude,
        longitude,
        magnitude,
        depth_km: flexible_depth(data.get("depth")),
        affected_regions,
        radius_km: None,
        level: magnitude.map_or(1, severity_from_magnitude),
        occurred_at,
        final_report,
        cancel,
        training,
    })
}

fn parse_weather(data: &serde_json::Value) -> Option<DisasterEvent> {
    let title = json_string(data, &["title", "headline"])?;
    let headline = json_string(data, &["headline"]).unwrap_or_default();
    let code = json_string(data, &["type"]).unwrap_or_default();
    let affected_regions = weather_regions(data, &title, &headline);
    let cancel = value::bool(data, &["cancel", "Cancel", "isCancel"])
        || title.contains("解除")
        || headline.contains("解除");
    let occurred_at = format_jian_time(data, &["originTime", "effective"]).unwrap_or_default();
    let revision = json_string(
        data,
        &["originTime", "relieveTime", "headline", "description"],
    )
    .unwrap_or_else(|| occurred_at.clone());
    let latitude =
        value::f64(data, &["latitude"]).filter(|latitude| (-90.0..=90.0).contains(latitude));
    let longitude =
        value::f64(data, &["longitude"]).filter(|longitude| (-180.0..=180.0).contains(longitude));

    Some(DisasterEvent {
        category: DisasterCategory::WeatherWarning,
        channel: ProviderChannel::JianProject,
        source: "jian.weather".to_string(),
        event_id: json_string(data, &["id"]).unwrap_or_else(|| title.clone()),
        revision,
        report_num: 0,
        title: title.clone(),
        description: json_string(data, &["description", "headline"]).unwrap_or_default(),
        latitude,
        longitude,
        magnitude: None,
        depth_km: None,
        affected_regions,
        radius_km: None,
        level: weather_severity(&code, &headline, &title),
        occurred_at,
        final_report: false,
        cancel,
        training: false,
    })
}

fn parse_tsunami(source: &str, data: &serde_json::Value) -> Option<DisasterEvent> {
    let raw_id = json_string(data, &["id", "code", "eventId", "headline"])?;
    let event_id = match source {
        "cwa-tsunami" => json_string(data, &["headline"])
            .map(|no| format!("cwa_tsu_{no}"))
            .unwrap_or(raw_id),
        "usgs-tsunami" => match (
            json_string(data, &["center"]),
            json_string(data, &["eventId"]),
        ) {
            (Some(center), Some(id)) => format!("{center}-{id}"),
            _ => raw_id,
        },
        _ => raw_id,
    };

    let level_text = json_string(data, &["level"]).unwrap_or_default();
    let info_type_name = json_string(data, &["infoTypeName"]).unwrap_or_default();
    let message_type = json_string(data, &["messageType"]).unwrap_or_default();
    let report_num = value::u32(data, &["number", "batch", "serial"]);
    let title = json_string(data, &["title", "headline"]).unwrap_or_else(|| "海啸预警".to_string());
    let occurred_at =
        format_jian_time(data, &["originTime", "issueTime", "shockTime"]).unwrap_or_default();

    let all_areas_cleared = data
        .get("area")
        .and_then(serde_json::Value::as_array)
        .is_some_and(|areas| {
            !areas.is_empty() && areas.iter().all(|area| value::bool(area, &["cleared"]))
        });
    let cancel = value::bool(data, &["cancel", "isCancel", "Cancel"])
        || info_type_name == "取消"
        || message_type.eq_ignore_ascii_case("cancel")
        || level_text == "解除"
        || level_text.to_ascii_lowercase().contains("cancel")
        || (value::bool(data, &["cleared"]) && all_areas_cleared);

    let level = if cancel {
        0
    } else {
        tsunami_severity(source, &level_text, &title)
    };
    let affected_regions = tsunami_regions(data, cancel);

    let mut desc_parts = Vec::new();
    if !level_text.is_empty() {
        desc_parts.push(level_text);
    }
    if let Some(detail) = json_string(data, &["description", "headline", "place", "placeName"]) {
        desc_parts.push(detail);
    }
    let revision = if report_num > 0 {
        report_num.to_string()
    } else {
        occurred_at.clone()
    };

    let latitude =
        value::f64(data, &["latitude"]).filter(|latitude| (-90.0..=90.0).contains(latitude));
    let longitude =
        value::f64(data, &["longitude"]).filter(|longitude| (-180.0..=180.0).contains(longitude));

    Some(DisasterEvent {
        category: DisasterCategory::Tsunami,
        channel: ProviderChannel::JianProject,
        source: format!("jian.{source}"),
        event_id,
        revision,
        report_num,
        title,
        description: desc_parts.join(" "),
        latitude,
        longitude,
        magnitude: value::f64(data, &["magnitude"]),
        depth_km: flexible_depth(data.get("depth")),
        affected_regions,
        radius_km: None,
        level,
        occurred_at,
        final_report: false,
        cancel,
        training: false,
    })
}

/// 优先选取 Jian Project 提供的中文地名（`placename_zh`），缺省回退至 `placeName` / `title`
fn preferred_place_name(data: &serde_json::Value) -> String {
    json_string(data, &["placename_zh", "placeName", "title"]).unwrap_or_default()
}

fn earthquake_revision(data: &serde_json::Value, report_num: u32, occurred_at: &str) -> String {
    let mut parts = Vec::new();
    if report_num > 0 {
        parts.push(report_num.to_string());
    }
    if let Some(telegram) = json_string(data, &["telegram"]) {
        parts.push(telegram);
    }
    if let Some(info_type_name) = json_string(data, &["infoTypeName"]) {
        parts.push(info_type_name);
    }
    if let Some(report_time) = json_string(data, &["reportTime"]) {
        parts.push(report_time);
    }
    if parts.is_empty() && !occurred_at.is_empty() {
        parts.push(occurred_at.to_string());
    }
    parts.join(":")
}

fn earthquake_regions(data: &serde_json::Value) -> Vec<String> {
    let mut regions = Vec::new();
    for key in ["province", "maxIntensityArea"] {
        collect_string_or_array(data.get(key), &mut regions);
    }
    for key in ["warnArea", "intensityAreas"] {
        if let Some(items) = data.get(key).and_then(serde_json::Value::as_array) {
            for item in items {
                if let Some(name) = json_string(item, &["name"]) {
                    regions.push(name);
                }
            }
        }
    }
    regions.sort();
    regions.dedup();
    regions
}

/// 提取气象预警最细粒度的生效行政区，严禁把区县级预警的上级省/市一起塞入匹配列表导致跨市误推
fn weather_regions(data: &serde_json::Value, title: &str, headline: &str) -> Vec<String> {
    if let Some(district) = json_string(data, &["district"])
        && district != "全国"
    {
        return vec![district];
    }
    if let Some(city) = json_string(data, &["city"])
        && city != "全国"
    {
        return vec![city];
    }
    if let Some(province) = json_string(data, &["province"])
        && province != "全国"
    {
        return vec![province];
    }
    for text in [headline, title] {
        if let Some((issuer, _)) = text.split_once("气象台") {
            let region = issuer.trim();
            if !region.is_empty() && region.chars().count() <= 80 {
                return vec![region.to_string()];
            }
        }
    }
    Vec::new()
}

/// 解析气象预警严重度（1=蓝, 2=黄, 3=橙, 4=红）
/// Jian Project 图标码规则：`p00 + 类型2位 + 等级3位`（001红 / 002橙 / 003黄 / 004蓝）
fn weather_severity(code: &str, headline: &str, title: &str) -> u8 {
    let lower = code.trim().to_ascii_lowercase();
    if lower.starts_with('p') && lower.len() >= 5 {
        if lower.ends_with("001") {
            return 4;
        }
        if lower.ends_with("002") {
            return 3;
        }
        if lower.ends_with("003") {
            return 2;
        }
        if lower.ends_with("004") {
            return 1;
        }
    }
    if lower.contains("red") {
        return 4;
    }
    if lower.contains("orange") {
        return 3;
    }
    if lower.contains("yellow") {
        return 2;
    }
    if lower.contains("blue") {
        return 1;
    }
    for text in [headline, title] {
        if text.contains("红色") || text.contains("红") || text.contains("Ⅰ级") {
            return 4;
        }
        if text.contains("橙色") || text.contains("橙") || text.contains("Ⅱ级") {
            return 3;
        }
        if text.contains("黄色") || text.contains("黄") || text.contains("Ⅲ级") {
            return 2;
        }
        if text.contains("蓝色") || text.contains("蓝") || text.contains("Ⅳ级") {
            return 1;
        }
    }
    1
}

/// 解析多机构海啸预警严重度（1..=4）
fn tsunami_severity(source: &str, level: &str, title: &str) -> u8 {
    let trimmed = level.trim();
    match source {
        "jma-tsunami" => {
            if trimmed.contains("大津波") || title.contains("大津波") {
                4
            } else if trimmed.contains("津波警報") {
                3
            } else if trimmed.contains("津波注意報") {
                2
            } else if trimmed.contains("津波予報") {
                1
            } else {
                0
            }
        }
        "usgs-tsunami" => {
            let lower = trimmed.to_ascii_lowercase();
            if lower.contains("warning") {
                4
            } else if lower.contains("advisory") {
                3
            } else if lower.contains("watch") {
                2
            } else {
                // Information / Statement 及其他提示级海啸通告统一映射为 1 级
                1
            }
        }
        _ => {
            if trimmed.contains("红") || trimmed.contains("紅") || trimmed.contains("海嘯警報")
            {
                4
            } else if trimmed.contains("橙") || trimmed.contains("橘") {
                3
            } else if trimmed.contains("黄")
                || trimmed.contains("黃")
                || trimmed.contains("海嘯警訊")
            {
                2
            } else {
                // 蓝色 / 绿色 / 信息 / 海嘯消息等基础海啸情报映射为 1 级
                1
            }
        }
    }
}

fn tsunami_regions(data: &serde_json::Value, include_cleared: bool) -> Vec<String> {
    let mut regions = Vec::new();
    if let Some(areas) = data.get("area").and_then(serde_json::Value::as_array) {
        for area in areas {
            if !include_cleared && value::bool(area, &["cleared"]) {
                continue;
            }
            if let Some(name) = json_string(area, &["name"]) {
                regions.push(name);
            }
        }
    }
    if let Some(forecasts) = data.get("forecasts").and_then(serde_json::Value::as_array) {
        for forecast in forecasts {
            for key in ["province", "forecastArea", "forecastPoint"] {
                collect_string_or_array(forecast.get(key), &mut regions);
            }
        }
    }
    if let Some(area_desc) = json_string(data, &["areaDesc"]) {
        for part in area_desc.split([';', ',']) {
            let trimmed = part.trim();
            if !trimmed.is_empty() && trimmed.chars().count() <= 80 {
                regions.push(trimmed.to_string());
            }
        }
    }
    if regions.is_empty()
        && let Some(place) = json_string(data, &["place", "placeName"])
    {
        regions.push(place);
    }
    regions.sort();
    regions.dedup();
    regions
}

/// 解析台风七级风圈半径，兼容单数值与四象限字符串（如 `"400|300|300|300"` 取最大象限半径）
fn parse_wind_radius(value: Option<&serde_json::Value>) -> Option<f64> {
    let value = value?;
    if let Some(number) = value::as_f64(value) {
        return (number > 0.0).then_some(number);
    }
    let text = value.as_str()?.trim();
    text.split('|')
        .filter_map(|part| part.trim().parse::<f64>().ok())
        .filter(|number| number.is_finite() && *number > 0.0)
        .max_by(f64::total_cmp)
}

fn typhoon_revision(
    update_time: &str,
    latitude: Option<f64>,
    longitude: Option<f64>,
    power: Option<u32>,
    intensity_label: &str,
) -> String {
    let lat = latitude.map_or_else(|| "-".to_string(), |value| format!("{value:.2}"));
    let lon = longitude.map_or_else(|| "-".to_string(), |value| format!("{value:.2}"));
    let pwr = power.map_or_else(|| "-".to_string(), |value| value.to_string());
    format!("{update_time}:{lat}:{lon}:{pwr}:{intensity_label}")
}

/// 将 Jian Project 的时间字段（Unix 毫秒时间戳或日期时间字符串）标准化为可读时间串
/// 数值时间戳统一转为北京时间（UTC+8，`YYYY-MM-DD HH:MM:SS`），确保跨渠道关联与过期判断一致
fn format_jian_time(data: &serde_json::Value, keys: &[&str]) -> Option<String> {
    keys.iter().find_map(|key| {
        let value = data.get(*key)?;
        if let Some(millis) = value.as_i64() {
            return format_epoch_to_utc8(millis);
        }
        if let Some(millis) = value.as_u64().and_then(|number| i64::try_from(number).ok()) {
            return format_epoch_to_utc8(millis);
        }
        if let Some(text) = value.as_str() {
            let trimmed = text.trim();
            if trimmed.is_empty() {
                return None;
            }
            if trimmed.bytes().all(|byte| byte.is_ascii_digit())
                && let Ok(millis) = trimmed.parse::<i64>()
            {
                return format_epoch_to_utc8(millis);
            }
            return Some(trimmed.to_string());
        }
        None
    })
}

/// 将 Unix 秒或毫秒时间戳格式化为北京时间（UTC+8，`YYYY-MM-DD HH:MM:SS`）
pub fn format_epoch_to_utc8(timestamp: i64) -> Option<String> {
    if timestamp <= 0 {
        return None;
    }
    // 兼容 10 位 Unix 秒级时间戳与 13 位毫秒时间戳
    let epoch_secs = if timestamp >= 100_000_000_000 {
        timestamp.div_euclid(1_000)
    } else {
        timestamp
    };
    let china_secs = epoch_secs.checked_add(8 * 3_600)?;
    let days = china_secs.div_euclid(86_400);
    let secs_of_day = china_secs.rem_euclid(86_400);
    let (year, month, day) = civil_from_days(days);
    if !(1970..=9999).contains(&year) {
        return None;
    }
    let hour = secs_of_day / 3_600;
    let minute = (secs_of_day % 3_600) / 60;
    let second = secs_of_day % 60;
    Some(format!(
        "{year:04}-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02}"
    ))
}

/// Howard Hinnant 历法换算：自 Unix 纪元（1970-01-01）起的天数转为公历年月日
fn civil_from_days(days_since_unix_epoch: i64) -> (i64, i64, i64) {
    let z = days_since_unix_epoch + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let year_base = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = mp + if mp < 10 { 3 } else { -9 };
    let year = year_base + i64::from(month <= 2);
    (year, month, day)
}

fn json_string(data: &serde_json::Value, keys: &[&str]) -> Option<String> {
    keys.iter().find_map(|key| {
        data.get(*key)
            .and_then(|value| {
                value
                    .as_str()
                    .map(|text| text.trim().to_string())
                    .or_else(|| value.as_i64().map(|number| number.to_string()))
            })
            .filter(|value| !value.is_empty())
    })
}

fn json_optional_u32(data: &serde_json::Value, keys: &[&str]) -> Option<u32> {
    keys.iter().find_map(|key| {
        data.get(*key).and_then(|value| {
            value
                .as_u64()
                .and_then(|number| u32::try_from(number).ok())
                .or_else(|| value.as_str().and_then(|text| text.trim().parse().ok()))
        })
    })
}

fn flexible_depth(value: Option<&serde_json::Value>) -> Option<f64> {
    let value = value?;
    if let Some(number) = value::as_f64(value) {
        return (number >= 0.0).then_some(number);
    }
    let text = value.as_str()?.trim();
    let numeric_prefix = text
        .char_indices()
        .take_while(|(_, character)| {
            character.is_ascii_digit() || matches!(character, '.' | '+' | '-')
        })
        .last()
        .map(|(index, character)| index + character.len_utf8())?;
    text[..numeric_prefix]
        .parse::<f64>()
        .ok()
        .filter(|number| number.is_finite() && *number >= 0.0)
}

fn collect_string_or_array(value: Option<&serde_json::Value>, output: &mut Vec<String>) {
    let Some(value) = value else {
        return;
    };
    if let Some(items) = value.as_array() {
        for item in items {
            if let Some(text) = item.as_str().map(str::trim).filter(|text| !text.is_empty()) {
                output.push(text.to_string());
            }
        }
    } else if let Some(text) = value
        .as_str()
        .map(str::trim)
        .filter(|text| !text.is_empty())
    {
        output.push(text.to_string());
    }
}

fn fallback_earthquake_id(
    occurred_at: &str,
    latitude: Option<f64>,
    longitude: Option<f64>,
    magnitude: Option<f64>,
) -> Option<String> {
    if occurred_at.is_empty() {
        return None;
    }
    Some(format!(
        "{occurred_at}:{:.3}:{:.3}:{:.1}",
        latitude?, longitude?, magnitude?
    ))
}

fn severity_from_magnitude(magnitude: f64) -> u8 {
    if magnitude >= 7.0 {
        4
    } else if magnitude >= 6.0 {
        3
    } else if magnitude >= 5.0 {
        2
    } else {
        1
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::parse_event_epoch;

    #[test]
    fn converts_unix_millis_to_utc8_and_roundtrips_with_event_aggregator() -> anyhow::Result<()> {
        // 2026-08-20 11:00:58 UTC+8 == 1787194858000 ms
        let formatted = format_epoch_to_utc8(1_787_194_858_000)
            .ok_or_else(|| anyhow::anyhow!("expected formatted timestamp"))?;
        anyhow::ensure!(formatted == "2026-08-20 11:00:58", "got {formatted}");

        // 闰年边界验证：2024-02-29 23:59:59 UTC+8 == 1709222399000 ms
        let leap = format_epoch_to_utc8(1_709_222_399_000)
            .ok_or_else(|| anyhow::anyhow!("expected leap timestamp"))?;
        anyhow::ensure!(leap == "2024-02-29 23:59:59", "got {leap}");

        let events = parse_jian_update(
            r#"{"type":"cea","Data":{"id":"202608201100.0001","number":2,"originTime":1787194858000,"latitude":35.789,"longitude":115.7,"depth":16,"magnitude":4.1,"placeName":"山东菏泽市郓城县"},"md5":"cea-md5"}"#,
        )?;
        anyhow::ensure!(events.len() == 1);
        anyhow::ensure!(events[0].occurred_at == "2026-08-20 11:00:58");
        anyhow::ensure!(parse_event_epoch(&events[0]) == Some(1_787_194_858));
        Ok(())
    }

    #[test]
    fn parses_all_snapshot_with_fullwidth_and_ascii_source_prefixes() -> anyhow::Result<()> {
        let batches = parse_jian_snapshot(&serde_json::json!({
            "type": "all",
            "source：weather": {
                "Data": {
                    "id": "32031241600000_20260729124523",
                    "title": "江苏省徐州市铜山区发布强对流黄色预警",
                    "headline": "铜山区气象台发布强对流黄色预警[Ⅲ级/较重]",
                    "originTime": "2026/07/29 12:45",
                    "province": "江苏省",
                    "city": "徐州市",
                    "district": "铜山区",
                    "latitude": 34.1929,
                    "longitude": 117.1839,
                    "type": "p0000003",
                    "description": "预计将出现强对流天气"
                },
                "md5": "weather-md5"
            },
            "source:cenc": {
                "Data": {
                    "id": "CD.20260819132221.000_M",
                    "originTime": 1787116941000i64,
                    "latitude": 37.84,
                    "longitude": 95.62,
                    "depth": 10.0,
                    "magnitude": 3.7,
                    "placeName": "青海海西州直辖区",
                    "infoTypeName": "[正式测定]"
                },
                "md5": "cenc-md5"
            },
            "source：neo": {
                "Data": {"id": "ignored-asteroid"},
                "md5": "neo-md5"
            }
        }));
        anyhow::ensure!(batches.len() == 2);
        let weather = batches
            .iter()
            .find(|(source, _)| source == "weather")
            .and_then(|(_, result)| result.as_ref().ok())
            .ok_or_else(|| anyhow::anyhow!("missing weather batch"))?;
        anyhow::ensure!(weather.events.len() == 1);
        anyhow::ensure!(weather.events[0].source == "jian.weather");
        anyhow::ensure!(weather.events[0].level == 2);
        // 必须只包含最细粒度的区县，避免误推送到同省其他城市
        anyhow::ensure!(weather.events[0].affected_regions == vec!["铜山区".to_string()]);
        Ok(())
    }

    #[test]
    fn parses_jma_eew_flags_and_jma_vxse51_without_coordinates() -> anyhow::Result<()> {
        let jma_eew = parse_jian_update(
            r#"{"type":"jma-eew","Data":{"id":"20260820083831","originTime":"2026-08-20T08:38:21+09:00","latitude":36.5,"longitude":140.6,"depth":70.0,"magnitude":3.5,"placeName":"茨城県北部","infoTypeName":"予報","intensity":"2","serial":3,"isWarn":false,"isFinal":true,"isCancel":false,"isTraining":true,"warnArea":[{"name":"茨城県北部"}]},"md5":"eew-md5"}"#,
        )?;
        anyhow::ensure!(jma_eew.len() == 1);
        let event = &jma_eew[0];
        anyhow::ensure!(event.category == DisasterCategory::EarthquakeWarning);
        anyhow::ensure!(event.report_num == 3);
        anyhow::ensure!(event.final_report);
        anyhow::ensure!(!event.cancel);
        anyhow::ensure!(event.training);
        anyhow::ensure!(parse_event_epoch(event).is_some());

        let vxse51 = parse_jian_update(
            r#"{"type":"jma","Data":{"id":"20261113105223","originTime":"2026-11-13T10:52:00+09:00","magnitude":"調査中","placeName":"調査中","infoTypeName":"[震度速报]","intensity":"3","telegram":"VXSE51","intensityAreas":[{"code":"741","intensity":"3","name":"熊本県熊本"}]},"md5":"vxse51"}"#,
        )?;
        anyhow::ensure!(vxse51.len() == 1);
        anyhow::ensure!(vxse51[0].magnitude.is_none());
        anyhow::ensure!(vxse51[0].latitude.is_none());
        anyhow::ensure!(vxse51[0].affected_regions == vec!["熊本県熊本".to_string()]);
        Ok(())
    }

    #[test]
    fn parses_all_four_tsunami_sources_and_cancellations() -> anyhow::Result<()> {
        let nmefc = parse_jian_update(
            r#"{"type":"nmefc-tsunami","Data":{"id":"nmefc_1","title":"海啸警报 · 台湾东部海域","level":"黄色","number":2,"originTime":1789661441000,"latitude":24.1,"longitude":122.0,"magnitude":7.2,"place":"台湾东部海域","description":"发布黄色海啸警报"},"md5":"t1"}"#,
        )?;
        anyhow::ensure!(nmefc[0].level == 2);
        anyhow::ensure!(nmefc[0].report_num == 2);
        anyhow::ensure!(!nmefc[0].cancel);

        let cwa = parse_jian_update(
            r#"{"type":"cwa-tsunami","Data":{"id":"cwa_tsu_112001_3","title":"海嘯警報 · 日本本州東方海域","level":"紅色","headline":"112001","number":3,"originTime":1692202680000,"place":"日本本州東方海域"},"md5":"t2"}"#,
        )?;
        anyhow::ensure!(cwa[0].event_id == "cwa_tsu_112001");
        anyhow::ensure!(cwa[0].level == 4);

        let jma = parse_jian_update(
            r#"{"type":"jma-tsunami","Data":{"id":"20110311144640","title":"大津波警報","level":"大津波警報","number":1,"originTime":1299822540000,"infoTypeName":"発表","cancel":false,"cleared":false,"area":[{"name":"宮城県","cleared":false},{"name":"岩手県","cleared":true}]},"md5":"t3"}"#,
        )?;
        anyhow::ensure!(jma[0].level == 4);
        anyhow::ensure!(jma[0].affected_regions == vec!["宮城県".to_string()]);

        let jma_cancel = parse_jian_update(
            r#"{"type":"jma-tsunami","Data":{"id":"20110311144640","title":"津波予報","level":"解除","number":2,"originTime":1299832540000,"infoTypeName":"取消","cancel":true,"cleared":true,"area":[]},"md5":"t4"}"#,
        )?;
        anyhow::ensure!(jma_cancel[0].cancel);
        anyhow::ensure!(jma_cancel[0].level == 0);

        let usgs = parse_jian_update(
            r#"{"type":"usgs-tsunami","Data":{"id":"PAAQ-1-toxos9","eventId":"toxos9","center":"PAAQ","number":1,"level":"Tsunami Advisory","title":"Tsunami Advisory","areaDesc":"Alaska Peninsula; Kodiak Island","issueTime":1763866165000},"md5":"t5"}"#,
        )?;
        anyhow::ensure!(usgs[0].event_id == "PAAQ-toxos9");
        anyhow::ensure!(usgs[0].level == 3);
        anyhow::ensure!(
            usgs[0].affected_regions
                == vec!["Alaska Peninsula".to_string(), "Kodiak Island".to_string()]
        );
        Ok(())
    }

    #[test]
    fn parses_jian_typhoon_quadrant_radius_and_empty_list() -> anyhow::Result<()> {
        let empty = parse_jian_typhoons(&serde_json::json!([]))?;
        anyhow::ensure!(empty.is_empty());

        let events = parse_jian_typhoons(&serde_json::json!([{
            "id": "202625",
            "name": "杜鹃",
            "latitude": 38.2,
            "longitude": 147.4,
            "moveDirection": "东北东",
            "moveSpeed": 50,
            "power": 14,
            "pressure": 955,
            "windSpeed": 42,
            "type": "强台风",
            "radius7": "400|300|280|320",
            "updateTime": "2026-09-22 08:00:00"
        }]))?;
        anyhow::ensure!(events.len() == 1);
        anyhow::ensure!(events[0].source == "jian.typhoon");
        anyhow::ensure!(events[0].radius_km == Some(400.0));
        anyhow::ensure!(events[0].level == 4);
        anyhow::ensure!(events[0].description.contains("气压955hPa"));
        Ok(())
    }

    #[test]
    fn parses_jian_error_frames_and_rejects_malformed_supported_updates() {
        let err_frame = parse_jian_error_frame(&serde_json::json!({
            "type": "error",
            "ok": false,
            "code": 4004,
            "error": "expired_access_token",
            "message": "access token expired"
        }));
        assert_eq!(
            err_frame,
            Some(JianErrorFrame {
                code: Some(4004),
                error: Some("expired_access_token".to_string()),
                message: Some("access token expired".to_string()),
            })
        );
        assert!(parse_jian_update(r#"{"type":"cenc"}"#).is_err());
        assert!(parse_jian_update(r#"{"type":"cenc","Data":{"unexpected":true}}"#).is_err());
        assert!(matches!(
            parse_jian_update(r#"{"type":"unknown_source","Data":{}}"#),
            Ok(events) if events.is_empty()
        ));
    }

    #[test]
    fn prefers_chinese_place_name_when_provided() -> anyhow::Result<()> {
        let events = parse_jian_update(
            r#"{"type":"kma-eew","Data":{"id":"2021007178","number":1,"originTime":1639469956000,"latitude":33.15,"longitude":126.24,"depth":0,"magnitude":5.3,"placeName":"제주 서귀포시","placename_zh":"济州特别自治道西归浦市","intensity":"Ⅵ"},"md5":"k1"}"#,
        )?;
        anyhow::ensure!(events[0].title == "地震预警 济州特别自治道西归浦市");
        anyhow::ensure!(events[0].category == DisasterCategory::EarthquakeWarning);
        Ok(())
    }

    #[test]
    fn classifies_every_registered_jian_ws_source() {
        let sample = serde_json::json!({
            "id": "evt-1",
            "originTime": 1787194858000i64,
            "latitude": 35.0,
            "longitude": 105.0,
            "magnitude": 5.2,
            "placeName": "测试地名",
            "title": "北京市气象台发布黄色预警",
            "type": "p0002003",
            "level": "黄色"
        });
        for definition in source_registry::SOURCES
            .iter()
            .filter(|source| source.channel == ProviderChannel::JianProject)
        {
            if definition.provider_key == "typhoon" {
                continue;
            }
            let parsed = parse_jian_source(definition.provider_key, &sample);
            assert!(
                matches!(parsed, Ok(ref events) if events.len() == 1 && events[0].category == definition.category && events[0].source == definition.id),
                "source {} failed classification: {parsed:?}",
                definition.id
            );
        }
    }
}
