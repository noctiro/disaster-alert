use crate::models::{AlertRule, DisasterCategory, ProviderChannel};
use serde::Serialize;

#[derive(Debug, Clone, Copy)]
pub(crate) struct SourceDefinition {
    pub(crate) id: &'static str,
    pub(crate) provider_key: &'static str,
    pub(crate) channel: ProviderChannel,
    pub(crate) category: DisasterCategory,
    pub(crate) group_id: &'static str,
    pub(crate) group_label: &'static str,
    pub(crate) label: &'static str,
    pub(crate) default_utc_offset_seconds: Option<i64>,
    /// Reserved sources keep a category's pipeline and rules exerciseable while
    /// no public provider publishes it. They are never offered to subscribers
    /// and `validate_sources` rejects them.
    pub(crate) hidden: bool,
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct SourceGroup {
    pub(crate) id: &'static str,
    pub(crate) label: &'static str,
    pub(crate) sources: Vec<SourceOption>,
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct CategoryOption {
    pub(crate) id: &'static str,
    pub(crate) label: &'static str,
    pub(crate) source_groups: Vec<SourceGroup>,
    pub(crate) default_alert: AlertRule,
}

#[derive(Debug, Clone, Copy, Serialize)]
pub(crate) struct SourceOption {
    pub(crate) id: &'static str,
    pub(crate) label: &'static str,
}

pub(crate) fn default_utc_offset_seconds(source: &str) -> Option<i64> {
    find(source).and_then(|definition| definition.default_utc_offset_seconds)
}

macro_rules! source {
    ($id:literal, $key:literal, $channel:ident, $category:ident, $group:literal, $group_label:literal, $label:literal, $offset:expr) => {
        SourceDefinition {
            id: $id,
            provider_key: $key,
            channel: ProviderChannel::$channel,
            category: DisasterCategory::$category,
            group_id: $group,
            group_label: $group_label,
            label: $label,
            default_utc_offset_seconds: $offset,
            hidden: false,
        }
    };
}

macro_rules! internal_source {
    ($id:literal, $key:literal, $channel:ident, $category:ident, $group:literal, $group_label:literal, $label:literal, $offset:expr) => {
        SourceDefinition {
            id: $id,
            provider_key: $key,
            channel: ProviderChannel::$channel,
            category: DisasterCategory::$category,
            group_id: $group,
            group_label: $group_label,
            label: $label,
            default_utc_offset_seconds: $offset,
            hidden: true,
        }
    };
}

pub(crate) const SOURCES: &[SourceDefinition] = &[
    source!(
        "wolfx.jma_eew",
        "jma_eew",
        Wolfx,
        EarthquakeWarning,
        "wolfx-earthquake-warning",
        "Wolfx 地震预警",
        "Wolfx 日本气象厅",
        Some(9 * 3600)
    ),
    source!(
        "wolfx.sc_eew",
        "sc_eew",
        Wolfx,
        EarthquakeWarning,
        "wolfx-earthquake-warning",
        "Wolfx 地震预警",
        "Wolfx 四川地震局",
        Some(8 * 3600)
    ),
    source!(
        "wolfx.cenc_eew",
        "cenc_eew",
        Wolfx,
        EarthquakeWarning,
        "wolfx-earthquake-warning",
        "Wolfx 地震预警",
        "Wolfx 中国地震台网",
        Some(8 * 3600)
    ),
    source!(
        "wolfx.fj_eew",
        "fj_eew",
        Wolfx,
        EarthquakeWarning,
        "wolfx-earthquake-warning",
        "Wolfx 地震预警",
        "Wolfx 福建地震局",
        Some(8 * 3600)
    ),
    source!(
        "wolfx.cq_eew",
        "cq_eew",
        Wolfx,
        EarthquakeWarning,
        "wolfx-earthquake-warning",
        "Wolfx 地震预警",
        "Wolfx 重庆地震局",
        Some(8 * 3600)
    ),
    internal_source!(
        "internal.report",
        "report",
        Wolfx,
        EarthquakeReport,
        "internal-report",
        "地震信息",
        "中国地震台网测定",
        Some(8 * 3600)
    ),
    internal_source!(
        "internal.report-regional",
        "report-regional",
        Wolfx,
        EarthquakeReport,
        "internal-report-regional",
        "地震信息",
        "省级地震局测定",
        Some(8 * 3600)
    ),
    internal_source!(
        "internal.weather",
        "weather",
        Wolfx,
        WeatherWarning,
        "internal-weather",
        "气象预警",
        "中国气象局气象预警",
        Some(8 * 3600)
    ),
    internal_source!(
        "internal.tsunami",
        "tsunami",
        Wolfx,
        Tsunami,
        "internal-tsunami",
        "海啸",
        "自然资源部海啸预警中心",
        Some(8 * 3600)
    ),
    internal_source!(
        "internal.typhoon",
        "typhoon",
        Wolfx,
        Typhoon,
        "internal-typhoon",
        "台风",
        "中国气象局活跃台风",
        Some(8 * 3600)
    ),
    source!(
        "huania.earlywarning",
        "earlywarning",
        Huania,
        EarthquakeWarning,
        "huania-earthquake-warning",
        "Huania 地震预警",
        "Huania 地震预警",
        None
    ),
];

pub(crate) fn find(id: &str) -> Option<&'static SourceDefinition> {
    SOURCES.iter().find(|source| source.id == id)
}

pub(crate) fn find_provider(
    channel: ProviderChannel,
    provider_key: &str,
) -> Option<&'static SourceDefinition> {
    SOURCES
        .iter()
        .find(|source| source.channel == channel && source.provider_key == provider_key)
}

pub(crate) fn category_options() -> Vec<CategoryOption> {
    DisasterCategory::ALL
        .into_iter()
        .map(|category| {
            let mut source_groups = Vec::<SourceGroup>::new();
            for source in SOURCES
                .iter()
                .filter(|source| !source.hidden && source.category == category)
            {
                if let Some(group) = source_groups
                    .iter_mut()
                    .find(|group| group.id == source.group_id)
                {
                    group.sources.push(SourceOption {
                        id: source.id,
                        label: source.label,
                    });
                } else {
                    source_groups.push(SourceGroup {
                        id: source.group_id,
                        label: source.group_label,
                        sources: vec![SourceOption {
                            id: source.id,
                            label: source.label,
                        }],
                    });
                }
            }
            CategoryOption {
                id: category.as_str(),
                label: category.label(),
                source_groups,
                default_alert: AlertRule::default_for(category),
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registry_ids_are_unique_and_every_source_is_grouped() {
        let ids = SOURCES
            .iter()
            .map(|source| source.id)
            .collect::<std::collections::HashSet<_>>();
        assert_eq!(ids.len(), SOURCES.len());
        let provider_keys = SOURCES
            .iter()
            .map(|source| (source.channel, source.provider_key))
            .collect::<std::collections::HashSet<_>>();
        assert_eq!(provider_keys.len(), SOURCES.len());
        let mut group_metadata = std::collections::HashMap::new();
        for source in SOURCES {
            let metadata = (source.category, source.group_label);
            assert_eq!(
                group_metadata.entry(source.group_id).or_insert(metadata),
                &metadata
            );
            assert_eq!(
                default_utc_offset_seconds(source.id),
                source.default_utc_offset_seconds
            );
            assert!(
                source
                    .default_utc_offset_seconds
                    .is_none_or(|offset| matches!(offset, 28_800 | 32_400))
            );
        }
        assert_eq!(
            category_options()
                .iter()
                .flat_map(|category| &category.source_groups)
                .map(|group| group.sources.len())
                .sum::<usize>(),
            SOURCES.iter().filter(|source| !source.hidden).count()
        );
    }

    #[test]
    fn source_time_contracts_are_declared_in_the_registry() {
        assert_eq!(default_utc_offset_seconds("wolfx.jma_eew"), Some(32_400));
        assert_eq!(default_utc_offset_seconds("wolfx.sc_eew"), Some(28_800));
        assert_eq!(default_utc_offset_seconds("huania.earlywarning"), None);
    }

    #[test]
    fn retired_fanstudio_sources_are_no_longer_registered() {
        assert!(find("fanstudio.cenc").is_none());
        assert!(
            SOURCES
                .iter()
                .all(|source| source.channel != ProviderChannel::FanStudio)
        );
    }

    /// Reserved sources keep every category matchable in tests while staying
    /// invisible to subscribers.
    #[test]
    fn reserved_sources_cover_categories_without_a_public_provider() {
        for category in [
            DisasterCategory::EarthquakeReport,
            DisasterCategory::WeatherWarning,
            DisasterCategory::Tsunami,
            DisasterCategory::Typhoon,
        ] {
            assert!(
                SOURCES
                    .iter()
                    .any(|source| source.hidden && source.category == category),
                "missing reserved source for {}",
                category.as_str()
            );
            assert!(
                category_options()
                    .iter()
                    .find(|option| option.id == category.as_str())
                    .is_some_and(|option| option.source_groups.is_empty()),
                "reserved sources leaked into {}",
                category.as_str()
            );
        }
    }

    /// The disaster categories FAN Studio used to feed keep their option entry
    /// so the subscription payload stays stable; only their source list is empty.
    #[test]
    fn categories_without_sources_keep_their_option_entry() {
        let options = category_options();
        assert_eq!(options.len(), DisasterCategory::ALL.len());
        for category in &options {
            let has_sources = !category.source_groups.is_empty();
            assert_eq!(
                has_sources,
                category.id == DisasterCategory::EarthquakeWarning.as_str(),
                "unexpected source groups for {}",
                category.id
            );
        }
    }
}

/// Stable fingerprint of the registry order and membership.
///
/// Compiled subscriptions store source membership as registry ordinals, so any
/// insert, removal, or reordering invalidates every persisted `source_mask`.
/// Persisting this fingerprint lets startup detect the drift and recompile.
pub(crate) fn fingerprint() -> [u8; 8] {
    let mut hash = 0xcbf2_9ce4_8422_2325_u64;
    for source in SOURCES {
        for byte in source
            .id
            .bytes()
            .chain(std::iter::once(0x1f))
            .chain(source.channel.as_str().bytes())
            .chain(std::iter::once(0x1f))
            .chain(source.category.as_str().bytes())
            .chain(std::iter::once(0x1f))
            .chain(std::iter::once(u8::from(source.hidden)))
            .chain(std::iter::once(0x1e))
        {
            hash ^= u64::from(byte);
            hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
    }
    hash.to_be_bytes()
}

#[cfg(test)]
mod fingerprint_tests {
    use super::*;

    #[test]
    fn fingerprint_tracks_registry_order_and_membership() {
        let baseline = fingerprint();
        assert_eq!(baseline, fingerprint());
        assert_ne!(baseline, [0_u8; 8]);
        // The retired provider must not be able to reappear unnoticed.
        assert!(SOURCES.iter().all(|source| source.id != "fanstudio.cenc"));
    }
}
