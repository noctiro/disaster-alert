use crate::events::MatchJob;
use crate::models::{
    DisasterCategory, DisasterEvent, IncidentRecord, MagnitudeCorrection, parse_event_epoch,
};
use crate::storage::{FjallStorage, InboxItem, IncidentResolutionCapacity, try_now_millis};
use anyhow::{Context, Result};

const MAGNITUDE_DELTA_EPSILON: f64 = 1e-6;

#[derive(Clone)]
pub(crate) struct EventCoordinator {
    storage: FjallStorage,
    policy: EventPolicy,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct EventPolicy {
    pub(crate) push_updates: bool,
    pub(crate) update_min_report_gap: u32,
    pub(crate) ignore_training: bool,
    pub(crate) ignore_cancel: bool,
    pub(crate) stale_origin_seconds: i64,
    /// Minimum absolute magnitude change that still notifies subscribers while
    /// update pushes are disabled. `0.0` disables correction notices.
    pub(crate) magnitude_correction_min_delta: f64,
}

impl Default for EventPolicy {
    fn default() -> Self {
        Self {
            push_updates: true,
            update_min_report_gap: 1,
            ignore_training: false,
            ignore_cancel: false,
            stale_origin_seconds: 0,
            magnitude_correction_min_delta: 0.0,
        }
    }
}

impl EventCoordinator {
    #[cfg(test)]
    pub(crate) fn new(storage: FjallStorage) -> Self {
        Self::with_policy(storage, EventPolicy::default())
    }

    pub(crate) fn with_policy(storage: FjallStorage, policy: EventPolicy) -> Self {
        Self { storage, policy }
    }

    pub(crate) fn process_next(&self) -> Result<Option<MatchJob>> {
        let Some(item) = self.storage.pending_inbox(1)?.into_iter().next() else {
            return Ok(None);
        };
        self.process(item)
    }

    fn process(&self, item: InboxItem) -> Result<Option<MatchJob>> {
        let _lock = self.storage.lock_incident_pipeline()?;
        let incident_id = match self.storage.resolve_incident(&item.event) {
            Ok(incident_id) => incident_id,
            Err(error) => {
                let Some(capacity) = error.downcast_ref::<IncidentResolutionCapacity>() else {
                    return Err(error);
                };
                return self.reject_capacity(item, capacity.0);
            }
        };
        let current = self.storage.incident(&incident_id)?;
        let now_ms = try_now_millis()?;
        let mut transition =
            match super::reducer::reduce_incident_at(current.as_ref(), &item.event, now_ms) {
                Ok(transition) => transition,
                Err(super::reducer::IncidentError::Capacity(capacity)) => {
                    return self.reject_capacity(item, capacity);
                }
            };
        if !transition.outcome.applied() {
            self.storage.complete_inbox(item.id)?;
            return Ok(None);
        }
        let Some(reason) = self.match_reason(current.as_ref(), &item.event, now_ms) else {
            self.storage
                .commit_incident_without_match(&transition.incident, &item.event, item.id)
                .context("failed to atomically advance Incident without matching")?;
            return Ok(None);
        };
        transition.incident.record_matched_magnitude(&item.event);
        let job = MatchJob {
            id: self.storage.next_id("match_job")?,
            incident_id,
            event_revision: self.storage.next_id("event_revision")?,
            created_at_ms: now_ms,
            correction: reason.correction(),
        };
        self.storage
            .commit_incident_match_job(&transition.incident, &item.event, &job, item.id)
            .context("failed to atomically advance EventCoordinator")?;
        Ok(Some(job))
    }

    fn reject_capacity(
        &self,
        item: InboxItem,
        capacity: crate::models::IncidentCapacity,
    ) -> Result<Option<MatchJob>> {
        let inbox_id = item.id;
        self.storage
            .reject_inbox(item, format!("incident capacity exceeded: {capacity:?}"))?;
        tracing::warn!(
            event = "event.inbox_rejected",
            inbox_id,
            capacity = ?capacity,
            "event.inbox_rejected"
        );
        Ok(None)
    }

    fn match_reason(
        &self,
        current: Option<&IncidentRecord>,
        event: &DisasterEvent,
        now_ms: i64,
    ) -> Option<MatchReason> {
        if event.training && self.policy.ignore_training
            || event.cancel && self.policy.ignore_cancel
            || stale_origin(event, self.policy.stale_origin_seconds, now_ms)
        {
            return None;
        }
        let Some(current) = current else {
            return Some(MatchReason::New);
        };
        if event.cancel {
            return Some(MatchReason::Update);
        }
        // A revised magnitude is worth a notification even when routine update
        // pushes are switched off; it is the only signal an early warning gets.
        if let Some(correction) = self.magnitude_correction(current, event) {
            return Some(MatchReason::MagnitudeCorrection(correction));
        }
        if !self.policy.push_updates {
            return None;
        }
        let previous_report = current
            .stream_watermarks
            .iter()
            .find(|watermark| {
                watermark.category == event.category
                    && watermark.source == event.source
                    && watermark.event_id == event.event_id
            })
            .map_or(0, |watermark| watermark.report_num);
        let advanced = event.report_num.saturating_sub(previous_report)
            >= self.policy.update_min_report_gap.max(1);
        (advanced || event.final_report).then_some(MatchReason::Update)
    }

    fn magnitude_correction(
        &self,
        current: &IncidentRecord,
        event: &DisasterEvent,
    ) -> Option<MagnitudeCorrection> {
        if self.policy.magnitude_correction_min_delta <= 0.0
            || event.category != DisasterCategory::EarthquakeWarning
        {
            return None;
        }
        let current_magnitude = event.magnitude?;
        let previous_magnitude = current
            .stream_watermarks
            .iter()
            .find(|watermark| {
                watermark.category == event.category
                    && watermark.source == event.source
                    && watermark.event_id == event.event_id
            })
            .and_then(|watermark| watermark.last_matched_magnitude)
            .or_else(|| {
                current
                    .latest_by_source
                    .iter()
                    .find(|previous| {
                        previous.category == event.category
                            && previous.source == event.source
                            && previous.event_id == event.event_id
                    })
                    .and_then(|previous| previous.magnitude)
            })?;
        let correction = MagnitudeCorrection::new(previous_magnitude, current_magnitude)?;
        // 震级是一位小数，但 f64 减法会有误差：4.8 - 4.5 得到 0.2999999999999998。
        // 不加容差时"正好修正 0.3"会被静默丢弃。
        let reached = correction.delta() + MAGNITUDE_DELTA_EPSILON
            >= self.policy.magnitude_correction_min_delta;
        reached.then_some(correction)
    }
}

#[derive(Debug, Clone, Copy)]
enum MatchReason {
    New,
    Update,
    MagnitudeCorrection(MagnitudeCorrection),
}

impl MatchReason {
    fn correction(self) -> Option<MagnitudeCorrection> {
        match self {
            Self::MagnitudeCorrection(correction) => Some(correction),
            Self::New | Self::Update => None,
        }
    }
}

fn stale_origin(
    event: &crate::models::DisasterEvent,
    stale_origin_seconds: i64,
    now_ms: i64,
) -> bool {
    if stale_origin_seconds <= 0
        || !matches!(
            event.category,
            DisasterCategory::EarthquakeWarning
                | DisasterCategory::EarthquakeReport
                | DisasterCategory::WeatherWarning
        )
    {
        return false;
    }
    parse_event_epoch(event).is_none_or(|occurred| {
        now_ms.div_euclid(1_000).saturating_sub(occurred) > stale_origin_seconds
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::delivery::{DeliveryBatch, DeliveryRow};
    use crate::models::{DisasterCategory, DisasterEvent, InterruptionLevel, ProviderChannel};
    use crate::subscriptions::{DestinationNumericId, SubscriptionId};

    #[test]
    fn incident_and_match_job_commit_with_inbox_completion() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let storage = FjallStorage::open(directory.path())?;
        let event = DisasterEvent {
            category: DisasterCategory::EarthquakeWarning,
            channel: ProviderChannel::Wolfx,
            source: "wolfx.cenc_eew".to_string(),
            event_id: "event".to_string(),
            revision: "1".to_string(),
            report_num: 1,
            title: String::new(),
            description: String::new(),
            latitude: Some(35.0),
            longitude: Some(105.0),
            magnitude: Some(5.0),
            depth_km: Some(10.0),
            affected_regions: Vec::new(),
            radius_km: None,
            level: 2,
            occurred_at: "2026-07-13T00:00:00Z".to_string(),
            final_report: false,
            cancel: false,
            training: false,
        };
        storage.ingest_with_cursor(ProviderChannel::Wolfx, vec![event], None)?;
        let coordinator = EventCoordinator::new(storage.clone());
        let job = coordinator.process_next()?.context("missing job")?;
        anyhow::ensure!(storage.pending_inbox(1)?.is_empty());
        anyhow::ensure!(storage.pending_match_jobs(1)? == vec![job]);
        Ok(())
    }

    #[test]
    fn cross_source_earthquakes_correlate_after_reopen() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let first_id = {
            let storage = FjallStorage::open(directory.path())?;
            let mut first = test_event("internal.report", "first");
            first.channel = ProviderChannel::Wolfx;
            storage.ingest_with_cursor(ProviderChannel::Wolfx, vec![first], None)?;
            let job = EventCoordinator::new(storage.clone())
                .process_next()?
                .context("missing first job")?;
            storage.persist()?;
            job.incident_id
        };
        let storage = FjallStorage::open(directory.path())?;
        let mut second = test_event("internal.report-regional", "second");
        second.channel = ProviderChannel::Wolfx;
        second.latitude = Some(35.05);
        second.longitude = Some(105.05);
        second.magnitude = Some(5.4);
        second.occurred_at = "2026-07-13T00:01:00Z".to_string();
        storage.ingest_with_cursor(ProviderChannel::Wolfx, vec![second], None)?;
        let second_job = EventCoordinator::new(storage.clone())
            .process_next()?
            .context("missing second job")?;
        anyhow::ensure!(second_job.incident_id == first_id);
        let incident = storage.incident(&first_id)?.context("missing incident")?;
        anyhow::ensure!(incident.source_event_keys.len() == 2);
        Ok(())
    }

    #[test]
    fn replay_consumes_inbox_without_creating_another_match_job() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let storage = FjallStorage::open(directory.path())?;
        let event = test_event("internal.report", "same");
        storage.ingest_with_cursor(ProviderChannel::Wolfx, vec![event.clone()], None)?;
        let coordinator = EventCoordinator::new(storage.clone());
        let first = coordinator.process_next()?.context("missing first job")?;
        commit_matched_job(&storage, &first)?;
        storage.ingest_with_cursor(ProviderChannel::Wolfx, vec![event], None)?;
        anyhow::ensure!(coordinator.process_next()?.is_none());
        anyhow::ensure!(storage.pending_inbox(1)?.is_empty());
        anyhow::ensure!(storage.pending_match_jobs(1)?.is_empty());
        Ok(())
    }

    #[test]
    fn magnitude_correction_matches_even_when_update_pushes_are_disabled() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let storage = FjallStorage::open(directory.path())?;
        let coordinator = EventCoordinator::with_policy(
            storage.clone(),
            EventPolicy {
                push_updates: false,
                magnitude_correction_min_delta: 0.3,
                ..EventPolicy::default()
            },
        );
        let mut first = test_event("wolfx.cenc_eew", "correction");
        first.category = DisasterCategory::EarthquakeWarning;
        first.magnitude = Some(4.5);
        storage.ingest_with_cursor(ProviderChannel::Wolfx, vec![first], None)?;
        let job = coordinator.process_next()?.context("missing first job")?;
        anyhow::ensure!(job.correction.is_none());
        commit_matched_job(&storage, &job)?;

        // Below the threshold the update stays suppressed.
        let mut minor = test_event("wolfx.cenc_eew", "correction");
        minor.category = DisasterCategory::EarthquakeWarning;
        minor.report_num = 2;
        minor.revision = "2".to_string();
        minor.magnitude = Some(4.6);
        storage.ingest_with_cursor(ProviderChannel::Wolfx, vec![minor], None)?;
        anyhow::ensure!(coordinator.process_next()?.is_none());

        let mut revised = test_event("wolfx.cenc_eew", "correction");
        revised.category = DisasterCategory::EarthquakeWarning;
        revised.report_num = 3;
        revised.revision = "3".to_string();
        revised.magnitude = Some(5.2);
        storage.ingest_with_cursor(ProviderChannel::Wolfx, vec![revised], None)?;
        let correction_job = coordinator
            .process_next()?
            .context("missing correction job")?;
        let correction = correction_job.correction.context("missing correction")?;
        // The suppressed 4.6 report was never matched/notified, so the
        // correction is measured from the last notified 4.5 magnitude.
        anyhow::ensure!(correction.previous == 4.5);
        anyhow::ensure!(correction.current == 5.2);
        Ok(())
    }

    #[test]
    fn gradual_magnitude_drift_triggers_once_cumulative_delta_reaches_threshold() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let storage = FjallStorage::open(directory.path())?;
        let coordinator = EventCoordinator::with_policy(
            storage.clone(),
            EventPolicy {
                push_updates: false,
                magnitude_correction_min_delta: 0.3,
                ..EventPolicy::default()
            },
        );
        let make = |report_num: u32, magnitude: f64| {
            let mut event = test_event("wolfx.cenc_eew", "drift");
            event.category = DisasterCategory::EarthquakeWarning;
            event.report_num = report_num;
            event.revision = report_num.to_string();
            event.magnitude = Some(magnitude);
            event
        };

        storage.ingest_with_cursor(ProviderChannel::Wolfx, vec![make(1, 4.5)], None)?;
        let job1 = coordinator.process_next()?.context("missing job 1")?;
        commit_matched_job(&storage, &job1)?;

        // +0.2 stays suppressed
        storage.ingest_with_cursor(ProviderChannel::Wolfx, vec![make(2, 4.7)], None)?;
        anyhow::ensure!(coordinator.process_next()?.is_none());

        // Cumulative +0.4 from last matched 4.5 triggers M4.5 -> M4.9
        storage.ingest_with_cursor(ProviderChannel::Wolfx, vec![make(3, 4.9)], None)?;
        let job3 = coordinator.process_next()?.context("missing job 3")?;
        let corr3 = job3.correction.context("missing correction 3")?;
        anyhow::ensure!(corr3.previous == 4.5);
        anyhow::ensure!(corr3.current == 4.9);
        commit_matched_job(&storage, &job3)?;

        // +0.2 from 4.9 stays suppressed
        storage.ingest_with_cursor(ProviderChannel::Wolfx, vec![make(4, 5.1)], None)?;
        anyhow::ensure!(coordinator.process_next()?.is_none());

        // Cumulative +0.3 from 4.9 triggers M4.9 -> M5.2
        storage.ingest_with_cursor(ProviderChannel::Wolfx, vec![make(5, 5.2)], None)?;
        let job5 = coordinator.process_next()?.context("missing job 5")?;
        let corr5 = job5.correction.context("missing correction 5")?;
        anyhow::ensure!(corr5.previous == 4.9);
        anyhow::ensure!(corr5.current == 5.2);
        Ok(())
    }

    #[test]
    fn correction_threshold_survives_float_subtraction() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let storage = FjallStorage::open(directory.path())?;
        let coordinator = EventCoordinator::with_policy(
            storage.clone(),
            EventPolicy {
                push_updates: false,
                magnitude_correction_min_delta: 0.3,
                ..EventPolicy::default()
            },
        );
        let mut first = test_event("wolfx.cenc_eew", "boundary");
        first.category = DisasterCategory::EarthquakeWarning;
        first.magnitude = Some(4.5);
        storage.ingest_with_cursor(ProviderChannel::Wolfx, vec![first], None)?;
        let job = coordinator.process_next()?.context("missing first job")?;
        commit_matched_job(&storage, &job)?;

        // 4.8 - 4.5 == 0.2999999999999998 in f64, below the 0.3 threshold.
        let mut revised = test_event("wolfx.cenc_eew", "boundary");
        revised.category = DisasterCategory::EarthquakeWarning;
        revised.report_num = 2;
        revised.revision = "2".to_string();
        revised.magnitude = Some(4.8);
        storage.ingest_with_cursor(ProviderChannel::Wolfx, vec![revised], None)?;
        let correction_job = coordinator
            .process_next()?
            .context("exact-threshold correction was dropped")?;
        anyhow::ensure!(correction_job.correction.is_some());
        Ok(())
    }

    #[test]
    fn suppressed_update_still_advances_incident_without_a_match_job() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let storage = FjallStorage::open(directory.path())?;
        let coordinator = EventCoordinator::with_policy(
            storage.clone(),
            EventPolicy {
                push_updates: false,
                ..EventPolicy::default()
            },
        );
        storage.ingest_with_cursor(
            ProviderChannel::Wolfx,
            vec![test_event("internal.report", "same")],
            None,
        )?;
        let first = coordinator.process_next()?.context("missing first job")?;
        commit_matched_job(&storage, &first)?;
        let mut update = test_event("internal.report", "same");
        update.report_num = 2;
        update.revision = "2".to_string();
        storage.ingest_with_cursor(ProviderChannel::Wolfx, vec![update], None)?;
        anyhow::ensure!(coordinator.process_next()?.is_none());
        let incident = storage
            .incident(&first.incident_id)?
            .context("missing updated incident")?;
        anyhow::ensure!(incident.stream_watermarks[0].report_num == 2);
        anyhow::ensure!(storage.pending_match_jobs(1)?.is_empty());
        Ok(())
    }

    #[test]
    fn first_policy_skipped_event_does_not_create_an_incident() -> Result<()> {
        type PolicyCase = (EventPolicy, fn(&mut DisasterEvent));
        let cases: [PolicyCase; 3] = [
            (
                EventPolicy {
                    ignore_training: true,
                    ..EventPolicy::default()
                },
                |event: &mut DisasterEvent| event.training = true,
            ),
            (
                EventPolicy {
                    ignore_cancel: true,
                    ..EventPolicy::default()
                },
                |event: &mut DisasterEvent| event.cancel = true,
            ),
            (
                EventPolicy {
                    stale_origin_seconds: 1,
                    ..EventPolicy::default()
                },
                |_: &mut DisasterEvent| {},
            ),
        ];
        for (policy, mutate) in cases {
            let directory = tempfile::tempdir()?;
            let storage = FjallStorage::open(directory.path())?;
            let mut event = test_event("internal.report", "policy-skipped");
            mutate(&mut event);
            let incident_id = crate::models::IncidentId::derive(&event.event_key());
            storage.ingest_with_cursor(ProviderChannel::Wolfx, vec![event], None)?;

            let job = EventCoordinator::with_policy(storage.clone(), policy).process_next()?;

            anyhow::ensure!(job.is_none());
            anyhow::ensure!(storage.pending_inbox(1)?.is_empty());
            anyhow::ensure!(storage.pending_match_jobs(1)?.is_empty());
            anyhow::ensure!(storage.incident(&incident_id)?.is_none());
        }
        Ok(())
    }

    fn commit_matched_job(storage: &FjallStorage, job: &MatchJob) -> Result<()> {
        let event = storage
            .event(job.event_revision)?
            .context("missing job event")?;
        storage.commit_match_batches(
            job.id,
            &[DeliveryBatch {
                id: storage.next_id("delivery_batch")?,
                incident_id: job.incident_id.clone(),
                event_revision: job.event_revision,
                category: event.category,
                shard: 0,
                created_at_ms: job.created_at_ms,
                correction: None,
                rows: vec![DeliveryRow {
                    destination_id: DestinationNumericId(1),
                    subscription_id: SubscriptionId(1),
                    generation: 1,
                    target_ordinal: 0,
                    match_kind: 1,
                    interruption_level: InterruptionLevel::Active,
                    distance_m: 1_000,
                    intensity_cent: 100,
                }],
            }],
        )
    }

    #[test]
    fn capacity_failure_is_quarantined_without_blocking_newer_reports() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let storage = FjallStorage::open(directory.path())?;
        let coordinator = EventCoordinator::new(storage.clone());
        let mut current = test_event("internal.report", "same");
        for update in 0..=16 {
            current.title = format!("correction-{update}");
            storage.ingest_with_cursor(ProviderChannel::Wolfx, vec![current.clone()], None)?;
            drop(coordinator.process_next()?);
        }
        anyhow::ensure!(storage.pending_inbox(1)?.is_empty());
        anyhow::ensure!(storage.rejected_inbox_count()? == 1);

        current.report_num = 2;
        current.revision = "2".to_string();
        storage.ingest_with_cursor(ProviderChannel::Wolfx, vec![current], None)?;
        anyhow::ensure!(coordinator.process_next()?.is_some());
        anyhow::ensure!(storage.pending_inbox(1)?.is_empty());
        Ok(())
    }

    fn test_event(source: &str, event_id: &str) -> DisasterEvent {
        DisasterEvent {
            category: DisasterCategory::EarthquakeReport,
            channel: ProviderChannel::Wolfx,
            source: source.to_string(),
            event_id: event_id.to_string(),
            revision: "1".to_string(),
            report_num: 1,
            title: String::new(),
            description: String::new(),
            latitude: Some(35.0),
            longitude: Some(105.0),
            magnitude: Some(5.0),
            depth_km: Some(10.0),
            affected_regions: Vec::new(),
            radius_km: None,
            level: 2,
            occurred_at: "2026-07-13T00:00:00Z".to_string(),
            final_report: false,
            cancel: false,
            training: false,
        }
    }
}
