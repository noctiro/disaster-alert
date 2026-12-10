mod coordinator;
mod reducer;

pub(crate) use coordinator::{EventCoordinator, EventPolicy};

use crate::models::{IncidentId, MagnitudeCorrection};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct MatchJob {
    pub(crate) id: u64,
    pub(crate) incident_id: IncidentId,
    pub(crate) event_revision: u64,
    pub(crate) created_at_ms: i64,
    /// Present when this job exists only because a later report revised the
    /// magnitude; the delivery then renders a correction notice.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) correction: Option<MagnitudeCorrection>,
}
