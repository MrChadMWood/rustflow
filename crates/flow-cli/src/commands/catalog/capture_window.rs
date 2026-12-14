//! Optional passive run-detail projection for native catalog publication.
//! Never deserialize a publication candidate or call the native writer.
use flow_store::native_task::{
    CaptureFreshnessStatus, CatalogBoundCaptureCheck, SealedJsonOccurrenceEvidence,
};
use serde::Serialize;

#[derive(Serialize)]
#[serde(tag = "format", rename = "rustflow.catalog-capture-window/1")]
pub(super) struct Projection {
    source: String,
    source_revision_cut: String,
    original: Original,
    completed_empty: CompletedEmpty,
    pending: Pending,
    #[serde(skip_serializing_if = "Option::is_none")]
    bound_check: Option<CatalogBoundCaptureCheck>,
    #[serde(skip_serializing_if = "Option::is_none")]
    capture_recency: Option<Recency>,
}

#[derive(Serialize)]
#[serde(tag = "basis", rename = "native_materialization_recency")]
struct Recency {
    commit: String,
    materialization: String,
    at_ms: String,
    max_age_ms: String,
    accepted_ms: String,
    fresh_until_ms: String,
    status: CaptureFreshnessStatus,
}

#[derive(Serialize)]
struct Batch {
    revision: String,
    commit: String,
    window: String,
    source_schema: String,
    reader: String,
    materializations: Vec<String>,
}

#[derive(Serialize)]
struct Original {
    batch: Batch,
    outcome_digest: String,
    selection_digest: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    occurrence: Option<Occurrence>,
}

#[derive(Serialize)]
#[serde(tag = "status", rename = "completed_empty")]
struct CompletedEmpty {
    commit: String,
    window: String,
    source_schema: String,
    outcome_digest: String,
    landing_materialization: (),
    #[serde(skip_serializing_if = "Option::is_none")]
    occurrence: Option<Occurrence>,
}

#[derive(Serialize)]
#[serde(tag = "format", rename = "rustflow.catalog-sealed-json-occurrence/1")]
struct Occurrence {
    trigger: String,
    evaluation: String,
    request: String,
    target_cut: String,
    schedule_pin: String,
    admission_pin: String,
    due_utc: String,
    observed_utc: String,
}

impl From<SealedJsonOccurrenceEvidence> for Occurrence {
    fn from(point: SealedJsonOccurrenceEvidence) -> Self {
        Self {
            trigger: point.trigger,
            evaluation: point.evaluation,
            request: point.request,
            target_cut: point.target_cut,
            schedule_pin: point.schedule_pin,
            admission_pin: point.admission_pin,
            due_utc: point.due_utc.to_string(),
            observed_utc: point.observed_utc.to_string(),
        }
    }
}

#[derive(Serialize)]
struct Pending {
    scope: Scope,
    selection_digest: String,
    policy_digest: String,
    after: String,
    limit: u32,
    next_after: Option<String>,
    batches: Vec<Batch>,
    gaps: Vec<Gap>,
}

#[derive(Serialize)]
struct Scope {
    consumer: String,
    target: String,
    target_incarnation: String,
    generation: String,
    digest: String,
}

#[derive(Serialize)]
struct Gap {
    materialization: String,
    capture_commit: String,
    actor: String,
    decision_digest: String,
    recorded_ms: String,
}

mod selected;
#[allow(unused_imports, reason = "installed entry point lives in flow-local")]
pub(crate) use selected::publish_managed;
pub(super) use selected::{execute, export_delivery};
