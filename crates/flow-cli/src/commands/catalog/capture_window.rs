//! Optional passive run-detail projection for native catalog publication.
//! Never deserialize a publication candidate or call the native writer.
use flow_store::native_task::{CaptureFreshnessStatus, CatalogBoundCaptureCheck};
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
}

#[derive(Serialize)]
#[serde(tag = "status", rename = "completed_empty")]
struct CompletedEmpty {
    commit: String,
    window: String,
    source_schema: String,
    outcome_digest: String,
    landing_materialization: (),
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
