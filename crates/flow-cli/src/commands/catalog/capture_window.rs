//! Optional passive run-detail projection. Private source-built opt-in only;
//! never deserialize a publication candidate or call the native writer.
use serde::Serialize;

#[derive(Serialize)]
#[serde(tag = "format", rename = "rustflow.catalog-capture-window/1")]
pub(super) struct Projection {
    source: String,
    source_revision_cut: String,
    original: Original,
    completed_empty: CompletedEmpty,
    pending: Pending,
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

// The internal opt-in is exercised by the source-built harness. Do not add a
// stock CLI flag or accept a serialized page as an input to this adapter.
#[cfg(test)]
mod selected;
