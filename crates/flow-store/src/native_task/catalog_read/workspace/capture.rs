//! Sources, consumers and imported lineage of an engine source, as the
//! catalog shows them (CAP-06): every source with its polls, every consumer
//! with its applications and current counts, every import with its
//! occurrences and the claims they make. Rows are as stored; nothing here
//! decides what is pending.

use serde::Serialize;

/// Absent from the evidence cut when empty.
#[derive(Debug, Clone, Default, Serialize, PartialEq, Eq)]
pub struct CatalogWorkspaceCapture {
    /// By name.
    pub sources: Vec<CatalogWorkspaceCaptureSource>,
    /// By name.
    pub consumers: Vec<CatalogWorkspaceConsumer>,
    /// By name.
    pub imports: Vec<CatalogWorkspaceImport>,
}

impl CatalogWorkspaceCapture {
    pub fn is_empty(&self) -> bool {
        self.sources.is_empty() && self.consumers.is_empty() && self.imports.is_empty()
    }
}

/// One source: its revision and cursor, its newest poll's task, and every
/// poll.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct CatalogWorkspaceCaptureSource {
    pub name: String,
    pub revision: i64,
    pub cursor: Option<String>,
    pub flow: Option<String>,
    pub task: Option<String>,
    /// The newest reported schema's digest.
    pub schema: Option<String>,
    pub created_at_ms: i64,
    pub changed_at_ms: i64,
    /// Ascending by revision.
    pub polls: Vec<CatalogWorkspacePoll>,
    /// The reported schemas the polls name: (digest, format, body), by
    /// digest.
    pub schemas: Vec<(String, String, String)>,
}

/// One poll or reset of a source.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct CatalogWorkspacePoll {
    pub revision: i64,
    /// `batch`, `empty` or `reset`.
    pub coverage: String,
    pub commit: Option<String>,
    pub run: Option<String>,
    pub task: Option<String>,
    pub epoch: Option<i64>,
    pub cursor: Option<String>,
    /// The task's range and gap documents (canonical JSON as stored).
    pub range: Option<String>,
    pub gap: Option<String>,
    pub schema: Option<String>,
    pub schema_changed: bool,
    pub landed: i64,
    pub actor: Option<String>,
    pub reason: Option<String>,
    pub accepted_at_ms: i64,
}

/// One consumer: its port and policy, the counts of its current
/// generation and every application.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct CatalogWorkspaceConsumer {
    pub name: String,
    pub asset: String,
    pub task: String,
    pub parameter: String,
    pub generation: i64,
    pub versions: String,
    pub order: String,
    pub start_ms: Option<i64>,
    pub limit: i64,
    pub allow_empty: bool,
    pub revision: i64,
    pub created_at_ms: i64,
    pub changed_at_ms: i64,
    /// Of the current generation: (pending, admitted, confirmed, skipped).
    pub counts: (i64, i64, i64, i64),
    /// By (generation, asset, partition, commit).
    pub applications: Vec<CatalogWorkspaceApplication>,
}

/// One version given to one consumer generation.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct CatalogWorkspaceApplication {
    pub generation: i64,
    pub asset: String,
    pub partition: Option<String>,
    pub commit: String,
    /// The keyed ID of the materialization it names.
    pub materialization: String,
    /// `admitted`, `confirmed`, `skipped` or `void`.
    pub state: String,
    pub reason: Option<String>,
    pub run: Option<String>,
    pub task: Option<String>,
    pub epoch: Option<i64>,
    pub operation: Option<String>,
    pub sequence: Option<i64>,
    pub version_at_ms: i64,
    pub admitted_at_ms: i64,
    pub decided_at_ms: Option<i64>,
    pub confirmed_commit: Option<String>,
    pub changed_rows: Option<i64>,
    pub receipt: Option<String>,
}

/// One OpenLineage import: its counts, its occurrences by arrival and what
/// they claim (`flow_engine::lineage_import::claims`, canonical JSON).
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct CatalogWorkspaceImport {
    pub name: String,
    /// `directory` or `s3`: the location itself is not exported.
    pub location_kind: String,
    pub objects: i64,
    pub consumed: i64,
    pub invalid: i64,
    /// Acknowledged and not projected yet.
    pub raw: i64,
    pub occurrences: Vec<CatalogWorkspaceOccurrence>,
    pub claims: String,
}

/// One imported record where it was read.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct CatalogWorkspaceOccurrence {
    /// `IMPORT/OBJECT@POSITION`.
    pub id: String,
    pub object: String,
    pub position: i64,
    pub length: i64,
    pub ordinal: i64,
    pub sha256: String,
    /// `run`, `job`, `dataset` or `invalid`.
    pub kind: String,
    pub error: Option<String>,
    pub event_type: Option<String>,
    pub event_time: Option<String>,
    pub producer: Option<String>,
    pub run_id: Option<String>,
    /// `raw` or `projected`.
    pub state: String,
    /// The exact record as text; `None` when it is not UTF-8 or over the
    /// snapshot's bound.
    pub text: Option<String>,
    pub imported_at_ms: i64,
}
