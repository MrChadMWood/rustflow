//! Partition rows and vocabularies: domains, their revisions
//! and members, asset bindings, a run's pinned selection, an invocation's
//! pinned asset inputs, and the evaluation export watermark.
//!
//! The engine's partition model is in `crates/flow-engine/ARCHITECTURE.md`
//! (Partitions). The engine decides; these are the rows it reads and writes.

use crate::rows::vocabulary;

vocabulary! {
    /// What a domain's keys are: computed windows of a calendar (`Time`),
    /// a declared list (`Static`), discovered members (`Dynamic`), or the
    /// product of named dimension domains (`Multi`).
    DomainKind {
        Dynamic => "dynamic",
        Multi => "multi",
        Static => "static",
        Time => "time",
    }
}

vocabulary! {
    /// A retired domain keeps its history; its slices are unknown to
    /// automation.
    DomainState {
        Active => "active",
        Retired => "retired",
    }
}

vocabulary! {
    /// What one `materialization` row records: a stored value, or accepted
    /// evidence that the slice is intentionally empty.
    Coverage {
        Empty => "empty",
        Value => "value",
    }
}

vocabulary! {
    /// How one input slice of an invocation was pinned at its first
    /// admission: to a record with a value (`Bound`), to an empty record
    /// (`Empty`, delivered as absent), to nothing (`Missing`, admitted under
    /// `missing="allow"`), or outside the asset's extent (`OutOfRange`).
    AssetInputState {
        Bound => "bound",
        Empty => "empty",
        Missing => "missing",
        OutOfRange => "out_of_range",
    }
}

/// A partition domain: a named key space whose `revision` rises on every
/// definition or membership change. Never deleted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionDomainRow {
    pub name: String,
    pub kind: DomainKind,
    pub state: DomainState,
    pub revision: i64,
    /// Digest of `document`, the current definition (canonical JSON).
    pub digest: String,
    pub document: String,
    /// `project:<name>` or `direct`.
    pub managed_by: String,
    pub changed_generation: i64,
    pub changed_at_ms: i64,
}

/// One definition of a domain, written only by a definition change (a
/// membership change only raises [`PartitionDomainRow::revision`]).
/// Immutable; never deleted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DomainRevisionRow {
    pub domain: String,
    pub revision: i64,
    pub digest: String,
    pub document: String,
    pub created_at_ms: i64,
}

/// One membership of a key in a static or dynamic domain. A member at
/// revision R is one with `added_revision <= R` and no `retired_revision`
/// or one above R. Reintroduction is a new row. Never deleted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionMemberRow {
    pub domain: String,
    pub key: String,
    pub added_revision: i64,
    /// The member's order in its domain.
    pub ordinal: i64,
    pub added_at_ms: i64,
    /// Who added it: `project`, `operator`, `completion` or `sensor:<name>`.
    pub source: String,
    pub retired_revision: Option<i64>,
    pub retired_at_ms: Option<i64>,
    /// Why it was retired, as the operator gave it (at most
    /// [`MAX_RETIRED_REASON_BYTES`]); only on a retired row.
    pub retired_reason: Option<String>,
}

/// The longest `partition_member.retired_reason`, in bytes.
pub const MAX_RETIRED_REASON_BYTES: usize = 1024;

impl PartitionMemberRow {
    /// A member of its domain at `revision`.
    pub fn member_at(&self, revision: i64) -> bool {
        self.added_revision <= revision && self.retired_revision.is_none_or(|r| r > revision)
    }
}

/// An asset's binding to one domain, for life once it has a record, with
/// its extent (start, end, exclusions, open windows) in `document`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AssetPartitionRow {
    pub asset: String,
    /// Immutable.
    pub domain: String,
    pub digest: String,
    pub document: String,
    pub managed_by: String,
    pub changed_generation: i64,
}

/// A run's selection in one domain, pinned at submission with the domain
/// revision it was read at: one row per domain the run's plan uses.
/// Immutable; deleted with its run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunPartitionRow {
    pub run: String,
    pub domain: String,
    pub revision: i64,
    /// Canonical JSON: `{"keys": [...]}`, `{"range": [FIRST, LAST]}` or
    /// `"all"`; `null` for a domain the plan uses but the run does not
    /// select (its revision still pins the mappings that read it).
    pub selection: String,
    /// Number of selected keys; 0 for `null`.
    pub count: i64,
}

/// One input slice of an invocation, pinned at its first admission and
/// reused by every later dispatch. Immutable; deleted with its run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AssetInputRow {
    pub run: String,
    pub task: String,
    pub parameter: String,
    /// `""` for the whole asset.
    pub partition_key: String,
    pub asset: String,
    pub state: AssetInputState,
    /// The record's commit, for `Bound` and `Empty`.
    pub commit: Option<String>,
    /// The record's slot, for `Bound`.
    pub slot: Option<String>,
    /// The run that produced the record, for `Bound` and `Empty`.
    pub source_run: Option<String>,
    /// The invocation's epoch at the admission that pinned it.
    pub epoch: i64,
    /// The database time of the read the pin was decided from.
    pub resolved_at_ms: i64,
}

vocabulary! {
    /// What a required input slice with no record does at an invocation's
    /// first admission (guard 8): fail before the body runs, wait for a
    /// record, or admit without it.
    MissingPolicy {
        Allow => "allow",
        Fail => "fail",
        Wait => "wait",
    }
}

/// One asset input port of an invocation as guard 8 reads it: the rows
/// its admission pins (or pinned), one per input slice, ascending by key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AssetPort {
    pub parameter: String,
    pub asset: String,
    pub missing: MissingPolicy,
    pub rows: Vec<AssetInputRow>,
}

/// The time window `[start_s, end_s)` of one input slice of a time domain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SliceWindow {
    pub start_s: i64,
    pub end_s: i64,
}

/// What guard 8 reads of an invocation's asset inputs. A backend returns
/// it empty; the engine fills it for an invocation with asset input ports.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AssetInputContext {
    /// The rows are an earlier admission's `asset_input` pins: they are
    /// the inputs, whatever the records say now. Otherwise they are the
    /// current records of the required slices, which an admission pins.
    pub pinned: bool,
    /// In port (parameter) order.
    pub ports: Vec<AssetPort>,
    /// The window of each time-domain slice, by `(asset, key)`.
    pub windows: std::collections::BTreeMap<(String, String), SliceWindow>,
}

impl AssetInputContext {
    /// Every row of every port, in port then key order.
    pub fn rows(&self) -> impl Iterator<Item = &AssetInputRow> {
        self.ports.iter().flat_map(|port| port.rows.iter())
    }
}

/// One reserved history export batch of an automation's evaluations
/// `(first_evaluation, last_evaluation]`. The manifest pin is recorded
/// once, at acknowledgement. Never deleted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EvaluationBatchRow {
    pub batch: String,
    pub automation: String,
    pub first_evaluation: i64,
    pub last_evaluation: i64,
    pub incarnation: String,
    pub reserved_at_ms: i64,
    pub manifest_sha256: Option<String>,
    pub manifest_size: Option<i64>,
}

/// An automation's evaluation number and how far its evaluations have been
/// exported (`automation.exported_evaluation`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EvaluationExport {
    pub evaluation: i64,
    pub exported_evaluation: i64,
}

/// The writes of partitions and of the evaluation export, one
/// variant of [`crate::Mutation`]. Lock 10 (`partition_domain` rows,
/// ascending by name) covers the domain and member writes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PartitionMutation {
    /// Insert a domain when `expect_revision` is `None` (fails on an
    /// existing name), else replace every mutable column expecting the
    /// stored revision. `name` and `kind` are immutable.
    PutDomain {
        expect_revision: Option<i64>,
        row: PartitionDomainRow,
    },
    /// Fails on an existing `(domain, revision)`.
    InsertDomainRevision(DomainRevisionRow),
    /// Fails on an existing `(domain, key, added_revision)` and on a second
    /// live row of one key.
    InsertMember(PartitionMemberRow),
    /// Retire the live row of `(domain, key)` added at `added_revision`;
    /// fails unless exactly that row is live.
    RetireMember {
        domain: String,
        key: String,
        added_revision: i64,
        retired_revision: i64,
        retired_at_ms: i64,
        reason: Option<String>,
    },
    /// Insert when `expect_generation` is `None`, else replace the mutable
    /// columns expecting the stored `changed_generation`. `domain` is
    /// immutable.
    PutAssetPartition {
        expect_generation: Option<i64>,
        row: AssetPartitionRow,
    },
    InsertRunPartition(RunPartitionRow),
    InsertAssetInput(AssetInputRow),
    /// Fails on an existing batch.
    InsertEvaluationBatch(EvaluationBatchRow),
    /// Record the manifest pin of an open batch; fails unless it is open.
    AcknowledgeEvaluationBatch {
        batch: String,
        manifest_sha256: String,
        manifest_size: i64,
    },
    /// Move `automation.exported_evaluation` from `expect` to `exported`,
    /// which is at most the automation's `evaluation`; fails otherwise.
    SetExportedEvaluation {
        automation: String,
        expect: i64,
        exported: i64,
    },
}
