//! The v2 schema, described once and rendered to both SQL dialects.
//!
//! The description owns the table and column set, keys, state vocabularies,
//! immutability and the claim indexes. A backend owns only its dialect
//! (types, schema qualification, trigger syntax), which is what the two
//! renderers here are. Constraints state invariants; none encodes a route.

use crate::consumers::{ApplicationState, ConsumerOrder, ConsumerVersions};
use crate::limits::LimitState;
use crate::orders::{OrderDecisionKind, OrderMarkAction};
use crate::partitions::{AssetInputState, Coverage, DomainKind, DomainState};
use crate::rows::*;
use crate::sources::PollCoverage;

/// On-disk format marker. Stored in `deployment.format` on both backends and
/// as SQLite `user_version`. Any other value is refused, never interpreted.
pub const FORMAT: i64 = 235;
pub const SQLITE_APPLICATION_ID: i32 = 0x5246_5431;
/// Default PostgreSQL schema name. The name is a parameter of the renderer.
pub const POSTGRES_SCHEMA: &str = "flow_native_v2";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Type {
    Text,
    Int,
    Bool,
    Bytes,
    /// Backend-assigned ascending integer; always the sole primary key.
    Serial,
}

#[derive(Debug, Clone, Copy)]
pub struct Column {
    pub name: &'static str,
    pub ty: Type,
    pub nullable: bool,
    /// Never updated after insert; enforced by a generated trigger.
    pub immutable: bool,
    /// Closed vocabulary of a text column.
    pub one_of: Option<&'static [&'static str]>,
}

const fn col(name: &'static str, ty: Type) -> Column {
    Column {
        name,
        ty,
        nullable: false,
        immutable: true,
        one_of: None,
    }
}

impl Column {
    const fn null(mut self) -> Self {
        self.nullable = true;
        self
    }
    const fn mutable(mut self) -> Self {
        self.immutable = false;
        self
    }
    const fn one_of(mut self, names: &'static [&'static str]) -> Self {
        self.one_of = Some(names);
        self
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Index {
    pub name: &'static str,
    pub columns: &'static [&'static str],
    pub unique: bool,
    /// Partial index over rows whose text column is one of these values.
    pub where_in: Option<(&'static str, &'static [&'static str])>,
    /// Partial index over rows where this column is present.
    pub where_present: Option<&'static str>,
    /// Partial index over rows where this column is absent.
    pub where_absent: Option<&'static str>,
}

const fn index(name: &'static str, columns: &'static [&'static str]) -> Index {
    Index {
        name,
        columns,
        unique: false,
        where_in: None,
        where_present: None,
        where_absent: None,
    }
}

impl Index {
    const fn unique(mut self) -> Self {
        self.unique = true;
        self
    }
    const fn where_in(mut self, column: &'static str, values: &'static [&'static str]) -> Self {
        self.where_in = Some((column, values));
        self
    }
    const fn where_present(mut self, column: &'static str) -> Self {
        self.where_present = Some(column);
        self
    }
    const fn where_absent(mut self, column: &'static str) -> Self {
        self.where_absent = Some(column);
        self
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Table {
    pub name: &'static str,
    pub columns: &'static [Column],
    pub primary_key: &'static [&'static str],
    pub indexes: &'static [Index],
    /// Dialect-neutral comparisons over this table's columns.
    pub checks: &'static [&'static str],
    /// Which deletes the generated guard admits.
    pub deletable: Deletion,
}

/// What a table's generated delete guard admits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Deletion {
    /// Every delete is rejected. Everything except the cases below.
    Never,
    /// Rebuildable hints.
    Always,
    /// A row may be deleted only while no row of another table names it:
    /// each `Reference` is checked by the guard itself, in the database.
    Unreferenced(&'static [Reference]),
    /// A row of one run: it may be deleted only while that run's
    /// `run_tombstone` is `expiring`, which is how run retention removes a
    /// run. Every other delete is rejected, as for [`Deletion::Never`].
    OfExpiringRun(RunOf),
}

/// How a guard finds the run a row belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunOf {
    /// The row's own column names the run.
    Column(&'static str),
    /// The row's column is a commit id; the `attempt` that carries it names
    /// the run. Such rows are deleted before the attempts.
    Commit(&'static str),
}

const OF_RUN: Deletion = Deletion::OfExpiringRun(RunOf::Column("run"));
const OF_COMMIT: Deletion = Deletion::OfExpiringRun(RunOf::Commit("commit_id"));

/// `table.column` names a row of the guarded table by its `key` column
/// (and every further `also` pair), counting only referencing rows whose
/// `where_in` column has one of its values.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Reference {
    pub table: &'static str,
    pub column: &'static str,
    pub key: &'static str,
    /// Further `(column, key)` pairs that must match too.
    pub also: &'static [(&'static str, &'static str)],
    pub where_in: Option<(&'static str, &'static [&'static str])>,
}

const fn names(table: &'static str, column: &'static str, key: &'static str) -> Reference {
    Reference {
        table,
        column,
        key,
        also: &[],
        where_in: None,
    }
}

impl Reference {
    const fn also(mut self, pairs: &'static [(&'static str, &'static str)]) -> Self {
        self.also = pairs;
        self
    }
    const fn where_in(mut self, column: &'static str, values: &'static [&'static str]) -> Self {
        self.where_in = Some((column, values));
        self
    }
}

use Type::{Bool, Bytes, Int, Serial, Text};

pub const TABLES: &[Table] = &[
    Table {
        name: "deployment",
        columns: &[
            col("singleton", Int),
            col("namespace", Text),
            col("incarnation", Text).mutable(),
            col("active", Bool).mutable(),
            col("format", Int),
            // Whether `named_limit` has a row: a claim reads it here, so a
            // deployment without limits reads nothing more.
            col("limits", Bool).mutable(),
        ],
        primary_key: &["singleton"],
        indexes: &[],
        checks: &["singleton = 1"],
        deletable: Deletion::Never,
    },
    Table {
        name: "deployment_incarnation",
        columns: &[col("incarnation", Text), col("activated_at_ms", Int)],
        primary_key: &["incarnation"],
        indexes: &[],
        checks: &[],
        deletable: Deletion::Never,
    },
    // The deployment's secret version key: 32 random bytes,
    // hex, made at init. It keys the version IDs exports publish instead of
    // a value's content digest ([`crate::read::VersionKey`]); it is copied
    // by a restore and never leaves the store.
    Table {
        name: "version_key",
        columns: &[col("singleton", Int), col("key", Text)],
        primary_key: &["singleton"],
        indexes: &[],
        checks: &["singleton = 1", "length(key) = 64"],
        deletable: Deletion::Never,
    },
    Table {
        name: "plan",
        columns: &[col("revision", Text), col("document", Bytes)],
        primary_key: &["revision"],
        indexes: &[],
        checks: &[],
        // Plan retention (`retention.runs`) removes a revision only once
        // no run, no registered flow and no backfill names it: what is left
        // of its use is the tombstones of removed runs.
        deletable: Deletion::Unreferenced(&[
            names("run", "revision", "revision"),
            names("flow", "revision", "revision"),
            names("automation", "pinned_revision", "revision"),
        ]),
    },
    Table {
        name: "run",
        columns: &[
            col("run", Text),
            col("revision", Text),
            col("parameters", Text),
            col("created_at_ms", Int),
            col("deadline_at_ms", Int).null(),
            col("max_running", Int).null(),
            // The plan's tasks, and the children every sealed expansion
            // of the run added.
            col("tasks", Int).mutable(),
            col("sealed", Bool).mutable(),
            col("cancel_requested_at_ms", Int).null().mutable(),
            col("flow", Text).null(),
            // Why the run started: canonical JSON.
            col("context", Text).null(),
        ],
        primary_key: &["run"],
        // A registered flow's unfinished runs (`rflow project plan`).
        indexes: &[
            index("run_flow", &["flow", "run"]).where_present("flow"),
            // The plan delete guard and plan retention.
            index("run_revision", &["revision"]),
            // Newest-first listing (`rflow runs list --newest`).
            index("run_created", &["created_at_ms", "run"]),
            // One flow's runs newest first (`rflow runs list --flow NAME --newest`).
            index("run_flow_created", &["flow", "created_at_ms", "run"]).where_present("flow"),
        ],
        checks: &["tasks >= 0"],
        deletable: OF_RUN,
    },
    Table {
        name: "invocation",
        columns: &[
            col("run", Text),
            col("task", Text),
            col("revision", Text),
            col("state", Text).mutable().one_of(InvocationState::NAMES),
            col("epoch", Int).mutable(),
            col("retries_used", Int).mutable(),
            col("not_before_ms", Int).mutable(),
            col("deadline_at_ms", Int).null(),
            col("attempt_timeout_ms", Int).null(),
            col("definition", Text),
            col("inputs", Text),
            col("output_contract", Text),
            col("output_slots", Text),
            col("loss_policy", Text).one_of(LOSS_POLICY_NAMES),
            col("queue", Text),
            col("trigger_rule", Text).one_of(TriggerRule::NAMES),
            col("retry", Text).null(),
            col("failure", Text).null().mutable(),
            col("cancel_requested", Bool).mutable(),
            col("writes", Text),
            col("once", Bool),
            col("placement", Text),
            col("checkpoint", Text).null(),
            // Asset declarations: slot per asset, checks.
            col("assets", Text),
            // Guard 9's gate: canonical JSON, `{}` when none.
            col("gate", Text),
            // `PredecessorCounts`: the trigger rule's inputs, moved with
            // `edge.seen` by `CountPredecessors`.
            col("predecessors_open", Int).mutable(),
            col("predecessors_succeeded", Int).mutable(),
            col("predecessors_failed", Int).mutable(),
            col("predecessors_skipped", Int).mutable(),
            col("predecessors_ordering", Int).mutable(),
        ],
        primary_key: &["run", "task"],
        indexes: &[
            // Claim discovery: the durable ready projection in claim order.
            index("invocation_claimable", &["not_before_ms", "run", "task"])
                .where_in("state", &["ready", "retry_wait", "deferred"]),
            // Reconcile sweep.
            index("invocation_waiting", &["run", "task"]).where_in("state", &["waiting"]),
            // Run concurrency budget.
            index("invocation_running", &["run"]).where_in("state", &["running"]),
        ],
        checks: &[
            "epoch >= 0",
            "retries_used >= 0",
            "predecessors_open >= 0",
            "predecessors_succeeded >= 0",
            "predecessors_failed >= 0",
            "predecessors_skipped >= 0",
            "predecessors_ordering >= 0",
        ],
        deletable: OF_RUN,
    },
    Table {
        name: "edge",
        columns: &[
            col("run", Text),
            col("task", Text),
            col("predecessor", Text),
            col("kind", Text).one_of(EdgeKind::NAMES),
            col("slot", Text).null(),
            col("parameter", Text).null(),
            col("optional", Bool),
            col("binding", Int),
            col("seen", Text)
                .mutable()
                .one_of(PredecessorOutcome::NAMES),
        ],
        primary_key: &["run", "task", "predecessor", "binding"],
        indexes: &[
            index("edge_successor", &["run", "predecessor", "task"]),
            // The edges an expansion's sealing inserted that no count
            // includes yet: a readiness load counts them first.
            index("edge_pending", &["run", "task", "predecessor"]).where_in("seen", &["pending"]),
        ],
        checks: &[],
        deletable: OF_RUN,
    },
    Table {
        name: "attempt",
        columns: &[
            col("id", Text),
            col("run", Text),
            col("task", Text),
            col("epoch", Int),
            col("worker_incarnation", Text),
            col("deployment_incarnation", Text),
            col("state", Text).mutable().one_of(AttemptState::NAMES),
            col("lease_until_ms", Int).mutable(),
            col("started_at_ms", Int),
            col("ended_at_ms", Int).null().mutable(),
            col("commit_id", Text).null().mutable(),
            col("status", Text)
                .null()
                .mutable()
                .one_of(OUTCOME_STATUS_NAMES),
            col("outcome", Text).null().mutable(),
            col("failure_class", Text).null().mutable(),
            col("report", Bytes).mutable(),
            col("placement", Text),
        ],
        primary_key: &["id"],
        indexes: &[
            index("attempt_epoch", &["run", "task", "epoch"]).unique(),
            index("attempt_commit", &["commit_id"])
                .unique()
                .where_present("commit_id"),
            // Expiry discovery.
            index("attempt_lease", &["lease_until_ms"]).where_in("state", &["running"]),
            // The worker delete guard and `workers.reap` ask whether any
            // attempt names a worker.
            index("attempt_worker", &["worker_incarnation"]),
        ],
        checks: &["epoch > 0"],
        deletable: OF_RUN,
    },
    Table {
        name: "acceptance",
        columns: &[
            col("commit_id", Text),
            col("run", Text),
            col("task", Text),
            col("epoch", Int),
            col("attempt", Text),
            col("status", Text).one_of(OUTCOME_STATUS_NAMES),
            col("outcome", Text),
            col("accepted_at_ms", Int),
        ],
        primary_key: &["commit_id"],
        // At most one accepted outcome per invocation.
        indexes: &[index("acceptance_invocation", &["run", "task"]).unique()],
        checks: &[],
        deletable: OF_RUN,
    },
    Table {
        name: "output",
        columns: &[
            col("commit_id", Text),
            col("slot", Text),
            col("codec_contract", Text),
            col("representation", Text).one_of(Representation::NAMES),
            // Identity of the artifact store of an external value.
            col("store", Text).null(),
            // The value when inline; empty when external or expired.
            // Changes only when value retention lets an inline value go
            // and when a restore puts the same bytes back.
            col("bytes", Bytes).mutable(),
            col("size", Int),
            col("digest", Text),
            // When value retention let the value go (`retention.values`).
            col("expired_at_ms", Int).null().mutable(),
        ],
        primary_key: &["commit_id", "slot"],
        indexes: &[
            // The orphan sweep and the completion check: which unexpired
            // outputs name an object.
            index("output_object", &["store", "digest"]).where_present("store"),
        ],
        checks: &[
            "size >= 0",
            "(representation = 'external') = (store IS NOT NULL)",
            "representation = 'inline' OR length(bytes) = 0",
            "expired_at_ms IS NULL OR length(bytes) = 0",
            "expired_at_ms IS NOT NULL OR representation = 'external' OR length(bytes) = size",
        ],
        deletable: OF_COMMIT,
    },
    // One asset materialization: the value an accepted
    // success stored in the slot its plan declares for the asset, written
    // with the acceptance. Immutable; removed with its run.
    Table {
        name: "materialization",
        columns: &[
            col("commit_id", Text),
            col("asset", Text),
            // '' for the whole asset.
            col("partition_key", Text),
            col("run", Text),
            col("task", Text),
            col("epoch", Int),
            col("attempt", Text),
            col("slot", Text),
            col("size", Int),
            col("digest", Text),
            col("accepted_at_ms", Int),
            // A stored value, or evidence that the slice is
            // intentionally empty (no slot, size 0).
            col("coverage", Text).one_of(Coverage::NAMES),
            // The slice's order in its domain, 0 unpartitioned.
            col("order_key", Int),
        ],
        primary_key: &["commit_id", "asset", "partition_key"],
        indexes: &[
            // Latest and history of one asset; value retention's current
            // materialization.
            index(
                "materialization_asset",
                &["asset", "partition_key", "accepted_at_ms", "commit_id"],
            ),
            index("materialization_run", &["run", "task"]),
            index("materialization_output", &["commit_id", "slot"]),
            // Records of an asset in acceptance order (the
            // unrequested-materialization feed), and in slice order.
            index(
                "materialization_feed",
                &["asset", "accepted_at_ms", "commit_id", "partition_key"],
            ),
            index(
                "materialization_order",
                &["asset", "order_key", "accepted_at_ms"],
            ),
        ],
        checks: &[
            "epoch > 0",
            "size >= 0",
            "coverage = 'value' OR (slot = '' AND size = 0)",
        ],
        deletable: OF_RUN,
    },
    // One check verdict over a materialization of the same commit (format
    // 212). Immutable; removed with its run.
    Table {
        name: "check_result",
        columns: &[
            col("commit_id", Text),
            col("check_name", Text),
            col("asset", Text),
            col("partition_key", Text),
            col("run", Text),
            col("task", Text),
            col("severity", Text).one_of(CheckSeverity::NAMES),
            col("verdict", Text).one_of(CheckVerdict::NAMES),
            col("accepted_at_ms", Int),
        ],
        // One verdict per check and slice.
        primary_key: &["commit_id", "check_name", "partition_key"],
        indexes: &[
            index(
                "check_result_asset",
                &["asset", "partition_key", "commit_id"],
            ),
            index("check_result_run", &["run", "task"]),
        ],
        checks: &[],
        deletable: OF_RUN,
    },
    // One observed schema: the canonical field names and types
    // of an `arrow/1` value, the dtype of an `npy/1` value, or a schema a
    // capturing task reported for its source (`reported/1`), stored once
    // per digest and shared by every output and poll that has it. Names
    // and types only, never a value. Immutable and kept: it outlives the runs whose
    // outputs named it.
    Table {
        name: "observed_schema",
        columns: &[
            col("digest", Text),
            col("format", Text).one_of(&["arrow/1", "npy/1", "reported/1"]),
            col("body", Text),
        ],
        primary_key: &["digest"],
        indexes: &[],
        checks: &[],
        deletable: Deletion::Never,
    },
    // The observed schema of one accepted output, written with
    // the acceptance: the schema's digest and the counts the value's own
    // metadata states. Immutable; removed with its run.
    Table {
        name: "output_schema",
        columns: &[
            col("commit_id", Text),
            col("slot", Text),
            col("run", Text),
            col("task", Text),
            col("schema_digest", Text),
            // An Arrow value's rows; NULL for npy.
            col("row_count", Int).null(),
            // An npy value's shape, a JSON array; NULL for Arrow.
            col("shape", Text).null(),
        ],
        primary_key: &["commit_id", "slot"],
        indexes: &[
            index("output_schema_run", &["run", "task"]),
            index("output_schema_digest", &["schema_digest"]),
        ],
        checks: &["row_count IS NULL OR row_count >= 0"],
        deletable: OF_RUN,
    },
    // The checkpoint a dispatch committed when it deferred. Immutable; one
    // per dispatch that deferred.
    Table {
        name: "checkpoint",
        columns: &[
            col("run", Text),
            col("task", Text),
            col("epoch", Int),
            col("commit_id", Text),
            col("codec_contract", Text),
            col("representation", Text).one_of(Representation::NAMES),
            col("store", Text).null(),
            col("bytes", Bytes),
            col("size", Int),
            col("digest", Text),
            col("delay_ms", Int),
            col("wake_at_ms", Int),
            col("committed_at_ms", Int),
        ],
        primary_key: &["run", "task", "epoch"],
        indexes: &[
            index("checkpoint_commit", &["commit_id"]).unique(),
            // The orphan sweep: which checkpoints name an object.
            index("checkpoint_object", &["store", "digest"]).where_present("store"),
        ],
        checks: &[
            "epoch > 0",
            "size >= 0",
            "delay_ms > 0",
            "(representation = 'external') = (store IS NOT NULL)",
            "representation = 'inline' OR length(bytes) = 0",
        ],
        deletable: OF_RUN,
    },
    // Guard 8's memory: a committed output whose bytes a worker could not
    // read. Keyed by the output alone, so every consumer sees it.
    Table {
        name: "input_unavailable",
        columns: &[
            col("commit_id", Text),
            col("slot", Text),
            col("state", Text).mutable().one_of(InputFaultState::NAMES),
            col("fault", Text).mutable().one_of(InputFault::NAMES),
            col("run", Text).mutable(),
            col("task", Text).mutable(),
            col("epoch", Int).mutable(),
            col("reported_at_ms", Int).mutable(),
            col("reports", Int).mutable(),
            col("cleared_at_ms", Int).null().mutable(),
            // The value retention policy generation of an `expired` record.
            col("policy_generation", Int).null().mutable(),
        ],
        primary_key: &["commit_id", "slot"],
        // Listing of what blocks consumers now.
        indexes: &[
            index("input_unavailable_open", &["commit_id", "slot"]).where_in("state", &["open"])
        ],
        checks: &[
            "epoch > 0",
            "reports > 0",
            "(fault = 'expired') = (policy_generation IS NOT NULL)",
        ],
        deletable: OF_COMMIT,
    },
    Table {
        name: "worker",
        columns: &[
            col("incarnation", Text),
            col("deployment_incarnation", Text),
            col("logical_id", Text),
            col("host", Text),
            col("registered_at_ms", Int),
            col("capability_revision", Text).mutable(),
            col("drain_requested_at_ms", Int).null().mutable(),
            col("last_seen_at_ms", Int).mutable(),
            col("named", Bool),
            col("exited_at_ms", Int).null().mutable(),
        ],
        primary_key: &["incarnation"],
        // The open incarnations of a logical slot, read by a registration.
        indexes: &[index("worker_open_slot", &["logical_id"]).where_absent("exited_at_ms")],
        checks: &[],
        // `workers.reap` removes idle registrations. A worker that an
        // attempt names or that owns a domain stays: fences, admission
        // records and ownership generations keep their referent.
        deletable: Deletion::Unreferenced(&[
            names("attempt", "worker_incarnation", "incarnation"),
            names("domain", "owner", "incarnation"),
        ]),
    },
    Table {
        name: "event_outbox",
        columns: &[
            col("seq", Serial),
            col("run", Text),
            col("task", Text),
            col("epoch", Int),
            col("kind", Text).one_of(EventKind::NAMES),
            col("commit_id", Text).null(),
            col("at_ms", Int),
            col("exported", Bool).mutable(),
            // History export batch reserving this row (`history_batch`);
            // absent until a reservation names it.
            col("batch", Text).null().mutable(),
        ],
        primary_key: &["seq"],
        indexes: &[
            index("event_transition", &["run", "task", "epoch", "kind"]).unique(),
            // History reservation: unreserved rows by commit id.
            index("event_unbatched", &["commit_id"]).where_absent("batch"),
            // Batch membership.
            index("event_batch", &["batch", "commit_id"]).where_present("batch"),
        ],
        checks: &[],
        deletable: OF_RUN,
    },
    Table {
        // One history export reservation (`PROTOCOLS.md` section 5): its
        // members are the `event_outbox` rows naming it. The manifest pin
        // is recorded once, at acknowledgement.
        name: "history_batch",
        columns: &[
            col("batch", Text),
            col("incarnation", Text),
            col("reserved_at_ms", Int),
            col("manifest_sha256", Text).null().mutable(),
            col("manifest_size", Int).null().mutable(),
        ],
        primary_key: &["batch"],
        indexes: &[index("history_batch_open", &["batch"]).where_absent("manifest_sha256")],
        checks: &[],
        deletable: Deletion::Never,
    },
    Table {
        // One published compaction generation of the outcome batches
        // (`PROTOCOLS.md` section 5, `crate::history::packs`): the pinned
        // layout and Parquet file of one pack of acknowledged batches, its
        // members the `history_pack_member` rows naming it. Generation `G`
        // of the dataset is every pack up to `G`; a reader pins one.
        // Immutable and never deleted.
        name: "history_pack",
        columns: &[
            col("generation", Int),
            col("incarnation", Text),
            col("layout_sha256", Text),
            col("layout_size", Int),
            col("parquet_sha256", Text),
            col("parquet_size", Int),
            col("published_at_ms", Int),
        ],
        primary_key: &["generation"],
        indexes: &[],
        checks: &["generation > 0", "layout_size > 0", "parquet_size > 0"],
        deletable: Deletion::Never,
    },
    Table {
        // One acknowledged outcome batch packed by a `history_pack`. A
        // batch is packed at most once. Immutable and never deleted.
        name: "history_pack_member",
        columns: &[col("batch", Text), col("generation", Int)],
        primary_key: &["batch"],
        indexes: &[index(
            "history_pack_member_generation",
            &["generation", "batch"],
        )],
        checks: &[],
        deletable: Deletion::Never,
    },
    Table {
        // One lineage emission reservation (`lineage.emit`, `crate::lineage`):
        // its members are the `lineage_event` rows naming it. The manifest
        // pin is recorded once, at acknowledgement.
        name: "lineage_batch",
        columns: &[
            col("batch", Text),
            col("incarnation", Text),
            col("reserved_at_ms", Int),
            col("manifest_sha256", Text).null().mutable(),
            col("manifest_size", Int).null().mutable(),
        ],
        primary_key: &["batch"],
        indexes: &[index("lineage_batch_open", &["batch"]).where_absent("manifest_sha256")],
        checks: &["(manifest_sha256 IS NULL) = (manifest_size IS NULL)"],
        deletable: Deletion::Never,
    },
    Table {
        // One OpenLineage event reserved by a lineage batch, keyed by the
        // emitter's event identity (a digest of runId, eventType and
        // eventTime, or of the job or dataset of a static event). `run` is
        // the native run of a run event; `last` marks the run's terminal
        // event, after which the emitter has nothing more of that run.
        // Immutable.
        name: "lineage_event",
        columns: &[
            col("event", Text),
            col("run", Text).null(),
            col("last", Bool),
            col("batch", Text),
        ],
        primary_key: &["event"],
        indexes: &[
            // Batch membership.
            index("lineage_event_batch", &["batch", "event"]),
            // The retention guard and the emitter's pending filter.
            index("lineage_event_run", &["run", "last"]).where_present("run"),
        ],
        checks: &[],
        deletable: OF_RUN,
    },
    Table {
        // One history run-manifest reservation (`history.export`,
        // `crate::history`): its members are the `history_run`
        // rows naming it. The manifest pin is recorded once, at
        // acknowledgement. A removed run's tombstone names its batch.
        name: "history_run_batch",
        columns: &[
            col("batch", Text),
            col("incarnation", Text),
            col("reserved_at_ms", Int),
            col("manifest_sha256", Text).null().mutable(),
            col("manifest_size", Int).null().mutable(),
        ],
        primary_key: &["batch"],
        indexes: &[index("history_run_batch_open", &["batch"]).where_absent("manifest_sha256")],
        checks: &["(manifest_sha256 IS NULL) = (manifest_size IS NULL)"],
        deletable: Deletion::Never,
    },
    Table {
        // One finished run's manifest reserved by a history run batch:
        // `digest` is the SHA-256 of the run's entry in the batch,
        // rendered from the run's rows. Immutable; removed with its run,
        // whose tombstone keeps the batch.
        name: "history_run",
        columns: &[col("run", Text), col("batch", Text), col("digest", Text)],
        primary_key: &["run"],
        indexes: &[index("history_run_batch_member", &["batch", "run"])],
        checks: &[],
        deletable: OF_RUN,
    },
    Table {
        name: "propagation",
        columns: &[
            col("run", Text),
            col("task", Text),
            col("after_task", Text).null().mutable(),
        ],
        primary_key: &["run", "task"],
        indexes: &[],
        checks: &[],
        deletable: Deletion::Always,
    },
    // The lock anchor of every scope of one asset or resource, and the
    // counter its reservations and releases draw generations from.
    Table {
        name: "scope_generation",
        columns: &[
            col("kind", Text).one_of(ScopeKind::NAMES),
            col("name", Text),
            col("generation", Int).mutable(),
        ],
        primary_key: &["kind", "name"],
        indexes: &[],
        checks: &["generation >= 0"],
        deletable: Deletion::Never,
    },
    Table {
        name: "reservation",
        columns: &[
            col("run", Text),
            col("task", Text),
            col("epoch", Int),
            col("kind", Text).one_of(ScopeKind::NAMES),
            col("name", Text),
            col("slice", Text),
            col("generation", Int),
            col("state", Text).mutable().one_of(ReservationState::NAMES),
        ],
        primary_key: &["run", "task", "epoch", "kind", "name", "slice"],
        // Guard 10: who excludes writers of this asset or resource now.
        indexes: &[index("reservation_active", &["kind", "name", "slice"])
            .where_in("state", &["reserved", "held"])],
        checks: &["epoch > 0", "generation > 0"],
        deletable: OF_RUN,
    },
    // Keyed by the once-only target alone, never by run, attempt or worker.
    Table {
        name: "once_admission",
        columns: &[
            col("name", Text),
            col("slice", Text),
            col("run", Text).mutable(),
            col("task", Text).mutable(),
            col("epoch", Int).mutable(),
            col("state", Text).mutable().one_of(OnceState::NAMES),
            col("repeat_authorised", Bool).mutable(),
            col("admitted_at_ms", Int).mutable(),
        ],
        primary_key: &["name", "slice"],
        indexes: &[index("once_owner", &["run", "task"])],
        checks: &["epoch > 0"],
        deletable: Deletion::Never,
    },
    Table {
        name: "hold",
        columns: &[
            col("run", Text),
            col("task", Text),
            col("epoch", Int),
            col("reason", Text).one_of(HoldReason::NAMES),
            col("commit_id", Text).null(),
            col("opened_at_ms", Int),
            col("state", Text).mutable().one_of(HoldState::NAMES),
        ],
        primary_key: &["run", "task", "epoch"],
        // Recovery listing.
        indexes: &[index("hold_open", &["run", "task", "epoch"]).where_in("state", &["open"])],
        checks: &[],
        deletable: OF_RUN,
    },
    Table {
        name: "resolution",
        columns: &[
            col("run", Text),
            col("task", Text),
            col("epoch", Int),
            col("action", Text).one_of(ResolutionAction::NAMES),
            col("actor", Text),
            col("explanation", Text),
            col("evidence", Text).null(),
            col("commit_id", Text).null(),
            col("scopes", Text),
            col("digest", Text),
            col("at_ms", Int),
        ],
        primary_key: &["run", "task", "epoch", "action"],
        indexes: &[],
        checks: &[],
        deletable: Deletion::Never,
    },
    // Accepted capability documents, content-addressed by revision.
    Table {
        name: "capability",
        columns: &[col("revision", Text), col("document", Text)],
        primary_key: &["revision"],
        indexes: &[],
        checks: &[],
        deletable: Deletion::Never,
    },
    // Published routing policies; the greatest generation is current.
    Table {
        name: "route_policy",
        columns: &[
            col("generation", Int),
            col("revision", Text),
            col("document", Text),
            col("published_at_ms", Int),
        ],
        primary_key: &["generation"],
        indexes: &[],
        checks: &["generation > 0"],
        deletable: Deletion::Never,
    },
    Table {
        name: "task_group",
        columns: &[
            col("policy", Int),
            col("name", Text),
            col("tasks", Text),
            col("children", Text),
        ],
        primary_key: &["policy", "name"],
        indexes: &[],
        checks: &["policy > 0"],
        deletable: Deletion::Never,
    },
    // Current owner generation of each owned scheduling domain (guard 6).
    Table {
        name: "domain",
        columns: &[
            col("name", Text),
            col("generation", Int).mutable(),
            col("owner", Text).null().mutable(),
            col("changed_at_ms", Int).mutable(),
        ],
        primary_key: &["name"],
        indexes: &[],
        checks: &["generation > 0"],
        deletable: Deletion::Never,
    },
    Table {
        name: "domain_generation",
        columns: &[
            col("name", Text),
            col("generation", Int),
            col("owner", Text).null(),
            col("changed_at_ms", Int),
        ],
        primary_key: &["name", "generation"],
        indexes: &[],
        checks: &["generation > 0"],
        deletable: Deletion::Never,
    },
    // The link of a linked rerun to its parent run, with the decision its
    // submission took. Immutable.
    Table {
        name: "run_link",
        columns: &[
            col("run", Text),
            col("parent", Text),
            col("request", Text),
            col("decision", Bytes),
        ],
        primary_key: &["run"],
        indexes: &[index("run_link_parent", &["parent", "run"])],
        checks: &[],
        deletable: OF_RUN,
    },
    // The sealed expansion of a producer's accepted success: the immutable
    // manifest of the children it created, canonical JSON `{KEY: CHILD
    // TASK}` ascending by key. Written in the transaction that accepts the
    // producer's success, with the children's invocations. Immutable.
    Table {
        name: "expansion",
        columns: &[
            col("run", Text),
            col("producer", Text),
            col("template", Text),
            col("commit_id", Text),
            col("children", Int),
            col("manifest", Text),
            col("sealed_at_ms", Int),
        ],
        primary_key: &["run", "producer"],
        indexes: &[],
        checks: &["children >= 0"],
        deletable: OF_RUN,
    },
    // One row per maintenance duty, from deployment init; updated in place.
    Table {
        name: "maintenance_job",
        columns: &[
            col("kind", Text).one_of(MaintenanceKind::NAMES),
            col("scope", Text),
            col("state", Text).mutable().one_of(MaintenanceState::NAMES),
            col("epoch", Int).mutable(),
            col("owner_incarnation", Text).null().mutable(),
            col("lease_until_ms", Int).null().mutable(),
            col("due_at_ms", Int).mutable(),
            col("cursor", Text).null().mutable(),
            col("last_success_at_ms", Int).null().mutable(),
            col("last_items", Int).mutable(),
            col("total_items", Int).mutable(),
            col("last_error", Text).null().mutable(),
            col("changed_at_ms", Int).mutable(),
        ],
        primary_key: &["kind", "scope"],
        indexes: &[],
        checks: &[
            "epoch >= 0",
            "last_items >= 0",
            "total_items >= 0",
            "(state = 'leased') = (owner_incarnation IS NOT NULL)",
            "(state = 'leased') = (lease_until_ms IS NOT NULL)",
        ],
        deletable: Deletion::Never,
    },
    // An invocation of a linked run bound to an accepted outcome of another
    // run instead of running. Immutable.
    Table {
        name: "binding",
        columns: &[
            col("run", Text),
            col("task", Text),
            col("source_run", Text),
            col("commit_id", Text),
        ],
        primary_key: &["run", "task"],
        // Retention: a retained run that binds an outcome of this run.
        indexes: &[index("binding_source", &["source_run", "run"])],
        checks: &[],
        deletable: OF_RUN,
    },
    // Applied project plans (`rflow project apply`); the greatest generation
    // is current. Immutable and append-only, like `route_policy`.
    Table {
        name: "project_revision",
        columns: &[
            col("generation", Int),
            col("project", Text),
            col("plan_digest", Text),
            col("desired_digest", Text),
            col("document", Text),
            col("actor", Text).null(),
            col("source_ref", Text).null(),
            col("applied_at_ms", Int),
        ],
        primary_key: &["generation"],
        // Replay of an applied plan file.
        indexes: &[index("project_revision_plan", &["plan_digest"]).unique()],
        checks: &["generation > 0"],
        deletable: Deletion::Never,
    },
    // Registered flows: the plan revision new runs of a flow use. Runs keep
    // the revision they were admitted with.
    Table {
        name: "flow",
        columns: &[
            col("name", Text),
            col("revision", Text).mutable(),
            col("state", Text).mutable().one_of(FlowState::NAMES),
            col("managed_by", Text).mutable(),
            col("digest", Text).mutable(),
            col("document", Text).mutable(),
            col("changed_generation", Int).mutable(),
        ],
        primary_key: &["name"],
        indexes: &[],
        checks: &["changed_generation > 0"],
        deletable: Deletion::Never,
    },
    // Every other desired-state resource, by natural key, with the owner
    // that applied it. The routing policy also keeps its own generations.
    Table {
        name: "resource",
        columns: &[
            col("kind", Text).one_of(ResourceKind::NAMES),
            col("name", Text),
            col("digest", Text).mutable(),
            col("document", Text).mutable(),
            col("managed_by", Text).mutable(),
            col("changed_generation", Int).mutable(),
        ],
        primary_key: &["kind", "name"],
        indexes: &[],
        checks: &["changed_generation > 0"],
        deletable: Deletion::Never,
    },
    // What a removed run leaves: its identity and a small summary. The run
    // identifier is never reused. Rows of a run are deletable only while
    // its tombstone is `expiring` (`Deletion::OfExpiringRun`).
    Table {
        name: "run_tombstone",
        columns: &[
            col("run", Text),
            col("flow", Text).null(),
            col("revision", Text),
            col("outcome", Text).one_of(RunOutcome::NAMES),
            col("tasks", Int),
            col("created_at_ms", Int),
            col("finished_at_ms", Int),
            col("rule", Text),
            col("policy_generation", Int),
            col("decided_at_ms", Int),
            col("state", Text).mutable().one_of(TombstoneState::NAMES),
            col("removed_at_ms", Int).null().mutable(),
            col("archive_batch", Text).null().mutable(),
        ],
        primary_key: &["run"],
        // Removals a later step (or the next worker) finishes.
        indexes: &[index("run_tombstone_expiring", &["run"]).where_in("state", &["expiring"])],
        checks: &[
            "tasks >= 0",
            "(state = 'removed') = (removed_at_ms IS NOT NULL)",
        ],
        deletable: Deletion::Never,
    },
    // Operator holds (`rflow retention pin`): kept whatever the rules say.
    // `unpin` deletes the pin and nothing else.
    Table {
        name: "retention_pin",
        columns: &[
            col("kind", Text).one_of(PinKind::NAMES),
            col("name", Text),
            col("reason", Text).null(),
            col("pinned_at_ms", Int),
        ],
        primary_key: &["kind", "name"],
        indexes: &[],
        checks: &[],
        deletable: Deletion::Always,
    },
    // Objects of an artifact store the orphan sweep is removing
    // (`artifacts.sweep`). A completion or deferral naming one is told to
    // store the object again before it is accepted. Rebuildable: a lost
    // row only delays a removal by one pass.
    Table {
        name: "artifact_condemned",
        columns: &[
            col("store", Text),
            col("digest", Text),
            col("size", Int),
            col("state", Text).mutable().one_of(CondemnedState::NAMES),
            col("condemned_at_ms", Int),
            col("changed_at_ms", Int).mutable(),
        ],
        primary_key: &["store", "digest"],
        indexes: &[],
        checks: &["size >= 0"],
        deletable: Deletion::Always,
    },
    // Automation: schedules, sensors, conditions and
    // backfills. An automation is kept while it is active or paused (it
    // names itself), and while any record of it is left; its records go
    // first, by `retention.automation`.
    Table {
        name: "automation",
        columns: &[
            col("name", Text),
            col("kind", Text).one_of(AutomationKind::NAMES),
            col("flow", Text).null(),
            col("state", Text).mutable().one_of(AutomationState::NAMES),
            col("digest", Text).mutable(),
            col("document", Text).mutable(),
            col("managed_by", Text).mutable(),
            col("changed_generation", Int).mutable(),
            col("pinned_revision", Text).null(),
            col("cursor", Text).null().mutable(),
            col("revision", Int).mutable(),
            col("evaluation", Int).mutable(),
            col("evaluation_run", Text).null().mutable(),
            col("due_at_ms", Int).null().mutable(),
            col("paused_at_ms", Int).null().mutable(),
            col("last_evaluated_at_ms", Int).null().mutable(),
            col("last_result", Text)
                .null()
                .mutable()
                .one_of(EvaluationResult::NAMES),
            col("changed_at_ms", Int).mutable(),
            // Evaluations at or below it are exported to the
            // history destination (`history_evaluation_batch`).
            col("exported_evaluation", Int).mutable(),
        ],
        primary_key: &["name"],
        indexes: &[
            // `load_due_automations`, in due order.
            index("automation_due", &["due_at_ms", "name"]).where_present("due_at_ms"),
            index("automation_flow", &["flow", "name"]),
            // The retention guard of a sensor's evaluator run.
            index("automation_evaluation_run", &["evaluation_run"]).where_present("evaluation_run"),
        ],
        checks: &[
            "length(name) BETWEEN 1 AND 63",
            "changed_generation >= 0",
            "revision >= 0",
            "evaluation >= 0",
            "exported_evaluation >= 0 AND exported_evaluation <= evaluation",
            "(kind = 'backfill') = (pinned_revision IS NOT NULL)",
            "kind = 'sensor' OR flow IS NOT NULL",
        ],
        deletable: Deletion::Unreferenced(&[
            names("automation", "name", "name").where_in("state", AutomationState::LIVE),
            names("automation_request", "automation", "name"),
            names("automation_evaluation", "automation", "name"),
            names("automation_member", "automation", "name"),
        ]),
    },
    // One request per `(automation, key)`: the key's dedup record and,
    // once dispatched, its run. Never deleted while pending or while its
    // run exists; a removed run leaves its request.
    Table {
        name: "automation_request",
        columns: &[
            col("automation", Text),
            col("key", Text),
            col("flow", Text),
            col("context", Text),
            col("payload_digest", Text),
            col("evaluation", Int),
            col("member", Int).null(),
            col("created_at_ms", Int),
            col("state", Text).mutable().one_of(RequestState::NAMES),
            col("reason", Text)
                .null()
                .mutable()
                .one_of(RequestReason::NAMES),
            col("not_before_ms", Int).mutable(),
            col("run", Text).null().mutable(),
            col("revision", Text).null().mutable(),
            col("dispatched_at_ms", Int).null().mutable(),
            col("outcome", Text)
                .null()
                .mutable()
                .one_of(RunOutcome::NAMES),
            col("finished_at_ms", Int).null().mutable(),
        ],
        primary_key: &["automation", "key"],
        indexes: &[
            // `load_pending_requests`, in dispatch order.
            index(
                "request_pending",
                &["not_before_ms", "created_at_ms", "automation", "key"],
            )
            .where_in("state", &["pending"]),
            // One request per run.
            index("request_run", &["run"]).unique().where_present("run"),
            // `load_open_requests`: outstanding requests of an automation.
            index("request_open", &["automation", "state"]).where_absent("outcome"),
        ],
        checks: &[
            "length(key) BETWEEN 1 AND 64",
            "evaluation >= 0",
            "(state = 'dispatched') = (run IS NOT NULL)",
            "(run IS NULL) = (dispatched_at_ms IS NULL)",
            "(run IS NULL) = (revision IS NULL)",
            "(outcome IS NULL) = (finished_at_ms IS NULL)",
            "outcome IS NULL OR run IS NOT NULL",
            "state <> 'skipped' OR reason IS NOT NULL",
        ],
        deletable: Deletion::Unreferenced(&[
            names("run", "run", "run"),
            names("automation_request", "automation", "automation")
                .also(&[("key", "key")])
                .where_in("state", &["pending"]),
        ]),
    },
    // One row per evaluation that decided something. Immutable. A live
    // automation's latest evaluation is kept.
    Table {
        name: "automation_evaluation",
        columns: &[
            col("automation", Text),
            col("evaluation", Int),
            col("at_ms", Int),
            col("result", Text).one_of(EvaluationResult::NAMES),
            col("revision_before", Int),
            col("revision_after", Int),
            col("requests", Int),
            col("cut", Text).null(),
            col("explanation", Text),
            col("run", Text).null(),
        ],
        primary_key: &["automation", "evaluation"],
        indexes: &[],
        checks: &["evaluation > 0", "requests >= 0"],
        deletable: Deletion::Unreferenced(&[names("automation", "name", "automation")
            .also(&[("evaluation", "evaluation")])
            .where_in("state", AutomationState::LIVE)]),
    },
    // A backfill's listed membership, by ordinal. Immutable; removed with
    // its automation once that has ended.
    Table {
        name: "automation_member",
        columns: &[
            col("automation", Text),
            col("ordinal", Int),
            col("key", Text),
        ],
        primary_key: &["automation", "ordinal"],
        indexes: &[index("automation_member_key", &["automation", "key"]).unique()],
        checks: &["ordinal >= 0", "length(key) BETWEEN 1 AND 64"],
        deletable: Deletion::Unreferenced(&[
            names("automation", "name", "automation").where_in("state", AutomationState::LIVE)
        ]),
    },
    // Partitions: domains, their definitions and members, an
    // asset's binding, a run's pinned selection and an invocation's pinned
    // input slices. Domains and members are history: never deleted.
    Table {
        name: "partition_domain",
        columns: &[
            col("name", Text),
            col("kind", Text).one_of(DomainKind::NAMES),
            col("state", Text).mutable().one_of(DomainState::NAMES),
            col("revision", Int).mutable(),
            col("digest", Text).mutable(),
            col("document", Text).mutable(),
            col("managed_by", Text).mutable(),
            col("changed_generation", Int).mutable(),
            col("changed_at_ms", Int).mutable(),
        ],
        primary_key: &["name"],
        indexes: &[],
        checks: &[
            "length(name) BETWEEN 1 AND 63",
            "revision > 0",
            "changed_generation >= 0",
        ],
        deletable: Deletion::Never,
    },
    // One definition of a domain. A membership change only raises
    // `partition_domain.revision`. Immutable.
    Table {
        name: "partition_domain_revision",
        columns: &[
            col("domain", Text),
            col("revision", Int),
            col("digest", Text),
            col("document", Text),
            col("created_at_ms", Int),
        ],
        primary_key: &["domain", "revision"],
        indexes: &[],
        checks: &["revision > 0"],
        deletable: Deletion::Never,
    },
    // One membership of a key; reintroduction is a new row.
    Table {
        name: "partition_member",
        columns: &[
            col("domain", Text),
            col("key", Text),
            col("added_revision", Int),
            col("ordinal", Int),
            col("added_at_ms", Int),
            col("source", Text),
            col("retired_revision", Int).null().mutable(),
            col("retired_at_ms", Int).null().mutable(),
            // The operator's `--reason` for a retirement, if any.
            col("retired_reason", Text).null().mutable(),
        ],
        primary_key: &["domain", "key", "added_revision"],
        indexes: &[
            // At most one live row per key.
            index("partition_member_live", &["domain", "key"])
                .unique()
                .where_absent("retired_revision"),
            index("partition_member_ordinal", &["domain", "ordinal"]),
        ],
        checks: &[
            "added_revision > 0",
            "length(key) >= 1",
            "(retired_revision IS NULL) = (retired_at_ms IS NULL)",
            "retired_revision IS NULL OR retired_revision > added_revision",
            "retired_reason IS NULL OR (retired_revision IS NOT NULL \
             AND length(retired_reason) BETWEEN 1 AND 1024)",
        ],
        deletable: Deletion::Never,
    },
    // An asset's binding to one domain and its extent. `domain` is
    // immutable.
    Table {
        name: "asset_partition",
        columns: &[
            col("asset", Text),
            col("domain", Text),
            col("digest", Text).mutable(),
            col("document", Text).mutable(),
            col("managed_by", Text).mutable(),
            col("changed_generation", Int).mutable(),
        ],
        primary_key: &["asset"],
        indexes: &[index("asset_partition_domain", &["domain", "asset"])],
        checks: &["changed_generation >= 0"],
        deletable: Deletion::Never,
    },
    // A run's selection in one domain, pinned at submission. Immutable;
    // removed with its run.
    Table {
        name: "run_partition",
        columns: &[
            col("run", Text),
            col("domain", Text),
            col("revision", Int),
            col("selection", Text),
            col("count", Int),
        ],
        primary_key: &["run", "domain"],
        indexes: &[index("run_partition_domain", &["domain", "run"])],
        checks: &["revision > 0", "count >= 0"],
        deletable: OF_RUN,
    },
    // One input slice of an invocation, pinned at its first admission.
    // Immutable; removed with its run.
    Table {
        name: "asset_input",
        columns: &[
            col("run", Text),
            col("task", Text),
            col("parameter", Text),
            // '' for the whole asset.
            col("partition_key", Text),
            col("asset", Text),
            col("state", Text).one_of(AssetInputState::NAMES),
            col("commit_id", Text).null(),
            col("slot", Text).null(),
            col("source_run", Text).null(),
            col("epoch", Int),
            col("resolved_at_ms", Int),
        ],
        primary_key: &["run", "task", "parameter", "partition_key"],
        indexes: &[
            // Value retention's and run retention's pending consumers.
            index(
                "asset_input_source",
                &["asset", "partition_key", "commit_id"],
            ),
            index("asset_input_source_run", &["source_run"]).where_present("source_run"),
        ],
        checks: &[
            "epoch > 0",
            "(state IN ('bound', 'empty')) = (commit_id IS NOT NULL)",
            "(state IN ('bound', 'empty')) = (source_run IS NOT NULL)",
            "(state = 'bound') = (slot IS NOT NULL)",
        ],
        deletable: OF_RUN,
    },
    // One reserved history export batch of an automation's evaluations
    // `(first_evaluation, last_evaluation]`; the manifest pin is written
    // once, at acknowledgement. As `history_run_batch`: never deleted.
    Table {
        name: "history_evaluation_batch",
        columns: &[
            col("batch", Text),
            col("automation", Text),
            col("first_evaluation", Int),
            col("last_evaluation", Int),
            col("incarnation", Text),
            col("reserved_at_ms", Int),
            col("manifest_sha256", Text).null().mutable(),
            col("manifest_size", Int).null().mutable(),
        ],
        primary_key: &["batch"],
        indexes: &[
            index("history_evaluation_batch_open", &["batch"]).where_absent("manifest_sha256"),
            index(
                "history_evaluation_batch_automation",
                &["automation", "last_evaluation"],
            ),
        ],
        checks: &[
            "first_evaluation >= 0",
            "last_evaluation > first_evaluation",
            "(manifest_sha256 IS NULL) = (manifest_size IS NULL)",
            "manifest_size IS NULL OR manifest_size >= 0",
        ],
        deletable: Deletion::Never,
    },
    // Ordering: streams, their units and operator marks are
    // history and never deleted; which units an invocation occupies and
    // guard 9's decisions go with their run.
    Table {
        name: "order_stream",
        columns: &[
            col("stream", Text),
            col("start", Text).null().mutable(),
            col("revision", Int).mutable(),
            col("created_at_ms", Int),
            col("changed_at_ms", Int).mutable(),
        ],
        primary_key: &["stream"],
        indexes: &[],
        checks: &["length(stream) >= 1", "revision >= 0"],
        deletable: Deletion::Never,
    },
    // One position of a stream and the facts of the latest accepted
    // success owning it. The primary key serves the point read, the
    // nearest-earlier read and the wake.
    Table {
        name: "order_unit",
        columns: &[
            col("stream", Text),
            col("position", Text),
            col("label", Text),
            col("revision", Int).mutable(),
            col("facts", Text).mutable(),
            col("grouped", Bool).mutable(),
            col("commit_id", Text).null().mutable(),
            col("run", Text).null().mutable(),
            col("task", Text).null().mutable(),
            col("accepted_at_ms", Int).null().mutable(),
            col("changed_at_ms", Int).mutable(),
        ],
        primary_key: &["stream", "position"],
        indexes: &[],
        checks: &[
            "length(position) >= 1",
            "revision >= 0",
            "(commit_id IS NULL) = (run IS NULL)",
            "(commit_id IS NULL) = (task IS NULL)",
            "(commit_id IS NULL) = (accepted_at_ms IS NULL)",
        ],
        deletable: Deletion::Never,
    },
    // One operator mark: a stream's start (`position` '') or one pass.
    Table {
        name: "order_mark",
        columns: &[
            col("stream", Text),
            col("position", Text),
            col("action", Text).one_of(OrderMarkAction::NAMES),
            col("value", Text).null(),
            col("actor", Text),
            col("explanation", Text),
            col("record_digest", Text),
            col("at_ms", Int),
        ],
        primary_key: &["stream", "position", "action", "record_digest"],
        indexes: &[],
        checks: &[
            "(action = 'start') = (position = '')",
            "(action = 'start') = (value IS NOT NULL)",
        ],
        deletable: Deletion::Never,
    },
    // One unit an invocation occupies, resolved at submission. Immutable;
    // removed with its run.
    Table {
        name: "order_member",
        columns: &[
            col("run", Text),
            col("task", Text),
            col("stream", Text),
            col("position", Text),
        ],
        primary_key: &["run", "task", "stream", "position"],
        indexes: &[index(
            "order_occupant",
            &["stream", "position", "run", "task"],
        )],
        checks: &[],
        deletable: OF_RUN,
    },
    // Guard 9's retained decision for one dispatch. Immutable; removed
    // with its run.
    Table {
        name: "order_decision",
        columns: &[
            col("run", Text),
            col("task", Text),
            col("epoch", Int),
            col("kind", Text).one_of(OrderDecisionKind::NAMES),
            col("gates", Text),
            col("cut_ms", Int),
            col("decided_at_ms", Int),
        ],
        primary_key: &["run", "task", "epoch", "kind"],
        indexes: &[],
        checks: &["epoch >= 0", "length(gates) BETWEEN 2 AND 4096"],
        deletable: OF_RUN,
    },
    // Named limits. One row per limit: its applied definition and the
    // state a claim reads beside it. The row is lock 11. Never deleted; a
    // limit its project no longer declares is `retired`.
    Table {
        name: "named_limit",
        columns: &[
            col("name", Text),
            col("state", Text).mutable().one_of(LimitState::NAMES),
            col("slots", Int).null().mutable(),
            col("members", Text).mutable(),
            col("revision", Int).mutable(),
            col("changed_at_ms", Int).mutable(),
            // The rate: `rate_count` units each `rate_period_ms`, at most
            // `burst` at once, each interval lengthened by up to
            // `jitter_pct` percent. No rate when both are null.
            col("rate_count", Int).null().mutable(),
            col("rate_period_ms", Int).null().mutable(),
            col("burst", Int).mutable(),
            col("jitter_pct", Int).mutable(),
            // The rate's one stored time: one interval after the last
            // unit, or later while a burst is being repaid. Written by
            // each admission, never by a definition change.
            col("next_unit_ms", Int).null().mutable(),
            // A pause: nothing is admitted before this time. `pause` is
            // its record (who, when, why) as canonical JSON.
            col("paused_until_ms", Int).null().mutable(),
            col("pause", Text).null().mutable(),
            // The `on-throttle` retry policy, canonical JSON.
            col("on_throttle", Text).mutable(),
        ],
        primary_key: &["name"],
        indexes: &[],
        checks: &[
            "length(name) >= 1",
            "revision >= 1",
            "slots IS NULL OR slots >= 1",
            "length(members) >= 2",
            "(rate_count IS NULL) = (rate_period_ms IS NULL)",
            "rate_count IS NULL OR (rate_count >= 1 AND rate_period_ms >= rate_count)",
            "burst >= 1",
            "jitter_pct BETWEEN 0 AND 100",
            "(paused_until_ms IS NULL) = (pause IS NULL)",
            "length(on_throttle) >= 2",
        ],
        deletable: Deletion::Never,
    },
    // One slot of a limit taken by one dispatch, with the write-scope
    // states. Removed with its run.
    Table {
        name: "limit_reservation",
        columns: &[
            col("limit_name", Text),
            col("run", Text),
            col("task", Text),
            col("epoch", Int),
            col("state", Text).mutable().one_of(ReservationState::NAMES),
            col("reserved_at_ms", Int),
        ],
        primary_key: &["limit_name", "run", "task", "epoch"],
        indexes: &[
            // Guard 7: who holds the limit now.
            index(
                "limit_reservation_active",
                &["limit_name", "reserved_at_ms"],
            )
            .where_in("state", &["reserved", "held"]),
            index("limit_reservation_owner", &["run", "task"]),
        ],
        checks: &["epoch > 0"],
        deletable: OF_RUN,
    },
    // One throttle wait of an invocation: an accepted `throttled` failure
    // of a dispatch that held a limit. Their count is `throttles_used`;
    // `wake_at_ms` is the wake a replay of the commit returns. Removed
    // with its run.
    Table {
        name: "limit_throttle",
        columns: &[
            col("run", Text),
            col("task", Text),
            col("epoch", Int),
            col("commit_id", Text),
            col("retry_after_ms", Int).null(),
            col("wake_at_ms", Int),
            col("at_ms", Int),
        ],
        primary_key: &["run", "task", "epoch"],
        indexes: &[],
        checks: &[
            "epoch > 0",
            "length(commit_id) >= 1",
            "retry_after_ms IS NULL OR retry_after_ms >= 0",
        ],
        deletable: OF_RUN,
    },
    // A claimable invocation parked for a limit with no free slot: a
    // rebuildable hint, deleted at its admission and with its run. The
    // index is the wake order.
    Table {
        name: "limit_waiter",
        columns: &[
            col("limit_name", Text),
            col("run", Text),
            col("task", Text),
            col("parked_at_ms", Int),
            col("woken_at_ms", Int).null().mutable(),
        ],
        primary_key: &["limit_name", "run", "task"],
        indexes: &[
            index(
                "limit_waiter_order",
                &["limit_name", "parked_at_ms", "run", "task"],
            ),
            index("limit_waiter_owner", &["run", "task"]),
        ],
        checks: &[],
        deletable: Deletion::Always,
    },
    // A source a capturing task polls (CAP-01): its revision, raised by
    // every accepted poll and reset, and the opaque cursor the next poll
    // reads. Written under the source's scope anchor (lock 8). Never
    // deleted.
    Table {
        name: "source",
        columns: &[
            col("name", Text),
            col("revision", Int).mutable(),
            col("cursor", Text).null().mutable(),
            // The flow and task of the newest accepted poll; null until a
            // task polled (a reset names no task).
            col("flow", Text).null().mutable(),
            col("task", Text).null().mutable(),
            // The digest of the newest reported schema (`reported/1`).
            col("schema_digest", Text).null().mutable(),
            col("created_at_ms", Int),
            col("changed_at_ms", Int).mutable(),
        ],
        primary_key: &["name"],
        indexes: &[],
        checks: &[
            "length(name) BETWEEN 1 AND 128",
            "revision >= 0",
            "cursor IS NULL OR length(cursor) <= 3072",
        ],
        deletable: Deletion::Never,
    },
    // One accepted poll or operator reset of a source, at the revision it
    // made. Never updated. A poll names the commit that accepted it; its
    // landed versions are that commit's `materialization` rows. A reset
    // names its operator instead.
    Table {
        name: "source_poll",
        columns: &[
            col("source", Text),
            col("revision", Int),
            col("coverage", Text).one_of(PollCoverage::NAMES),
            col("commit_id", Text).null(),
            col("run", Text).null(),
            col("task", Text).null(),
            col("epoch", Int).null(),
            col("cursor", Text).null(),
            col("range_doc", Text).null(),
            col("gap", Text).null(),
            col("schema_digest", Text).null(),
            // Whether the reported schema differs from the newest one
            // reported before (the source `changed` fact).
            col("schema_changed", Bool),
            col("landed", Int),
            col("actor", Text).null(),
            col("reason", Text).null(),
            col("accepted_at_ms", Int),
        ],
        primary_key: &["source", "revision"],
        indexes: &[index("source_poll_commit", &["commit_id"])],
        checks: &[
            "revision >= 1",
            "(coverage = 'reset') = (commit_id IS NULL)",
            "(commit_id IS NULL) = (run IS NULL)",
            "(commit_id IS NULL) = (epoch IS NULL)",
            "(commit_id IS NULL) <> (actor IS NULL)",
            "cursor IS NULL OR length(cursor) <= 3072",
            "range_doc IS NULL OR length(range_doc) BETWEEN 2 AND 4096",
            "gap IS NULL OR length(gap) BETWEEN 2 AND 4096",
            "landed >= 0",
        ],
        deletable: Deletion::Never,
    },
    // Consumers (`crate::consumers`): one row per consumer port, written
    // by a project apply or its first selection. Never deleted.
    Table {
        name: "consumer",
        columns: &[
            col("name", Text),
            col("asset", Text),
            col("task", Text),
            col("parameter", Text),
            col("generation", Int).mutable(),
            col("versions", Text)
                .mutable()
                .one_of(ConsumerVersions::NAMES),
            col("order", Text).mutable().one_of(ConsumerOrder::NAMES),
            col("start_ms", Int).null().mutable(),
            col("limit", Int).mutable(),
            col("allow_empty", Bool).mutable(),
            col("sequence", Int).mutable(),
            col("revision", Int).mutable(),
            col("created_at_ms", Int),
            col("changed_at_ms", Int).mutable(),
        ],
        primary_key: &["name"],
        indexes: &[],
        checks: &[
            "length(name) >= 1",
            "generation >= 1",
            "\"limit\" BETWEEN 1 AND 256",
            "sequence >= 0",
            "revision >= 1",
        ],
        deletable: Deletion::Never,
    },
    // One version of a consumer's asset given to one consumer generation:
    // the confirmed history of the consumer and what its pending set is
    // derived against. Never deleted, so an expired consumer run never
    // makes a consumed version pending again.
    Table {
        name: "application",
        columns: &[
            col("consumer", Text),
            col("generation", Int),
            col("asset", Text),
            col("partition_key", Text),
            col("commit_id", Text),
            col("slot", Text),
            col("version_at_ms", Int),
            col("state", Text).mutable().one_of(ApplicationState::NAMES),
            col("reason", Text).null().mutable(),
            col("run", Text).null().mutable(),
            col("task", Text).null().mutable(),
            col("epoch", Int).null().mutable(),
            col("operation", Text).null().mutable(),
            col("sequence", Int).null().mutable(),
            col("admitted_at_ms", Int).mutable(),
            col("decided_at_ms", Int).null().mutable(),
            col("confirmed_commit", Text).null().mutable(),
            col("changed_rows", Int).null().mutable(),
            col("receipt", Text).null().mutable(),
        ],
        primary_key: &[
            "consumer",
            "generation",
            "asset",
            "partition_key",
            "commit_id",
        ],
        indexes: &[
            // A completion's, a cancellation's and a recovery's read of
            // what an invocation holds.
            index("application_owner", &["run", "task"]).where_in("state", &["admitted"]),
            // An arrival-order selection's read of other holders.
            index(
                "application_held",
                &["consumer", "generation", "admitted_at_ms"],
            )
            .where_in("state", &["admitted"]),
        ],
        checks: &[
            "generation >= 1",
            "(run IS NULL) = (operation IS NULL)",
            "(run IS NULL) = (task IS NULL)",
            "(run IS NULL) = (epoch IS NULL)",
            "(run IS NULL) = (sequence IS NULL)",
            "(state = 'confirmed') = (confirmed_commit IS NOT NULL)",
            "(state = 'admitted') = (decided_at_ms IS NULL)",
            "run IS NOT NULL OR state = 'skipped'",
        ],
        deletable: Deletion::Never,
    },
    // OpenLineage import (`lineage.import`, `crate::lineage_import`): the
    // progress of one object of one import: the bytes consumed through its
    // last complete record and the digest of those bytes, which the next
    // read must find unchanged. Written with the occurrences it read, in
    // one transaction. Never deleted.
    Table {
        name: "lineage_import",
        columns: &[
            col("import", Text),
            col("object", Text),
            // Where the import read the object (a directory or an
            // `s3://bucket/prefix` location); one per import.
            col("location", Text),
            col("consumed", Int).mutable(),
            col("prefix_sha256", Text).mutable(),
            col("records", Int).mutable(),
            col("created_at_ms", Int),
            col("changed_at_ms", Int).mutable(),
        ],
        primary_key: &["import", "object"],
        indexes: &[],
        checks: &[
            "length(\"import\") BETWEEN 1 AND 128",
            "length(\"object\") BETWEEN 1 AND 1024",
            "consumed >= 0",
            "records >= 0",
        ],
        deletable: Deletion::Never,
    },
    // One record an import read: identified by where it was read (import,
    // object, byte position), never by its payload, so identical bytes at
    // two places are two occurrences. The raw bytes are kept as read
    // (`raw` is absent only for a record over the size bound); `state`
    // moves from `raw` (acknowledged) to `projected` once its projection
    // (the event's summary, derived from `raw` alone) is recorded. An
    // occurrence is evidence only: nothing reads it as task authority.
    Table {
        name: "lineage_occurrence",
        columns: &[
            col("import", Text),
            col("object", Text),
            col("position", Int),
            col("length", Int),
            // Arrival order across the deployment: one more than the
            // highest before it.
            col("ordinal", Int),
            col("sha256", Text),
            col("raw", Bytes).null(),
            col("kind", Text).one_of(&["dataset", "invalid", "job", "run"]),
            col("error", Text).null(),
            col("event_type", Text).null(),
            col("event_time", Text).null(),
            col("producer", Text).null(),
            col("run_id", Text).null(),
            col("state", Text).mutable().one_of(&["projected", "raw"]),
            col("projection", Text).null().mutable(),
            col("imported_at_ms", Int),
            col("projected_at_ms", Int).null().mutable(),
        ],
        primary_key: &["import", "object", "position"],
        indexes: &[
            index("lineage_occurrence_ordinal", &["ordinal"]).unique(),
            index("lineage_occurrence_import", &["import", "ordinal"]),
            // What the next step projects first.
            index("lineage_occurrence_raw", &["ordinal"]).where_in("state", &["raw"]),
        ],
        checks: &[
            "\"position\" >= 0",
            "\"length\" >= 1",
            "ordinal >= 1",
            "(kind = 'invalid') = (error IS NOT NULL)",
            "(state = 'projected') = (projected_at_ms IS NOT NULL)",
            "state = 'raw' OR kind = 'invalid' OR projection IS NOT NULL",
        ],
        deletable: Deletion::Never,
    },
];

pub fn table(name: &str) -> Option<&'static Table> {
    TABLES.iter().find(|table| table.name == name)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Dialect {
    Sqlite,
    Postgres,
}

fn quoted(name: &str) -> String {
    format!("\"{name}\"")
}

fn list(names: &[&str]) -> String {
    names
        .iter()
        .map(|name| quoted(name))
        .collect::<Vec<_>>()
        .join(", ")
}

fn literals(values: &[&str]) -> String {
    values
        .iter()
        .map(|value| format!("'{value}'"))
        .collect::<Vec<_>>()
        .join(", ")
}

fn render(dialect: Dialect, schema: Option<&str>) -> Vec<String> {
    let qualify = |name: &str| match schema {
        Some(schema) => format!("{}.{}", quoted(schema), quoted(name)),
        None => quoted(name),
    };
    let mut statements = Vec::new();
    if let Some(schema) = schema {
        statements.push(format!("CREATE SCHEMA {}", quoted(schema)));
        statements.push(format!(
            "CREATE FUNCTION {}() RETURNS trigger LANGUAGE plpgsql AS \
             $$ BEGIN RAISE EXCEPTION '%: % rejected', TG_TABLE_NAME, TG_ARGV[0]; END $$",
            qualify("reject_change")
        ));
    }
    for table in TABLES {
        let mut parts = Vec::new();
        for column in table.columns {
            let ty = match (dialect, column.ty) {
                (Dialect::Sqlite, Type::Text) => "TEXT",
                (Dialect::Sqlite, Type::Int | Type::Bool) => "INTEGER",
                (Dialect::Sqlite, Type::Bytes) => "BLOB",
                (Dialect::Sqlite, Type::Serial) => "INTEGER PRIMARY KEY AUTOINCREMENT",
                // Byte order, as SQLite's BINARY and Rust's `str` order: claim
                // order and lock order must not depend on the database locale.
                (Dialect::Postgres, Type::Text) => "text COLLATE \"C\"",
                (Dialect::Postgres, Type::Int) => "bigint",
                (Dialect::Postgres, Type::Bool) => "boolean",
                (Dialect::Postgres, Type::Bytes) => "bytea",
                (Dialect::Postgres, Type::Serial) => {
                    "bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY"
                }
            };
            let name = quoted(column.name);
            let mut part = format!("{name} {ty}");
            if !column.nullable && column.ty != Type::Serial {
                part.push_str(" NOT NULL");
            }
            if let Some(values) = column.one_of {
                part.push_str(&format!(" CHECK ({name} IN ({}))", literals(values)));
            }
            if dialect == Dialect::Sqlite && column.ty == Type::Bool {
                part.push_str(&format!(" CHECK ({name} IN (0, 1))"));
            }
            parts.push(part);
        }
        if table.columns.iter().all(|column| column.ty != Type::Serial) {
            parts.push(format!("PRIMARY KEY ({})", list(table.primary_key)));
        }
        for check in table.checks {
            parts.push(format!("CHECK ({check})"));
        }
        let strict = if dialect == Dialect::Sqlite {
            " STRICT"
        } else {
            ""
        };
        statements.push(format!(
            "CREATE TABLE {} (\n  {}\n){strict}",
            qualify(table.name),
            parts.join(",\n  ")
        ));
        for index in table.indexes {
            let predicate = match (index.where_in, index.where_present, index.where_absent) {
                (Some((column, values)), _, _) => {
                    format!(" WHERE {} IN ({})", quoted(column), literals(values))
                }
                (None, Some(column), _) => format!(" WHERE {} IS NOT NULL", quoted(column)),
                (None, None, Some(column)) => format!(" WHERE {} IS NULL", quoted(column)),
                (None, None, None) => String::new(),
            };
            statements.push(format!(
                "CREATE {}INDEX {} ON {} ({}){predicate}",
                if index.unique { "UNIQUE " } else { "" },
                quoted(index.name),
                qualify(table.name),
                list(index.columns)
            ));
        }
        let immutable: Vec<&str> = table
            .columns
            .iter()
            .filter(|column| column.immutable)
            .map(|column| column.name)
            .collect();
        let mut guard = |suffix: &str, event: String, what: &str| {
            let name = quoted(&format!("{}_{suffix}", table.name));
            let on = qualify(table.name);
            statements.push(match dialect {
                Dialect::Sqlite => format!(
                    "CREATE TRIGGER {name} BEFORE {event} ON {on} BEGIN \
                     SELECT RAISE(ABORT, '{}: {what} rejected'); END",
                    table.name
                ),
                Dialect::Postgres => format!(
                    "CREATE TRIGGER {name} BEFORE {event} ON {on} FOR EACH ROW \
                     EXECUTE FUNCTION {}('{what}')",
                    qualify("reject_change")
                ),
            });
        };
        if !immutable.is_empty() {
            guard(
                "immutable",
                format!("UPDATE OF {}", list(&immutable)),
                "immutable column update",
            );
        }
        match table.deletable {
            Deletion::Never => guard("no_delete", "DELETE".to_owned(), "delete"),
            Deletion::Always => {}
            Deletion::Unreferenced(references) => {
                statements.extend(referenced_guard(dialect, table, references, &qualify));
            }
            Deletion::OfExpiringRun(of) => {
                statements.extend(expiring_guard(dialect, table, of, &qualify));
            }
        }
    }
    statements
}

/// The delete guard of a [`Deletion::Unreferenced`] table: one trigger,
/// named like every other delete guard, that rejects the delete of a row
/// some reference still names. On PostgreSQL the check is a function of its
/// own, run per row after the row lock is taken: in READ COMMITTED each of
/// its queries reads the rows committed before it ran, so a reference
/// committed by a transaction the delete waited for is seen.
fn referenced_guard(
    dialect: Dialect,
    table: &Table,
    references: &[Reference],
    qualify: &dyn Fn(&str) -> String,
) -> Vec<String> {
    let referenced = references
        .iter()
        .map(|reference| {
            let mut matches = vec![format!(
                "{} = OLD.{}",
                quoted(reference.column),
                quoted(reference.key)
            )];
            for (column, key) in reference.also {
                matches.push(format!("{} = OLD.{}", quoted(column), quoted(key)));
            }
            if let Some((column, values)) = reference.where_in {
                matches.push(format!("{} IN ({})", quoted(column), literals(values)));
            }
            format!(
                "EXISTS (SELECT 1 FROM {} WHERE {})",
                qualify(reference.table),
                matches.join(" AND ")
            )
        })
        .collect::<Vec<_>>()
        .join(" OR ");
    let name = quoted(&format!("{}_no_delete", table.name));
    let on = qualify(table.name);
    match dialect {
        Dialect::Sqlite => vec![format!(
            "CREATE TRIGGER {name} BEFORE DELETE ON {on} WHEN {referenced} BEGIN \
             SELECT RAISE(ABORT, '{}: referenced delete rejected'); END",
            table.name
        )],
        Dialect::Postgres => {
            let function = qualify(&format!("{}_delete_guard", table.name));
            vec![
                format!(
                    "CREATE FUNCTION {function}() RETURNS trigger LANGUAGE plpgsql AS \
                     $$ BEGIN IF {referenced} THEN \
                     RAISE EXCEPTION '%: referenced delete rejected', TG_TABLE_NAME; \
                     END IF; RETURN OLD; END $$"
                ),
                format!(
                    "CREATE TRIGGER {name} BEFORE DELETE ON {on} FOR EACH ROW \
                     EXECUTE FUNCTION {function}()"
                ),
            ]
        }
    }
}

/// The delete guard of a [`Deletion::OfExpiringRun`] table: one trigger,
/// named like every other delete guard, that rejects the delete unless the
/// row's run has an `expiring` tombstone. On PostgreSQL the check is a
/// function of its own, run per row, like [`referenced_guard`].
fn expiring_guard(
    dialect: Dialect,
    table: &Table,
    of: RunOf,
    qualify: &dyn Fn(&str) -> String,
) -> Vec<String> {
    let run = match of {
        RunOf::Column(column) => format!("OLD.{}", quoted(column)),
        RunOf::Commit(column) => format!(
            "(SELECT a.\"run\" FROM {} a WHERE a.\"commit_id\" = OLD.{})",
            qualify("attempt"),
            quoted(column)
        ),
    };
    let expiring = format!(
        "NOT EXISTS (SELECT 1 FROM {} t WHERE t.\"run\" = {run} AND t.\"state\" = 'expiring')",
        qualify("run_tombstone")
    );
    let name = quoted(&format!("{}_no_delete", table.name));
    let on = qualify(table.name);
    match dialect {
        Dialect::Sqlite => vec![format!(
            "CREATE TRIGGER {name} BEFORE DELETE ON {on} WHEN {expiring} BEGIN \
             SELECT RAISE(ABORT, '{}: delete rejected'); END",
            table.name
        )],
        Dialect::Postgres => {
            let function = qualify(&format!("{}_delete_guard", table.name));
            vec![
                format!(
                    "CREATE FUNCTION {function}() RETURNS trigger LANGUAGE plpgsql AS \
                     $$ BEGIN IF {expiring} THEN \
                     RAISE EXCEPTION '%: delete rejected', TG_TABLE_NAME; \
                     END IF; RETURN OLD; END $$"
                ),
                format!(
                    "CREATE TRIGGER {name} BEFORE DELETE ON {on} FOR EACH ROW \
                     EXECUTE FUNCTION {function}()"
                ),
            ]
        }
    }
}

/// SQLite DDL statements, in order, for an empty database.
pub fn render_sqlite() -> Vec<String> {
    render(Dialect::Sqlite, None)
}

/// PostgreSQL DDL statements, in order. Creates `schema` and everything in it.
/// `schema` must be a plain identifier (`[a-z_][a-z0-9_]*`, at most 63 bytes).
pub fn render_postgres(schema: &str) -> Option<Vec<String>> {
    let valid = !schema.is_empty()
        && schema.len() <= 63
        && !schema.starts_with(|c: char| c.is_ascii_digit())
        && schema
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
    valid.then(|| render(Dialect::Postgres, Some(schema)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn description_is_internally_consistent() {
        for table in TABLES {
            let has = |name: &str| table.columns.iter().any(|column| column.name == name);
            assert!(
                table.primary_key.iter().all(|name| has(name)),
                "{}",
                table.name
            );
            for index in table.indexes {
                assert!(index.columns.iter().all(|name| has(name)), "{}", index.name);
                if let Some((column, _)) = index.where_in {
                    assert!(has(column), "{}", index.name);
                }
                if let Some(column) = index.where_present.or(index.where_absent) {
                    assert!(has(column), "{}", index.name);
                }
            }
            // Keys never change, so the generated guards cover identity.
            for key in table.primary_key {
                let column = table.columns.iter().find(|c| c.name == *key).unwrap();
                assert!(column.immutable && !column.nullable, "{}.{key}", table.name);
            }
        }
        let names: std::collections::BTreeSet<_> = TABLES.iter().map(|t| t.name).collect();
        assert_eq!(names.len(), TABLES.len());
    }

    #[test]
    fn both_dialects_render_the_same_tables_columns_and_vocabularies() {
        let sqlite = render_sqlite().join(";\n");
        let postgres = render_postgres(POSTGRES_SCHEMA).unwrap().join(";\n");
        for table in TABLES {
            assert!(sqlite.contains(&format!("CREATE TABLE \"{}\" (", table.name)));
            assert!(postgres.contains(&format!(
                "CREATE TABLE \"{POSTGRES_SCHEMA}\".\"{}\" (",
                table.name
            )));
            let guarded = table.deletable != Deletion::Always;
            assert_eq!(
                sqlite.contains(&format!("\"{}_no_delete\"", table.name)),
                guarded
            );
            assert_eq!(
                postgres.contains(&format!("\"{}_no_delete\"", table.name)),
                guarded
            );
        }
        // Only `plan`, `worker` and the automation tables admit a delete
        // while unreferenced.
        let conditional: Vec<_> = TABLES
            .iter()
            .filter(|table| matches!(table.deletable, Deletion::Unreferenced(_)))
            .map(|table| table.name)
            .collect();
        assert_eq!(
            conditional,
            [
                "plan",
                "worker",
                "automation",
                "automation_request",
                "automation_evaluation",
                "automation_member"
            ]
        );
        let always: Vec<_> = TABLES
            .iter()
            .filter(|table| table.deletable == Deletion::Always)
            .map(|table| table.name)
            .collect();
        assert_eq!(
            always,
            [
                "propagation",
                "retention_pin",
                "artifact_condemned",
                "limit_waiter"
            ]
        );
        // Exactly a run's rows are deletable, and only while it expires.
        let mut of_run: Vec<_> = TABLES
            .iter()
            .filter(|table| matches!(table.deletable, Deletion::OfExpiringRun(_)))
            .map(|table| table.name)
            .collect();
        of_run.sort_unstable();
        let mut run_tables: Vec<_> = RunTable::NAMES
            .iter()
            .copied()
            .filter(|name| !["propagation", "limit_waiter"].contains(name))
            .collect();
        run_tables.sort_unstable();
        assert_eq!(of_run, run_tables);
        for table in TABLES {
            if let Deletion::OfExpiringRun(of) = table.deletable {
                let column = match of {
                    RunOf::Column(column) | RunOf::Commit(column) => column,
                };
                assert!(
                    table.columns.iter().any(|c| c.name == column),
                    "{}",
                    table.name
                );
            }
        }
        assert!(sqlite.contains(
            "CREATE TRIGGER \"attempt_no_delete\" BEFORE DELETE ON \"attempt\" WHEN NOT EXISTS \
             (SELECT 1 FROM \"run_tombstone\" t WHERE t.\"run\" = OLD.\"run\" AND \
             t.\"state\" = 'expiring') BEGIN SELECT RAISE(ABORT, 'attempt: delete rejected'); END"
        ));
        assert!(sqlite.contains(
            "CREATE TRIGGER \"output_no_delete\" BEFORE DELETE ON \"output\" WHEN NOT EXISTS \
             (SELECT 1 FROM \"run_tombstone\" t WHERE t.\"run\" = (SELECT a.\"run\" FROM \
             \"attempt\" a WHERE a.\"commit_id\" = OLD.\"commit_id\") AND t.\"state\" = 'expiring')"
        ));
        assert!(postgres.contains(&format!(
            "CREATE FUNCTION \"{POSTGRES_SCHEMA}\".\"run_delete_guard\"() RETURNS trigger \
             LANGUAGE plpgsql AS $$ BEGIN IF NOT EXISTS (SELECT 1 FROM \
             \"{POSTGRES_SCHEMA}\".\"run_tombstone\" t WHERE t.\"run\" = OLD.\"run\" AND \
             t.\"state\" = 'expiring') THEN RAISE EXCEPTION '%: delete rejected', TG_TABLE_NAME; \
             END IF; RETURN OLD; END $$"
        )));
        assert!(postgres.contains(&format!(
            "CREATE TRIGGER \"input_unavailable_no_delete\" BEFORE DELETE ON \
             \"{POSTGRES_SCHEMA}\".\"input_unavailable\" FOR EACH ROW EXECUTE FUNCTION \
             \"{POSTGRES_SCHEMA}\".\"input_unavailable_delete_guard\"()"
        )));
        // Never-removed records keep their unconditional guard.
        for table in [
            "once_admission",
            "resolution",
            "run_tombstone",
            "deployment_incarnation",
        ] {
            assert_eq!(
                super::table(table).unwrap().deletable,
                Deletion::Never,
                "{table}"
            );
        }
        for kind in MaintenanceKind::NAMES {
            assert!(
                sqlite.contains(&format!("'{kind}'")) && postgres.contains(&format!("'{kind}'"))
            );
        }
        assert!(sqlite.contains(
            "CREATE TRIGGER \"worker_no_delete\" BEFORE DELETE ON \"worker\" WHEN \
             EXISTS (SELECT 1 FROM \"attempt\" WHERE \"worker_incarnation\" = OLD.\"incarnation\") \
             OR EXISTS (SELECT 1 FROM \"domain\" WHERE \"owner\" = OLD.\"incarnation\") BEGIN"
        ));
        assert!(postgres.contains(&format!(
            "IF EXISTS (SELECT 1 FROM \"{POSTGRES_SCHEMA}\".\"attempt\" WHERE \
             \"worker_incarnation\" = OLD.\"incarnation\") OR EXISTS (SELECT 1 FROM \
             \"{POSTGRES_SCHEMA}\".\"domain\" WHERE \"owner\" = OLD.\"incarnation\") THEN"
        )));
        assert!(postgres.contains(&format!(
            "CREATE TRIGGER \"worker_no_delete\" BEFORE DELETE ON \"{POSTGRES_SCHEMA}\".\"worker\" \
             FOR EACH ROW EXECUTE FUNCTION \"{POSTGRES_SCHEMA}\".\"worker_delete_guard\"()"
        )));
        // Every reference names real columns.
        for table in TABLES {
            if let Deletion::Unreferenced(references) = table.deletable {
                for reference in references {
                    let other = super::table(reference.table).expect("referencing table");
                    let pairs = std::iter::once((reference.column, reference.key))
                        .chain(reference.also.iter().copied());
                    for (column, key) in pairs {
                        assert!(other.columns.iter().any(|c| c.name == column));
                        assert!(table.columns.iter().any(|c| c.name == key));
                    }
                    if let Some((column, _)) = reference.where_in {
                        assert!(other.columns.iter().any(|c| c.name == column));
                    }
                }
            }
        }
        // A backfill's pinned revision keeps its plan; a live automation and
        // a pending request keep themselves; a request whose run exists and
        // an automation's latest evaluation are kept.
        assert!(sqlite.contains(
            "CREATE TRIGGER \"plan_no_delete\" BEFORE DELETE ON \"plan\" WHEN \
             EXISTS (SELECT 1 FROM \"run\" WHERE \"revision\" = OLD.\"revision\") \
             OR EXISTS (SELECT 1 FROM \"flow\" WHERE \"revision\" = OLD.\"revision\") \
             OR EXISTS (SELECT 1 FROM \"automation\" WHERE \"pinned_revision\" = OLD.\"revision\") BEGIN"
        ));
        assert!(sqlite.contains(
            "CREATE TRIGGER \"automation_no_delete\" BEFORE DELETE ON \"automation\" WHEN \
             EXISTS (SELECT 1 FROM \"automation\" WHERE \"name\" = OLD.\"name\" AND \
             \"state\" IN ('active', 'paused')) \
             OR EXISTS (SELECT 1 FROM \"automation_request\" WHERE \"automation\" = OLD.\"name\") \
             OR EXISTS (SELECT 1 FROM \"automation_evaluation\" WHERE \"automation\" = OLD.\"name\") \
             OR EXISTS (SELECT 1 FROM \"automation_member\" WHERE \"automation\" = OLD.\"name\") BEGIN"
        ));
        assert!(postgres.contains(&format!(
            "IF EXISTS (SELECT 1 FROM \"{POSTGRES_SCHEMA}\".\"run\" WHERE \"run\" = OLD.\"run\") \
             OR EXISTS (SELECT 1 FROM \"{POSTGRES_SCHEMA}\".\"automation_request\" WHERE \
             \"automation\" = OLD.\"automation\" AND \"key\" = OLD.\"key\" AND \
             \"state\" IN ('pending')) THEN"
        )));
        assert!(postgres.contains(&format!(
            "IF EXISTS (SELECT 1 FROM \"{POSTGRES_SCHEMA}\".\"automation\" WHERE \
             \"name\" = OLD.\"automation\" AND \"evaluation\" = OLD.\"evaluation\" AND \
             \"state\" IN ('active', 'paused')) THEN"
        )));
        assert!(postgres.contains(&format!(
            "CREATE UNIQUE INDEX \"request_run\" ON \"{POSTGRES_SCHEMA}\".\"automation_request\" \
             (\"run\") WHERE \"run\" IS NOT NULL"
        )));
        assert!(sqlite.contains(
            "CREATE INDEX \"automation_due\" ON \"automation\" (\"due_at_ms\", \"name\") \
             WHERE \"due_at_ms\" IS NOT NULL"
        ));
        assert!(sqlite.contains(
            "CREATE INDEX \"request_pending\" ON \"automation_request\" (\"not_before_ms\", \
             \"created_at_ms\", \"automation\", \"key\") WHERE \"state\" IN ('pending')"
        ));
        // `run.context` is immutable like the rest of a run's identity;
        // `run.tasks` grows when a sealed expansion adds its children.
        assert!(sqlite.contains("\"flow\" TEXT,\n  \"context\" TEXT,\n  PRIMARY KEY (\"run\")"));
        assert!(sqlite.contains(
            "CREATE TRIGGER \"run_immutable\" BEFORE UPDATE OF \"run\", \"revision\", \
             \"parameters\", \"created_at_ms\", \"deadline_at_ms\", \"max_running\", \
             \"flow\", \"context\" ON \"run\""
        ));
        for vocabulary in [
            AutomationKind::NAMES,
            AutomationState::NAMES,
            RequestState::NAMES,
            RequestReason::NAMES,
            EvaluationResult::NAMES,
            DomainKind::NAMES,
            DomainState::NAMES,
            Coverage::NAMES,
            AssetInputState::NAMES,
            EdgeKind::NAMES,
            OrderMarkAction::NAMES,
            OrderDecisionKind::NAMES,
        ] {
            for word in vocabulary {
                assert!(sqlite.contains(&format!("'{word}'")), "{word}");
                assert!(postgres.contains(&format!("'{word}'")), "{word}");
            }
        }
        for state in InvocationState::NAMES {
            assert!(sqlite.contains(&format!("'{state}'")));
            assert!(postgres.contains(&format!("'{state}'")));
        }
        assert!(postgres.contains("\"bytes\" bytea NOT NULL"));
        // Byte-order text on PostgreSQL, as SQLite and Rust compare.
        assert!(postgres.contains("\"task\" text COLLATE \"C\" NOT NULL"));
        assert!(sqlite.contains("\"bytes\" BLOB NOT NULL"));
        assert!(render_postgres("Robert'); DROP").is_none());
        assert!(render_postgres("team_a").is_some());
    }
}
