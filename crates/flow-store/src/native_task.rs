//! SQLite implementation of the native task command contract. No workspace owner.

use flow_model::native_lifecycle::WorkerHost;
use flow_model::native_task::{
    Admission, Cancellation, Completion, Deployment, Fence, Invocation, InvocationId, LossPolicy,
    MAX_DISCOVERY_PAGE, MAX_LEASE_MS, OutcomeStatus, PredecessorEvidence, ReadyPage, Receipt,
    Recovery, Rejection, RunCancellation, TaskCommands, canonical_predecessors, valid_digest,
    valid_key,
};
use flow_model::ordinary_retry::{RetryBackoff, RetryPolicy};
use rusqlite::{Connection, OpenFlags, OptionalExtension, Row, TransactionBehavior, params};
use std::{fmt, fs::OpenOptions, path::Path, time::Duration};

#[cfg(target_os = "linux")]
pub mod backfill_campaign;
mod bundle;
mod executable_origin;
pub use executable_origin::ExecutableOriginPin;
#[cfg(target_os = "linux")]
#[doc(hidden)]
pub use executable_origin::{
    BoundSdkNamedProducer, SdkConsumerAttempt, SdkConsumerResult, SdkConsumerStages,
    SdkNamedOrigin, SdkNamedProducerAttempt, SdkNamedProducerEvidence, SdkNamedStatus,
    SdkProducerResult, SdkProducerStages,
};
#[cfg(target_os = "linux")]
pub use executable_origin::{ExecutableWorkerPin, LocalExecutableAttempt};
#[cfg(target_os = "linux")]
#[doc(hidden)]
pub use executable_origin::{NamedEdge, NamedOriginSubmission, named_origin_revision};
pub mod capture_order;
mod ordered_consumption;
pub use ordered_consumption::{
    DailyDecision, DailyDisposition, DailyPredecessorPolicy, DailySchedulePoint,
    OrderedCaptureBoundary, OrderedCaptureLoad, OrderedCapturePass, OrderedCaptureWake,
    OrderedSensorDecision, OrderedSensorRequest, ordered_sensor_run_id,
};
#[cfg(target_os = "linux")]
mod catalog_read;
#[cfg(test)]
pub(crate) use catalog_read::daily_predecessor_fixture;
#[cfg(target_os = "linux")]
#[doc(hidden)]
pub mod history_scope;
#[cfg(target_os = "linux")]
pub mod keyed_children;
#[cfg(target_os = "linux")]
pub use catalog_read::{
    CaptureFreshness, CaptureFreshnessStatus, CaptureRecency, CaptureRecencyPolicy,
};
#[cfg(target_os = "linux")]
pub use catalog_read::{
    CatalogAcceptedRun, CatalogAcceptedTask, CatalogAncestryScope, CatalogBoundCaptureCheck,
    CatalogCaptureWindow, CatalogCaptureWindowCheck, CatalogCaptureWindowCheckSelection,
    CatalogCaptureWindowDeliverySelection, CatalogCaptureWindowSelection,
    CatalogConfirmedConsumption, CatalogConsumptionEvidence, CatalogConsumptionPoint,
    CatalogConsumptionSelection, CatalogCrossRunCaptureDeliverySelection,
    CatalogExactCheckSelection, CatalogExportCaptureDelivery, CatalogExportConsumption,
    CatalogExportExactCheck, CatalogIndependentDelivery, CatalogInvocationEvidence,
    CatalogOrderedPass, CatalogOrderedPassSelection, CatalogReceiptLineage, CatalogRecoveryHold,
    CatalogSealedJsonInbox, CatalogSuppliedInputSelection, CatalogSuppliedInputs,
    CatalogVersionCheckEvidence, CatalogVersionCheckPoint, MAX_CATALOG_BATCHES,
    MAX_CATALOG_INVOCATIONS, OrdinaryAncestry,
};
#[cfg(target_os = "linux")]
pub use catalog_read::{
    CatalogWorkspaceAttempt, CatalogWorkspaceBinding, CatalogWorkspaceCheck, CatalogWorkspaceEdge,
    CatalogWorkspaceEvaluation, CatalogWorkspaceHold, CatalogWorkspaceHoldRelease,
    CatalogWorkspaceInvocation, CatalogWorkspaceLifecycle, CatalogWorkspacePartition,
    CatalogWorkspacePlanBudgets, CatalogWorkspaceReceipt, CatalogWorkspaceSource,
    CatalogWorkspaceStructure, CatalogWorkspaceTrigger, CatalogWorkspaceWorker,
    MAX_WORKSPACE_ATTEMPTS, MAX_WORKSPACE_EVALUATIONS, MAX_WORKSPACE_HOLDS,
    MAX_WORKSPACE_INVOCATIONS, MAX_WORKSPACE_OUTPUTS, MAX_WORKSPACE_WORKERS, WorkspaceAttemptState,
    WorkspaceInvocationState, WorkspaceOutputKind,
};
#[cfg(target_os = "linux")]
mod local_named_attempt;
#[doc(hidden)]
pub mod named_return_evidence;
mod named_returns;
#[cfg(target_os = "linux")]
#[doc(hidden)]
pub use local_named_attempt::{
    LocalNamedAttempt, LocalNamedOriginAttempt, LocalNamedOriginWriters,
};
#[cfg(target_os = "linux")]
mod local_named_input;
#[cfg(target_os = "linux")]
#[doc(hidden)]
pub use local_named_input::{
    LocalNamedConsumer, LocalNamedInput, LocalNamedOriginConsumer, NamedSubmission,
};
#[cfg(target_os = "linux")]
pub mod capture_event_time;
mod checkpoint;
pub use checkpoint::OrdinaryCaptureInput;
mod consumption;
#[cfg(target_os = "linux")]
mod manual_orders_capture;
pub use consumption::CombinedConsumptionHold;
#[cfg(target_os = "linux")]
pub use consumption::{InputAvailability, PendingInputAvailability};
mod coverage;
mod held_resolution;
mod hold;
mod late_report;
pub mod lifecycle;
#[cfg(target_os = "linux")]
pub mod local_preview;
#[cfg(target_os = "linux")]
#[doc(hidden)]
pub mod mapped_window_sink;
mod materialization;
#[cfg(target_os = "linux")]
pub mod preview_materialization;
pub use materialization::NativeMaterialization;
#[cfg(target_os = "linux")]
pub use materialization::{LocalTextCheck, PreviewLocalTextCheckBinding, PreviewTextCheckState};
mod combined_provenance;
#[cfg(target_os = "linux")]
mod combined_reconciliation;
#[cfg(target_os = "linux")]
pub use combined_reconciliation::CombinedReconciliationRecord;
mod dispatch_gate;
#[cfg(all(test, target_os = "linux"))]
mod freshness_fixture;
mod non_start;
mod once;
mod once_provenance;
mod once_recovery;
#[cfg(target_os = "linux")]
mod preview_once;
#[cfg(target_os = "linux")]
pub use preview_once::{
    OnceReconcileRequest, OnceReconciliationRecord, PreviewOnceScopes,
    REPEAT_RUN as ONCE_REPEAT_RUN, replacement_id as once_replacement_id,
};
#[cfg(target_os = "linux")]
mod scheduled_once;
#[cfg(target_os = "linux")]
pub use scheduled_once::{
    RetainedOnceState, SCHEDULED_REPEAT_PREFIX, ScheduledOnceScope, scheduled_replacement_id,
};
#[cfg(target_os = "linux")]
mod ordinary_assets;
#[cfg(target_os = "linux")]
pub use ordinary_assets::OrdinaryAssetTasks;
#[cfg(target_os = "linux")]
mod ordinary_deferral;
#[cfg(target_os = "linux")]
mod ordinary_inputs;
#[cfg(target_os = "linux")]
mod ordinary_object;
#[cfg(target_os = "linux")]
pub use ordinary_deferral::DeferredOrdinary;
mod outbox;
mod placement;
mod predecessors;
#[cfg(target_os = "linux")]
mod preview_placement;
#[cfg(target_os = "linux")]
mod preview_recovery;
#[cfg(target_os = "linux")]
mod preview_rerun_source;
#[cfg(target_os = "linux")]
mod preview_rerun_target;
#[cfg(target_os = "linux")]
mod preview_retry;
#[cfg(target_os = "linux")]
mod preview_revision;
mod protected;
mod reconciliation;
mod repeat;
mod retention_gap;
pub use retention_gap::{PendingCapturePage, RetentionDecision, RetentionGap};
#[cfg(target_os = "linux")]
pub mod mapped_admission;
#[cfg(target_os = "linux")]
mod restore;
#[cfg(all(
    target_os = "linux",
    any(test, feature = "sqlite-sensor-held-reader-fixture")
))]
mod sensor_held_reader;
#[cfg(all(
    target_os = "linux",
    any(test, feature = "sqlite-sensor-settled-reader-fixture")
))]
#[doc(hidden)]
pub use catalog_read::settled_sensor_fixture;
#[cfg(all(target_os = "linux", feature = "sqlite-sensor-held-reader-fixture"))]
#[doc(hidden)]
pub use sensor_held_reader::{SensorHeldPin, SensorPassPin, check_sensor_held_pin};
mod trigger;
mod worker_checkpoint;
mod write_scope;
pub use placement::{
    AdmittedPlacementSelector, PlacementDenial, PlacementWorkerSelector, PolicySnapshot,
    RetainedPlacementDiscovery, RetainedPlacementExplanation, RetainedPlacementStatus,
    RuntimeCompatibility, RuntimeMismatch, RuntimeObservation, RuntimeRequirement, TaskPlacement,
};
#[cfg(target_os = "linux")]
pub use trigger::ScheduledEmptyCapture;
#[cfg(target_os = "linux")]
pub use trigger::SealedJsonOccurrenceEvidence;
#[cfg(target_os = "linux")]
pub use trigger::catalog::scheduled_sealed_json::{
    SealedJsonSchedule, sealed_json_schedule_trigger,
};
#[cfg(target_os = "linux")]
pub use trigger::{CatalogSensorRequestPage, CatalogSensorRequestStatus};
pub use trigger::{
    DiscoveredTriggerRequest, MAX_TRIGGER_CURSOR_BYTES, MAX_TRIGGER_REQUEST_BYTES,
    MAX_TRIGGER_REQUESTS, TriggerCursor, TriggerEvaluation, TriggerRequest, TriggerRun,
};
#[cfg(target_os = "linux")]
#[doc(hidden)]
pub use trigger::{
    MAX_CATALOG_SENSOR_TARGETS, MappedSensorTarget, SensorEvaluationOrigin, SensorTargetSlice,
    sensor_output_contract,
};

const APPLICATION_ID: i32 = 0x5246_5431;
#[cfg(not(target_os = "linux"))]
const FORMAT_VERSION: i32 = 72;
#[cfg(target_os = "linux")]
const ORDINARY_FORMAT_VERSION: i32 = 106;
#[cfg(target_os = "linux")]
const FORMAT_VERSION: i32 = ORDINARY_FORMAT_VERSION;
const SCHEMA: &str = include_str!("native_task.sql");

#[derive(Clone, Copy)]
enum NativeSchema {
    Configured,
    #[cfg(all(test, target_os = "linux"))]
    FreshnessFixture,
    #[cfg(all(
        target_os = "linux",
        any(
            test,
            feature = "sqlite-sensor-held-reader-fixture",
            feature = "sqlite-sensor-settled-reader-fixture"
        )
    ))]
    SensorFixture,
}

impl NativeSchema {
    fn version(self) -> Result<i32> {
        match self {
            Self::Configured => Ok(FORMAT_VERSION),
            #[cfg(all(test, target_os = "linux"))]
            Self::FreshnessFixture if FORMAT_VERSION == ORDINARY_FORMAT_VERSION => Ok(76),
            #[cfg(all(test, target_os = "linux"))]
            Self::FreshnessFixture => Err(CommandError::Format),
            #[cfg(all(
                target_os = "linux",
                any(
                    test,
                    feature = "sqlite-sensor-held-reader-fixture",
                    feature = "sqlite-sensor-settled-reader-fixture"
                )
            ))]
            Self::SensorFixture if FORMAT_VERSION == ORDINARY_FORMAT_VERSION => Ok(77),
            #[cfg(all(
                target_os = "linux",
                any(
                    test,
                    feature = "sqlite-sensor-held-reader-fixture",
                    feature = "sqlite-sensor-settled-reader-fixture"
                )
            ))]
            Self::SensorFixture => Err(CommandError::Format),
        }
    }

    fn install(self, conn: &Connection) -> Result<()> {
        self.version()?;
        match self {
            Self::Configured => install_schema(conn)?,
            #[cfg(all(test, target_os = "linux"))]
            Self::FreshnessFixture => {
                conn.execute_batch(SCHEMA)?;
                conn.execute_batch(include_str!(
                    "native_task/capture_event_time/attachment.sql"
                ))?;
            }
            #[cfg(all(
                target_os = "linux",
                any(
                    test,
                    feature = "sqlite-sensor-held-reader-fixture",
                    feature = "sqlite-sensor-settled-reader-fixture"
                )
            ))]
            Self::SensorFixture => {
                conn.execute_batch(SCHEMA)?;
                conn.execute_batch(include_str!("native_task/trigger/sensor_acceptance.sql"))?;
                conn.execute_batch(include_str!("native_task/trigger/sensor_fixture.sql"))?;
            }
        }
        Ok(())
    }
}

fn install_schema(conn: &Connection) -> Result<()> {
    #[cfg(target_os = "linux")]
    {
        let schema = ordinary_deferral::schema(SCHEMA.to_owned())?;
        let schema = mapped_admission::schema(schema)?;
        let schema = ordered_consumption::checked_scope_schema(schema)?;
        let schema = trigger::catalog::disposition::schema(schema)?;
        let schema = preview_retry::stock_schema(schema)?;
        let schema = preview_materialization::retry::schema(schema)?;
        let schema = preview_placement::stock_schema(schema)?;
        conn.execute_batch(&schema)?;
        conn.execute_batch(include_str!("native_task/preview_placement_named.sql"))?;
        conn.execute_batch(ordinary_inputs::SCHEMA)?;
        conn.execute_batch(checkpoint::LANDING_CLOCK_SCHEMA)?;
        conn.execute_batch(include_str!(
            "native_task/capture_event_time/attachment.sql"
        ))?;
        conn.execute_batch(include_str!("native_task/backfill_campaign.sql"))?;
        conn.execute_batch(include_str!("native_task/trigger/sensor_acceptance.sql"))?;
        conn.execute_batch(include_str!("native_task/trigger/sensor_target_slice.sql"))?;
        conn.execute_batch(include_str!(
            "native_task/preview_materialization/staging.sql"
        ))?;
        conn.execute_batch(include_str!("native_task/preview_run_cancellation.sql"))?;
        conn.execute_batch(include_str!("native_task/preview_once.sql"))?;
    }
    #[cfg(not(target_os = "linux"))]
    conn.execute_batch(SCHEMA)?;
    Ok(())
}

pub enum CommandError {
    Rejected(Rejection),
    PlacementDenied(PlacementDenial),
    /// A definite ordered-declaration refusal, decided before any write.
    OrderRefused(flow_core::capture_order::OrderRefusal),
    Sqlite(rusqlite::Error),
    Io(std::io::Error),
    Artifact(flow_model::Error),
    Selection(flow_model::Error),
    Schedule(flow_model::Error),
    Format,
}

impl fmt::Debug for CommandError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

impl fmt::Display for CommandError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // SQL/data and paths aren't part of the error surfaced by this boundary.
        match self {
            Self::Rejected(reason) => write!(f, "native task command rejected: {reason:?}"),
            Self::PlacementDenied(_) => f.write_str("native task claim denied by worker placement"),
            Self::OrderRefused(reason) => {
                write!(f, "ordered declaration refused: {}", reason.code())
            }
            Self::Sqlite(_) => f.write_str("native task SQLite operation failed"),
            Self::Io(_) => f.write_str("native task database filesystem operation failed"),
            Self::Selection(reason) => write!(f, "native capture selection failed: {reason}"),
            Self::Schedule(reason) => write!(f, "native schedule verification failed: {reason}"),
            Self::Artifact(reason) => {
                write!(f, "native task artifact verification failed: {reason}")
            }
            Self::Format => f.write_str("unsupported native task database format or journal mode"),
        }
    }
}

impl std::error::Error for CommandError {}

impl From<Rejection> for CommandError {
    fn from(value: Rejection) -> Self {
        Self::Rejected(value)
    }
}

impl From<rusqlite::Error> for CommandError {
    fn from(value: rusqlite::Error) -> Self {
        Self::Sqlite(value)
    }
}

type Result<T> = std::result::Result<T, CommandError>;

pub struct SqliteTaskStore {
    conn: Connection,
    deployment: Deployment,
    // A worker report waiting for the transaction that ends its attempt.
    report: Option<Box<lifecycle::StagedReport>>,
    #[cfg(target_os = "linux")]
    schema: NativeSchema,
}

impl SqliteTaskStore {
    #[cfg(target_os = "linux")]
    #[doc(hidden)]
    pub const SUPPORTS_ORDINARY_DEFERRAL: bool = FORMAT_VERSION == ORDINARY_FORMAT_VERSION;

    /// Bound how long one command on this connection waits for another
    /// writer, for example a lease-renewal connection under a plan's exchange
    /// budget. The default is five seconds.
    #[doc(hidden)]
    pub fn set_wait_bound(&self, bound: Duration) -> Result<()> {
        require(!bound.is_zero() && bound <= Duration::from_secs(60))?;
        Ok(self.conn.busy_timeout(bound)?)
    }

    /// Create a fresh authority. Existing files are never adopted or overwritten.
    pub fn initialize(path: &Path, namespace: &str) -> Result<Self> {
        Self::initialize_schema(path, namespace, NativeSchema::Configured)
    }

    fn initialize_schema(path: &Path, namespace: &str, schema: NativeSchema) -> Result<Self> {
        let version = schema.version()?;
        require(valid_key(namespace))?;
        let mut file = OpenOptions::new();
        file.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            file.mode(0o600);
        }
        file.open(path).map_err(CommandError::Io)?;
        let mut conn = connect(path)?;
        let mode: String = conn.query_row("PRAGMA journal_mode = WAL", [], |r| r.get(0))?;
        check_wal(&mode)?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        schema.install(&tx)?;
        tx.pragma_update(None, "application_id", APPLICATION_ID)?;
        tx.pragma_update(None, "user_version", version)?;
        tx.execute(
            "INSERT INTO deployment (singleton, namespace, incarnation, active)
             VALUES (1, ?1, lower(hex(randomblob(16))), 1)",
            [namespace],
        )?;
        tx.execute(
            "INSERT INTO deployment_history (incarnation, generation_floor) SELECT incarnation, 0 FROM deployment",
            [],
        )?;
        tx.commit()?;
        Self::load(conn, schema)
    }

    pub fn open(path: &Path) -> Result<Self> {
        Self::load_existing(connect(path)?)
    }

    /// Open an existing native WAL database for inspection, including inactive restores.
    /// Does not create, migrate, or change the journal mode of the database.
    /// SQLite may still create or update WAL sidecar files for coordination.
    pub fn open_read_only(path: &Path) -> Result<Self> {
        Self::load_existing(connect_with_access(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?)
    }

    fn load_existing(conn: Connection) -> Result<Self> {
        Self::load_existing_schema(conn, NativeSchema::Configured)
    }

    fn load_existing_schema(conn: Connection, schema: NativeSchema) -> Result<Self> {
        check_wal(&conn.pragma_query_value(None, "journal_mode", |row| row.get::<_, String>(0))?)?;
        let tx = conn.unchecked_transaction()?;
        let app: i32 = tx.pragma_query_value(None, "application_id", |row| row.get(0))?;
        let version: i32 = tx.pragma_query_value(None, "user_version", |row| row.get(0))?;
        let supported = version == schema.version()?;
        #[cfg(target_os = "linux")]
        let supported = supported
            || (matches!(schema, NativeSchema::Configured) && version == keyed_children::VERSION);
        if app != APPLICATION_ID || !supported {
            return Err(CommandError::Format);
        }
        restore::validate_schema_for(&tx, schema)?;
        #[cfg(target_os = "linux")]
        if matches!(schema, NativeSchema::Configured) {
            mapped_admission::validate_attachment(&tx)?;
        }
        tx.commit()?;
        Self::load(conn, schema)
    }

    fn load(conn: Connection, _schema: NativeSchema) -> Result<Self> {
        let deployment = conn.query_row(
            "SELECT namespace, incarnation FROM deployment WHERE singleton = 1",
            [],
            |r| {
                Ok(Deployment {
                    namespace: r.get(0)?,
                    incarnation: r.get(1)?,
                })
            },
        )?;
        if !valid_key(&deployment.namespace) || !valid_key(&deployment.incarnation) {
            return Err(CommandError::Format);
        }
        Ok(Self {
            conn,
            deployment,
            report: None,
            #[cfg(target_os = "linux")]
            schema: _schema,
        })
    }

    fn write<T>(
        &mut self,
        command: impl FnOnce(&Connection, &Deployment) -> Result<T>,
    ) -> Result<T> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        require_active(&tx, &self.deployment)?;
        #[cfg(target_os = "linux")]
        keyed_children::attachment(&tx)?;
        #[cfg(not(target_os = "linux"))]
        if predecessors::object_graph(&tx)? {
            return Err(Rejection::Conflict.into());
        }
        let value = command(&tx, &self.deployment)?;
        // Same transaction as the transition that ended the attempt, if any.
        let applied = match &self.report {
            Some(staged) => lifecycle::apply_report(&tx, staged)?,
            None => false,
        };
        tx.commit()?;
        if applied {
            self.report = None;
        }
        Ok(value)
    }
}

impl SqliteTaskStore {
    /// Scan gated write-once candidates separately from ordinary work and
    /// capture recipes. Filtered candidates count toward the cursor. This is
    /// only a hint: recover exact planner pins and arbitrate reservation
    /// separately, then obtain a fresh gate grant before possible dispatch.
    pub fn ready_gated_once(&self, after: Option<&InvocationId>, limit: u32) -> Result<ReadyPage> {
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        let page = ready_page(
            &tx,
            include_str!("native_task/ready_gated_once.sql"),
            after,
            limit,
        )?;
        tx.commit()?;
        Ok(page)
    }

    /// Scan planned gated candidates in invocation order. Unmet predecessors
    /// and selected replacements consume scan slots but are not returned.
    /// This is a hint: reservation rechecks readiness and authority.
    pub fn ready_planned_gated(
        &self,
        after: Option<&InvocationId>,
        limit: u32,
    ) -> Result<ReadyPage> {
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        let page = ready_page(
            &tx,
            include_str!("native_task/ready_gated.sql"),
            after,
            limit,
        )?;
        tx.commit()?;
        Ok(page)
    }
}

const ORDINARY_READY_SQL: &str = include_str!("native_task/ready.sql");

fn ready_page(
    conn: &Connection,
    sql: &str,
    after: Option<&InvocationId>,
    limit: u32,
) -> Result<ReadyPage> {
    ready_page_scoped(conn, sql, after, limit, None)
}

fn ready_page_scoped(
    conn: &Connection,
    sql: &str,
    after: Option<&InvocationId>,
    limit: u32,
    private_revision: Option<&str>,
) -> Result<ReadyPage> {
    require((1..=MAX_DISCOVERY_PAGE).contains(&limit) && after.is_none_or(InvocationId::is_valid))?;
    let (run, revision, task) = after.map_or(("", "", ""), |id| {
        (id.run.as_str(), id.revision.as_str(), id.task.as_str())
    });
    let mut stmt = conn.prepare(sql)?;
    let bindings: [&dyn rusqlite::ToSql; 5] = [&run, &revision, &task, &limit, &private_revision];
    let bindings = if sql == ORDINARY_READY_SQL {
        &bindings[..]
    } else {
        &bindings[..4]
    };
    let candidates = stmt.query_map(bindings, |row| {
        Ok((
            read_id(row)?,
            row.get::<_, bool>(3)?,
            row.get::<_, Option<String>>(4)?,
        ))
    })?;
    let mut page = ReadyPage {
        ready: vec![],
        scanned: 0,
        next: None,
    };
    for candidate in candidates {
        let (id, eligible, all_done_keys) = candidate?;
        if !id.is_valid() {
            return Err(CommandError::Format);
        }
        page.scanned += 1;
        if page.scanned == limit {
            page.next = Some(id.clone());
        }
        #[cfg(target_os = "linux")]
        if eligible
            && sql == ORDINARY_READY_SQL
            && (id.run == materialization::local_text_check::PREVIEW_CHECK_RUN
                || trigger::catalog::scheduled_sealed_json::is_root(conn, &id)?
                || ordinary_deferral::bound(conn, &id)?)
        {
            continue;
        }
        if eligible
            && match all_done_keys {
                Some(keys) => predecessors::terminal(conn, &id, &keys)?.is_some(),
                None => true,
            }
        {
            page.ready.push(id);
        }
    }
    Ok(page)
}

fn require_active(conn: &Connection, deployment: &Deployment) -> Result<()> {
    let active: bool = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM deployment WHERE singleton = 1 AND active = 1 AND namespace = ?1 AND incarnation = ?2)",
        params![deployment.namespace, deployment.incarnation], |r| r.get(0),
    )?;
    if !active {
        return Err(Rejection::Inactive.into());
    }
    Ok(())
}

fn connect(path: &Path) -> Result<Connection> {
    let conn = connect_with_access(path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
    conn.execute_batch("PRAGMA foreign_keys = ON; PRAGMA synchronous = FULL;")?;
    Ok(conn)
}

fn connect_with_access(path: &Path, access: OpenFlags) -> Result<Connection> {
    let conn = Connection::open_with_flags(path, access | OpenFlags::SQLITE_OPEN_NOFOLLOW)?;
    conn.busy_timeout(Duration::from_secs(5))?;
    Ok(conn)
}

fn check_wal(mode: &str) -> Result<()> {
    if mode == "wal" {
        Ok(())
    } else {
        Err(CommandError::Format)
    }
}

fn require(ok: bool) -> Result<()> {
    if ok {
        Ok(())
    } else {
        Err(Rejection::Invalid.into())
    }
}

fn valid_fence(fence: &Fence) -> bool {
    fence.invocation.is_valid()
        && fence.epoch > 0
        && [
            &fence.deployment.namespace,
            &fence.deployment.incarnation,
            &fence.worker_incarnation,
            &fence.attempt,
        ]
        .into_iter()
        .all(|key| valid_key(key))
}

fn now(tx: &Connection) -> Result<i64> {
    Ok(tx.query_row(
        "SELECT CAST(round(unixepoch('subsec') * 1000) AS INTEGER)",
        [],
        |r| r.get(0),
    )?)
}

fn read_id(row: &Row<'_>) -> rusqlite::Result<InvocationId> {
    Ok(InvocationId {
        run: row.get(0)?,
        revision: row.get(1)?,
        task: row.get(2)?,
    })
}

fn validated_ids(
    ids: impl Iterator<Item = rusqlite::Result<InvocationId>>,
) -> Result<Vec<InvocationId>> {
    ids.map(|id| {
        let id = id?;
        if id.is_valid() {
            Ok(id)
        } else {
            Err(CommandError::Format)
        }
    })
    .collect()
}

struct StoredInvocation {
    invocation: Invocation,
    epoch: i64,
    state: String,
    placement: Option<Vec<u8>>,
    predecessors: String,
    retry: Option<RetryPolicy>,
    all_done: bool,
    deadline_at_ms: Option<i64>,
}

fn read_retry_policy(row: &rusqlite::Row<'_>, offset: usize) -> Result<Option<RetryPolicy>> {
    match (row.get(offset)?, row.get(offset + 1)?, row.get(offset + 2)?) {
        (None, None, None) => Ok(None),
        (Some(delay_ms), Some(max_retries), Some(exponential @ (0 | 1))) => {
            let policy = RetryPolicy {
                delay_ms,
                max_retries,
                backoff: if exponential == 1 {
                    RetryBackoff::Exponential
                } else {
                    RetryBackoff::Fixed
                },
            };
            if !policy.is_valid() {
                return Err(CommandError::Format);
            }
            Ok(Some(policy))
        }
        _ => Err(CommandError::Format),
    }
}

fn read_invocation(c: &Connection, id: &InvocationId) -> Result<Option<StoredInvocation>> {
    let row = c
        .query_row(
            "SELECT definition, inputs, output_contract, retry_safe, epoch, state, placement, predecessors,
                retry_delay_ms, retry_max, retry_exponential,
                EXISTS (SELECT 1 FROM preview_all_done WHERE (run, revision, task) = (?1, ?2, ?3)),
                deadline_at_ms
             FROM invocation WHERE (run, revision, task) = (?1, ?2, ?3)",
            params![id.run, id.revision, id.task],
            |r| {
                Ok((StoredInvocation {
                    invocation: Invocation {
                        id: id.clone(),
                        definition: r.get(0)?,
                        inputs: r.get(1)?,
                        output_contract: r.get(2)?,
                        loss_policy: if r.get(3)? {
                            LossPolicy::RetrySafe
                        } else {
                            LossPolicy::Hold
                        },
                    },
                    epoch: r.get(4)?,
                    state: r.get(5)?,
                    placement: r.get(6)?,
                    predecessors: r.get(7)?,
                    retry: None,
                    all_done: r.get(11)?,
                    deadline_at_ms: r.get(12)?,
                }, read_retry_policy(r, 8)))
            },
        )
        .optional()?;
    if let Some((mut stored, retry)) = row {
        if !stored.invocation.is_valid() {
            return Err(CommandError::Format);
        }
        stored.retry = retry?;
        return Ok(Some(stored));
    }
    Ok(None)
}

fn lookup(c: &Connection, namespace: &str, commit: &str) -> Result<Option<Receipt>> {
    let receipt = c.query_row("SELECT a.run, a.revision, a.task, a.epoch, t.deployment, t.worker, t.id, a.succeeded, a.digest
         FROM accepted a JOIN attempt t USING (run, revision, task, epoch) WHERE a.commit_id = ?1",
        [commit], |r| Ok(Receipt { completion: Completion {
            fence: Fence { deployment: Deployment { namespace: namespace.to_owned(), incarnation: r.get(4)? },
                invocation: read_id(r)?, epoch: r.get(3)?, worker_incarnation: r.get(5)?, attempt: r.get(6)? },
            commit: commit.to_owned(), status: if r.get(7)? { OutcomeStatus::Succeeded } else { OutcomeStatus::Failed },
            outcome: r.get(8)?,
         }})).optional()?;
    if receipt
        .as_ref()
        .is_some_and(|r| !valid_fence(&r.completion.fence) || !valid_digest(&r.completion.outcome))
    {
        return Err(CommandError::Format);
    }
    Ok(receipt)
}

struct ActiveLease {
    expires_at_ms: i64,
    cutoff: Option<i64>,
}

fn cap_lease(lease_until_ms: i64, cutoff: Option<i64>) -> i64 {
    cutoff.map_or(lease_until_ms, |cutoff| lease_until_ms.min(cutoff))
}

fn active_deadline(
    tx: &Connection,
    deployment: &Deployment,
    fence: &Fence,
    at: i64,
) -> Result<ActiveLease> {
    if &fence.deployment != deployment {
        return Err(Rejection::Stale.into());
    }
    let id = &fence.invocation;
    tx.query_row(
        "SELECT a.deadline, i.deadline_at_ms FROM attempt a JOIN invocation i USING (run, revision, task, epoch)
        WHERE (a.run, a.revision, a.task) = (?1, ?2, ?3) AND a.epoch = ?4
        AND a.id = ?5 AND a.worker = ?6 AND a.deployment = ?7 AND a.deadline > ?8
        AND a.state = 'dispatch' AND i.state = 'claimed'
        AND (i.deadline_at_ms IS NULL OR i.deadline_at_ms > ?8)",
        params![
            id.run,
            id.revision,
            id.task,
            fence.epoch,
            fence.attempt,
            fence.worker_incarnation,
            deployment.incarnation,
            at
        ],
        |r| Ok(ActiveLease { expires_at_ms: r.get(0)?, cutoff: r.get(1)? }),
    )
    .optional()?
    .ok_or_else(|| Rejection::Stale.into())
}

impl TaskCommands for SqliteTaskStore {
    type Error = CommandError;

    fn deployment(&self) -> &Deployment {
        &self.deployment
    }

    fn register_worker(&mut self, worker: &str) -> Result<String> {
        let host = WorkerHost::detect();
        self.write(|tx, deployment| {
            register_worker_in_transaction(tx, deployment, worker, None, &host)
        })
    }

    fn submit(&mut self, invocation: &Invocation) -> Result<()> {
        self.submit_bound(invocation, None, &[], None, None, None)
    }

    fn ready(&self, after: Option<&InvocationId>, limit: u32) -> Result<ReadyPage> {
        #[allow(unused_mut)]
        let mut page = ready_page(&self.conn, ORDINARY_READY_SQL, after, limit)?;
        // The ordinary index excludes once routes. A local once graph has at
        // most ROUTE_TASKS invocations, so its first-admission candidates are
        // added to the first sweep instead of changing the stored index.
        #[cfg(target_os = "linux")]
        if after.is_none() && self.deployment.namespace == local_preview::NAMESPACE {
            for id in preview_once::ready(&self.conn)? {
                if !page.ready.contains(&id) {
                    page.ready.push(id);
                }
            }
        }
        Ok(page)
    }

    fn expired(&self, limit: u32) -> Result<Vec<InvocationId>> {
        require((1..=MAX_DISCOVERY_PAGE).contains(&limit))?;
        let mut stmt = self.conn.prepare(
            "SELECT run, revision, task FROM attempt WHERE state = 'dispatch'
             AND deadline <= ?1 ORDER BY deadline, run, revision, task LIMIT ?2",
        )?;
        validated_ids(stmt.query_map(params![now(&self.conn)?, limit], read_id)?)
    }

    fn claim(
        &mut self,
        id: &InvocationId,
        worker_incarnation: &str,
        lease_ms: u32,
    ) -> Result<Option<Admission>> {
        self.claim_inner(
            id,
            worker_incarnation,
            lease_ms,
            None,
            None,
            protected::ClaimRoute::Regular,
        )
    }

    fn renew(&mut self, fence: &Fence, lease_ms: u32) -> Result<i64> {
        require(valid_fence(fence) && (1..=MAX_LEASE_MS).contains(&lease_ms))?;
        self.write(|tx, deployment| {
            let at = now(tx)?;
            let lease = active_deadline(tx, deployment, fence, at)?;
            let deadline = cap_lease(
                lease.expires_at_ms.max(at + i64::from(lease_ms)),
                lease.cutoff,
            );
            tx.execute(
                "UPDATE attempt SET deadline = ?2 WHERE id = ?1",
                params![fence.attempt, deadline],
            )?;
            Ok(deadline)
        })
    }

    fn recover_expired(&mut self, id: &InvocationId) -> Result<Recovery> {
        require(id.is_valid())?;
        self.write(|tx, _deployment| {
            let Some(stored) = read_invocation(tx, id)? else { return Ok(Recovery::NotExpired) };
            let (epoch, state) = (stored.epoch, stored.state.clone());
            if matches!(state.as_str(), "held" | "cancel_held" | "accepted") && hold::exclusion_released(tx, id)? {
                return Ok(Recovery::ExclusionReleased);
            }
            if matches!(state.as_str(), "held" | "cancel_held") { return Ok(Recovery::Held); }
            if state != "claimed" { return Ok(Recovery::NotExpired); }
            let deadline: i64 = tx.query_row("SELECT deadline FROM attempt WHERE (run, revision, task, epoch) = (?1, ?2, ?3, ?4) AND state = 'dispatch'",
                params![id.run, id.revision, id.task, epoch], |r| r.get(0))?;
            if deadline > now(tx)? { return Ok(Recovery::NotExpired); }
            #[cfg(target_os = "linux")]
            let policy = ordinary_deferral::expiry_policy(tx, _deployment, &stored)?;
            #[cfg(not(target_os = "linux"))]
            let policy = stored.invocation.loss_policy;
            retire_lost_attempt(tx, id, epoch, policy)
        })
    }

    fn cancel(&mut self, id: &InvocationId) -> Result<Cancellation> {
        require(id.is_valid())?;
        #[cfg(target_os = "linux")]
        if id.run == materialization::local_text_check::PREVIEW_CHECK_RUN {
            return Err(Rejection::Conflict.into());
        }
        self.write(|tx, deployment| cancel_in_transaction(tx, deployment, id))
    }

    fn complete(&mut self, completion: &Completion) -> Result<Receipt> {
        self.complete_prepared(completion, None, None)
    }

    fn lookup(&self, commit: &str) -> Result<Option<Receipt>> {
        require(valid_key(commit))?;
        let tx = self.conn.unchecked_transaction()?;
        named_returns::read_accepted(&tx, commit, &self.deployment.namespace)?;
        let receipt = lookup(&tx, &self.deployment.namespace, commit)?;
        tx.commit()?;
        Ok(receipt)
    }
}

/// Allocate a fresh incarnation. A launcher-measured runtime observation and
/// the host identity are bound to it in the same insert and can never be
/// added or replaced later.
fn register_worker_in_transaction(
    tx: &Connection,
    deployment: &Deployment,
    worker: &str,
    runtime: Option<&flow_core::worker_policy::RuntimeObservation>,
    host: &WorkerHost,
) -> Result<String> {
    require(valid_key(worker) && host.is_valid())?;
    let runtime = runtime.map(|observed| observed.encode()).transpose()?;
    Ok(tx.query_row(
        "INSERT INTO worker (incarnation, deployment, logical_id, runtime, host, slot, slots, registered_at_ms)
         VALUES (lower(hex(randomblob(16))), ?1, ?2, ?3, ?4, ?5, ?6,
                 CAST(round(unixepoch('subsec') * 1000) AS INTEGER)) RETURNING incarnation",
        params![
            deployment.incarnation,
            worker,
            runtime,
            host.node,
            host.slot.map(|slot| slot.index),
            host.slot.map(|slot| slot.count)
        ],
        |r| r.get(0),
    )?)
}

fn retire_lost_attempt(
    tx: &Connection,
    id: &InvocationId,
    epoch: i64,
    policy: LossPolicy,
) -> Result<Recovery> {
    let (task_state, attempt_state, result) = match policy {
        LossPolicy::Hold => ("held", "held", Recovery::Held),
        LossPolicy::RetrySafe => ("ready", "expired", Recovery::Ready),
    };
    require(
        tx.execute(
            "UPDATE attempt SET state = ?5 WHERE (run, revision, task, epoch) = (?1, ?2, ?3, ?4)
         AND state = 'dispatch'",
            params![id.run, id.revision, id.task, epoch, attempt_state],
        )? == 1,
    )?;
    require(
        tx.execute(
            "UPDATE invocation SET state = ?5 WHERE (run, revision, task, epoch) = (?1, ?2, ?3, ?4)
         AND state = 'claimed'",
            params![id.run, id.revision, id.task, epoch, task_state],
        )? == 1,
    )?;
    Ok(result)
}

fn cancel_in_transaction(
    tx: &Connection,
    deployment: &Deployment,
    id: &InvocationId,
) -> Result<Cancellation> {
    #[cfg(target_os = "linux")]
    if id.run.starts_with(mapped_admission::RUN_PREFIX) {
        return Err(Rejection::Conflict.into());
    }
    if named_returns::private_task(tx, id)? {
        return Err(Rejection::Conflict.into());
    }
    #[cfg(target_os = "linux")]
    if preview_materialization::standalone_coverage_route(tx, id)? {
        return Err(Rejection::Conflict.into());
    }
    let Some(stored) = read_invocation(tx, id)? else {
        return Ok(Cancellation::NotFound);
    };
    cancel_stored(tx, deployment, stored)
}

fn cancel_stored(
    tx: &Connection,
    _deployment: &Deployment,
    stored: StoredInvocation,
) -> Result<Cancellation> {
    #[cfg(target_os = "linux")]
    if ordinary_deferral::cancel_waiting(tx, _deployment, &stored)? {
        return Ok(Cancellation::CancelledBeforeDispatch);
    }
    let StoredInvocation {
        invocation,
        epoch,
        state,
        ..
    } = stored;
    let id = &invocation.id;
    if matches!(state.as_str(), "held" | "cancel_held") && hold::exclusion_released(tx, id)? {
        return Ok(Cancellation::ExclusionReleased);
    }
    let (next, outcome) = match state.as_str() {
        "accepted" => return Ok(Cancellation::AlreadyAccepted),
        "cancelled" => return Ok(Cancellation::CancelledBeforeDispatch),
        "cancel_held" => return Ok(Cancellation::HeldForRecovery),
        "ready" if epoch == 0 => ("cancelled", Cancellation::CancelledBeforeDispatch),
        "ready" | "held" => ("cancel_held", Cancellation::HeldForRecovery),
        "claimed" => {
            let ended = tx.execute(
                "UPDATE attempt SET state = 'held' WHERE
                (run, revision, task, epoch) = (?1, ?2, ?3, ?4) AND state = 'dispatch'",
                params![id.run, id.revision, id.task, epoch],
            )?;
            if ended != 1 {
                return Err(CommandError::Format);
            }
            ("cancel_held", Cancellation::HeldForRecovery)
        }
        _ => return Err(CommandError::Format),
    };
    tx.execute(
        "UPDATE invocation SET state = ?4 WHERE (run, revision, task) = (?1, ?2, ?3)",
        params![id.run, id.revision, id.task, next],
    )?;
    Ok(outcome)
}

#[cfg(all(test, target_os = "linux"))]
mod tests;
