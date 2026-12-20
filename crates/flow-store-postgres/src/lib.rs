//! PostgreSQL coordination for prebound native task invocations.

use std::{cell::RefCell, fmt};

use flow_model::native_task::{
    Admission, Cancellation, Completion, Deployment, Fence, Invocation, InvocationId, LossPolicy,
    MAX_DISCOVERY_PAGE, MAX_LEASE_MS, OutcomeStatus, PredecessorEvidence, ReadyPage, Receipt,
    Recovery, Rejection, RunCancellation, TaskCommands, canonical_predecessors, valid_digest,
    valid_key,
};
use flow_model::ordinary_retry::RetryPolicy;
use flow_model::preview_submission::PreviewSubmission;
use postgres::{Client, IsolationLevel, Row, Transaction, types::ToSql};
use transaction_sql::{TransactionSql, Verified};

/// The current physical database identity, compared with the binding stored
/// when deployment authority was installed. Only an exact match is active, so
/// a logically restored copy (another database, another cluster or a dump
/// reloaded with `pg_restore --clean`) is inactive until recovery activation.
/// Physical clones (base backup, PITR, storage snapshot) keep this identity.
macro_rules! physical_binding {
    () => {
        "(SELECT c.system_identifier::text || ':' || db.oid::text || ':'
                 || pg_catalog.to_regclass('flow_native_v1.deployment')::oid::text
            FROM pg_catalog.pg_control_system() c
            CROSS JOIN pg_catalog.pg_database db
           WHERE db.datname = pg_catalog.current_database())"
    };
}

mod bundle;
#[cfg(target_os = "linux")]
mod catalog_read;
#[cfg(unix)]
pub mod transport;
pub mod v2;
#[cfg(target_os = "linux")]
pub use catalog_read::{CatalogOrderedPoint, CatalogOrderedRead, CatalogOrderedSelection};
#[cfg(target_os = "linux")]
pub use flow_store::native_task::{CatalogInvocationEvidence, CatalogRecoveryHold};
mod capture_order;
mod ordered_consumption;
pub use flow_store::native_task::OrderedCaptureBoundary;
pub use ordered_consumption::{
    LOCAL_ORDERS_INBOX, LOCAL_ORDERS_INBOX_CAPABILITY, LOCAL_ORDERS_INBOX_TASK, LOCAL_ORDERS_MERGE,
    LOCAL_ORDERS_MERGE_CAPABILITY, LOCAL_ORDERS_MERGE_TASK, MergeSensorHandoff, MergeSensorResult,
    MergeSensorWake, OrderedConsumptionPins, OrderedConsumptionStatus, local_orders_placement,
};
mod catalog_task;
mod checkpoint;
pub use checkpoint::owned_capture::{SCHEDULED_ORDERS_TASK, scheduled_orders_trigger};
mod consumption;
mod coverage;
mod held_resolution;
mod hold;
mod lifecycle;
mod local_preview;
#[cfg(target_os = "linux")]
pub use local_preview::RetainedObjects;
mod named_returns;
mod retention_gap;
pub use flow_store::native_task::{PendingCapturePage, RetentionDecision, RetentionGap};
mod materialization;
pub use flow_model::result_bundle::NativeMaterialization;
mod dispatch_gate;
mod non_start;
mod once;
mod once_recovery;
mod preview_once;
pub use preview_once::{OnceReconcileRequest, OnceReconciliationRecord};
mod ordinary_assets;
mod ordinary_deferral;
mod ordinary_object;
pub use ordinary_object::ManagedObjectStorage;
mod ordinary_retry;
mod outbox;
mod owned_domain;
pub use owned_domain::{
    ActiveTasks, DomainGrant, DomainSpec, DomainState, OwnedDomain, OwnedPlacement,
};
#[cfg(all(
    unix,
    any(test, feature = "unix-control", feature = "remote-pg-startup")
))]
#[doc(hidden)]
pub mod owned_control;
mod placement;
mod plan_approval;
pub use plan_approval::{ApprovalRecord, ApprovalState, ApprovedTask, MAX_APPROVAL_RECORDS};
mod predecessors;
mod preview_completion;
mod preview_materialization;
mod protected;
mod reconciliation;
mod renewal;
mod repeat;
mod restore;
mod transaction_sql;
mod trigger;
mod trigger_delivery;
mod version_check_gate;
mod worker_checkpoint;
mod write_scope;
pub use flow_model::native_trigger::{CatalogTaskCut, TriggerRun};
pub use placement::{PlacementDenial, PolicySnapshot, TaskPlacement};
pub use trigger::{
    DiscoveredTriggerRequest, MAX_TRIGGER_CURSOR_BYTES, MAX_TRIGGER_REQUEST_BYTES,
    MAX_TRIGGER_REQUESTS, TriggerCursor, TriggerEvaluation, TriggerRequest,
};

pub enum Error {
    Rejected(Rejection),
    PlacementDenied(PlacementDenial),
    /// A definite ordered-declaration refusal, decided before any write.
    OrderRefused(flow_core::capture_order::OrderRefusal),
    Database(postgres::Error),
    #[cfg(all(
        unix,
        any(test, feature = "unix-control", feature = "remote-pg-startup")
    ))]
    ControlUnacknowledged,
    #[cfg(all(
        unix,
        any(test, feature = "unix-control", feature = "remote-pg-startup")
    ))]
    StartupExhausted,
    UnsupportedFormat,
    Artifact(flow_model::Error),
    Selection(flow_model::Error),
    Schedule(flow_model::Error),
    PreviewSelection(flow_store::native_task::local_preview::PreviewRerunError),
    /// An approved-route run has no current, unrevoked approval for the
    /// exact namespace, run and revision. No attempt was created.
    NotApproved,
    /// A database invariant was violated; not a domain rejection.
    Invariant,
}

impl From<Rejection> for Error {
    fn from(value: Rejection) -> Self {
        Self::Rejected(value)
    }
}

impl From<postgres::Error> for Error {
    fn from(value: postgres::Error) -> Self {
        if value.code().is_some_and(|code| code.code() == "RF001") {
            return Rejection::Conflict.into();
        }
        Self::Database(value)
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Rejected(reason) => write!(f, "native task command rejected: {reason:?}"),
            Self::PlacementDenied(_) => f.write_str("native task claim denied by worker placement"),
            Self::OrderRefused(reason) => {
                write!(f, "ordered declaration refused: {}", reason.code())
            }
            Self::Database(_) => f.write_str("PostgreSQL native task command failed"),
            #[cfg(all(
                unix,
                any(test, feature = "unix-control", feature = "remote-pg-startup")
            ))]
            Self::ControlUnacknowledged => {
                f.write_str("PostgreSQL control exchange unacknowledged")
            }
            #[cfg(all(
                unix,
                any(test, feature = "unix-control", feature = "remote-pg-startup")
            ))]
            Self::StartupExhausted => f.write_str("PostgreSQL startup allowance exhausted"),
            Self::UnsupportedFormat => f.write_str("unsupported PostgreSQL native task schema"),
            Self::Selection(reason) => write!(f, "native capture selection failed: {reason}"),
            Self::Schedule(reason) => write!(f, "native schedule verification failed: {reason}"),
            Self::PreviewSelection(_) => f.write_str("PostgreSQL preview selection refused"),
            Self::Artifact(reason) => {
                write!(f, "native task artifact verification failed: {reason}")
            }
            Self::NotApproved => f.write_str("native run has no current plan approval"),
            Self::Invariant => f.write_str("PostgreSQL native task invariant violated"),
        }
    }
}

impl fmt::Debug for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

impl std::error::Error for Error {}

/// Owns one dedicated synchronous session; use a separate session per worker.
/// The caller configures authentication, transport and connection timeouts.
pub struct PostgresTasks {
    client: RefCell<Client>,
    deployment: Deployment,
    object_storage: ordinary_object::ManagedObjectStorage,
    // A worker report waiting for the transaction that ends its attempt.
    report: RefCell<Option<lifecycle::StagedReport>>,
}

impl PostgresTasks {
    /// Initialize once in a dedicated writable database with a newly allocated
    /// deployment incarnation. Use the separate restore API for a snapshot.
    pub fn initialize(client: &mut Client, deployment: &Deployment) -> Result<(), Error> {
        validate(valid_deployment(deployment))?;
        let mut tx = transaction(client)?;
        Self::initialize_schema(&mut tx, deployment)?;
        tx.commit()?;
        Ok(())
    }

    fn initialize_schema(
        tx: &mut impl TransactionSql,
        deployment: &Deployment,
    ) -> Result<(), Error> {
        // One simple query, in this order, inside the caller's transaction:
        // a failed statement still aborts the whole schema creation.
        const SCHEMA: [&str; 15] = [
            include_str!("task_v1.sql"),
            include_str!("ordinary_object.sql"),
            include_str!("outbox.sql"),
            include_str!("trigger.sql"),
            include_str!("trigger_delivery.sql"),
            include_str!("catalog_task.sql"),
            include_str!("checkpoint.sql"),
            include_str!("ordered_consumption.sql"),
            include_str!("write_scope.sql"),
            include_str!("reconciliation.sql"),
            include_str!("protected.sql"),
            include_str!("worker_checkpoint.sql"),
            include_str!("ordinary_deferral.sql"),
            include_str!("preview_once.sql"),
            include_str!("attempt_lifecycle.sql"),
        ];
        tx.batch_execute(&SCHEMA.join("\n"))?;
        tx.execute(
            "INSERT INTO flow_native_v1.deployment_incarnation (id) VALUES ($1)",
            &[&deployment.incarnation],
        )?;
        tx.execute(
            concat!(
                "INSERT INTO flow_native_v1.deployment (namespace, incarnation, active, physical_binding)
                 VALUES ($1, $2, true, ",
                physical_binding!(),
                ")"
            ),
            &[&deployment.namespace, &deployment.incarnation],
        )?;
        Ok(())
    }

    /// Bind to the expected database identity, which may be inactive.
    pub fn attach(client: Client, deployment: Deployment) -> Result<Self, Error> {
        validate(valid_deployment(&deployment))?;
        let store = Self {
            client: RefCell::new(client),
            deployment,
            object_storage: Default::default(),
            report: Default::default(),
        };
        store.inspect(|tx| verify_attach_format(tx))?;
        Ok(store)
    }

    fn inspect<T>(
        &self,
        f: impl FnOnce(&mut Transaction<'_>) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let mut client = self.client.borrow_mut();
        let mut tx = read_transaction(&mut client)?;
        inspect_deployment(&mut tx, &self.deployment)?;
        let value = f(&mut tx)?;
        tx.commit()?;
        Ok(value)
    }

    fn scan_ready(
        &self,
        sql: &str,
        after: Option<&InvocationId>,
        limit: u32,
        active_only: bool,
    ) -> Result<ReadyPage, Error> {
        validate(
            (1..=MAX_DISCOVERY_PAGE).contains(&limit) && after.is_none_or(InvocationId::is_valid),
        )?;
        self.inspect(|tx| {
            if active_only {
                require_active_snapshot(tx)?;
            }
            ready_page(tx, sql, after, limit)
        })
    }

    fn command<T>(
        &self,
        f: impl FnOnce(&mut Transaction<'_>) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let mut client = self.client.borrow_mut();
        let mut tx = transaction(&mut client)?;
        lock_active_deployment(&mut tx, &self.deployment)?;
        let value = f(&mut tx)?;
        // Same transaction as the transition that ended the attempt, if any.
        let staged = self.report.borrow().clone();
        let applied = match &staged {
            Some(staged) => lifecycle::apply_report(&mut tx, staged)?,
            None => false,
        };
        tx.commit()?;
        if applied {
            *self.report.borrow_mut() = None;
        }
        Ok(value)
    }
}

fn ready_page(
    tx: &mut impl TransactionSql,
    sql: &str,
    after: Option<&InvocationId>,
    limit: u32,
) -> Result<ReadyPage, Error> {
    let (run, revision, task) = after.map_or(("", "", ""), |key| {
        (key.run.as_str(), key.revision.as_str(), key.task.as_str())
    });
    let rows = tx.query(sql, &[&run, &revision, &task, &i64::from(limit)])?;
    let scanned = u32::try_from(rows.len()).map_err(|_| Error::Invariant)?;
    let next = if scanned == limit {
        rows.last().map(invocation_id)
    } else {
        None
    };
    let mut ready = Vec::new();
    for row in rows {
        let id = invocation_id(&row);
        if !id.is_valid() {
            return Err(Error::Invariant);
        }
        if row.try_get::<_, bool>(3)?
            && match row.try_get::<_, Option<Vec<String>>>(4)? {
                Some(parents) => predecessors::terminal(tx, &id, &parents)?.is_some(),
                None => true,
            }
        {
            ready.push(id);
        }
    }
    Ok(ReadyPage {
        ready,
        scanned,
        next,
    })
}

fn expired_in(tx: &mut impl TransactionSql, limit: u32) -> Result<Vec<InvocationId>, Error> {
    // A statement-stable database clock is usable as an index bound.
    let rows = tx.query(include_str!("expired.sql"), &[&i64::from(limit)])?;
    invocation_ids(rows)
}

const INSPECT_DEPLOYMENT: &str = "SELECT 1 FROM flow_native_v1.deployment
         WHERE singleton AND namespace = $1 AND incarnation = $2";
// Authority counts only on the physical database that installed it.
const LOCK_ACTIVE_DEPLOYMENT: &str = concat!(
    "SELECT 1 FROM flow_native_v1.deployment
     WHERE singleton AND namespace = $1 AND incarnation = $2 AND active
       AND physical_binding = ",
    physical_binding!(),
    " FOR SHARE"
);

fn inspect_deployment(tx: &mut impl TransactionSql, deployment: &Deployment) -> Result<(), Error> {
    tx.query_opt(
        INSPECT_DEPLOYMENT,
        &[&deployment.namespace, &deployment.incarnation],
    )?
    .ok_or(Rejection::Inactive)?;
    Ok(())
}

fn lock_active_deployment(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
) -> Result<(), Error> {
    tx.query_opt(
        LOCK_ACTIVE_DEPLOYMENT,
        &[&deployment.namespace, &deployment.incarnation],
    )?
    .ok_or(Rejection::Inactive)?;
    Ok(())
}

fn verify_attach_format(tx: &mut impl TransactionSql) -> Result<(), Error> {
    check_format(tx)?;
    if preview_materialization::has_route(tx)? {
        return Err(Error::UnsupportedFormat);
    }
    if local_preview::has_marker(tx)? {
        local_preview::check_preview_objects(tx)?;
    }
    Ok(())
}

/// Effective authority: the active flag only counts on the physical database
/// that installed it. Returns `(active flag, physically bound)`.
fn deployment_activity(tx: &mut impl TransactionSql) -> Result<(bool, bool), Error> {
    let row = tx.query_one(
        concat!(
            "SELECT active, physical_binding = ",
            physical_binding!(),
            " FROM flow_native_v1.deployment WHERE singleton"
        ),
        &[],
    )?;
    Ok((row.try_get(0)?, row.try_get(1)?))
}

// Call inside inspect, which checks the exact deployment in this snapshot.
fn require_active_snapshot(tx: &mut impl TransactionSql) -> Result<(), Error> {
    if tx
        .query_opt(
            concat!(
                "SELECT 1 FROM flow_native_v1.deployment WHERE singleton AND active
                   AND physical_binding = ",
                physical_binding!()
            ),
            &[],
        )?
        .is_none()
    {
        return Err(Rejection::Inactive.into());
    }
    Ok(())
}

/// Strict format verification. An owned control session runs it in full once
/// and again whenever its per-transaction catalog fingerprint changes.
fn check_format(tx: &mut impl TransactionSql) -> Result<(), Error> {
    if tx.verified(Verified::Format) {
        return Ok(());
    }
    let current: bool = tx
        .query_one(
            "SELECT to_regclass('flow_native_v1.deployment_incarnation') IS NOT NULL
               AND to_regclass('flow_native_v1.preview_object_plan') IS NOT NULL
               AND to_regclass('flow_native_v1.preview_all_done') IS NOT NULL
               AND EXISTS (SELECT 1 FROM pg_catalog.pg_constraint
                 WHERE conrelid = to_regclass('flow_native_v1.preview_all_done')
                   AND conname = 'preview_terminal_rule_v1' AND contype = 'c' AND convalidated)
               AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_trigger
                   WHERE tgrelid = to_regclass('flow_native_v1.invocation') AND tgname = 'close_object_graph')
               AND 3 = (SELECT count(*) FROM pg_catalog.pg_trigger
                 WHERE NOT tgisinternal AND (tgenabled = 'A' OR
                   (tgenabled = 'O' AND current_setting('session_replication_role') <> 'replica')) AND (
                   (tgrelid = to_regclass('flow_native_v1.invocation') AND tgname = 'close_object_graph_shared_ordered_v1'
                    AND tgfoid = to_regprocedure('flow_native_v1.close_object_graph()'))
                   OR (tgrelid = to_regclass('flow_native_v1.invocation') AND tgname = 'protect_absolute_cutoff'
                    AND tgfoid = to_regprocedure('flow_native_v1.protect_absolute_cutoff()'))
                   OR (tgrelid = to_regclass('flow_native_v1.preview_object_plan') AND tgname = 'protect_object_plan'
                    AND tgfoid = to_regprocedure('flow_native_v1.protect_object_plan()'))))
               AND EXISTS (SELECT 1 FROM pg_catalog.pg_attribute
                  WHERE attrelid = to_regclass('flow_native_v1.deployment')
                    AND attname = 'physical_binding' AND attnotnull AND NOT attisdropped)
               AND EXISTS (SELECT 1 FROM pg_catalog.pg_attribute
                  WHERE attrelid = to_regclass('flow_native_v1.placement_head')
                    AND attname = 'installed_preview' AND NOT attisdropped)
               AND EXISTS (SELECT 1 FROM pg_catalog.pg_attribute
                  WHERE attrelid = to_regclass('flow_native_v1.placement_head')
                    AND attname = 'owned_domains' AND NOT attisdropped)
               AND EXISTS (SELECT 1 FROM pg_catalog.pg_constraint
                 WHERE conrelid = to_regclass('flow_native_v1.worker')
                   AND conname = 'worker_runtime_v1' AND contype = 'c' AND convalidated)
               AND EXISTS (SELECT 1 FROM pg_catalog.pg_constraint
                 WHERE conrelid = to_regclass('flow_native_v1.worker')
                   AND conname = 'worker_host_v1' AND contype = 'c' AND convalidated)
               AND 4 = (SELECT count(*) FROM pg_catalog.pg_attribute
                 WHERE attrelid = to_regclass('flow_native_v1.worker')
                   AND attname IN ('host', 'slot', 'slots', 'registered_at_ms') AND NOT attisdropped)
               AND EXISTS (SELECT 1 FROM pg_catalog.pg_constraint
                 WHERE conrelid = to_regclass('flow_native_v1.invocation_lifecycle')
                   AND conname = 'invocation_lifecycle_v1' AND contype = 'c' AND convalidated)
               AND EXISTS (SELECT 1 FROM pg_catalog.pg_constraint
                 WHERE conrelid = to_regclass('flow_native_v1.attempt_lifecycle')
                   AND conname = 'attempt_lifecycle_v1' AND contype = 'c' AND convalidated)
               AND 13 = (SELECT count(*) FROM pg_catalog.pg_attribute
                 WHERE attrelid = to_regclass('flow_native_v1.attempt_lifecycle')
                   AND attname IN ('attempt', 'ready_at_ms', 'claimed_at_ms', 'renewals', 'last_renewed_at_ms', 'ended_at_ms', 'ended_as', 'reported', 'worker_started_at_ms', 'worker_finished_at_ms', 'cpu_ms', 'peak_rss_bytes', 'failure_message') AND NOT attisdropped)
               AND to_regclass('flow_native_v1.scheduling_domain') IS NOT NULL
               AND to_regclass('flow_native_v1.scheduling_domain_member') IS NOT NULL
               AND to_regclass('flow_native_v1.scheduling_domain_generation') IS NOT NULL
               AND to_regclass('flow_native_v1.scheduling_domain_admission') IS NOT NULL
               AND EXISTS (SELECT 1 FROM pg_catalog.pg_attribute
                  WHERE attrelid = to_regclass('flow_native_v1.scheduling_domain')
                    AND attname = 'plan_digest' AND NOT attisdropped)
               AND EXISTS (SELECT 1 FROM pg_catalog.pg_constraint
                 WHERE conrelid = to_regclass('flow_native_v1.invocation')
                   AND conname = 'invocation_named_returns_v4' AND contype = 'c' AND convalidated)
               AND to_regclass('flow_native_v1.trigger_logical_run') IS NOT NULL
               AND to_regclass('flow_native_v1.catalog_task_cut') IS NOT NULL
               AND to_regclass('flow_native_v1.history_batch') IS NOT NULL
               AND to_regclass('flow_native_v1.history_open') IS NOT NULL
               AND to_regclass('flow_native_v1.history_pending') IS NOT NULL
               AND to_regclass('flow_native_v1.history_members') IS NOT NULL
               AND to_regclass('flow_native_v1.daily_schedule_registration') IS NOT NULL
               AND to_regclass('flow_native_v1.daily_schedule_admission') IS NOT NULL
               AND to_regclass('flow_native_v1.capture_source') IS NOT NULL
               AND to_regclass('flow_native_v1.source_capture') IS NOT NULL
               AND to_regclass('flow_native_v1.consumed_input') IS NOT NULL
               AND to_regclass('flow_native_v1.ordered_capture_scope') IS NOT NULL
               AND EXISTS (SELECT 1 FROM pg_catalog.pg_constraint
                 WHERE conrelid = to_regclass('flow_native_v1.ordered_capture_scope')
                   AND conname = 'ordered_capture_scope_acceptance_v1' AND contype = 'c' AND convalidated)
               AND to_regclass('flow_native_v1.ordered_capture_recipe') IS NOT NULL
               AND to_regclass('flow_native_v1.retention_gap') IS NOT NULL
               AND to_regclass('flow_native_v1.write_anchor') IS NOT NULL
               AND to_regclass('flow_native_v1.declared_write') IS NOT NULL
               AND to_regclass('flow_native_v1.write_reservation') IS NOT NULL
               AND to_regclass('flow_native_v1.write_reservation_unreleased') IS NOT NULL
               AND to_regclass('flow_native_v1.write_exclusion_release') IS NOT NULL
               AND EXISTS (SELECT 1 FROM pg_catalog.pg_constraint
                 WHERE conrelid = to_regclass('flow_native_v1.write_exclusion_release')
                   AND conname = 'write_exclusion_release_kind_v2' AND contype = 'c' AND convalidated)
               AND to_regclass('flow_native_v1.consumption_reconciliation') IS NOT NULL
               AND to_regclass('flow_native_v1.protected_key') IS NOT NULL
               AND to_regclass('flow_native_v1.once_guard') IS NOT NULL
               AND to_regclass('flow_native_v1.once_recovery') IS NOT NULL
               AND to_regclass('flow_native_v1.once_recovery_use') IS NOT NULL
               AND to_regclass('flow_native_v1.once_reconciliation') IS NOT NULL
               AND to_regclass('flow_native_v1.invocation_gated_once_ready') IS NOT NULL
               AND to_regclass('flow_native_v1.dispatch_gate_seal') IS NOT NULL
               AND to_regclass('flow_native_v1.non_start_eligibility') IS NOT NULL
               AND to_regclass('flow_native_v1.non_start_use') IS NOT NULL
               AND to_regclass('flow_native_v1.deliberate_repeat') IS NOT NULL
               AND to_regclass('flow_native_v1.deliberate_repeat_use') IS NOT NULL
               AND to_regclass('flow_native_v1.held_resolution') IS NOT NULL
               AND EXISTS (SELECT 1 FROM pg_catalog.pg_constraint
                 WHERE conrelid = to_regclass('flow_native_v1.worker_checkpoint')
                   AND conname = 'worker_checkpoint_ref_v1' AND contype = 'c' AND convalidated)
               AND EXISTS (SELECT 1 FROM pg_catalog.pg_constraint
                 WHERE conrelid = to_regclass('flow_native_v1.ordinary_deferral')
                   AND conname = 'ordinary_deferral_v1' AND contype = 'c' AND convalidated)
               AND to_regclass('flow_native_v1.invocation_checkpoint_root') IS NOT NULL
               AND EXISTS (SELECT 1 FROM pg_catalog.pg_attribute
                 WHERE attrelid = to_regclass('flow_native_v1.dispatch_gate_seal')
                   AND attname = 'original_hold_reason' AND NOT attisdropped)
               AND EXISTS (
                 SELECT 1 FROM pg_catalog.pg_attribute
                 WHERE attrelid = to_regclass('flow_native_v1.acceptance')
                   AND attname = 'captured' AND NOT attisdropped)
               AND 6 = (SELECT count(*) FROM pg_catalog.pg_attribute
                 WHERE attrelid = to_regclass('flow_native_v1.acceptance')
                   AND attname IN ('bundle', 'bundled', 'consumption', 'reconciled', 'named_bundle', 'cutoff_accepted_at_ms') AND NOT attisdropped)
               AND EXISTS (
                 SELECT 1 FROM pg_catalog.pg_constraint
                 WHERE conrelid = to_regclass('flow_native_v1.acceptance')
                   AND conname = 'acceptance_bundle_v5' AND contype = 'c')
               AND 3 = (SELECT count(*) FROM pg_catalog.pg_attribute
                 WHERE attrelid = to_regclass('flow_native_v1.attempt')
                   AND attname IN ('dispatch_gate', 'retry_recorded_ms', 'retry_eligible_ms') AND NOT attisdropped)
               AND EXISTS (SELECT 1 FROM pg_catalog.pg_constraint
                 WHERE conrelid = to_regclass('flow_native_v1.attempt')
                   AND conname = 'attempt_ordinary_retry' AND contype = 'c')
               AND EXISTS (SELECT 1 FROM pg_catalog.pg_constraint
                 WHERE conrelid = to_regclass('flow_native_v1.attempt')
                   AND conname = 'attempt_state_v3' AND contype = 'c' AND convalidated)
               AND EXISTS (SELECT 1 FROM pg_catalog.pg_constraint
                 WHERE conrelid = to_regclass('flow_native_v1.attempt')
                   AND conname = 'attempt_preview_completion_v2' AND contype = 'c' AND convalidated)
               AND EXISTS (SELECT 1 FROM pg_catalog.pg_constraint
                 WHERE conrelid = to_regclass('flow_native_v1.plan_approval')
                   AND conname = 'plan_approval_v1' AND contype = 'p')
               AND EXISTS (SELECT 1 FROM pg_catalog.pg_constraint
                 WHERE conrelid = to_regclass('flow_native_v1.plan_revocation')
                   AND conname = 'plan_revocation_v1' AND contype = 'p')
               AND 16 = (SELECT count(*) FROM pg_catalog.pg_attribute
                 WHERE attrelid = to_regclass('flow_native_v1.invocation')
                   AND attname IN ('predecessors', 'scope_count', 'required_outputs', 'capture_contract', 'consumption_contract', 'protected_binding', 'protected_consumption', 'gated_dispatch', 'once_only', 'ordinary_retry_delay_ms', 'ordinary_retry_max', 'ordinary_retry_exponential', 'named_only', 'named_returns', 'deadline_at_ms', 'checkpoint_v1') AND NOT attisdropped)
               AND 6 = (SELECT count(*) FROM pg_catalog.pg_constraint
                 WHERE conrelid = to_regclass('flow_native_v1.invocation')
                   AND conname IN ('invocation_state_v4', 'invocation_protected_consumption', 'invocation_dispatch_route_v2', 'invocation_ordinary_retry', 'invocation_absolute_cutoff_v2', 'invocation_checkpoint_placement_v4') AND contype = 'c' AND convalidated)",
            &[],
        )?
        .get(0);
    if !current {
        return Err(Error::UnsupportedFormat);
    }
    check_format_triggers(tx)?;
    tx.record_verified(Verified::Format);
    Ok(())
}

/// Strict catalog identity for the format marker and receipt triggers.
/// Both callers set the same pg_catalog-only search path for deparsing. Compare
/// the bodies to the setup DDL, not to catalog names or function OIDs alone.
fn check_format_triggers(tx: &mut impl TransactionSql) -> Result<(), Error> {
    // One statement checks every required trigger: one row per array index.
    const CHECK: &str = "SELECT count(*) = $7 AND coalesce(bool_and(EXISTS (
        SELECT 1 FROM pg_catalog.pg_trigger t
        JOIN pg_catalog.pg_proc p ON p.oid = t.tgfoid
        WHERE t.tgrelid = to_regclass(r.relation) AND t.tgname = r.name
          AND t.tgfoid = to_regprocedure(r.procedure) AND NOT t.tgisinternal
          AND (t.tgenabled = 'A' OR (r.name NOT IN ('protect_invocation_loss_policy','protect_named_placement','protect_preview_terminal_rule','keep_preview_completion','protect_plan_approval','protect_plan_revocation','record_invocation_submitted','record_attempt_claimed','record_attempt_renewed','record_attempt_ended')
              AND t.tgenabled = 'O' AND current_setting('session_replication_role') <> 'replica'))
          AND t.tgtype = r.events AND t.tgconstraint = 0 AND NOT t.tgdeferrable AND NOT t.tginitdeferred
          AND t.tgnargs = 0 AND octet_length(t.tgargs) = 0 AND t.tgattr::text = ''
          AND t.tgoldtable IS NULL AND t.tgnewtable IS NULL
          AND p.prokind = 'f' AND p.pronargs = 0 AND p.prorettype = 'pg_catalog.trigger'::regtype
          AND NOT p.prosecdef AND NOT p.proisstrict AND NOT p.proretset AND p.provolatile = 'v'
          AND p.prolang = (SELECT oid FROM pg_catalog.pg_language WHERE lanname = 'plpgsql')
          AND p.proconfig = ARRAY['search_path=pg_catalog']
          AND CASE WHEN octet_length(p.prosrc) = octet_length(r.body)
              THEN p.prosrc COLLATE \"C\" = r.body ELSE false END
          AND CASE WHEN coalesce(octet_length(t.tgqual::text),0) <= 2048 AND octet_length(t.tgargs) = 0
              THEN pg_catalog.pg_get_triggerdef(t.oid, false) COLLATE \"C\" = r.definition ELSE false END
    )), false)
    FROM unnest($1::text[], $2::text[], $3::int2[], $4::text[], $5::text[], $6::text[])
        AS r(name, procedure, events, body, definition, relation)";
    const REQUIRED: [(&str, &str, i16, &str, &str, &str); 16] = [
        (
            "protect_plan_approval",
            "flow_native_v1.protect_plan_approval()",
            58,
            "CREATE TRIGGER protect_plan_approval BEFORE DELETE OR UPDATE OR TRUNCATE ON flow_native_v1.plan_approval FOR EACH STATEMENT EXECUTE FUNCTION flow_native_v1.protect_plan_approval()",
            include_str!("task_v1.sql"),
            "flow_native_v1.plan_approval",
        ),
        (
            "protect_plan_revocation",
            "flow_native_v1.protect_plan_approval()",
            58,
            "CREATE TRIGGER protect_plan_revocation BEFORE DELETE OR UPDATE OR TRUNCATE ON flow_native_v1.plan_revocation FOR EACH STATEMENT EXECUTE FUNCTION flow_native_v1.protect_plan_approval()",
            include_str!("task_v1.sql"),
            "flow_native_v1.plan_revocation",
        ),
        (
            "keep_preview_completion",
            "flow_native_v1.keep_preview_completion()",
            17,
            "CREATE TRIGGER keep_preview_completion AFTER UPDATE ON flow_native_v1.attempt FOR EACH ROW WHEN (((old.preview_completion IS NOT NULL) AND (old.preview_completion IS DISTINCT FROM new.preview_completion))) EXECUTE FUNCTION flow_native_v1.keep_preview_completion()",
            include_str!("task_v1.sql"),
            "flow_native_v1.attempt",
        ),
        (
            "protect_preview_terminal_rule",
            "flow_native_v1.protect_preview_terminal_rule()",
            62,
            "CREATE TRIGGER protect_preview_terminal_rule BEFORE INSERT OR DELETE OR UPDATE OR TRUNCATE ON flow_native_v1.preview_all_done FOR EACH STATEMENT EXECUTE FUNCTION flow_native_v1.protect_preview_terminal_rule()",
            include_str!("task_v1.sql"),
            "flow_native_v1.preview_all_done",
        ),
        (
            "protect_named_placement",
            "flow_native_v1.protect_named_placement()",
            23,
            "CREATE TRIGGER protect_named_placement BEFORE INSERT OR UPDATE ON flow_native_v1.invocation FOR EACH ROW EXECUTE FUNCTION flow_native_v1.protect_named_placement()",
            include_str!("task_v1.sql"),
            "flow_native_v1.invocation",
        ),
        (
            "protect_invocation_loss_policy",
            "flow_native_v1.protect_invocation_loss_policy()",
            17,
            "CREATE TRIGGER protect_invocation_loss_policy AFTER UPDATE ON flow_native_v1.invocation FOR EACH ROW WHEN ((old.retry_safe IS DISTINCT FROM new.retry_safe)) EXECUTE FUNCTION flow_native_v1.protect_invocation_loss_policy()",
            include_str!("task_v1.sql"),
            "flow_native_v1.invocation",
        ),
        (
            "close_object_graph_shared_ordered_v1",
            "flow_native_v1.close_object_graph()",
            6,
            "CREATE TRIGGER close_object_graph_shared_ordered_v1 BEFORE INSERT ON flow_native_v1.invocation FOR EACH STATEMENT EXECUTE FUNCTION flow_native_v1.close_object_graph()",
            include_str!("ordinary_object.sql"),
            "flow_native_v1.invocation",
        ),
        (
            "acceptance_named_bundle",
            "flow_native_v1.require_named_bundle()",
            7,
            "CREATE TRIGGER acceptance_named_bundle BEFORE INSERT ON flow_native_v1.acceptance FOR EACH ROW WHEN (new.succeeded) EXECUTE FUNCTION flow_native_v1.require_named_bundle()",
            include_str!("task_v1.sql"),
            "flow_native_v1.acceptance",
        ),
        (
            "accepted_outbox",
            "flow_native_v1.enqueue_outcome()",
            5,
            "CREATE TRIGGER accepted_outbox AFTER INSERT ON flow_native_v1.acceptance FOR EACH ROW EXECUTE FUNCTION flow_native_v1.enqueue_outcome()",
            include_str!("outbox.sql"),
            "flow_native_v1.acceptance",
        ),
        (
            "protect_checkpoint_bytes",
            "flow_native_v1.protect_ordinary_deferral()",
            58,
            "CREATE TRIGGER protect_checkpoint_bytes BEFORE DELETE OR UPDATE OR TRUNCATE ON flow_native_v1.ordinary_deferral FOR EACH STATEMENT EXECUTE FUNCTION flow_native_v1.protect_ordinary_deferral()",
            include_str!("ordinary_deferral.sql"),
            "flow_native_v1.ordinary_deferral",
        ),
        (
            "protect_ended_deferral",
            "flow_native_v1.protect_ordinary_deferral()",
            27,
            "CREATE TRIGGER protect_ended_deferral BEFORE DELETE OR UPDATE ON flow_native_v1.attempt FOR EACH ROW WHEN ((old.state = 'deferred'::text)) EXECUTE FUNCTION flow_native_v1.protect_ordinary_deferral()",
            include_str!("ordinary_deferral.sql"),
            "flow_native_v1.attempt",
        ),
        (
            "protect_checkpoint_root",
            "flow_native_v1.protect_ordinary_deferral()",
            19,
            "CREATE TRIGGER protect_checkpoint_root BEFORE UPDATE ON flow_native_v1.invocation FOR EACH ROW WHEN ((old.checkpoint_v1 IS DISTINCT FROM new.checkpoint_v1)) EXECUTE FUNCTION flow_native_v1.protect_ordinary_deferral()",
            include_str!("ordinary_deferral.sql"),
            "flow_native_v1.invocation",
        ),
        (
            "record_invocation_submitted",
            "flow_native_v1.record_invocation_submitted()",
            5,
            "CREATE TRIGGER record_invocation_submitted AFTER INSERT ON flow_native_v1.invocation FOR EACH ROW EXECUTE FUNCTION flow_native_v1.record_invocation_submitted()",
            include_str!("attempt_lifecycle.sql"),
            "flow_native_v1.invocation",
        ),
        (
            "record_attempt_claimed",
            "flow_native_v1.record_attempt_claimed()",
            5,
            "CREATE TRIGGER record_attempt_claimed AFTER INSERT ON flow_native_v1.attempt FOR EACH ROW EXECUTE FUNCTION flow_native_v1.record_attempt_claimed()",
            include_str!("attempt_lifecycle.sql"),
            "flow_native_v1.attempt",
        ),
        (
            "record_attempt_renewed",
            "flow_native_v1.record_attempt_renewed()",
            17,
            "CREATE TRIGGER record_attempt_renewed AFTER UPDATE ON flow_native_v1.attempt FOR EACH ROW WHEN (((old.state = 'active'::text) AND (new.state = 'active'::text) AND (new.deadline_ms > old.deadline_ms))) EXECUTE FUNCTION flow_native_v1.record_attempt_renewed()",
            include_str!("attempt_lifecycle.sql"),
            "flow_native_v1.attempt",
        ),
        (
            "record_attempt_ended",
            "flow_native_v1.record_attempt_ended()",
            17,
            "CREATE TRIGGER record_attempt_ended AFTER UPDATE ON flow_native_v1.attempt FOR EACH ROW WHEN (((old.state = 'active'::text) AND (new.state <> 'active'::text))) EXECUTE FUNCTION flow_native_v1.record_attempt_ended()",
            include_str!("attempt_lifecycle.sql"),
            "flow_native_v1.attempt",
        ),
    ];
    let mut columns = (vec![], vec![], vec![], vec![], vec![], vec![]);
    for (name, procedure, events, definition, ddl, relation) in REQUIRED {
        let body = ddl
            .split_once(procedure)
            .and_then(|(_, tail)| tail.split_once("AS $$"))
            .and_then(|(_, tail)| tail.split_once("$$;"))
            .map(|(body, _)| body)
            .ok_or(Error::Invariant)?;
        columns.0.push(name);
        columns.1.push(procedure);
        columns.2.push(events);
        columns.3.push(body);
        columns.4.push(definition);
        columns.5.push(relation);
    }
    let required = i64::try_from(REQUIRED.len()).map_err(|_| Error::Invariant)?;
    let (names, procedures, events, bodies, definitions, relations) = columns;
    if !tx
        .query_one(
            CHECK,
            &[
                &names,
                &procedures,
                &events,
                &bodies,
                &definitions,
                &relations,
                &required,
            ],
        )?
        .try_get::<_, bool>(0)?
    {
        return Err(Error::UnsupportedFormat);
    }
    Ok(())
}

const WRITE_SETTINGS: &str =
    "SET LOCAL search_path TO pg_catalog; SET LOCAL synchronous_commit TO on";
const READ_SETTINGS: &str = "SET LOCAL search_path TO pg_catalog";

fn transaction(client: &mut Client) -> Result<Transaction<'_>, Error> {
    let mut tx = client
        .build_transaction()
        .isolation_level(IsolationLevel::ReadCommitted)
        .start()?;
    tx.batch_execute(WRITE_SETTINGS)?;
    Ok(tx)
}

fn read_transaction(client: &mut Client) -> Result<Transaction<'_>, Error> {
    // Verify identity and data from the same snapshot without taking a
    // deployment row lock or requiring a writable connection.
    let mut tx = client
        .build_transaction()
        .isolation_level(IsolationLevel::RepeatableRead)
        .read_only(true)
        .start()?;
    tx.batch_execute(READ_SETTINGS)?;
    Ok(tx)
}

fn validate(valid: bool) -> Result<(), Error> {
    if valid {
        Ok(())
    } else {
        Err(Rejection::Invalid.into())
    }
}

fn valid_deployment(deployment: &Deployment) -> bool {
    valid_key(&deployment.namespace) && valid_key(&deployment.incarnation)
}

fn valid_fence(fence: &Fence) -> bool {
    valid_deployment(&fence.deployment)
        && fence.invocation.is_valid()
        && valid_key(&fence.worker_incarnation)
        && valid_key(&fence.attempt)
        && fence.epoch > 0
}

fn params(id: &InvocationId) -> [&(dyn ToSql + Sync); 3] {
    [&id.run, &id.revision, &id.task]
}

fn clock_ms(tx: &mut impl TransactionSql) -> Result<i64, Error> {
    Ok(tx
        .query_one(
            "SELECT floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint",
            &[],
        )?
        .get(0))
}

struct LockedInvocation {
    invocation: Invocation,
    state: String,
    epoch: i64,
    placement: Option<Vec<u8>>,
    predecessors: Vec<String>,
    protected: bool,
    gated_dispatch: bool,
    once_only: bool,
    retry: Option<RetryPolicy>,
    ordinary: bool,
    deadline_at_ms: Option<i64>,
    checkpoint_v1: bool,
    all_done: Option<bool>,
}

impl LockedInvocation {
    fn matches_submission(&self, expected: PreviewSubmission<'_>) -> bool {
        &self.invocation == expected.invocation
            && self.predecessors == expected.predecessors
            && self.retry == expected.retry
    }
}

fn cap_lease(lease_until_ms: i64, cutoff: Option<i64>) -> i64 {
    cutoff.map_or(lease_until_ms, |cutoff| lease_until_ms.min(cutoff))
}

fn lock_invocation(
    tx: &mut impl TransactionSql,
    id: &InvocationId,
) -> Result<Option<LockedInvocation>, Error> {
    read_invocation(tx, id, true)
}

fn read_invocation(
    tx: &mut impl TransactionSql,
    id: &InvocationId,
    lock: bool,
) -> Result<Option<LockedInvocation>, Error> {
    // Claim reads the control pin with the locked invocation. Generic passive
    // invocation lookups do not need access to the preview control relation.
    let (control, lock_clause) = if lock {
        (
            "EXISTS (SELECT 1 FROM flow_native_v1.preview_all_done j
                     WHERE (j.run, j.revision, j.task) = (i.run, i.revision, i.task))",
            " FOR UPDATE",
        )
    } else {
        ("NULL::boolean", "")
    };
    let row = tx.query_opt(
        &format!("SELECT definition, inputs, output_contract, retry_safe, state, epoch, placement, predecessors,
                protected_binding IS NOT NULL, gated_dispatch, once_only, ordinary_retry_delay_ms,
                ordinary_retry_max, ordinary_retry_exponential,
                (NOT retry_safe OR checkpoint_v1) AND scope_count = 0 AND protected_binding IS NULL
                AND required_outputs IS NULL AND capture_contract IS NULL AND consumption_contract IS NULL
                AND protected_consumption IS NULL AND NOT gated_dispatch AND NOT once_only,
                deadline_at_ms, checkpoint_v1, {control}
         FROM flow_native_v1.invocation i WHERE (run, revision, task) = ($1, $2, $3){lock_clause}"),
        &params(id),
    )?;
    row.map(|row| {
        Ok(LockedInvocation {
            invocation: Invocation {
                id: id.clone(),
                definition: row.get(0),
                inputs: row.get(1),
                output_contract: row.get(2),
                loss_policy: if row.get(3) {
                    LossPolicy::RetrySafe
                } else {
                    LossPolicy::Hold
                },
            },
            state: row.get(4),
            epoch: row.get(5),
            placement: row.get(6),
            predecessors: row.get(7),
            protected: row.get(8),
            gated_dispatch: row.get(9),
            once_only: row.get(10),
            retry: ordinary_retry::decode_policy(
                row.try_get(11)?,
                row.try_get(12)?,
                row.try_get(13)?,
            )?,
            ordinary: row.try_get(14)?,
            deadline_at_ms: row.try_get(15)?,
            checkpoint_v1: row.try_get(16)?,
            all_done: row.try_get(17)?,
        })
    })
    .transpose()
}

struct LockedAttempt {
    id: String,
    worker: String,
    deadline: i64,
    deployment: String,
    preview_completion: Option<Vec<u8>>,
}

fn lock_attempt(
    tx: &mut impl TransactionSql,
    invocation: &LockedInvocation,
) -> Result<LockedAttempt, Error> {
    let [run, rev, task] = params(&invocation.invocation.id);
    let row = tx
        .query_opt(
            "SELECT a.id, a.worker, a.deadline_ms, w.deployment, a.preview_completion
             FROM flow_native_v1.attempt a JOIN flow_native_v1.worker w ON w.incarnation = a.worker
             WHERE (a.run, a.revision, a.task, a.epoch) = ($1, $2, $3, $4) AND a.state = 'active'
             FOR UPDATE OF a",
            &[run, rev, task, &invocation.epoch],
        )?
        .ok_or(Error::Invariant)?;
    Ok(LockedAttempt {
        id: row.get(0),
        worker: row.get(1),
        deadline: row.get(2),
        deployment: row.get(3),
        preview_completion: row.try_get(4)?,
    })
}

fn active_fence(
    tx: &mut impl TransactionSql,
    invocation: Option<&LockedInvocation>,
    fence: &Fence,
) -> Result<(LockedAttempt, i64), Error> {
    let invocation = invocation
        .filter(|inv| inv.state == "active" && inv.epoch == fence.epoch)
        .ok_or(Rejection::Stale)?;
    let attempt = lock_attempt(tx, invocation)?;
    let now = clock_ms(tx)?;
    let deadline = cap_lease(attempt.deadline, invocation.deadline_at_ms);
    if attempt.id != fence.attempt
        || attempt.worker != fence.worker_incarnation
        || attempt.deployment != fence.deployment.incarnation
        || now >= deadline
    {
        return Err(Rejection::Stale.into());
    }
    if deadline != attempt.deadline {
        return Err(Error::Invariant);
    }
    Ok((attempt, now))
}

fn end_attempt(
    tx: &mut impl TransactionSql,
    id: &InvocationId,
    attempt: &str,
    attempt_state: &str,
    invocation_state: &str,
) -> Result<(), Error> {
    tx.execute(
        "UPDATE flow_native_v1.attempt SET state = $2 WHERE id = $1",
        &[&attempt, &attempt_state],
    )?;
    set_invocation_state(tx, id, invocation_state)
}

fn set_invocation_state(
    tx: &mut impl TransactionSql,
    id: &InvocationId,
    state: &str,
) -> Result<(), Error> {
    let [run, rev, task] = params(id);
    tx.execute("UPDATE flow_native_v1.invocation SET state = $4 WHERE (run, revision, task) = ($1, $2, $3)",
               &[run, rev, task, &state])?;
    Ok(())
}

const LOOKUP: &str = "SELECT ac.run, ac.revision, ac.task, a.worker, a.id, a.epoch,
                              w.deployment, ac.commit_id, ac.succeeded, ac.outcome, ac.captured, ac.bundle, ac.consumption, ac.reconciled, ac.named_bundle,
       (CASE WHEN i.deadline_at_ms IS NULL THEN ac.cutoff_accepted_at_ms IS NULL
          ELSE ac.cutoff_accepted_at_ms > 0 AND ac.cutoff_accepted_at_ms < a.deadline_ms
               AND a.deadline_ms <= i.deadline_at_ms END) IS TRUE AS cutoff_valid,
       a.preview_completion
    FROM flow_native_v1.acceptance ac
    JOIN flow_native_v1.attempt a ON ac.attempt = a.id
    JOIN flow_native_v1.invocation i ON (ac.run, ac.revision, ac.task) = (i.run, i.revision, i.task)
    JOIN flow_native_v1.worker w ON a.worker = w.incarnation
    WHERE ac.commit_id = $1";

fn invocation_id(row: &Row) -> InvocationId {
    InvocationId {
        run: row.get(0),
        revision: row.get(1),
        task: row.get(2),
    }
}

fn invocation_ids(rows: Vec<Row>) -> Result<Vec<InvocationId>, Error> {
    rows.iter()
        .map(|row| {
            let id = invocation_id(row);
            if !id.is_valid() {
                return Err(Error::Invariant);
            }
            Ok(id)
        })
        .collect()
}

fn receipt(row: Row, namespace: &str) -> Receipt {
    Receipt {
        completion: Completion {
            fence: Fence {
                deployment: Deployment {
                    namespace: namespace.to_owned(),
                    incarnation: row.get(6),
                },
                invocation: invocation_id(&row),
                worker_incarnation: row.get(3),
                attempt: row.get(4),
                epoch: row.get(5),
            },
            commit: row.get(7),
            status: if row.get(8) {
                OutcomeStatus::Succeeded
            } else {
                OutcomeStatus::Failed
            },
            outcome: row.get(9),
        },
    }
}

/// Allocate a fresh incarnation. A launcher-measured runtime observation and
/// the host identity are bound to it in the same insert and can never be
/// added or replaced later.
fn register_worker_in(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    worker: &str,
    runtime: Option<&flow_core::worker_policy::RuntimeObservation>,
    host: &flow_model::native_lifecycle::WorkerHost,
) -> Result<String, Error> {
    let runtime = runtime.map(|observed| observed.encode()).transpose()?;
    lifecycle::register(tx, deployment, worker, runtime, host)
}

impl TaskCommands for PostgresTasks {
    type Error = Error;

    fn deployment(&self) -> &Deployment {
        &self.deployment
    }

    fn register_worker(&mut self, worker: &str) -> Result<String, Error> {
        validate(valid_key(worker))?;
        let host = flow_model::native_lifecycle::WorkerHost::detect();
        self.command(|tx| register_worker_in(tx, &self.deployment, worker, None, &host))
    }

    fn submit(&mut self, invocation: &Invocation) -> Result<(), Error> {
        self.submit_bound(invocation, None, &[], None, None, None)
    }

    fn ready(&self, after: Option<&InvocationId>, limit: u32) -> Result<ReadyPage, Error> {
        self.scan_ready(include_str!("ready.sql"), after, limit, false)
    }

    fn expired(&self, limit: u32) -> Result<Vec<InvocationId>, Error> {
        validate((1..=MAX_DISCOVERY_PAGE).contains(&limit))?;
        self.inspect(|tx| expired_in(tx, limit))
    }

    fn claim(
        &mut self,
        id: &InvocationId,
        worker_incarnation: &str,
        lease_ms: u32,
    ) -> Result<Option<Admission>, Error> {
        self.claim_inner(
            id,
            worker_incarnation,
            lease_ms,
            protected::ClaimRoute::Ordinary,
        )
    }

    fn renew(&mut self, fence: &Fence, lease_ms: u32) -> Result<i64, Error> {
        renewal::validate_request(fence, lease_ms)?;
        self.command(|tx| renewal::decide(tx, &self.deployment, fence, lease_ms))
    }

    fn recover_expired(&mut self, id: &InvocationId) -> Result<Recovery, Error> {
        validate(id.is_valid())?;
        if id.run == preview_materialization::RUN {
            return Err(Rejection::Conflict.into());
        }
        self.command(|tx| recover_expired_in(tx, &self.deployment, id))
    }

    fn cancel(&mut self, id: &InvocationId) -> Result<Cancellation, Error> {
        validate(id.is_valid())?;
        self.command(|tx| {
            let preview_head = if id.run == preview_materialization::RUN {
                Some(placement::lock_head_state(tx, false)?)
            } else {
                None
            };
            let Some(invocation) = lock_invocation(tx, id)? else {
                return Ok(Cancellation::NotFound);
            };
            if let Some(head) = preview_head
                && preview_materialization::verify_route(tx, &self.deployment, id, &head)?
                    == preview_materialization::Role::MixedProducer
            {
                return Err(Rejection::Conflict.into());
            }
            cancel_locked(tx, &self.deployment, &invocation)
        })
    }

    fn complete(&mut self, completion: &Completion) -> Result<Receipt, Error> {
        self.complete_inner(completion, None, None)
    }

    fn lookup(&self, commit: &str) -> Result<Option<Receipt>, Error> {
        validate(valid_key(commit))?;
        self.inspect(|tx| lookup_receipt(tx, commit, &self.deployment.namespace))
    }
}

fn recover_expired_in(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    id: &InvocationId,
) -> Result<Recovery, Error> {
    let Some(invocation) = lock_invocation(tx, id)? else {
        return Ok(Recovery::NotExpired);
    };
    ordinary_deferral::validate_dispatch(tx, deployment, &invocation)?;
    match invocation.state.as_str() {
        "held" | "cancel_held" => {
            return Ok(if hold::exclusion_released(tx, id)? {
                Recovery::ExclusionReleased
            } else {
                Recovery::Held
            });
        }
        "active" => (),
        _ => return Ok(Recovery::NotExpired),
    }
    let attempt = lock_attempt(tx, &invocation)?;
    if clock_ms(tx)? < cap_lease(attempt.deadline, invocation.deadline_at_ms) {
        return Ok(Recovery::NotExpired);
    }
    // A retry-safe checkpoint root re-enters only from its committed
    // checkpoint: a lost first segment or last permitted epoch stays held.
    let policy = if invocation.checkpoint_v1 {
        ordinary_deferral::expiry_policy(&invocation)
    } else {
        invocation.invocation.loss_policy
    };
    let (state, attempt_state, recovery) = match policy {
        LossPolicy::RetrySafe if attempt.preview_completion.is_none() => {
            ("ready", "expired", Recovery::Ready)
        }
        LossPolicy::RetrySafe | LossPolicy::Hold => ("held", "held", Recovery::Held),
    };
    end_attempt(tx, id, &attempt.id, attempt_state, state)?;
    Ok(recovery)
}

fn lookup_receipt(
    tx: &mut impl TransactionSql,
    commit: &str,
    namespace: &str,
) -> Result<Option<Receipt>, Error> {
    let Some(row) = tx.query_opt(LOOKUP, &[&commit])? else {
        return Ok(None);
    };
    named_returns::validate_accepted(tx, &row, namespace)?;
    Ok(Some(receipt(row, namespace)))
}

fn cancel_locked(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
    invocation: &LockedInvocation,
) -> Result<Cancellation, Error> {
    let id = &invocation.invocation.id;
    ordinary_deferral::validate_dispatch(tx, deployment, invocation)?;
    if matches!(invocation.state.as_str(), "held" | "cancel_held")
        && hold::exclusion_released(tx, id)?
    {
        return Ok(Cancellation::ExclusionReleased);
    }
    match invocation.state.as_str() {
        "complete" => Ok(Cancellation::AlreadyAccepted),
        "cancelled" => Ok(Cancellation::CancelledBeforeDispatch),
        "cancel_held" => Ok(Cancellation::HeldForRecovery),
        "deferral_waiting" | "ready" if invocation.epoch == 0 || invocation.checkpoint_v1 => {
            set_invocation_state(tx, id, "cancelled")?;
            Ok(Cancellation::CancelledBeforeDispatch)
        }
        "active" => {
            // Fence the current dispatch even if its lease has elapsed.
            // Keep its identity and never turn cancellation into repeat permission.
            let attempt = lock_attempt(tx, invocation)?;
            end_attempt(tx, id, &attempt.id, "held", "cancel_held")?;
            Ok(Cancellation::HeldForRecovery)
        }
        "held" | "ready" | "retry_waiting" => {
            // The preceding transition ended this attempt; retain its history.
            set_invocation_state(tx, id, "cancel_held")?;
            Ok(Cancellation::HeldForRecovery)
        }
        _ => Err(Error::Invariant),
    }
}
