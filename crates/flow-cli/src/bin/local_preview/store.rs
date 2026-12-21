use super::{Error, Result};
use flow_core::worker_policy::prebound::{PolicySnapshot, TaskPlacement};
use flow_model::{
    native_task::{
        Cancellation, Completion, Deployment, Fence, InvocationId, Receipt, Rejection,
        RunCancellation, TaskCommands,
    },
    ordinary_object::{AttemptFailure, ObjectPlan},
    preview_submission::{PreviewBudgets, PreviewSubmission, TerminalRules},
    result_bundle::{NamedReturnContract, ResultBundle},
};
use flow_store::{
    native_artifacts::LocalArtifacts,
    native_task::{
        CommandError, LocalNamedAttempt, LocalNamedConsumer, LocalNamedInput,
        RetainedPlacementDiscovery, RetainedPlacementExplanation, SqliteTaskStore,
        local_preview::{
            MAX_ARTIFACT_BYTES, NAMESPACE, OrdinaryInputBindings, PreviewEnvironment, PreviewRerun,
            TaskSnapshot,
        },
    },
};

use flow_model::native_task::Invocation;

pub(super) type NamedDependencies<'a> = [(&'a Invocation, &'a LocalNamedInput)];
use flow_store_postgres::{PostgresTasks, transport::Endpoint};
use postgres::{
    Client, Config, NoTls,
    config::{Host, SslMode, SslNegotiation},
};
use std::{
    collections::{BTreeMap, BTreeSet},
    env, fs, io,
    os::unix::ffi::OsStrExt,
    path::{Path, PathBuf},
    sync::{Arc, mpsc},
    thread,
    time::{Duration, Instant},
};

// Ordinary preview operations not already on the native task command port.
pub(super) trait PreviewStore: TaskCommands {
    const ORDINARY_RENEWAL: bool;

    fn retains_exact_completion(
        &self,
        _completion: &Completion,
        _bundle: Option<&ResultBundle>,
    ) -> bool {
        false
    }

    fn sqlite(&self) -> Result<&SqliteTaskStore> {
        Err(Error::Contract)
    }
    /// Record the plan's configured budgets once, before any claim.
    fn record_budgets(&mut self, revision: &str, budgets: PreviewBudgets) -> Result<()>;

    /// Bound one renewal exchange of a SQLite control connection by the
    /// plan's exchange budget. Other backends bound their own exchanges.
    fn bound_exchange(&self, budgets: PreviewBudgets) -> Result<()> {
        match self.sqlite() {
            Ok(store) => {
                Ok(store.set_wait_bound(Duration::from_millis(u64::from(budgets.exchange_ms)))?)
            }
            Err(_) => Ok(()),
        }
    }
    fn sqlite_mut(&mut self) -> Result<&mut SqliteTaskStore> {
        Err(Error::Contract)
    }
    fn submit_stock_named_dependencies(
        &mut self,
        producer: &Invocation,
        contract: &NamedReturnContract,
        dependencies: &NamedDependencies<'_>,
    ) -> Result<()>;
    fn verify_stock_named_dependencies(
        &self,
        producer: &Invocation,
        contract: &NamedReturnContract,
        dependencies: &NamedDependencies<'_>,
    ) -> Result<Vec<TaskSnapshot>>;
    fn configure_local_named_placement(
        &mut self,
        tasks: &[PreviewSubmission<'_>],
        bindings: &BTreeMap<String, TaskPlacement>,
        expected: Option<i64>,
        snapshot: &PolicySnapshot,
        named: flow_store::native_task::NamedSubmission<'_>,
    ) -> Result<(i64, BTreeMap<String, String>)>;
    fn claim_stock_named_producer(
        &mut self,
        invocation: &Invocation,
        contract: &NamedReturnContract,
        worker: &str,
        lease: u32,
    ) -> Result<Option<LocalNamedAttempt>>;
    fn claim_stock_named_consumer(
        &mut self,
        invocation: &Invocation,
        input: &LocalNamedInput,
        worker: &str,
        lease: u32,
    ) -> Result<Option<LocalNamedConsumer>>;
    fn complete_local_named_staged(
        &mut self,
        attempt: &LocalNamedAttempt,
        cas: &LocalArtifacts,
        deadline: Instant,
    ) -> Result<Receipt>;
    fn fail_local_named_attempt(
        &mut self,
        attempt: &LocalNamedAttempt,
        failure: Option<AttemptFailure>,
    ) -> Result<Receipt>;
    fn retains_local_named_attempt(
        &self,
        attempt: &LocalNamedAttempt,
        expected: &Completion,
    ) -> bool;
    fn complete_local_named_consumer(
        &mut self,
        attempt: &LocalNamedConsumer,
        bundle: Option<&ResultBundle>,
        failure: Option<AttemptFailure>,
    ) -> Result<Receipt>;
    fn retains_local_named_consumer(
        &self,
        attempt: &LocalNamedConsumer,
        bundle: Option<&ResultBundle>,
        failure: Option<AttemptFailure>,
    ) -> bool;
    fn configure_local_preview(
        &mut self,
        tasks: &[PreviewSubmission<'_>],
        bindings: &BTreeMap<String, TaskPlacement>,
        expected: Option<i64>,
        snapshot: &PolicySnapshot,
    ) -> Result<(i64, BTreeMap<String, String>)>;
    fn configure_local_preview_deferral(
        &mut self,
        tasks: &[PreviewSubmission<'_>],
        bindings: &BTreeMap<String, TaskPlacement>,
        expected: Option<i64>,
        snapshot: &PolicySnapshot,
        root: &InvocationId,
    ) -> Result<(i64, BTreeMap<String, String>)>;
    fn verify_local_object_placement(
        &self,
        tasks: &[PreviewSubmission<'_>],
        bindings: &BTreeMap<String, TaskPlacement>,
        expected: i64,
        objects: &ObjectPlan,
    ) -> Result<Vec<TaskSnapshot>>;
    fn configure_local_object_placement(
        &mut self,
        tasks: &[PreviewSubmission<'_>],
        bindings: &BTreeMap<String, TaskPlacement>,
        expected: Option<(i64, &[TaskSnapshot])>,
        snapshot: &PolicySnapshot,
        objects: &ObjectPlan,
        inputs: &OrdinaryInputBindings,
    ) -> Result<(i64, BTreeMap<String, String>)>;
    fn verify_local_object_checkpoint_placement(
        &self,
        tasks: &[PreviewSubmission<'_>],
        bindings: &BTreeMap<String, TaskPlacement>,
        expected: i64,
        objects: &ObjectPlan,
        consumer: &InvocationId,
    ) -> Result<Vec<TaskSnapshot>>;
    fn configure_local_object_checkpoint_placement(
        &mut self,
        tasks: &[PreviewSubmission<'_>],
        bindings: &BTreeMap<String, TaskPlacement>,
        expected: Option<(i64, &[TaskSnapshot])>,
        snapshot: &PolicySnapshot,
        inputs: (&ObjectPlan, &OrdinaryInputBindings, &InvocationId),
    ) -> Result<(i64, BTreeMap<String, String>)>;
    fn local_preview_placement_revision(&self) -> Result<Option<i64>>;
    fn submit_local_preview_plan(
        &mut self,
        tasks: &[PreviewSubmission<'_>],
        environment: Option<&PreviewEnvironment>,
        rules: &TerminalRules,
        deadlines: &BTreeMap<String, i64>,
        objects: Option<&ObjectPlan>,
        inputs: Option<&OrdinaryInputBindings>,
    ) -> Result<()>;
    // Certain object routes also return their verified metadata cut for
    // byte preflight before any worker is registered.
    fn verify_local_preview_plan(
        &self,
        tasks: &[PreviewSubmission<'_>],
        rules: &TerminalRules,
        deadlines: &BTreeMap<String, i64>,
        objects: Option<&ObjectPlan>,
        inputs: Option<&OrdinaryInputBindings>,
    ) -> Result<Option<Vec<TaskSnapshot>>>;
    /// A fresh unconfigured graph with ordinary tasks recording assets.
    fn submit_local_asset_plan(
        &mut self,
        tasks: &[PreviewSubmission<'_>],
        objects: Option<&ObjectPlan>,
        inputs: Option<&OrdinaryInputBindings>,
        assets: &flow_store::native_task::OrdinaryAssetTasks,
    ) -> Result<()>;
    fn verify_local_asset_plan(
        &self,
        tasks: &[PreviewSubmission<'_>],
        objects: Option<&ObjectPlan>,
        inputs: Option<&OrdinaryInputBindings>,
        assets: &flow_store::native_task::OrdinaryAssetTasks,
    ) -> Result<()>;
    fn verify_local_preview_linked_resume(&self, parent_revision: &str) -> Result<PreviewRerun>;
    fn record_preview_retry(&mut self, fence: &Fence) -> Result<bool>;
    fn lookup_bundle(&self, commit: &str) -> Result<Option<ResultBundle>>;
    fn complete_bundle(
        &mut self,
        completion: &Completion,
        bundle: &ResultBundle,
    ) -> Result<Receipt>;
    fn complete_artifact(
        &mut self,
        completion: &Completion,
        bundle: &ResultBundle,
        cas: &LocalArtifacts,
        object_limit: Option<u64>,
        deadline: Instant,
    ) -> Result<Receipt>;
    fn has_work(&self, offline_only: &BTreeSet<String>) -> Result<bool>;
    fn snapshot(&self) -> Result<Vec<TaskSnapshot>>;
    fn register_worker_slot(&mut self, worker: &str, index: usize, count: usize) -> Result<String>;
    fn stage_attempt_report(
        &mut self,
        attempt: &str,
        report: flow_model::native_lifecycle::AttemptReport,
    ) -> Result<()>;
    fn clear_attempt_report(&mut self);
}

macro_rules! impl_preview_store {
    (
        $store:ty, $submit:ident, $verify:ident, $renewal:literal, $object_error:path,
        $verify_placed:ident, $configure_placed:ident $(, $extra:item)*
    ) => {
        impl PreviewStore for $store {
            const ORDINARY_RENEWAL: bool = $renewal;

            $($extra)*

            fn register_worker_slot(&mut self, worker: &str, index: usize, count: usize) -> Result<String> {
                <$store>::register_worker_slot(self, worker, index, count).map_err(Into::into)
            }
            fn stage_attempt_report(
                &mut self,
                attempt: &str,
                report: flow_model::native_lifecycle::AttemptReport,
            ) -> Result<()> {
                <$store>::stage_attempt_report(self, attempt, report).map_err(Into::into)
            }
            fn clear_attempt_report(&mut self) {
                <$store>::clear_attempt_report(self)
            }

            fn submit_stock_named_dependencies(&mut self, producer: &Invocation, contract: &NamedReturnContract, dependencies: &NamedDependencies<'_>) -> Result<()> {
                <$store>::submit_stock_named_dependencies(self, producer, contract, dependencies).map_err(Into::into)
            }
            fn verify_stock_named_dependencies(&self, producer: &Invocation, contract: &NamedReturnContract, dependencies: &NamedDependencies<'_>) -> Result<Vec<TaskSnapshot>> {
                <$store>::verify_stock_named_dependencies(self, producer, contract, dependencies).map_err(Into::into)
            }
            fn configure_local_named_placement(
                &mut self,
                tasks: &[PreviewSubmission<'_>],
                bindings: &BTreeMap<String, TaskPlacement>,
                expected: Option<i64>,
                snapshot: &PolicySnapshot,
                named: flow_store::native_task::NamedSubmission<'_>,
            ) -> Result<(i64, BTreeMap<String, String>)> {
                <$store>::configure_local_named_placement(self, tasks, bindings, expected, snapshot, named)
                    .map_err(|_| Error::PlacementConflict)
            }
            fn claim_stock_named_producer(&mut self, invocation: &Invocation, contract: &NamedReturnContract, worker: &str, lease: u32) -> Result<Option<LocalNamedAttempt>> {
                <$store>::claim_stock_named_producer(self, invocation, contract, worker, lease).map_err(Into::into)
            }
            fn claim_stock_named_consumer(&mut self, invocation: &Invocation, input: &LocalNamedInput, worker: &str, lease: u32) -> Result<Option<LocalNamedConsumer>> {
                <$store>::claim_stock_named_consumer(self, invocation, input, worker, lease).map_err(Into::into)
            }
            fn complete_local_named_staged(&mut self, attempt: &LocalNamedAttempt, cas: &LocalArtifacts, deadline: Instant) -> Result<Receipt> {
                <$store>::complete_local_named_staged(self, attempt, cas, deadline).map_err($object_error)
            }
            fn fail_local_named_attempt(&mut self, attempt: &LocalNamedAttempt, failure: Option<AttemptFailure>) -> Result<Receipt> {
                <$store>::fail_local_named_attempt(self, attempt, failure).map_err($object_error)
            }
            fn retains_local_named_attempt(&self, attempt: &LocalNamedAttempt, expected: &Completion) -> bool {
                <$store>::retains_local_named_attempt(self, attempt, expected).unwrap_or(false)
            }
            fn complete_local_named_consumer(&mut self, attempt: &LocalNamedConsumer, bundle: Option<&ResultBundle>, failure: Option<AttemptFailure>) -> Result<Receipt> {
                <$store>::complete_local_named_consumer(self, attempt, bundle, failure).map_err($object_error)
            }
            fn retains_local_named_consumer(&self, attempt: &LocalNamedConsumer, bundle: Option<&ResultBundle>, failure: Option<AttemptFailure>) -> bool {
                <$store>::retains_local_named_consumer(self, attempt, bundle, failure).unwrap_or(false)
            }

            fn configure_local_preview(
                &mut self,
                tasks: &[PreviewSubmission<'_>],
                bindings: &BTreeMap<String, TaskPlacement>,
                expected: Option<i64>,
                snapshot: &PolicySnapshot,
            ) -> Result<(i64, BTreeMap<String, String>)> {
                <$store>::configure_local_preview(self, tasks, bindings, expected, snapshot)
                    .map_err(|_| Error::PlacementConflict)
            }

            fn configure_local_preview_deferral(
                &mut self,
                tasks: &[PreviewSubmission<'_>],
                bindings: &BTreeMap<String, TaskPlacement>,
                expected: Option<i64>,
                snapshot: &PolicySnapshot,
                root: &InvocationId,
            ) -> Result<(i64, BTreeMap<String, String>)> {
                <$store>::configure_local_preview_deferral(self, tasks, bindings, expected, snapshot, root)
                    .map_err(|_| Error::PlacementConflict)
            }

            fn verify_local_object_placement(
                &self,
                tasks: &[PreviewSubmission<'_>],
                bindings: &BTreeMap<String, TaskPlacement>,
                expected: i64,
                objects: &ObjectPlan,
            ) -> Result<Vec<TaskSnapshot>> {
                <$store>::$verify_placed(self, tasks, bindings, expected, objects)
                    .map_err(|_| Error::PlacementConflict)
            }

            fn configure_local_object_placement(
                &mut self,
                tasks: &[PreviewSubmission<'_>],
                bindings: &BTreeMap<String, TaskPlacement>,
                expected: Option<(i64, &[TaskSnapshot])>,
                snapshot: &PolicySnapshot,
                objects: &ObjectPlan,
                inputs: &OrdinaryInputBindings,
            ) -> Result<(i64, BTreeMap<String, String>)> {
                <$store>::$configure_placed(
                    self, tasks, bindings, expected, snapshot, objects, Some(inputs),
                )
                .map_err(|_| Error::PlacementConflict)
            }

            fn verify_local_object_checkpoint_placement(
                &self,
                tasks: &[PreviewSubmission<'_>],
                bindings: &BTreeMap<String, TaskPlacement>,
                expected: i64,
                objects: &ObjectPlan,
                consumer: &InvocationId,
            ) -> Result<Vec<TaskSnapshot>> {
                <$store>::verify_local_object_checkpoint_placement(
                    self, tasks, bindings, expected, objects, consumer,
                )
                .map_err(|_| Error::PlacementConflict)
            }

            fn configure_local_object_checkpoint_placement(
                &mut self,
                tasks: &[PreviewSubmission<'_>],
                bindings: &BTreeMap<String, TaskPlacement>,
                expected: Option<(i64, &[TaskSnapshot])>,
                snapshot: &PolicySnapshot,
                inputs: (&ObjectPlan, &OrdinaryInputBindings, &InvocationId),
            ) -> Result<(i64, BTreeMap<String, String>)> {
                <$store>::configure_local_object_checkpoint_placement(
                    self, tasks, bindings, expected, snapshot, inputs,
                )
                .map_err(|_| Error::PlacementConflict)
            }

            fn local_preview_placement_revision(&self) -> Result<Option<i64>> {
                <$store>::local_preview_placement_revision(self).map_err(Into::into)
            }

            fn record_budgets(&mut self, revision: &str, budgets: PreviewBudgets) -> Result<()> {
                <$store>::record_local_preview_budgets(self, revision, budgets)
                    .map_err(|_| Error::ResumeMismatch)
            }
            fn submit_local_preview_plan(
                &mut self,
                tasks: &[PreviewSubmission<'_>],
                environment: Option<&PreviewEnvironment>,
                rules: &TerminalRules,
                deadlines: &BTreeMap<String, i64>,
                objects: Option<&ObjectPlan>,
                inputs: Option<&OrdinaryInputBindings>,
            ) -> Result<()> {
                $submit(self, tasks, environment, rules, deadlines, objects, inputs)
            }

            fn verify_local_preview_plan(
                &self,
                tasks: &[PreviewSubmission<'_>],
                rules: &TerminalRules,
                deadlines: &BTreeMap<String, i64>,
                objects: Option<&ObjectPlan>,
                inputs: Option<&OrdinaryInputBindings>,
            ) -> Result<Option<Vec<TaskSnapshot>>> {
                $verify(self, tasks, rules, deadlines, objects, inputs)
            }

            fn submit_local_asset_plan(
                &mut self,
                tasks: &[PreviewSubmission<'_>],
                objects: Option<&ObjectPlan>,
                inputs: Option<&OrdinaryInputBindings>,
                assets: &flow_store::native_task::OrdinaryAssetTasks,
            ) -> Result<()> {
                <$store>::submit_local_asset_plan(self, tasks, objects, inputs, assets)
                    .map(|_| ())
                    .map_err(Into::into)
            }

            fn verify_local_asset_plan(
                &self,
                tasks: &[PreviewSubmission<'_>],
                objects: Option<&ObjectPlan>,
                inputs: Option<&OrdinaryInputBindings>,
                assets: &flow_store::native_task::OrdinaryAssetTasks,
            ) -> Result<()> {
                <$store>::verify_local_asset_plan(self, tasks, objects, inputs, assets)
                    .map(|_| ())
                    .map_err(Into::into)
            }

            fn verify_local_preview_linked_resume(
                &self,
                parent_revision: &str,
            ) -> Result<PreviewRerun> {
                <$store>::verify_local_preview_linked_resume(self, parent_revision)
                    .map_err(Into::into)
            }

            fn record_preview_retry(&mut self, fence: &Fence) -> Result<bool> {
                <$store>::record_preview_retry(self, fence).map_err(Into::into)
            }

            fn lookup_bundle(&self, commit: &str) -> Result<Option<ResultBundle>> {
                <$store>::lookup_bundle(self, commit).map_err(Into::into)
            }

            fn complete_bundle(
                &mut self,
                completion: &Completion,
                bundle: &ResultBundle,
            ) -> Result<Receipt> {
                <$store>::complete_bundle(self, completion, bundle).map_err(Into::into)
            }

            fn has_work(&self, offline_only: &BTreeSet<String>) -> Result<bool> {
                self.local_preview_has_work_except(offline_only).map_err(Into::into)
            }

            fn complete_artifact(
                &mut self,
                completion: &Completion,
                bundle: &ResultBundle,
                cas: &LocalArtifacts,
                object_limit: Option<u64>,
                deadline: Instant,
            ) -> Result<Receipt> {
                <$store>::complete_local_bundle(
                    self,
                    completion,
                    bundle,
                    cas,
                    object_limit.unwrap_or(MAX_ARTIFACT_BYTES),
                    deadline,
                )
                .map_err($object_error)
            }

            fn snapshot(&self) -> Result<Vec<TaskSnapshot>> {
                self.local_preview_snapshot().map_err(Into::into)
            }
        }
    };
}

fn submit_sqlite(
    store: &mut SqliteTaskStore,
    tasks: &[PreviewSubmission<'_>],
    environment: Option<&PreviewEnvironment>,
    rules: &TerminalRules,
    deadlines: &BTreeMap<String, i64>,
    objects: Option<&ObjectPlan>,
    inputs: Option<&OrdinaryInputBindings>,
) -> Result<()> {
    if let Some(objects) = objects {
        return store
            .submit_local_object_schedule(tasks, objects, environment, inputs, rules, deadlines)
            .map_err(Into::into);
    }
    store
        .submit_local_preview_rules(tasks, environment, rules, deadlines, inputs)
        .map_err(Into::into)
}

fn verify_sqlite(
    store: &SqliteTaskStore,
    tasks: &[PreviewSubmission<'_>],
    rules: &TerminalRules,
    deadlines: &BTreeMap<String, i64>,
    objects: Option<&ObjectPlan>,
    inputs: Option<&OrdinaryInputBindings>,
) -> Result<Option<Vec<TaskSnapshot>>> {
    if let Some(objects) = objects {
        store.verify_local_object_schedule(tasks, objects, inputs, rules, deadlines)?;
    } else {
        store.verify_local_preview_rules(tasks, rules, deadlines, inputs)?;
    }
    Ok(None)
}

fn submit_postgres(
    store: &mut PostgresTasks,
    tasks: &[PreviewSubmission<'_>],
    environment: Option<&PreviewEnvironment>,
    rules: &TerminalRules,
    deadlines: &BTreeMap<String, i64>,
    objects: Option<&ObjectPlan>,
    inputs: Option<&OrdinaryInputBindings>,
) -> Result<()> {
    if let Some(objects) = objects
        && environment.is_none()
    {
        return store
            .submit_local_object_schedule(tasks, objects, inputs, rules, deadlines)
            .map_err(Into::into);
    }
    if environment.is_some() || !rules.is_empty() || !deadlines.is_empty() {
        return Err(Error::Usage);
    }
    store
        .submit_local_preview_plan_with_inputs(tasks, inputs)
        .map_err(Into::into)
}

fn verify_postgres(
    store: &PostgresTasks,
    tasks: &[PreviewSubmission<'_>],
    rules: &TerminalRules,
    deadlines: &BTreeMap<String, i64>,
    objects: Option<&ObjectPlan>,
    inputs: Option<&OrdinaryInputBindings>,
) -> Result<Option<Vec<TaskSnapshot>>> {
    if let Some(objects) = objects {
        return Ok(Some(store.verify_local_object_schedule(
            tasks, objects, inputs, rules, deadlines,
        )?));
    }
    if !rules.is_empty() || !deadlines.is_empty() {
        return Err(Error::Usage);
    }
    store.verify_local_preview_plan_with_inputs(tasks, inputs)?;
    Ok(None)
}

impl_preview_store!(
    SqliteTaskStore,
    submit_sqlite,
    verify_sqlite,
    true,
    Error::from,
    verify_local_object_placement,
    configure_local_object_placement,
    fn retains_exact_completion(
        &self,
        completion: &Completion,
        bundle: Option<&ResultBundle>,
    ) -> bool {
        // Accepted rows and bundles are immutable. Read back the original
        // command including its attempt fence, rather than a task snapshot.
        matches!(self.lookup(&completion.commit), Ok(Some(receipt)) if receipt.completion == *completion)
            && matches!(self.lookup_bundle(&completion.commit), Ok(retained) if retained.as_ref() == bundle)
    },
    fn sqlite(&self) -> Result<&SqliteTaskStore> {
        Ok(self)
    },
    fn sqlite_mut(&mut self) -> Result<&mut SqliteTaskStore> {
        Ok(self)
    }
);
impl_preview_store!(
    PostgresTasks,
    submit_postgres,
    verify_postgres,
    false,
    postgres_object_error,
    verify_local_json_placement,
    configure_local_json_placement
);

fn postgres_object_error(error: flow_store_postgres::Error) -> Error {
    match error {
        flow_store_postgres::Error::Rejected(Rejection::Stale) => Error::CompletionStale,
        flow_store_postgres::Error::Artifact(_) => Error::Artifact,
        other => other.into(),
    }
}

impl From<CommandError> for Error {
    fn from(error: CommandError) -> Self {
        match error {
            CommandError::PlacementDenied(reason) => Self::PlacementDenied(reason),
            CommandError::OrderRefused(refusal) => Self::OrderRefused(refusal),
            CommandError::Rejected(Rejection::Stale) => Self::CompletionStale,
            CommandError::Artifact(_) => Self::Artifact,
            _ => Self::Native,
        }
    }
}

impl From<flow_store_postgres::Error> for Error {
    fn from(error: flow_store_postgres::Error) -> Self {
        match error {
            flow_store_postgres::Error::PreviewSelection(reason) => reason.into(),
            flow_store_postgres::Error::PlacementDenied(reason) => Self::PlacementDenied(reason),
            flow_store_postgres::Error::OrderRefused(refusal) => Self::OrderRefused(refusal),
            _ => Self::Postgres,
        }
    }
}

pub(super) enum Backend {
    Sqlite(PathBuf),
    Postgres,
}

pub(super) struct PreviewInspection {
    pub tasks: Vec<TaskSnapshot>,
    pub link: Option<PreviewRerun>,
    pub placement_revision: Option<i64>,
    pub keyed: Option<flow_store::native_task::keyed_children::KeyedChildInspection>,
    pub run_cancellation: Option<RunCancellation>,
    /// The plan's recorded task, exchange and staging budgets, if configured.
    pub budgets: Option<PreviewBudgets>,
}

impl Backend {
    pub(super) fn discover_placement(&self, task: &str) -> Result<RetainedPlacementDiscovery> {
        self.discover_placements(Some(task))?
            .pop()
            .ok_or(Error::PlacementInvocationMissing)
    }

    /// Every selected task's discovery from one read-only snapshot.
    pub(super) fn discover_placements(
        &self,
        task: Option<&str>,
    ) -> Result<Vec<RetainedPlacementDiscovery>> {
        Ok(match self {
            Self::Sqlite(db) => open_sqlite_read_only(db)?
                .discover_local_preview_placements(task)
                .map_err(|error| match error {
                    CommandError::Rejected(Rejection::Conflict) => Error::PlacementNotConfigured,
                    other => other.into(),
                })?,
            Self::Postgres => SocketEndpoint::from_env()?
                .open_read_only()?
                .discover_local_preview_placements(task)
                .map_err(|error| match error {
                    flow_store_postgres::Error::Rejected(Rejection::Conflict) => {
                        Error::PlacementNotConfigured
                    }
                    other => other.into(),
                })?,
        })
    }

    pub(super) fn explain_retained_placement(
        &self,
        invocation: &InvocationId,
        worker: &str,
        epoch: Option<i64>,
    ) -> Result<RetainedPlacementExplanation> {
        let report = match self {
            Self::Sqlite(db) => {
                let store = open_sqlite_read_only(db)?;
                if store.deployment().namespace != NAMESPACE {
                    return Err(Error::Native);
                }
                let report = match epoch {
                    Some(epoch) => store.explain_admitted_placement(invocation, worker, epoch),
                    None => store.explain_retained_placement(invocation, worker),
                };
                report.map_err(|error| match error {
                    CommandError::Rejected(Rejection::Stale) => Error::PlacementRegistrationStale,
                    other => other.into(),
                })?
            }
            Self::Postgres => {
                let store = SocketEndpoint::from_env()?.open_read_only()?;
                let report = match epoch {
                    Some(epoch) => store.explain_admitted_placement(invocation, worker, epoch),
                    None => store.explain_retained_placement(invocation, worker),
                };
                report.map_err(|error| match error {
                    flow_store_postgres::Error::Rejected(Rejection::Stale) => {
                        Error::PlacementRegistrationStale
                    }
                    other => other.into(),
                })?
            }
        };
        report.ok_or(if epoch.is_some() {
            Error::PlacementAttemptMissing
        } else {
            Error::PlacementInvocationMissing
        })
    }

    /// Recorded lifecycle instants and the task states, read-only.
    pub(super) fn lifecycle(
        &self,
    ) -> Result<(
        flow_model::native_lifecycle::LifecycleSnapshot,
        Vec<TaskSnapshot>,
    )> {
        match self {
            Self::Sqlite(db) => {
                let store = open_sqlite_read_only(db)?;
                Ok((store.lifecycle_snapshot()?, store.snapshot()?))
            }
            Self::Postgres => {
                let mut client = SocketEndpoint::from_env()?.connect(true)?;
                let lifecycle = PostgresTasks::inspect_lifecycle(&mut client)?;
                let view = PostgresTasks::inspect_local_preview(&mut client)?;
                Ok((lifecycle, view.tasks))
            }
        }
    }

    pub(super) fn snapshot(&self) -> Result<PreviewInspection> {
        self.read_snapshot(false)
    }

    pub(super) fn snapshot_for_slot_restore(&self) -> Result<PreviewInspection> {
        self.read_snapshot(true)
    }

    fn read_snapshot(&self, slot_restore: bool) -> Result<PreviewInspection> {
        match self {
            Self::Sqlite(db) => {
                let store = open_sqlite_read_only(db)?;
                if let Some((tasks, keyed)) = store.inspect_local_keyed_children()? {
                    return Ok(PreviewInspection {
                        tasks,
                        link: None,
                        placement_revision: None,
                        keyed: Some(keyed),
                        run_cancellation: None,
                        budgets: None,
                    });
                }
                Ok(PreviewInspection {
                    tasks: store.snapshot()?,
                    link: store.local_preview_rerun_link()?,
                    placement_revision: store.local_preview_placement_revision()?,
                    keyed: None,
                    run_cancellation: store.local_preview_run_cancellation()?,
                    budgets: store.local_preview_budgets()?,
                })
            }
            Self::Postgres => {
                let endpoint = SocketEndpoint::from_env()?;
                let mut client = endpoint.connect(true)?;
                let view = PostgresTasks::inspect_local_preview(&mut client)?;
                // Configured named repair needs a SQL reader even though the
                // operator owns and writes the local CAS.
                if slot_restore
                    && view.placement_revision.is_some()
                    && !crate::private_postgres_reader::is_read_only_role(
                        &mut client,
                        endpoint.socket()?.get_user().ok_or(Error::Postgres)?,
                        endpoint.socket()?.get_dbname().ok_or(Error::Postgres)?,
                    )
                    .map_err(|_| Error::Postgres)?
                {
                    return Err(Error::Postgres);
                }
                Ok(PreviewInspection {
                    tasks: view.tasks,
                    link: view.link,
                    placement_revision: view.placement_revision,
                    keyed: None,
                    run_cancellation: view.run_cancellation,
                    budgets: view.budgets,
                })
            }
        }
    }

    pub(super) fn cancel(&self, task: &str) -> Result<Cancellation> {
        // Open only an existing store. Resolve the name and arbitrate against
        // claim/completion in the backend's single native command, not via a
        // separate snapshot. An error after submission may include a lost
        // commit acknowledgement; do not claim the operation did not apply.
        match self {
            Self::Sqlite(db) => SqliteTaskStore::open(db)?
                .cancel_local_preview_task(task)
                .map_err(|_| Error::CancelUnknown),
            Self::Postgres => {
                let endpoint = SocketEndpoint::from_env()?;
                PostgresTasks::open_local_preview(endpoint.connect(false)?)?
                    .cancel_local_preview_task(task)
                    .map_err(|_| Error::CancelUnknown)
            }
        }
    }

    /// Record the run-wide intent and every task's native decision in one
    /// backend transaction. As for one task, an error after submission may
    /// include a lost commit acknowledgement: inspect, never assume non-commit.
    pub(super) fn cancel_run(&self) -> Result<RunCancellation> {
        match self {
            Self::Sqlite(db) => SqliteTaskStore::open(db)?
                .cancel_local_preview_run()
                .map_err(|_| Error::CancelUnknown),
            Self::Postgres => {
                let endpoint = SocketEndpoint::from_env()?;
                PostgresTasks::open_local_preview(endpoint.connect(false)?)?
                    .cancel_local_preview_run()
                    .map_err(|_| Error::CancelUnknown)
            }
        }
    }
}

pub(super) fn open_sqlite_read_only(db: &Path) -> Result<SqliteTaskStore> {
    Ok(SqliteTaskStore::open_read_only(db)?)
}

const SQLITE_SUFFIXES: [&str; 4] = ["", "-wal", "-shm", "-journal"];

fn sqlite_files(db: &Path) -> impl Iterator<Item = PathBuf> {
    SQLITE_SUFFIXES.into_iter().map(move |suffix| {
        let mut path = db.as_os_str().to_owned();
        path.push(suffix);
        PathBuf::from(path)
    })
}

/// Resolve both file families before creating a target. An unused source
/// sidecar path is not a fresh database path (even in WAL mode).
pub(super) fn rerun_target(source: &Path, db: &Path) -> Result<PathBuf> {
    let parent = db.parent().ok_or(Error::DatabasePath)?;
    let parent = if parent.as_os_str().is_empty() {
        Path::new(".")
    } else {
        parent
    };
    let db = parent
        .canonicalize()
        .map_err(|_| Error::DatabasePath)?
        .join(db.file_name().ok_or(Error::DatabasePath)?);
    if sqlite_files(source).any(|from| sqlite_files(&db).any(|to| to == from)) {
        return Err(Error::DatabasePath);
    }
    Ok(db)
}

pub(super) fn require_fresh_sqlite(db: &Path) -> Result<()> {
    // Ordinary SQLite WAL files are authoritative coordination files, never
    // reuse orphaned auxiliaries. The parent directory must be trusted.
    for path in sqlite_files(db) {
        match fs::symlink_metadata(path) {
            Err(err) if err.kind() == io::ErrorKind::NotFound => (),
            _ => return Err(Error::DatabasePath),
        }
    }
    Ok(())
}

pub(super) fn initialize_sqlite(db: &Path) -> Result<SqliteTaskStore> {
    require_fresh_sqlite(db)?;
    Ok(SqliteTaskStore::initialize(db, NAMESPACE)?)
}

pub(super) fn open_sqlite_worker(db: &Path, deployment: &Deployment) -> Result<SqliteTaskStore> {
    let store = SqliteTaskStore::open(db)?;
    if store.deployment() != deployment {
        return Err(Error::Native);
    }
    Ok(store)
}

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// `RUSTFLOW_POSTGRES_DSN`: a keyword DSN naming a local Unix socket, or a
/// `postgresql://` URL that reaches the database over the one shared
/// transport (TCP with TLS, or a socket directory).
///
/// Only execution-engine commands accept a URL. The older per-route stores
/// install their schema through a local-socket session and refuse it with
/// `POSTGRES_URL_ENGINE_ONLY`.
pub(super) struct SocketEndpoint(Route);

enum Route {
    Socket(Box<Config>),
    Url(Arc<Endpoint>),
}

/// Also read for a URL whose password is not inline (one line, mode 0600).
const PASSWORD_FILE: &str = "RUSTFLOW_POSTGRES_PASSWORD_FILE";

impl SocketEndpoint {
    pub(super) fn from_env() -> Result<Self> {
        let mut endpoint =
            Self::parse(&env::var("RUSTFLOW_POSTGRES_DSN").map_err(|_| Error::Postgres)?)?;
        if let (Route::Url(url), Some(file)) = (&mut endpoint.0, env::var_os(PASSWORD_FILE)) {
            if url.has_password() {
                return Err(url_error(
                    "the URL holds a password and so does the password file",
                ));
            }
            let mut password = read_password(Path::new(&file))?;
            while password.last().is_some_and(|b| *b == b'\n' || *b == b'\r') {
                password.pop();
            }
            if password.is_empty() {
                return Err(url_error("the password file is empty"));
            }
            *url = Arc::new((**url).clone().with_password(&password));
        }
        Ok(endpoint)
    }

    pub(super) fn parse(dsn: &str) -> Result<Self> {
        let dsn = dsn.trim_start();
        if dsn.len() > 8192 {
            return Err(Error::Postgres);
        }
        if dsn.starts_with("postgres://") || dsn.starts_with("postgresql://") {
            return Endpoint::parse(dsn)
                .map(|url| Self(Route::Url(Arc::new(url))))
                .map_err(|error| url_error(&error.0));
        }
        Self::parse_socket(dsn).map(|config| Self(Route::Socket(Box::new(config))))
    }

    fn parse_socket(dsn: &str) -> Result<Config> {
        let parsed: Config = dsn.parse().map_err(|_| Error::Postgres)?;
        let [Host::Unix(host)] = parsed.get_hosts() else {
            return Err(Error::Postgres);
        };
        if !host.is_absolute()
            || host.as_os_str().as_bytes().contains(&0)
            || host.as_os_str().as_bytes().contains(&b',')
            || !parsed.get_hostaddrs().is_empty()
            || parsed.get_options().is_some()
            || parsed.get_ssl_mode() == SslMode::Require
            || parsed.get_ssl_negotiation() != SslNegotiation::Postgres
        {
            return Err(Error::Postgres);
        }
        let (Some(db), Some(user)) = (parsed.get_dbname(), parsed.get_user()) else {
            return Err(Error::Postgres);
        };
        if db.len() > 63
            || [db, user]
                .iter()
                .any(|v| v.trim().is_empty() || v.contains('\0'))
        {
            return Err(Error::Postgres);
        }
        let port = match parsed.get_ports() {
            [] => 5432,
            [port] if *port != 0 => *port,
            _ => return Err(Error::Postgres),
        };

        // Parse DSN syntax, but never hand the parsed generic config to the
        // connector. Use only the validated endpoint and auth fields.
        let mut config = Config::new();
        config
            .host_path(host)
            .port(port)
            .dbname(db)
            .user(user)
            .ssl_mode(SslMode::Disable)
            .connect_timeout(CONNECT_TIMEOUT)
            .notice_callback(|_| ());
        if let Some(password) = parsed.get_password() {
            config.password(password);
        }
        Ok(config)
    }

    /// The local-socket configuration every older per-route store needs.
    fn socket(&self) -> Result<&Config> {
        match &self.0 {
            Route::Socket(config) => Ok(config),
            Route::Url(_) => Err(Error::Engine(
                "POSTGRES_URL_ENGINE_ONLY: this run's route keeps its own PostgreSQL store, \
                 which needs RUSTFLOW_POSTGRES_DSN as a keyword DSN for a local Unix socket \
                 (host=/socket/dir dbname=... user=...); a postgresql:// URL serves \
                 execution-engine runs and shared deployments only; nothing was written"
                    .into(),
            )),
        }
    }

    /// An execution-engine session over the endpoint's own transport.
    pub(super) fn connect_engine(&self, read_only: bool) -> Result<Client> {
        let Route::Url(url) = &self.0 else {
            return self.connect(read_only);
        };
        let url = Arc::clone(url);
        let (send, receive) = mpsc::sync_channel(1);
        // The transport bounds connect and dead-peer detection itself; this
        // thread adds the same overall startup bound as the socket route.
        thread::Builder::new()
            .spawn(move || {
                let client = url
                    .connect()
                    .map_err(|_| Error::Postgres)
                    .and_then(|mut client| {
                        client
                            .batch_execute(if read_only {
                                "SET statement_timeout = 5000; SET lock_timeout = 5000; \
                             SET default_transaction_read_only = on"
                            } else {
                                "SET statement_timeout = 5000; SET lock_timeout = 5000"
                            })
                            .map_err(|_| Error::Postgres)?;
                        Ok(client)
                    });
                let _ = send.send(client);
            })
            .map_err(|_| Error::Postgres)?;
        receive
            .recv_timeout(CONNECT_TIMEOUT)
            .map_err(|_| Error::Postgres)?
    }

    pub(super) fn owned_unix(&self) -> Result<(PathBuf, tokio_postgres::Config)> {
        let socket = self.socket()?;
        // parse() built this Config from exactly one Unix host and port.
        let [Host::Unix(directory)] = socket.get_hosts() else {
            unreachable!("validated Unix endpoint")
        };
        let mut config = tokio_postgres::Config::new();
        config
            .dbname(socket.get_dbname().expect("validated database"))
            .user(socket.get_user().expect("validated user"))
            // Server-side cleanup aids; the monotonic client limit still
            // controls acknowledgement and cannot certify backend exit.
            .options("-c statement_timeout=5000 -c lock_timeout=1500 -c idle_in_transaction_session_timeout=5000")
            .ssl_mode(tokio_postgres::config::SslMode::Disable);
        if let Some(password) = socket.get_password() {
            config.password(password);
        }
        Ok((
            directory.join(format!(".s.PGSQL.{}", socket.get_ports()[0])),
            config,
        ))
    }

    pub(super) fn connect(&self, read_only: bool) -> Result<Client> {
        let mut config = self.socket()?.clone();
        config.options(if read_only {
            "-c statement_timeout=5000 -c lock_timeout=5000 -c default_transaction_read_only=on"
        } else {
            "-c statement_timeout=5000 -c lock_timeout=5000"
        });
        let (send, receive) = mpsc::sync_channel(1);
        // The driver's socket timeout does not bound startup/authentication.
        // This thread only connects: after a timeout it cannot issue any DB
        // commands, and a late client is dropped rather than used or retried.
        thread::Builder::new()
            .spawn(move || {
                let client = config.connect(NoTls).map_err(|_| Error::Postgres);
                let _ = send.send(client);
            })
            .map_err(|_| Error::Postgres)?;
        receive
            .recv_timeout(CONNECT_TIMEOUT)
            .map_err(|_| Error::Postgres)?
    }

    pub(super) fn initialize(&self) -> Result<PostgresTasks> {
        Ok(PostgresTasks::initialize_local_preview(
            self.connect(false)?,
        )?)
    }

    /// Avoid changing a fresh local CAS for an already occupied database.
    /// Native initialization still checks freshness in its write transaction.
    pub(super) fn require_fresh(&self) -> Result<()> {
        let fresh: bool = self.connect(true)?
            .query_one("SELECT current_setting('server_version_num')::int >= 160000 AND pg_catalog.to_regnamespace('flow_native_v1') IS NULL", &[])
            .and_then(|row| row.try_get(0))
            .map_err(|_| Error::Postgres)?;
        if !fresh {
            return Err(Error::Postgres);
        }
        Ok(())
    }

    pub(super) fn for_target_database(&self, database: &str) -> Result<Self> {
        let socket = self.socket()?;
        if socket.get_dbname() == Some(database) {
            return Err(Error::Postgres);
        }
        let mut config = socket.clone();
        config.dbname(database);
        Ok(Self(Route::Socket(Box::new(config))))
    }

    pub(super) fn initialize_rerun(&self, link: &PreviewRerun) -> Result<PostgresTasks> {
        Ok(PostgresTasks::initialize_local_preview_rerun(
            self.connect(false)?,
            link,
        )?)
    }

    pub(super) fn open_read_only(&self) -> Result<PostgresTasks> {
        Ok(PostgresTasks::open_local_preview(self.connect(true)?)?)
    }

    pub(super) fn open_worker(&self, deployment: &Deployment) -> Result<PostgresTasks> {
        Ok(PostgresTasks::attach(
            self.connect(false)?,
            deployment.clone(),
        )?)
    }
}

fn url_error(why: &str) -> Error {
    Error::Engine(format!("POSTGRES_URL: {why}; nothing was written"))
}

fn read_password(path: &Path) -> Result<Vec<u8>> {
    use std::os::unix::fs::MetadataExt;
    let meta = fs::metadata(path).map_err(|_| url_error("the password file cannot be read"))?;
    if !meta.is_file() || meta.mode() & 0o077 != 0 || meta.len() > 1024 {
        return Err(url_error(
            "the password file must be a regular file of at most 1 KiB with mode 0600",
        ));
    }
    fs::read(path).map_err(|_| url_error("the password file cannot be read"))
}

#[cfg(test)]
#[path = "postgres_local_json_fixture.rs"]
mod postgres_local_json_fixture;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn postgres_rejects_database_names_the_server_can_truncate() {
        let parse = |name: &str| {
            SocketEndpoint::parse(&format!(
                "host=/tmp/rustflow-test dbname={name} user=operator"
            ))
        };
        assert!(parse(&"a".repeat(63)).is_ok());
        assert!(parse(&"a".repeat(64)).is_err());
        assert!(parse(&"é".repeat(32)).is_err());
    }

    #[test]
    fn postgres_rerun_changes_only_the_database() {
        let parent = SocketEndpoint::parse(
            "host=/tmp/rustflow-test port=5433 dbname=original user=operator password=test-only",
        )
        .unwrap();
        assert!(parent.for_target_database("original").is_err());
        let target = parent.for_target_database("new_run").unwrap();
        let (parent, target) = (parent.socket().unwrap(), target.socket().unwrap());
        assert_eq!(parent.get_dbname(), Some("original"));
        assert_eq!(target.get_dbname(), Some("new_run"));
        assert_eq!(target.get_hosts(), parent.get_hosts());
        assert_eq!(target.get_ports(), parent.get_ports());
        assert_eq!(target.get_user(), parent.get_user());
        assert!(target.get_password() == parent.get_password());
    }

    #[test]
    fn a_url_serves_the_engine_and_older_routes_refuse_it() {
        let url = SocketEndpoint::parse(
            "postgresql://flow@db.example:5432/flow?sslrootcert=/nonexistent/ca.pem",
        );
        // The CA file is read at parse time; a missing one is refused.
        assert!(matches!(url, Err(Error::Engine(ref m)) if m.starts_with("POSTGRES_URL:")));
        let url = SocketEndpoint::parse("postgresql://flow@%2Ftmp%2Frustflow-test/flow").unwrap();
        for refused in [
            url.connect(false).err(),
            url.owned_unix().err(),
            url.for_target_database("other").err(),
        ] {
            assert!(
                matches!(refused, Some(Error::Engine(ref m)) if m.starts_with("POSTGRES_URL_ENGINE_ONLY:"))
            );
        }
        assert!(matches!(
            SocketEndpoint::parse("postgresql://flow@db/flow?sslmode=prefer"),
            Err(Error::Engine(ref m)) if m.starts_with("POSTGRES_URL:")
        ));
    }
}
