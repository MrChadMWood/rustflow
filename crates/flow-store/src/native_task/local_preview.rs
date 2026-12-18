//! Ordinary-preview projection and exact-name cancellation over native invocations.

mod budgets;
pub(super) mod environment;
pub use environment::PreviewEnvironment;

pub use super::preview_rerun_source::{StockNamedRerunSource, plan_preview_rerun};
pub use super::preview_revision::{
    NamedRerunBackend, PreviewAssetSelection, PreviewLinkedInputs, PreviewLinkedNamedInput,
    PreviewRepair, PreviewRerun, PreviewRerunError, PreviewRerunTask, PreviewRetained,
    valid_preview_asset_key,
};
use super::*;
use flow_model::{
    artifact_ref::ArtifactRef,
    ordinary_object::{ObjectCodec, ObjectFailure, ResourceFailure},
    preview_submission::TerminalRule,
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

// Reserved per-file namespace; each fresh database has its own incarnation.
pub const NAMESPACE: &str = "workspace:r128:71d70f8ac2ce4b4fb6d5943e26407912";
pub const RUN: &str = "local-preview-v1";
/// Hard ceiling on the tasks of one retained ordinary plan. It bounds the
/// whole-plan reads (inspection, resume verification and run cancellation);
/// readiness and dispatch page through [`READY_PAGE`] candidates instead.
pub const MAX_PLAN_TASKS: u32 = flow_model::preview_submission::MAX_PLAN_TASKS as u32;
/// Candidates examined by one readiness query. A poll holds at most one page;
/// a sweep advances by the page cursor until it ends.
pub const READY_PAGE: u32 = flow_model::native_task::MAX_DISCOVERY_PAGE;
/// Task bound of the specialized preview routes (worker placement, named
/// returns, authored deferral, once-only scopes, keyed children, mapped
/// windows and linked rerun selections). These routes read, stage or verify
/// their whole graph per attempt and are not measured beyond this size.
pub const ROUTE_TASKS: u32 = 64;
/// One canonical keyword-to-producer map per invocation in an ordinary plan.
pub type OrdinaryInputBindings = BTreeMap<String, BTreeMap<String, String>>;
/// Maximum size of a returned byte value (not its encoded reference).
pub const MAX_ARTIFACT_BYTES: u64 = 2048;
/// The authored transport encodes its checkpoint as hex in a bounded reply.
/// Larger native-only checkpoints cannot enter the ordinary authored route.
#[doc(hidden)]
pub const MAX_AUTHORED_CHECKPOINT_BYTES: usize = 2048;

#[doc(hidden)]
pub fn valid_authored_checkpoint(bytes: &[u8]) -> bool {
    bytes.len() <= MAX_AUTHORED_CHECKPOINT_BYTES
        && super::ordinary_deferral::valid_checkpoint(bytes)
}

/// Pin the canonical map of ordinary keyword inputs separately from control edges.
pub fn input_bindings_digest(inputs: &BTreeMap<String, String>) -> Result<String> {
    let mut bytes = b"rustflow/local-preview/bindings/v1\0".to_vec();
    serde_json::to_writer(&mut bytes, inputs).map_err(|_| CommandError::Format)?;
    Ok(flow_model::identity::blob_digest(&bytes))
}

pub fn output_contract() -> String {
    flow_model::identity::blob_digest(b"rustflow/local-preview/v1/inline-scalar")
}

/// Opt-in SQLite contract for inline scalars or one bounded local bytes return.
pub fn artifact_output_contract() -> String {
    flow_model::identity::blob_digest(b"rustflow/local-preview/v1/inline-scalar-or-local-bytes")
}

/// Recognize an exact preview artifact return by metadata alone. Does not
/// establish acceptance, object availability, or permission to read the CAS.
pub fn preview_artifact(bundle: &ResultBundle) -> Option<&ArtifactRef> {
    match bundle.proposal() {
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Artifact(reference)),
            outputs,
            checks,
        } if bundle.workspace() == NAMESPACE
            && reference.workspace_id() == NAMESPACE
            && reference.s3_object().is_none()
            && reference.byte_count() <= MAX_ARTIFACT_BYTES
            && outputs.is_empty()
            && checks.is_empty() =>
        {
            Some(reference)
        }
        _ => None,
    }
}

/// Recognize the exact canonical local artifact-ref object in a retained value.
/// This checks metadata only; callers must separately verify and read the bytes.
pub fn preview_value_artifact(value: &Value) -> Option<ArtifactRef> {
    local_value_artifact(value, MAX_ARTIFACT_BYTES)
}

pub(super) fn local_value_artifact(value: &Value, limit: u64) -> Option<ArtifactRef> {
    let object = value.as_object()?;
    if object.len() != 5 || object.get("workspace_id")?.as_str()? != NAMESPACE {
        return None;
    }
    let count: u64 = object.get("byte_count")?.as_str()?.parse().ok()?;
    if count > limit {
        return None;
    }
    let reference =
        ArtifactRef::local(NAMESPACE, object.get("blob_digest")?.as_str()?, count).ok()?;
    (reference.to_value() == *value).then_some(reference)
}

#[derive(PartialEq, Eq)]
pub struct TaskSnapshot {
    pub name: String,
    pub predecessors: Vec<String>,
    pub terminal_rule: Option<TerminalRule>,
    pub state: TaskState,
}

#[derive(PartialEq, Eq)]
pub enum TaskState {
    Queued,
    Cancelled,
    RetryWaiting {
        eligible_at_ms: i64,
    },
    /// A cooperative segment ended; continuation waits on native eligibility.
    Deferred {
        eligible_at_ms: i64,
    },
    /// Unclaimed work lost admission at its absolute cutoff. No receipt exists.
    DeadlineExpired {
        deadline_at_ms: i64,
    },
    InFlight,
    Held,
    Failed {
        worker: String,
        resource: Option<ResourceFailure>,
    },
    Succeeded {
        worker: String,
        bundle: ResultBundle,
    },
    NamedSucceeded {
        worker: String,
        bundle: flow_model::result_bundle::NamedReturnBundle,
    },
    StockNamedSucceeded {
        worker: String,
        bundle: flow_model::result_bundle::NamedReturnBundle,
        contract: flow_model::result_bundle::NamedReturnContract,
    },
    ObjectSucceeded {
        worker: String,
        bundle: ResultBundle,
        codec: ObjectCodec,
    },
    ObjectFailed {
        worker: String,
        stage: ObjectFailure,
    },
    /// An ordinary asset task's accepted materializations and check verdicts,
    /// with the retained contract that names its authored keys and checks.
    AssetSucceeded {
        worker: String,
        commit: String,
        bundle: ResultBundle,
        contract: flow_model::result_bundle::AssetOutputContract,
    },
}

// Operations that cannot consume deferral use None. Passive inspection can
// discover the binding; work and exact-plan verification pin its ID.
pub(super) type DeferralScope<'a> = Option<(&'a Deployment, Option<&'a InvocationId>)>;

pub(super) struct PreviewRead {
    pub revision: Option<String>,
    pub tasks: Vec<TaskSnapshot>,
    deferred: bool,
    pub inputs: Option<OrdinaryInputBindings>,
    pub(super) stock_named: Option<super::ordinary_inputs::StockNamed>,
}

/// Route flags of one retained preview, read without its task rows.
pub(super) struct PreviewRoute {
    expected: Option<InvocationId>,
    binding: Option<(InvocationId, super::ordinary_deferral::Retained)>,
    authored_deferral: bool,
    configured: Option<super::preview_placement::Installed>,
    control: bool,
    deadlines: bool,
    objects: Option<ordinary_object::RetainedPlan>,
    object_checkpoint: bool,
    named_graph: bool,
    stock_named: Option<super::ordinary_inputs::StockNamed>,
    loss_recovery: bool,
    checkpoint_root: Option<InvocationId>,
}

#[doc(hidden)]
pub struct DeferralWork {
    pub ordinary: Vec<InvocationId>,
    pub continuation_due: bool,
    pub has_work: bool,
}

impl SqliteTaskStore {
    /// Coherent passive view, not a grant and not a history-only defer ack.
    #[doc(hidden)]
    pub fn local_preview_deferral_snapshot(
        &self,
        expected: &InvocationId,
    ) -> Result<Vec<TaskSnapshot>> {
        require(self.deployment.namespace == NAMESPACE)?;
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        let (_, tasks, _) =
            Self::read_preview(&tx, Some((&self.deployment, Some(expected))), now(&tx)?)?;
        if tasks.is_empty() {
            return Err(CommandError::Format);
        }
        tx.commit()?;
        Ok(tasks)
    }

    /// One advisory continuation point for the verified authored root. Both
    /// readiness paths and the idle decision see the same native read cut.
    #[doc(hidden)]
    pub fn local_preview_deferral_work(&self, expected: &InvocationId) -> Result<DeferralWork> {
        require(self.deployment.namespace == NAMESPACE && expected.is_valid())?;
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        let at = now(&tx)?;
        let (_, tasks, bound) =
            Self::read_preview(&tx, Some((&self.deployment, Some(expected))), at)?;
        let root = tasks
            .iter()
            .find(|row| row.name == expected.task)
            .ok_or(CommandError::Format)?;
        let continuation_due = match root.state {
            TaskState::Deferred { eligible_at_ms } | TaskState::RetryWaiting { eligible_at_ms }
                if bound =>
            {
                eligible_at_ms <= at && super::ordinary_deferral::replacement_ready(&tx, expected)?
            }
            _ => false,
        };
        let ordinary = ready_page_scoped(&tx, ORDINARY_READY_SQL, None, READY_PAGE, None)?.ready;
        let has_work = continuation_due || !ordinary.is_empty() || has_dispatch(&tx)?;
        tx.commit()?;
        Ok(DeferralWork {
            ordinary,
            continuation_due,
            has_work,
        })
    }

    /// Ready work (including a due retry), or a dispatch
    /// that may finish or still needs expiry recovery, in one read snapshot.
    pub fn local_preview_has_work(&self) -> Result<bool> {
        self.local_preview_has_work_except(&BTreeSet::new())
    }

    /// Whether to keep draining a local cohort. Uncovered ready tasks do not
    /// keep it running; all active dispatches still need a completion or sweep.
    #[doc(hidden)]
    pub fn local_preview_has_work_except(&self, uncovered: &BTreeSet<String>) -> Result<bool> {
        self.preview_has_work(None, uncovered)
    }

    #[doc(hidden)]
    pub fn local_named_ready(&self, revision: &str, limit: u32) -> Result<ReadyPage> {
        require(self.deployment.namespace == NAMESPACE && valid_digest(revision))?;
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        let page = ready_page_scoped(&tx, ORDINARY_READY_SQL, None, limit, Some(revision))?;
        tx.commit()?;
        Ok(page)
    }

    #[doc(hidden)]
    pub fn local_named_has_work(&self, revision: &str) -> Result<bool> {
        self.local_named_has_work_except(revision, &BTreeSet::new())
    }

    #[doc(hidden)]
    pub fn local_named_has_work_except(
        &self,
        revision: &str,
        uncovered: &BTreeSet<String>,
    ) -> Result<bool> {
        require(valid_digest(revision))?;
        self.preview_has_work(Some(revision), uncovered)
    }

    fn preview_has_work(
        &self,
        private_revision: Option<&str>,
        uncovered: &BTreeSet<String>,
    ) -> Result<bool> {
        require(self.deployment.namespace == NAMESPACE)?;
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        // A poll that finds work checks the route and stops at the first
        // covered page; the rows it offers are verified again by the claim
        // and acceptance that use them. A poll that would end the drain
        // validates every retained row first, so a damaged plan is never
        // reported idle. Busy polls stay bounded; the idle answer is exact.
        Self::read_preview_route(&tx, None)?;
        let covered = |ready: &[InvocationId]| ready.iter().any(|id| !uncovered.contains(&id.task));
        let mut active = has_dispatch(&tx)?;
        if !active && private_revision.is_none() {
            active = covered(&super::preview_once::ready(&tx)?);
        }
        let mut after = None;
        while !active {
            let page = ready_page_scoped(
                &tx,
                ORDINARY_READY_SQL,
                after.as_ref(),
                READY_PAGE,
                private_revision,
            )?;
            active = covered(&page.ready);
            match page.next {
                Some(next) => after = Some(next),
                None => break,
            }
        }
        if !active {
            Self::read_local_preview(&tx)?;
        }
        tx.commit()?;
        Ok(active)
    }

    /// Does not transition expired claims. Project held or pending work
    /// according to the retained loss policy; only recovery can requeue it.
    pub fn local_preview_snapshot(&self) -> Result<Vec<TaskSnapshot>> {
        require(self.deployment.namespace == NAMESPACE)?;
        let tx = self.conn.unchecked_transaction()?;
        if tx.query_row("SELECT NOT active FROM deployment", [], |row| {
            row.get::<_, bool>(0)
        })? {
            let passive = if ordinary_deferral::present(&tx)? {
                Some(super::preview_recovery::read_checkpoint_history(
                    &tx,
                    &self.deployment,
                )?)
            } else if super::preview_placement::installed(&tx)?.is_some()
                && super::named_returns::local_graph(&tx)?
            {
                Some(super::preview_recovery::read_inactive_placed_named_history(
                    &tx,
                    &self.deployment,
                )?)
            } else {
                None
            };
            if let Some(tasks) = passive {
                tx.commit()?;
                return Ok(tasks);
            }
        }
        let (_, tasks, _) = Self::read_preview(&tx, Some((&self.deployment, None)), now(&tx)?)?;
        if tasks.is_empty() {
            return Err(CommandError::Format);
        }
        tx.commit()?;
        Ok(tasks)
    }

    /// Cancel exactly one named ordinary preview task. The native writer owns
    /// both identity validation and arbitration against claim and acceptance.
    /// A hold only fences native completion; it does not attest physical stop.
    pub fn cancel_local_preview_task(&mut self, task: &str) -> Result<Cancellation> {
        require(self.deployment.namespace == NAMESPACE && valid_key(task))?;
        self.write(|tx, deployment| {
            let preview = Self::read_preview_with_inputs(tx, Some((deployment, None)), now(tx)?)?;
            if !preview.tasks.iter().any(|row| row.name == task) {
                return Ok(Cancellation::NotFound);
            }
            cancel_preview_task(tx, deployment, &preview, task)
        })
    }

    /// Record one durable run-wide cancellation intent and apply the same
    /// per-task native decision to every task in one write transaction.
    /// Accepted completions that already won stay accepted; dispatched work is
    /// held, never relabelled cancelled; nothing else can start afterwards.
    /// Repeating the command returns the same per-task resolutions.
    pub fn cancel_local_preview_run(&mut self) -> Result<RunCancellation> {
        require(self.deployment.namespace == NAMESPACE)?;
        self.write(|tx, deployment| {
            let preview = Self::read_preview_with_inputs(tx, Some((deployment, None)), now(tx)?)?;
            let revision = preview.revision.clone().ok_or(CommandError::Format)?;
            // Refuse rather than leave an unlisted (private or foreign)
            // invocation runnable under a run-wide intent.
            let stored: i64 = tx.query_row(
                "SELECT count(*) FROM invocation WHERE run <> ?1 OR revision <> ?2 OR
                 task NOT IN (SELECT value FROM json_each(?3))",
                params![
                    RUN,
                    revision,
                    serde_json::to_string(
                        &preview
                            .tasks
                            .iter()
                            .map(|row| &row.name)
                            .collect::<Vec<_>>()
                    )
                    .map_err(|_| CommandError::Format)?
                ],
                |row| row.get(0),
            )?;
            if stored != 0 || preview.tasks.is_empty() {
                return Err(Rejection::Conflict.into());
            }
            tx.execute(
                "INSERT INTO preview_run_cancellation (singleton, run, revision, requested_at_ms)
                 VALUES (1, ?1, ?2, ?3) ON CONFLICT (singleton) DO NOTHING",
                params![RUN, revision, now(tx)?.max(1)],
            )?;
            require(tx.query_row(
                "SELECT (run, revision) = (?1, ?2) FROM preview_run_cancellation",
                params![RUN, revision],
                |row| row.get::<_, bool>(0),
            )?)?;
            let mut tasks = BTreeMap::new();
            for row in &preview.tasks {
                let outcome = cancel_preview_task(tx, deployment, &preview, &row.name)?;
                if outcome == Cancellation::NotFound {
                    return Err(CommandError::Format);
                }
                tasks.insert(row.name.clone(), outcome);
            }
            Ok(RunCancellation { tasks })
        })
    }

    /// Read the durable run-wide intent, if any, with each task's retained
    /// resolution. This never changes state and does not assert physical stop.
    pub fn local_preview_run_cancellation(&self) -> Result<Option<RunCancellation>> {
        let tx = self.conn.unchecked_transaction()?;
        let revision: Option<String> = tx
            .query_row(
                "SELECT revision FROM preview_run_cancellation WHERE run = ?1",
                [RUN],
                |row| row.get(0),
            )
            .optional()?;
        let Some(revision) = revision else {
            tx.commit()?;
            return Ok(None);
        };
        let rows = {
            let mut statement = tx.prepare(
                "SELECT task, state FROM invocation WHERE run = ?1 AND revision = ?2 ORDER BY task",
            )?;
            statement
                .query_map(params![RUN, revision], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?
        };
        let mut tasks = BTreeMap::new();
        for (task, state) in rows {
            let id = InvocationId {
                run: RUN.into(),
                revision: revision.clone(),
                task: task.clone(),
            };
            let resolution = match state.as_str() {
                "accepted" => Cancellation::AlreadyAccepted,
                "cancelled" => Cancellation::CancelledBeforeDispatch,
                "cancel_held" | "held" if super::hold::exclusion_released(&tx, &id)? => {
                    Cancellation::ExclusionReleased
                }
                "cancel_held" | "held" => Cancellation::HeldForRecovery,
                // The intent and every per-task decision commit together.
                _ => return Err(CommandError::Format),
            };
            tasks.insert(task, resolution);
        }
        tx.commit()?;
        if tasks.is_empty() {
            return Err(CommandError::Format);
        }
        Ok(Some(RunCancellation { tasks }))
    }

    pub(super) fn read_local_preview(
        tx: &Connection,
    ) -> Result<(Option<String>, Vec<TaskSnapshot>)> {
        let (revision, tasks, _) = Self::read_preview(tx, None, now(tx)?)?;
        Ok((revision, tasks))
    }

    pub(super) fn read_preview(
        tx: &Connection,
        deferral_scope: DeferralScope<'_>,
        at: i64,
    ) -> Result<(Option<String>, Vec<TaskSnapshot>, bool)> {
        let read = Self::read_preview_with_inputs(tx, deferral_scope, at)?;
        Ok((read.revision, read.tasks, read.deferred))
    }

    /// Route-level checks of the retained preview, without reading its task
    /// rows: one bounded set of singleton and flag reads per call.
    pub(super) fn read_preview_route(
        tx: &Connection,
        deferral_scope: DeferralScope<'_>,
    ) -> Result<PreviewRoute> {
        super::keyed_children::attachment(tx)?;
        let (expected, binding) = match deferral_scope {
            None => {
                super::ordinary_deferral::refuse_present(tx)?;
                (None, None)
            }
            Some((deployment, expected)) => {
                if expected.is_some() && !super::ordinary_deferral::enabled(tx)? {
                    return Err(CommandError::Format);
                }
                (
                    expected,
                    super::ordinary_deferral::single_binding(tx, deployment, expected)?,
                )
            }
        };
        let placed_root = super::ordinary_deferral::placed_root(tx)?;
        // The durable root: placed, or an unplaced scalar RetrySafe root.
        let checkpoint_root = super::ordinary_deferral::checkpoint_root(tx)?;
        if checkpoint_root.as_ref().is_some_and(|root| {
            expected.is_some_and(|expected| expected != root)
                || binding.as_ref().is_some_and(|(id, _)| id != root)
        }) {
            return Err(CommandError::Format);
        }
        let expected = expected.or(checkpoint_root.as_ref()).cloned();
        let authored_deferral = expected.is_some() || binding.is_some();
        let configured = super::preview_placement::mode(tx)?.map(|(installed, _)| installed);
        let control = predecessors::control_graph(tx)?;
        let deadlines = predecessors::deadline_graph(tx)?;
        let objects = ordinary_object::read(tx)?;
        let object_checkpoint = placed_root.is_some()
            && objects
                .as_ref()
                .is_some_and(|plan| plan.supports_placement());
        let named_graph = super::named_returns::local_graph(tx)?;
        let stock_named = if named_graph {
            super::ordinary_inputs::read_named(tx)?
        } else {
            None
        };
        let loss_recovery = loss_recovery_graph(tx)?;
        // Asset tasks join only a fresh, unconfigured scalar or object graph.
        let asset_graph = super::ordinary_assets::present(tx)?;
        if asset_graph
            && (authored_deferral
                || control
                || deadlines
                || loss_recovery
                || configured.is_some()
                || named_graph
                || super::preview_once::graph(tx)?
                || super::mapped_window_sink::present(tx)?
                || objects.as_ref().is_some_and(|plan| plan.linked)
                || super::preview_rerun_target::read_link(tx)?.is_some())
        {
            return Err(CommandError::Format);
        }
        if super::preview_once::graph(tx)?
            && (authored_deferral
                || control
                || deadlines
                || loss_recovery
                || configured.is_some()
                || objects.is_some()
                || named_graph
                || super::preview_rerun_target::read_link(tx)?.is_some()
                || !super::preview_retry::unconfigured_route(tx)?)
        {
            return Err(CommandError::Format);
        }
        if loss_recovery
            && (authored_deferral
                || control
                || configured.is_some()
                || objects.is_some()
                || named_graph
                || !super::preview_retry::unconfigured_route(tx)?)
        {
            return Err(CommandError::Format);
        }
        if authored_deferral
            && (control
                || configured.is_some() != placed_root.is_some()
                || (objects.is_some() && !object_checkpoint)
                || named_graph
                || super::preview_rerun_target::read_link(tx)?.is_some())
        {
            return Err(CommandError::Format);
        }
        if named_graph
            && (objects.is_some()
                || (configured.is_some() && stock_named.is_none())
                || control
                || deadlines
                || super::preview_rerun_target::read_link(tx)?.is_some())
        {
            return Err(CommandError::Format);
        }
        // Joins and cutoffs share only a fresh unconfigured object graph,
        // where they may also share one plan; scalar plans keep them apart.
        if objects.as_ref().is_some_and(|plan| {
            ((control || deadlines) && (plan.linked || configured.is_some()))
                || (configured.is_some() && !plan.supports_placement())
        }) {
            return Err(CommandError::Format);
        }
        if deadlines
            && ((control && objects.is_none())
                || configured.is_some()
                || super::preview_rerun_target::read_link(tx)?.is_some())
        {
            return Err(CommandError::Format);
        }
        if checkpoint_root != placed_root && (configured.is_some() || objects.is_some()) {
            return Err(CommandError::Format);
        }
        Ok(PreviewRoute {
            expected,
            binding,
            authored_deferral,
            configured,
            control,
            deadlines,
            objects,
            object_checkpoint,
            named_graph,
            stock_named,
            loss_recovery,
            checkpoint_root,
        })
    }

    pub(super) fn read_preview_with_inputs(
        tx: &Connection,
        deferral_scope: DeferralScope<'_>,
        at: i64,
    ) -> Result<PreviewRead> {
        let PreviewRoute {
            expected,
            binding,
            authored_deferral,
            configured,
            control,
            deadlines,
            objects,
            object_checkpoint,
            named_graph,
            stock_named,
            loss_recovery,
            checkpoint_root,
        } = Self::read_preview_route(tx, deferral_scope)?;
        let expected = expected.as_ref();
        let contract = output_contract();
        let artifact_contract = artifact_output_contract();
        let mut revision = None;
        let mut artifact_mode = None;
        let mut tasks = Vec::new();
        {
            let mut stmt = tx.prepare(
                "SELECT i.run, i.revision, i.task, i.predecessors, i.state, t.state,
                        t.deadline, a.commit_id,
                        CASE WHEN length(a.bundle) <= 512 THEN a.bundle END,
                        i.definition = i.revision AND (((i.output_contract IN (?2, ?3) OR i.named_only = 1) AND
                        (i.once_only = 1 OR (i.scope_count = 0 AND
                        NOT EXISTS (SELECT 1 FROM declared_write d
                            WHERE (d.run, d.revision, d.task) = (i.run, i.revision, i.task)) AND
                        NOT EXISTS (SELECT 1 FROM write_reservation w
                            WHERE (w.run, w.revision, w.task) = (i.run, i.revision, i.task)))))
                        OR (coalesce(substr(i.required_outputs, 1, ?6) = ?7, 0)
                            AND i.once_only = 0 AND i.scope_count > 0)) AND
                        (i.placement IS NOT NULL) = ?4 AND i.gated_dispatch = 0 AND
                        t.dispatch_gate IS NULL AND
                        NOT EXISTS (SELECT 1 FROM attempt x WHERE
                            (x.run, x.revision, x.task) = (i.run, i.revision, i.task)
                            AND (x.placement_revision IS NOT NULL) != ?4),
                        i.epoch, i.retry_delay_ms, i.retry_max, i.retry_exponential, f.eligible_at_ms, i.inputs,
                        i.epoch = 0 AND EXISTS (SELECT 1 FROM attempt x
                            WHERE (x.run, x.revision, x.task) = (i.run, i.revision, i.task)),
                        i.output_contract = ?3, i.placement, j.rule,
                        (i.once_only = 0 OR (i.scope_count > 0 AND i.retry_delay_ms IS NULL))
                            AND (i.required_outputs IS NULL
                                OR coalesce(substr(i.required_outputs, 1, ?6) = ?7, 0))
                            AND i.capture_contract IS NULL
                            AND i.consumption_contract IS NULL AND i.protected_binding IS NULL
                            AND i.protected_consumption IS NULL AND i.gated_recipe IS NULL
                            AND i.combined_plan IS NULL,
                        i.deadline_at_ms,
                        a.bundle IS NOT NULL,
                        a.captured = 0 AND a.reconciled = 0 AND a.consumption IS NULL,
                        i.named_only, i.named_returns IS NOT NULL, i.retry_safe, i.origin_required,
                        coalesce(substr(i.required_outputs, 1, ?6) = ?7, 0)
                 FROM invocation i LEFT JOIN attempt t USING (run, revision, task, epoch)
                 LEFT JOIN accepted a USING (run, revision, task, epoch)
                 LEFT JOIN preview_retry_failure f USING (run, revision, task, epoch)
                 LEFT JOIN preview_all_done j USING (run, revision, task)
                 WHERE i.run <> ?5
                 ORDER BY i.run, i.revision, i.task LIMIT ?1",
            )?;
            let mut rows = stmt.query(params![
                MAX_PLAN_TASKS + 1,
                objects
                    .as_ref()
                    .map_or(contract.as_str(), |plan| plan.digest.as_str()),
                objects
                    .as_ref()
                    .map_or(artifact_contract.as_str(), |plan| plan.digest.as_str()),
                configured.is_some(),
                super::preview_once::REPEAT_RUN,
                super::ordinary_assets::PIN_PREFIX.len() as i64,
                super::ordinary_assets::PIN_PREFIX,
            ])?;
            let mut matched_expected = expected.is_none();
            let mut matched_binding = binding.is_none();
            while let Some(row) = rows.next()? {
                let id = read_id(row)?;
                let retained = binding
                    .as_ref()
                    .filter(|(bound, _)| bound == &id)
                    .map(|(_, r)| r);
                let (deferred, wake) = (retained.is_some(), retained.and_then(|r| r.next_wake));
                matched_binding |= deferred;
                matched_expected |= expected == Some(&id);
                if tasks.len() >= MAX_PLAN_TASKS as usize
                    || !id.is_valid()
                    || id.run != RUN
                    || !valid_digest(&id.revision)
                    || !valid_digest(
                        row.get_ref(15)?
                            .as_str()
                            .map_err(|_| CommandError::Format)?,
                    )
                    || *revision.get_or_insert_with(|| id.revision.clone()) != id.revision
                    || !row.get::<_, bool>(9)?
                    || row.get::<_, bool>(16)?
                {
                    return Err(CommandError::Format);
                }
                let named = row.get::<_, bool>(24)?;
                if named != row.get::<_, bool>(25)? || (named && !named_graph) {
                    return Err(CommandError::Format);
                }
                if named {
                    super::named_returns::read_contract(tx, &id)?.ok_or(CommandError::Format)?;
                }
                let asset = row.get::<_, bool>(28)?;
                let mut asset_contract = if asset {
                    Some(super::ordinary_assets::read(tx, &id)?.ok_or(CommandError::Format)?)
                } else {
                    None
                };
                let artifacts = objects.is_none() && row.get::<_, bool>(17)?;
                let retry = read_retry_policy(row, 11)?;
                let retry_safe: bool = row.get(26)?;
                // Only the durable checkpoint root may re-enter after loss.
                let reentry = retry_safe && checkpoint_root.as_ref() == Some(&id);
                if (retry_safe
                    && !reentry
                    && (!loss_recovery
                        || retry.is_some()
                        || row.get::<_, Option<i64>>(21)?.is_some()))
                    || (loss_recovery
                        && (artifacts || !row.get::<_, bool>(20)? || row.get::<_, bool>(27)?))
                {
                    return Err(CommandError::Format);
                }
                if let Some(plan) = &objects
                    && (plan.revision != id.revision
                        || (plan.linked && retry.is_some())
                        || !row.get::<_, bool>(20)?)
                {
                    return Err(CommandError::Format);
                }
                if (control || deadlines || retry.is_some_and(|policy| policy.is_extended()))
                    && (artifacts || !row.get::<_, bool>(20)?)
                {
                    return Err(CommandError::Format);
                }
                if let Some(installed) = &configured {
                    if artifacts || id.revision != installed.graph_revision || control || deadlines
                    {
                        return Err(CommandError::Format);
                    }
                    let bytes: Vec<u8> = row.get(18)?;
                    let binding: TaskPlacement =
                        serde_json::from_slice(&bytes).map_err(|_| CommandError::Format)?;
                    if binding.task != id.task
                        || binding
                            .encode_for_submit()
                            .map_err(|_| CommandError::Format)?
                            != bytes
                    {
                        return Err(CommandError::Format);
                    }
                }
                // Asset tasks pin their own contract outside the shared mode.
                if !asset && *artifact_mode.get_or_insert(artifacts) != artifacts {
                    return Err(CommandError::Format);
                }
                let keys: String = row.get(3)?;
                let predecessors: Vec<String> =
                    serde_json::from_str(&keys).map_err(|_| CommandError::Format)?;
                if canonical_predecessors(&id, &predecessors).as_deref() != Some(&predecessors) {
                    return Err(CommandError::Format);
                }
                let terminal_rule = row
                    .get::<_, Option<i32>>(19)?
                    .map(|code| TerminalRule::from_code(code).ok_or(CommandError::Format))
                    .transpose()?;
                if named_graph
                    && ((if named {
                        !predecessors.is_empty()
                    } else {
                        predecessors.len() != 1 || artifacts
                    }) || retry.is_some()
                        || terminal_rule.is_some()
                        || !row.get::<_, bool>(20)?)
                {
                    return Err(CommandError::Format);
                }
                let state: String = row.get(4)?;
                let attempt: Option<String> = row.get(5)?;
                let commit: Option<String> = row.get(7)?;
                let bytes: Option<Vec<u8>> = row.get(8)?;
                let epoch: i64 = row.get(10)?;
                if retry_safe && !reentry {
                    validate_loss_prefix(tx, &id, epoch, at)?;
                }
                if (reentry
                    && (retry.is_some()
                        || epoch > super::ordinary_deferral::MAX_REENTRY_EPOCH
                        || (epoch > 1 && !deferred)))
                    || (!retry_safe
                        && epoch
                            > i64::from(retry.map_or(0, |p| p.max_retries))
                                + 1
                                + i64::from(deferred))
                    || (authored_deferral
                        && (artifacts
                            || !row.get::<_, bool>(20)?
                            || (!object_checkpoint
                                && (deferred || expected == Some(&id))
                                && !predecessors.is_empty())
                            || super::executable_origin::guarded(tx, &id)?
                            || tx.query_row(
                                "SELECT EXISTS (SELECT 1 FROM attempt
                                  WHERE (run,revision,task) = (?1,?2,?3) AND epoch > ?4)",
                                params![id.run, id.revision, id.task, epoch],
                                |r| r.get::<_, bool>(0),
                            )?))
                {
                    return Err(CommandError::Format);
                }
                let codec = objects
                    .as_ref()
                    .and_then(|plan| plan.objects.outputs.get(&id.task));
                if let Some(rule) = terminal_rule
                    && (predecessors.is_empty()
                        || retry.is_some()
                        || (rule.is_hook()
                            && (epoch > 1
                                || row.get::<_, String>(15)?
                                    != input_bindings_digest(&BTreeMap::new())?))
                        || (epoch > 0 && predecessors::terminal(tx, &id, &keys)?.is_none()))
                {
                    return Err(CommandError::Format);
                }
                let eligible_at: Option<i64> = row.get(14)?;
                let deadline_at_ms: Option<i64> = row.get(21)?;
                let expired = deadline_at_ms.filter(|deadline| *deadline <= at);
                let pending = || {
                    expired.map_or(TaskState::Queued, |deadline_at_ms| {
                        TaskState::DeadlineExpired { deadline_at_ms }
                    })
                };
                let state = match (state.as_str(), attempt.as_deref(), commit, bytes) {
                    ("ready", None, None, None) if epoch == 0 => pending(),
                    // A lost continuation of the placed RetrySafe root: the
                    // next segment re-enters the same committed checkpoint.
                    ("ready", Some("expired"), None, None) if reentry && deferred => expired
                        .map_or(
                            TaskState::Deferred {
                                eligible_at_ms: wake.ok_or(CommandError::Format)?,
                            },
                            |deadline_at_ms| TaskState::DeadlineExpired { deadline_at_ms },
                        ),
                    ("ready", Some("expired"), None, None) if retry_safe && !reentry => pending(),
                    ("cancelled", None, None, None) if epoch == 0 => TaskState::Cancelled,
                    ("cancelled", Some("expired"), None, None) if reentry && deferred => {
                        TaskState::Cancelled
                    }
                    ("cancelled", Some("deferred" | "retry_failed"), None, None) if deferred => {
                        TaskState::Cancelled
                    }
                    ("ready", Some("deferred"), None, None) if deferred && epoch == 1 => expired
                        .map_or(
                            TaskState::Deferred {
                                eligible_at_ms: wake.ok_or(CommandError::Format)?,
                            },
                            |deadline_at_ms| TaskState::DeadlineExpired { deadline_at_ms },
                        ),
                    ("ready", Some("retry_failed"), None, None) => expired.map_or(
                        TaskState::RetryWaiting {
                            eligible_at_ms: (if deferred { wake } else { eligible_at })
                                .ok_or(CommandError::Format)?,
                        },
                        |deadline_at_ms| TaskState::DeadlineExpired { deadline_at_ms },
                    ),
                    ("claimed", Some("dispatch"), None, None)
                        if expired.is_none() && row.get::<_, i64>(6)? > at =>
                    {
                        TaskState::InFlight
                    }
                    ("claimed", Some("dispatch"), None, None)
                        if reentry
                            && epoch < super::ordinary_deferral::MAX_REENTRY_EPOCH
                            && epoch > 1 =>
                    {
                        pending()
                    }
                    ("claimed", Some("dispatch"), None, None) if retry_safe && !reentry => {
                        pending()
                    }
                    ("held" | "cancel_held", Some("expired"), None, None)
                        if retry_safe && !reentry =>
                    {
                        TaskState::Held
                    }
                    ("claimed", Some("dispatch"), None, None)
                    | ("held" | "cancel_held", Some("held"), None, None)
                    | ("cancel_held", Some("retry_failed"), None, None) => TaskState::Held,
                    ("accepted", Some("accepted"), Some(commit), _)
                        if valid_key(&commit) && asset_contract.is_some() =>
                    {
                        let contract = asset_contract.take().ok_or(CommandError::Format)?;
                        let receipt = lookup(tx, NAMESPACE, &commit)?
                            .ok_or(CommandError::Format)?
                            .completion;
                        if receipt.fence.invocation != id || !row.get::<_, bool>(23)? {
                            return Err(CommandError::Format);
                        }
                        let worker = receipt.fence.worker_incarnation;
                        match receipt.status {
                            OutcomeStatus::Succeeded => {
                                let bundle = Self::read_bundle_at(tx, NAMESPACE, &commit)?
                                    .ok_or(CommandError::Format)?;
                                if bundle.outcome_digest() != receipt.outcome
                                    || !contract.matches(&bundle, &commit)
                                {
                                    return Err(CommandError::Format);
                                }
                                TaskState::AssetSucceeded {
                                    worker,
                                    commit,
                                    bundle,
                                    contract,
                                }
                            }
                            OutcomeStatus::Failed => {
                                failure_state(worker, &receipt.outcome, objects.is_some())
                                    .ok_or(CommandError::Format)?
                            }
                        }
                    }
                    ("accepted", Some("accepted"), Some(commit), bytes) if valid_key(&commit) => {
                        if loss_recovery && !row.get::<_, bool>(23)? {
                            return Err(CommandError::Format);
                        }
                        if objects.is_some()
                            && (bytes.is_some() != row.get::<_, bool>(22)?
                                || !row.get::<_, bool>(23)?)
                        {
                            return Err(CommandError::Format);
                        }
                        let receipt = lookup(tx, NAMESPACE, &commit)?
                            .ok_or(CommandError::Format)?
                            .completion;
                        if receipt.fence.invocation != id
                            || !tx.query_row(
                                "SELECT EXISTS(SELECT 1 FROM worker w
                                 JOIN deployment_history h ON h.incarnation = w.deployment
                                 WHERE w.incarnation = ?1 AND w.deployment = ?2)",
                                params![
                                    receipt.fence.worker_incarnation,
                                    receipt.fence.deployment.incarnation
                                ],
                                |row| row.get::<_, bool>(0),
                            )?
                        {
                            return Err(CommandError::Format);
                        }
                        let worker = receipt.fence.worker_incarnation;
                        match (receipt.status, bytes) {
                            (OutcomeStatus::Succeeded, _) if named => {
                                let (_, bundle) =
                                    super::named_returns::read_accepted(tx, &commit, NAMESPACE)?
                                        .ok_or(CommandError::Format)?;
                                if stock_named.is_some() {
                                    let contract = super::named_returns::read_contract(tx, &id)?
                                        .ok_or(CommandError::Format)?;
                                    TaskState::StockNamedSucceeded {
                                        worker,
                                        bundle,
                                        contract,
                                    }
                                } else {
                                    TaskState::NamedSucceeded { worker, bundle }
                                }
                            }
                            (OutcomeStatus::Failed, None) if named => {
                                super::named_returns::read_accepted(tx, &commit, NAMESPACE)?;
                                failure_state(worker, &receipt.outcome, true)
                                    .ok_or(CommandError::Format)?
                            }
                            (OutcomeStatus::Failed, None) => failure_state(
                                worker,
                                &receipt.outcome,
                                objects.is_some() || named_graph,
                            )
                            .ok_or(CommandError::Format)?,
                            (OutcomeStatus::Succeeded, Some(bytes)) => {
                                let bundle = bundle::decode_retained_bundle(
                                    &bytes,
                                    true,
                                    &receipt.outcome,
                                    NAMESPACE,
                                )?;
                                if objects.is_some() {
                                    if !ordinary_object::matches_success(&bundle, codec) {
                                        return Err(CommandError::Format);
                                    }
                                } else if !(bundle.is_inline_ordinary()
                                    || artifacts && preview_artifact(&bundle).is_some())
                                {
                                    return Err(CommandError::Format);
                                }
                                match codec {
                                    Some(codec) => TaskState::ObjectSucceeded {
                                        worker,
                                        bundle,
                                        codec: codec.clone(),
                                    },
                                    None => TaskState::Succeeded { worker, bundle },
                                }
                            }
                            _ => return Err(CommandError::Format),
                        }
                    }
                    _ => return Err(CommandError::Format),
                };
                tasks.push(TaskSnapshot {
                    name: id.task,
                    predecessors,
                    terminal_rule,
                    state,
                });
            }
            if !matched_expected {
                return Err(CommandError::Format);
            }
            if !matched_binding {
                return Err(CommandError::Format);
            }
        }
        if named_graph {
            let roots: Vec<_> = tasks
                .iter()
                .filter(|task| task.predecessors.is_empty())
                .collect();
            if roots.len() != 1
                || !(1..=if stock_named.is_some() { 3 } else { 2 }).contains(&tasks.len())
                || tasks.iter().any(|task| {
                    !task.predecessors.is_empty()
                        && task.predecessors.as_slice() != [roots[0].name.as_str()]
                })
            {
                return Err(CommandError::Format);
            }
        }
        if let Some(plan) = &objects
            && (tasks.is_empty()
                || (!plan.linked
                    && !plan
                        .objects
                        .outputs
                        .keys()
                        .all(|name| tasks.iter().any(|task| task.name == *name))))
        {
            return Err(CommandError::Format);
        }
        if configured.is_some_and(|installed| {
            usize::try_from(installed.task_count).ok() != Some(tasks.len())
        }) {
            return Err(CommandError::Format);
        }
        if control {
            let count: u32 = tx.query_row(
                "SELECT count(*) FROM (SELECT 1 FROM preview_all_done LIMIT ?1)",
                [MAX_PLAN_TASKS + 1],
                |r| r.get(0),
            )?;
            if tasks
                .iter()
                .filter(|task| task.terminal_rule.is_some())
                .count()
                != count as usize
                || super::preview_rerun_target::read_link(tx)?.is_some()
            {
                return Err(CommandError::Format);
            }
        }
        if deadlines {
            let invalid: bool = tx.query_row(
                "SELECT EXISTS (
                    SELECT 1 FROM attempt a JOIN invocation i USING (run, revision, task)
                    WHERE i.deadline_at_ms IS NOT NULL AND a.deadline > i.deadline_at_ms
                    UNION ALL SELECT 1 FROM accepted c JOIN attempt a USING (run, revision, task, epoch)
                    JOIN invocation i USING (run, revision, task)
                    WHERE (c.cutoff_accepted_at_ms IS NULL) != (i.deadline_at_ms IS NULL)
                       OR c.cutoff_accepted_at_ms >= a.deadline
                )",
                [],
                |r| r.get(0),
            )?;
            if invalid {
                return Err(CommandError::Format);
            }
        }
        super::preview_retry::validate_projected_history(
            tx,
            NAMESPACE,
            objects.as_ref(),
            binding.as_ref().map(|(id, _)| id),
        )?;
        validate_closed_graph(&tasks)?;
        Ok(PreviewRead {
            revision,
            tasks,
            deferred: binding.is_some(),
            inputs: if stock_named.is_some() {
                None
            } else {
                super::ordinary_inputs::read(tx)?
            },
            stock_named,
        })
    }
}

/// An unconfigured graph whose tasks may run again after loss. A durable
/// checkpoint root's `RetrySafe` declaration only permits re-entry from its
/// committed checkpoint and does not make its graph a loss-recovery graph.
pub(super) fn loss_recovery_graph(tx: &Connection) -> Result<bool> {
    let root = if super::ordinary_deferral::enabled(tx)? {
        "AND NOT EXISTS (SELECT 1 FROM placed_deferral_root r
             WHERE (r.run, r.revision, r.task) = (i.run, i.revision, i.task))
         AND NOT EXISTS (SELECT 1 FROM unplaced_reentry_root r
             WHERE (r.run, r.revision, r.task) = (i.run, i.revision, i.task))"
    } else {
        ""
    };
    Ok(tx.query_row(
        &format!("SELECT EXISTS (SELECT 1 FROM invocation i WHERE i.run = ?1 AND i.retry_safe = 1 {root})
            AND EXISTS (SELECT 1 FROM deployment WHERE singleton = 1 AND namespace = ?2)"),
        params![RUN, NAMESPACE],
        |row| row.get(0),
    )?)
}

/// Every epoch before the current fence must be the original, unaccepted
/// attempt with a persisted expiry decision. No classified failure, missing
/// generation, or future attempt can stand in for that history.
fn validate_loss_prefix(tx: &Connection, id: &InvocationId, epoch: i64, at: i64) -> Result<()> {
    let mut stmt = tx.prepare(
        "SELECT a.epoch, a.id, a.worker, a.deployment, a.deadline, a.state, h.sequence,
                c.epoch IS NOT NULL, a.placement_revision IS NULL AND a.dispatch_gate IS NULL
                    AND a.named_input IS NULL AND (a.state != 'dispatch' OR a.deployment =
                        (SELECT incarnation FROM deployment WHERE singleton = 1)),
                f.epoch IS NOT NULL
         FROM attempt a JOIN worker w ON w.incarnation = a.worker AND w.deployment = a.deployment
         JOIN deployment_history h ON h.incarnation = a.deployment
         LEFT JOIN accepted c USING (run, revision, task, epoch)
         LEFT JOIN preview_retry_failure f USING (run, revision, task, epoch)
         WHERE (a.run, a.revision, a.task) = (?1, ?2, ?3) ORDER BY a.epoch",
    )?;
    let mut rows = stmt.query(params![id.run, id.revision, id.task])?;
    let (mut seen, mut prior_deadline, mut prior_deployment) = (0, 0, 0);
    while let Some(row) = rows.next()? {
        let current: i64 = row.get(0)?;
        let deadline: i64 = row.get(4)?;
        let state = row.get_ref(5)?.as_str().map_err(|_| CommandError::Format)?;
        let deployment: i64 = row.get(6)?;
        let accepted: bool = row.get(7)?;
        if current > epoch
            || current.checked_sub(1) != Some(seen)
            || deadline <= prior_deadline
            || deployment < prior_deployment
            || !row.get::<_, bool>(8)?
            || row.get::<_, bool>(9)?
            || (state == "expired" && deadline > at)
            || (current < epoch && state != "expired")
            || accepted != (state == "accepted")
        {
            return Err(CommandError::Format);
        }
        for key in 1..=3 {
            if !valid_key(
                row.get_ref(key)?
                    .as_str()
                    .map_err(|_| CommandError::Format)?,
            ) {
                return Err(CommandError::Format);
            }
        }
        (seen, prior_deadline, prior_deployment) = (current, deadline, deployment);
    }
    if seen != epoch {
        return Err(CommandError::Format);
    }
    Ok(())
}

fn has_dispatch(tx: &Connection) -> Result<bool> {
    // Even a claim which expired after the scan still needs recovery.
    Ok(tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM attempt WHERE state = 'dispatch')",
        [],
        |r| r.get(0),
    )?)
}

fn validate_closed_graph(tasks: &[TaskSnapshot]) -> Result<()> {
    // Row order is by key, not topological order. Reject missing parents and
    // cycles without consulting source or treating blocked work as failed.
    // Linear in tasks plus edges, so whole-plan reads stay bounded at scale.
    let edges = tasks
        .iter()
        .map(|task| (task.name.as_str(), task.predecessors.as_slice()));
    if flow_model::preview_submission::closed_acyclic(edges) {
        Ok(())
    } else {
        Err(CommandError::Format)
    }
}

pub(super) fn require_fresh(tx: &Connection) -> Result<()> {
    let occupied: bool = tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM invocation)
             OR EXISTS (SELECT 1 FROM preview_rerun_link)
             OR EXISTS (SELECT 1 FROM deployment WHERE preview_rerun_digest IS NOT NULL)
             OR EXISTS (SELECT 1 FROM preview_placement)
             OR EXISTS (SELECT 1 FROM preview_environment)
             OR EXISTS (SELECT 1 FROM preview_object_plan)
             OR EXISTS (SELECT 1 FROM placement_policy)
             OR EXISTS (SELECT 1 FROM worker)
             OR EXISTS (SELECT 1 FROM trigger_evaluation)
             OR EXISTS (SELECT 1 FROM trigger_request_intent)
             OR EXISTS (SELECT 1 FROM catalog_task_cut)
             OR EXISTS (SELECT 1 FROM deployment_history WHERE sequence != 1)",
        [],
        |row| row.get(0),
    )?;
    if occupied {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

pub fn failed_outcome() -> String {
    flow_model::identity::blob_digest(b"rustflow/local-preview/v1/redacted-failure")
}

pub fn matches_scalar_failure(digest: &str) -> bool {
    digest == failed_outcome() || ResourceFailure::from_digest(digest).is_some()
}

#[doc(hidden)]
pub fn failure_state(worker: String, digest: &str, object: bool) -> Option<TaskState> {
    if digest == failed_outcome() {
        return Some(TaskState::Failed {
            worker,
            resource: None,
        });
    }
    if let Some(resource) = ResourceFailure::from_digest(digest) {
        return Some(TaskState::Failed {
            worker,
            resource: Some(resource),
        });
    }
    if object {
        let stage = ObjectFailure::from_digest(digest)?;
        return Some(TaskState::ObjectFailed { worker, stage });
    }
    None
}

#[cfg(test)]
mod tests;

/// Apply the exact-name native cancellation decision to one listed task of
/// an already validated preview read, inside the caller's write transaction.
fn cancel_preview_task(
    tx: &Connection,
    deployment: &Deployment,
    preview: &PreviewRead,
    task: &str,
) -> Result<Cancellation> {
    let id = InvocationId {
        run: RUN.into(),
        revision: preview.revision.clone().ok_or(CommandError::Format)?,
        task: task.into(),
    };
    if preview
        .stock_named
        .as_ref()
        .is_some_and(|plan| plan.is_consumer(&id))
        && super::preview_placement::installed(tx)?.is_some()
    {
        let stored = read_invocation(tx, &id)?.ok_or(CommandError::Format)?;
        // A sealed configured consumer can be cancelled only before
        // its first dispatch. Private claims and their fences stay
        // subject to the existing route.
        if stored.epoch == 0 && matches!(stored.state.as_str(), "ready" | "cancelled") {
            return cancel_stored(tx, deployment, stored);
        }
    }
    cancel_in_transaction(tx, deployment, &id)
}
