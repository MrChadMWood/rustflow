//! Stable local-preview projection over the ordinary native task schema.

use super::*;
use flow_model::preview_submission::{
    PreviewBudgets, PreviewSubmission, TerminalRule, TerminalRules, validate_preview_plan,
};
use flow_store::native_task::PreviewOnceScopes;
use flow_store::native_task::local_preview::{
    MAX_PLAN_TASKS, NAMESPACE, OrdinaryInputBindings, READY_PAGE, ROUTE_TASKS, RUN, TaskSnapshot,
    TaskState, artifact_output_contract, failure_state, input_bindings_digest,
    matches_scalar_failure, output_contract, preview_artifact,
};
use std::collections::{BTreeMap, BTreeSet};

mod configured_placement;
#[cfg(target_os = "linux")]
mod ordinary_ancestry;
#[cfg(target_os = "linux")]
pub(super) use ordinary_ancestry::read_ordinary_ancestry_at;
pub(super) mod ordinary_inputs;
mod preprovision;
#[cfg(target_os = "linux")]
mod recovery;
#[cfg(target_os = "linux")]
pub use recovery::RetainedObjects;
#[cfg(target_os = "linux")]
pub(super) use recovery::{
    read_passive_named_ancestry_at, validate_inactive_named_link_metadata,
    validate_inactive_placed_named_metadata,
};
mod rerun_source;
mod rerun_target;
pub(super) mod stock_named;
#[cfg(feature = "unix-control")]
pub(super) use rerun_target::initialize_preview;

pub struct PreviewInspection {
    pub tasks: Vec<TaskSnapshot>,
    pub link: Option<flow_store::native_task::local_preview::PreviewRerun>,
    pub placement_revision: Option<i64>,
    pub object_plan: Option<flow_model::ordinary_object::ObjectPlan>,
    /// The durable run-wide cancellation intent and each task's resolution.
    pub run_cancellation: Option<RunCancellation>,
    /// The plan's recorded task, exchange and staging budgets, if configured.
    pub budgets: Option<PreviewBudgets>,
}

impl PostgresTasks {
    /// Read one passive snapshot, including on an inactive copy. This does
    /// not provide a handle that can register workers or enter resume.
    pub fn inspect_local_preview(client: &mut Client) -> Result<PreviewInspection, Error> {
        let mut tx = read_transaction(client)?;
        require_preview_server(&mut tx)?;
        let (deployment, active) = preview_identity(&mut tx)?;
        let objects = ordinary_object::read(&mut tx, &deployment)?;
        let owned = !active && placement::read_head_state(&mut tx)?.owned_domains;
        #[cfg(target_os = "linux")]
        let named = !active && stock_named::present(&mut tx)?;
        #[cfg(target_os = "linux")]
        let checkpoint = !active && !named && ordinary_deferral::has_evidence(&mut tx)?;
        #[cfg(not(target_os = "linux"))]
        let (named, checkpoint) = (false, false);
        let tasks = if owned {
            #[cfg(target_os = "linux")]
            {
                recovery::read_owned_history(&mut tx, &deployment, active)?
            }
            #[cfg(not(target_os = "linux"))]
            return Err(Error::UnsupportedFormat);
        } else if named {
            #[cfg(target_os = "linux")]
            {
                recovery::read_named_history(&mut tx, &deployment)?
            }
            #[cfg(not(target_os = "linux"))]
            return Err(Error::UnsupportedFormat);
        } else if checkpoint {
            #[cfg(target_os = "linux")]
            {
                recovery::read_checkpoint_history(&mut tx, &deployment, active)?
            }
            #[cfg(not(target_os = "linux"))]
            return Err(Error::UnsupportedFormat);
        } else {
            ordinary_inputs::read(&mut tx, &deployment, objects.as_ref())?;
            read_tasks_with_objects(&mut tx, &deployment, None, objects.as_ref())?
        };
        if tasks.is_empty() {
            return Err(Error::Invariant);
        }
        let view = PreviewInspection {
            tasks,
            link: rerun_target::read_validated_link(&mut tx)?,
            placement_revision: placement::read_head(&mut tx)?,
            object_plan: objects.map(|plan| plan.objects),
            run_cancellation: read_run_cancellation(&mut tx)?,
            budgets: read_budgets(&mut tx)?,
        };
        tx.commit()?;
        Ok(view)
    }

    /// Initialize a fresh preview in a dedicated, precreated PostgreSQL 16+
    /// database. Schema and identity commit together; no database is created.
    pub fn initialize_local_preview(mut client: Client) -> Result<Self, Error> {
        let mut tx = transaction(&mut client)?;
        let deployment = rerun_target::initialize_preview(&mut tx, None)?;
        tx.commit()?;
        Ok(Self {
            client: RefCell::new(client),
            deployment,
            object_storage: Default::default(),
            report: Default::default(),
        })
    }

    /// Open an existing preview using a separate session. Does not initialize,
    /// activate, or repair the database. The returned handle is incarnation-bound.
    pub fn open_local_preview(mut client: Client) -> Result<Self, Error> {
        let mut tx = read_transaction(&mut client)?;
        require_preview_server(&mut tx)?;
        let deployment = preview_deployment(&mut tx)?;
        tx.commit()?;
        Ok(Self {
            client: RefCell::new(client),
            deployment,
            object_storage: Default::default(),
            report: Default::default(),
        })
    }

    /// Inspect applied domain ownership, or validated historical ownership on
    /// an inactive copy. This read never attaches a command owner.
    #[cfg(target_os = "linux")]
    pub fn inspect_local_preview_owned(
        client: &mut Client,
    ) -> Result<(Deployment, bool, OwnedPlacement), Error> {
        let mut tx = read_transaction(client)?;
        require_preview_server(&mut tx)?;
        let (deployment, active) = preview_identity(&mut tx)?;
        if !active {
            recovery::read_owned_history(&mut tx, &deployment, active)?;
        }
        let placement = owned_domain::read_placement(&mut tx)?;
        tx.commit()?;
        Ok((deployment, active, placement))
    }

    /// Register an entire ordinary DAG in an empty preview. No task is
    /// visible until every invocation and its exact pins have committed.
    pub fn submit_local_preview_plan(
        &mut self,
        tasks: &[PreviewSubmission<'_>],
    ) -> Result<(), Error> {
        self.submit_local_preview_plan_with_inputs(tasks, None)
    }

    /// Install the ordinary graph and its optional supplied-input evidence in
    /// the same transaction, before any worker can observe it.
    pub fn submit_local_preview_plan_with_inputs(
        &mut self,
        tasks: &[PreviewSubmission<'_>],
        inputs: Option<&OrdinaryInputBindings>,
    ) -> Result<(), Error> {
        validate_preview_plan(tasks)?;
        // Structural validation guarantees a non-empty plan with common run
        // and output contract pins. Require the reserved preview values.
        validate(ordinary_retry::preview_invocation(tasks[0].invocation))?;

        self.command(|tx| {
            submit_plan_in(
                tx,
                &self.deployment,
                tasks,
                inputs,
                &BTreeMap::new(),
                None,
                &TerminalRules::new(),
                None,
            )
        })
    }

    /// Verify the complete retained graph in one read-only snapshot before resume.
    pub fn verify_local_preview_plan(&self, tasks: &[PreviewSubmission<'_>]) -> Result<(), Error> {
        self.verify_local_preview_plan_with_inputs(tasks, None)
    }

    pub fn verify_local_preview_plan_with_inputs(
        &self,
        tasks: &[PreviewSubmission<'_>],
        inputs: Option<&OrdinaryInputBindings>,
    ) -> Result<(), Error> {
        validate_preview_plan(tasks)?;
        validate(ordinary_retry::preview_invocation(tasks[0].invocation))?;
        self.inspect_preview(|tx| {
            verify_plan_in(
                tx,
                &self.deployment,
                tasks,
                inputs,
                &BTreeMap::new(),
                None,
                &TerminalRules::new(),
                None,
            )
        })
    }

    /// Cancel one exact name in an existing ordinary local preview. An admitted
    /// attempt is fenced and held, not physically stopped or released.
    pub fn cancel_local_preview_task(&mut self, task: &str) -> Result<Cancellation, Error> {
        validate(valid_key(task))?;
        self.command(|tx| {
            require_preview(tx, &self.deployment)?;
            // Use the native claim lock order: deployment, placement, invocation.
            placement::lock_head(tx, false)?;
            let rows = tx.query(
                "SELECT run, revision, task FROM flow_native_v1.invocation
                 WHERE run = $1 AND task = $2 LIMIT 2",
                &[&RUN, &task],
            )?;
            let id = match rows.as_slice() {
                [] => {
                    read_tasks(tx, &self.deployment, None)?;
                    return Ok(Cancellation::NotFound);
                }
                [row] => invocation_id(row),
                _ => return Err(Error::Invariant),
            };
            validate(id.is_valid())?;
            let locked = lock_invocation(tx, &id)?.ok_or(Error::Invariant)?;
            // Read and validate the preview pins after acquiring the invocation
            // lock: claim, retry recording and completion may have won first.
            read_tasks(tx, &self.deployment, Some(&id))?;
            cancel_locked(tx, &self.deployment, &locked)
        })
    }

    /// Record one durable run-wide cancellation intent and apply the same
    /// per-task native decision to every task, under the claim lock order,
    /// in one transaction. Accepted completions that already won stay
    /// accepted and dispatched work is held; nothing else can start. A repeat
    /// returns the same per-task resolutions without changing state.
    pub fn cancel_local_preview_run(&mut self) -> Result<RunCancellation, Error> {
        self.command(|tx| {
            require_preview(tx, &self.deployment)?;
            placement::lock_head(tx, false)?;
            let rows = tx.query(
                "SELECT run, revision, task FROM flow_native_v1.invocation
                 ORDER BY run, revision, task LIMIT $1",
                &[&i64::from(MAX_PLAN_TASKS + 1)],
            )?;
            if rows.is_empty() || rows.len() > MAX_PLAN_TASKS as usize {
                return Err(Rejection::Conflict.into());
            }
            let mut locked = Vec::with_capacity(rows.len());
            for row in &rows {
                let id = invocation_id(row);
                validate(id.is_valid())?;
                // Refuse rather than leave a foreign invocation runnable.
                if id.run != RUN || id.revision != invocation_id(&rows[0]).revision {
                    return Err(Rejection::Conflict.into());
                }
                locked.push(lock_invocation(tx, &id)?.ok_or(Error::Invariant)?);
            }
            // A deliberate once repeat recorded while this listing waited on
            // a lock submitted a replacement outside the run: refuse rather
            // than leave it runnable outside the run-wide intent.
            if tx
                .query_one(
                    "SELECT EXISTS (SELECT 1 FROM flow_native_v1.invocation WHERE run <> $1)",
                    &[&RUN],
                )?
                .try_get::<_, bool>(0)?
            {
                return Err(Rejection::Conflict.into());
            }
            // Validate the preview pins after acquiring every invocation lock;
            // claims, retries and completions may have won first.
            let listed = read_tasks(tx, &self.deployment, None)?
                .into_iter()
                .map(|row| row.name)
                .collect::<BTreeSet<_>>();
            if listed
                != locked
                    .iter()
                    .map(|row| row.invocation.id.task.clone())
                    .collect()
            {
                return Err(Rejection::Conflict.into());
            }
            let at = clock_ms(tx)?.max(1);
            tx.execute(
                "UPDATE flow_native_v1.local_preview_v1 SET run_cancel_requested_ms = $1
                 WHERE singleton AND run_cancel_requested_ms IS NULL",
                &[&at],
            )?;
            let mut tasks = BTreeMap::new();
            for invocation in &locked {
                let outcome = cancel_locked(tx, &self.deployment, invocation)?;
                if outcome == Cancellation::NotFound {
                    return Err(Error::Invariant);
                }
                tasks.insert(invocation.invocation.id.task.clone(), outcome);
            }
            Ok(RunCancellation { tasks })
        })
    }

    /// Record the submitted plan's budgets once for source-free inspection.
    /// The plan revision already pins them; an exact replay is accepted and
    /// a different value is a conflict.
    pub fn record_local_preview_budgets(
        &mut self,
        revision: &str,
        budgets: PreviewBudgets,
    ) -> Result<(), Error> {
        if !budgets.is_valid() {
            return Err(Rejection::Invalid.into());
        }
        self.command(|tx| {
            require_preview(tx, &self.deployment)?;
            let submitted: bool = tx
                .query_one(
                    "SELECT EXISTS (SELECT 1 FROM flow_native_v1.invocation
                     WHERE run = $1 AND revision = $2)",
                    &[&RUN, &revision],
                )?
                .try_get(0)?;
            if !submitted {
                return Err(Rejection::Conflict.into());
            }
            let row = tx.query_one(
                "SELECT task_budget_ms, exchange_budget_ms, staging_budget_ms
                 FROM flow_native_v1.local_preview_v1 WHERE singleton FOR UPDATE",
                &[],
            )?;
            match budgets_from(&row)? {
                Some(stored) if stored == budgets => Ok(()),
                Some(_) => Err(Rejection::Conflict.into()),
                None => {
                    let value = |ms: u32| i32::try_from(ms).map_err(|_| Error::Invariant);
                    tx.execute(
                        "UPDATE flow_native_v1.local_preview_v1 SET task_budget_ms = $1,
                             exchange_budget_ms = $2, staging_budget_ms = $3 WHERE singleton",
                        &[
                            &value(budgets.task_ms)?,
                            &value(budgets.exchange_ms)?,
                            &value(budgets.staging_ms)?,
                        ],
                    )?;
                    Ok(())
                }
            }
        })
    }

    /// The recorded plan budgets, if the plan configured any.
    pub fn local_preview_budgets(&self) -> Result<Option<PreviewBudgets>, Error> {
        self.inspect_preview(|tx| read_budgets(tx))
    }

    /// Work is natively ready or has a dispatch still active in native state,
    /// even when its deadline has passed. Check against one validated snapshot.
    pub fn local_preview_has_work(&self) -> Result<bool, Error> {
        self.local_preview_has_work_except(&BTreeSet::new())
    }

    /// Whether to keep draining a local cohort, ignoring ready tasks for
    /// which the cohort has no compatible member. Still supervise dispatches.
    #[doc(hidden)]
    pub fn local_preview_has_work_except(
        &self,
        uncovered: &BTreeSet<String>,
    ) -> Result<bool, Error> {
        self.inspect_preview(|tx| has_work_in(tx, &self.deployment, uncovered))
    }

    /// Read exact retained results without changing expired claims or otherwise
    /// making work runnable. Expired dispatches are displayed as held. Artifact
    /// results contain metadata only; this command does not read the CAS.
    pub fn local_preview_snapshot(&self) -> Result<Vec<TaskSnapshot>, Error> {
        self.inspect_preview(|tx| snapshot_in(tx, &self.deployment))
    }

    pub(super) fn inspect_preview<T>(
        &self,
        f: impl FnOnce(&mut Transaction<'_>) -> Result<T, Error>,
    ) -> Result<T, Error> {
        self.inspect(|tx| {
            require_preview(tx, &self.deployment)?;
            f(tx)
        })
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn submit_plan_in(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    tasks: &[PreviewSubmission<'_>],
    inputs: Option<&OrdinaryInputBindings>,
    deadlines: &BTreeMap<String, i64>,
    checkpoint: Option<&InvocationId>,
    rules: &TerminalRules,
    once: Option<&PreviewOnceScopes>,
) -> Result<(), Error> {
    prepare_fresh_plan(tx, deployment)?;
    if let Some(once) = once {
        validate_once_plan(deployment, tasks, deadlines, checkpoint, rules, once)?;
        // Declared once-only tasks pin the ungated once route and their
        // complete write declaration; they retain no retry policy.
        for task in tasks {
            let writes = once.get(&task.invocation.id.task);
            if !placement::submit_bound_in(
                tx,
                task.invocation,
                None,
                task.predecessors,
                writes,
                None,
                Some(match writes {
                    Some(_) => placement::CompletionPin::Once { gated: false },
                    None => placement::CompletionPin::PreviewRetry(task.retry),
                }),
            )? {
                return Err(Rejection::Conflict.into());
            }
        }
        return ordinary_inputs::pin(tx, deployment, &tasks[0].invocation.id.revision, inputs);
    }
    insert_plan_with(tx, tasks, &BTreeMap::new(), |task| {
        if checkpoint == Some(&task.invocation.id) {
            return placement::CompletionPin::PreviewDeferral(
                deadlines.get(&task.invocation.id.task).copied(),
            );
        }
        match deadlines.get(&task.invocation.id.task) {
            Some(&cutoff) => placement::CompletionPin::PreviewCutoff(Some(cutoff)),
            None => placement::CompletionPin::PreviewRetry(task.retry),
        }
    })?;
    let revision = &tasks[0].invocation.id.revision;
    ordinary_inputs::pin(tx, deployment, revision, inputs)?;
    insert_terminal_rules(tx, revision, rules)
}

/// Install immutable terminal rules after every invocation of the fresh plan.
pub(super) fn insert_terminal_rules(
    tx: &mut impl TransactionSql,
    revision: &str,
    rules: &TerminalRules,
) -> Result<(), Error> {
    if !rules.is_empty() {
        let (names, codes): (Vec<_>, Vec<_>) = rules
            .iter()
            .map(|(name, &rule)| (name.as_str(), rule as i32))
            .unzip();
        if tx.execute(
            "INSERT INTO flow_native_v1.preview_all_done (run, revision, task, rule)
             SELECT $1, $2, task, rule FROM unnest($3::text[], $4::integer[]) AS p(task, rule)",
            &[&RUN, &revision, &names, &codes],
        )? != rules.len() as u64
        {
            return Err(Error::Invariant);
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) fn verify_plan_in(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    tasks: &[PreviewSubmission<'_>],
    inputs: Option<&OrdinaryInputBindings>,
    deadlines: &BTreeMap<String, i64>,
    checkpoint: Option<&InvocationId>,
    rules: &TerminalRules,
    once: Option<&PreviewOnceScopes>,
) -> Result<(), Error> {
    if let Some(once) = once {
        validate_once_plan(deployment, tasks, deadlines, checkpoint, rules, once)?;
    }
    if placement::read_head(tx)?.is_some() || rerun_target::read_link(tx)?.is_some() {
        return Err(Rejection::Conflict.into());
    }
    let objects = ordinary_object::read(tx, deployment)?;
    if objects.is_some() {
        return Err(Rejection::Conflict.into());
    }
    let snapshots = read_tasks_with_objects(tx, deployment, None, None)?;
    if snapshots.len() != tasks.len()
        || !snapshots
            .iter()
            .filter_map(|task| task.terminal_rule.map(|rule| (&task.name, rule)))
            .eq(rules.iter().map(|(name, &rule)| (name, rule)))
    {
        return Err(Rejection::Conflict.into());
    }
    ordinary_inputs::verify(tx, deployment, None, inputs)?;
    let retained = ordinary_deferral::root(tx)?;
    if retained.as_ref() != checkpoint {
        return Err(Rejection::Conflict.into());
    }
    for task in tasks {
        if let Some(writes) = once.and_then(|once| once.get(&task.invocation.id.task)) {
            verify_once_pins(tx, task, writes)?;
        } else if task.invocation.loss_policy == LossPolicy::RetrySafe {
            // The validated scalar projection above checked the route and
            // expiry history. Also require the exact source and loss-policy pins.
            let retained =
                read_invocation(tx, &task.invocation.id, false)?.ok_or(Rejection::Stale)?;
            if &retained.invocation != task.invocation || retained.predecessors != task.predecessors
            {
                return Err(Rejection::Conflict.into());
            }
        } else {
            ordinary_retry::verify_preview_pins_with_cutoff(
                tx,
                task.invocation,
                task.predecessors,
                task.retry,
                None,
                deadlines.get(&task.invocation.id.task).copied(),
            )?;
        }
    }
    Ok(())
}

/// The validated projection admits only the ungated once route for a
/// declared once task; compare every exact pin and the complete declaration.
pub(super) fn verify_once_pins(
    tx: &mut impl TransactionSql,
    task: &PreviewSubmission<'_>,
    writes: &flow_model::protected_admission::WriteSet,
) -> Result<(), Error> {
    let retained = read_invocation(tx, &task.invocation.id, false)?.ok_or(Rejection::Stale)?;
    if &retained.invocation != task.invocation
        || retained.predecessors != task.predecessors
        || !retained.once_only
        || retained.gated_dispatch
        || retained.retry.is_some()
        || task.retry.is_some()
        || retained.placement.is_some()
        || retained.deadline_at_ms.is_some()
        || retained.checkpoint_v1
        || !write_scope::matches_declaration(tx, &task.invocation.id, Some(writes))?
    {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

/// Declared once-only scopes on the unconfigured scalar route, with the same
/// rules as SQLite: complete asset scopes, Hold, no retry, no overlap, and no
/// deadline, checkpoint or terminal-rule schedule in the same plan.
pub(super) fn validate_once_plan(
    deployment: &Deployment,
    tasks: &[PreviewSubmission<'_>],
    deadlines: &BTreeMap<String, i64>,
    checkpoint: Option<&InvocationId>,
    rules: &TerminalRules,
    once: &PreviewOnceScopes,
) -> Result<(), Error> {
    use flow_model::{once_admission::OnceAdmission, protected_admission::WriteScope};
    validate(
        deployment.namespace == NAMESPACE
            && !once.is_empty()
            && deadlines.is_empty()
            && checkpoint.is_none()
            && rules.is_empty(),
    )?;
    let mut declared: Vec<&flow_model::protected_admission::WriteSet> = Vec::new();
    for (name, writes) in once {
        let task = tasks
            .iter()
            .find(|task| &task.invocation.id.task == name)
            .ok_or(Rejection::Invalid)?;
        validate(
            writes.namespace().as_str() == NAMESPACE
                && task.retry.is_none()
                && task.invocation.loss_policy == LossPolicy::Hold
                && task.invocation.output_contract == output_contract()
                && writes
                    .scopes()
                    .iter()
                    .all(|scope| matches!(scope, WriteScope::Asset { .. }))
                && OnceAdmission::for_writes(writes).is_ok()
                && !declared.iter().any(|other| other.overlaps(writes)),
        )?;
        declared.push(writes);
    }
    Ok(())
}

fn empty_control_input_pin() -> Result<String, Error> {
    input_bindings_digest(&BTreeMap::new()).map_err(|_| Error::Invariant)
}

// Only the owned unix-control preview schedule validates terminal-rule plans.
#[cfg(all(unix, feature = "unix-control"))]
pub(super) fn validate_control_plan(
    tasks: &[PreviewSubmission<'_>],
    rules: &TerminalRules,
) -> Result<(), Error> {
    validate_preview_plan(tasks)?;
    let empty = empty_control_input_pin()?;
    validate(
        rules.len() <= tasks.len()
            && rules.keys().all(|join| {
                tasks.iter().any(|task| {
                    task.invocation.id.task == *join
                        && task.invocation.inputs == empty
                        && !task.predecessors.is_empty()
                        && task.retry.is_none()
                })
            }),
    )
}

pub(super) fn claim_control(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    child: &LockedInvocation,
    head: &placement::Head,
) -> Result<Option<Vec<PredecessorEvidence>>, Error> {
    require_preview_socket(tx)?;
    require_unlinked_preview(tx, deployment)?;
    let objects = ordinary_object::read(tx, deployment)?;
    let invocation = &child.invocation;
    if head.preview_revision()?.is_some()
        || !child.ordinary
        || !(if objects.is_some() {
            invocation.is_valid()
                && invocation.id.run == RUN
                && invocation.id.revision == invocation.definition
                && invocation.loss_policy == LossPolicy::Hold
        } else {
            ordinary_retry::preview_invocation(invocation)
        })
        || child.invocation.output_contract
            != match &objects {
                // Only a fresh unconfigured runner-managed object graph.
                Some(plan) if plan.runner_managed() => plan.digest.clone(),
                Some(_) => return Err(Rejection::Conflict.into()),
                None => output_contract(),
            }
        || child.invocation.inputs != empty_control_input_pin()?
        || child.placement.is_some()
        // A join in an object graph may carry its own cutoff; the claim caps
        // its lease and acceptance checks it like any other cutoff task.
        || (child.deadline_at_ms.is_some() && objects.is_none())
        || child.checkpoint_v1
        || child.retry.is_some()
        || child.epoch != 0
        || stock_named::present(tx)?
    {
        return Err(Rejection::Conflict.into());
    }
    predecessors::terminal(tx, &child.invocation.id, &child.predecessors)
}

/// Prove the dedicated scalar route when a deadline has no retained object
/// plan. The immutable invocation pin is the cutoff used by the native clock.
pub(super) fn require_scalar_cutoff(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    invocation: &LockedInvocation,
) -> Result<(), Error> {
    require_preview(tx, deployment)?;
    if !invocation.ordinary
        || !ordinary_retry::preview_invocation(&invocation.invocation)
        || invocation.invocation.output_contract != output_contract()
        || invocation.retry.is_some()
        || invocation.placement.is_some()
        || invocation.deadline_at_ms.is_some_and(|cutoff| cutoff <= 0)
        || (!invocation.checkpoint_v1 && invocation.deadline_at_ms.is_none())
        || !(0..=1 + i64::from(invocation.checkpoint_v1)).contains(&invocation.epoch)
        || placement::read_head_state(tx)?
            .preview_revision()?
            .is_some()
        || rerun_target::check_link_presence(tx)?
    {
        return Err(Error::Invariant);
    }
    Ok(())
}

pub(super) fn validate_scalar_cutoff_result(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    invocation: &LockedInvocation,
    completion: &Completion,
    bundle: Option<&flow_model::result_bundle::ResultBundle>,
    ordinary: bool,
) -> Result<(), Error> {
    // Checkpoint admission and retained history were already verified by
    // ordinary_deferral::validate_dispatch in the acceptance transaction.
    if !invocation.checkpoint_v1 {
        require_scalar_cutoff(tx, deployment, invocation)?;
    }
    if !ordinary
        || !match completion.status {
            OutcomeStatus::Succeeded => bundle.is_some_and(|bundle| bundle.is_inline_ordinary()),
            OutcomeStatus::Failed => {
                bundle.is_none() && matches_scalar_failure(&completion.outcome)
            }
        }
    {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

pub(super) fn has_work_in(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    uncovered: &BTreeSet<String>,
) -> Result<bool, Error> {
    // A poll that finds work checks the route and stops at the first covered
    // page; the rows it offers are verified again by the claim and acceptance
    // that use them. A poll that would end the drain validates every retained
    // row first, so a damaged plan is never reported idle.
    let objects = ordinary_object::read(tx, deployment)?;
    check_route(tx, deployment, objects.as_ref())?;
    // Keep another sweep available if a dispatch expires after the expiry scan.
    let active = tx
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM flow_native_v1.attempt WHERE state = 'active')",
            &[],
        )?
        .try_get(0)?;
    if active {
        return Ok(true);
    }
    let mut after = None;
    loop {
        let page = ready_page(tx, include_str!("ready.sql"), after.as_ref(), READY_PAGE)?;
        if page.ready.iter().any(|id| !uncovered.contains(&id.task)) {
            return Ok(true);
        }
        match page.next {
            Some(next) => after = Some(next),
            None => break,
        }
    }
    // Only a poll without ordinary work pays for the once-only candidates.
    if once_ready(tx)?
        .iter()
        .any(|id| !uncovered.contains(&id.task))
    {
        return Ok(true);
    }
    read_tasks(tx, deployment, None)?;
    Ok(false)
}

/// Ready declared once-only preview tasks, outside the ordinary ready index.
pub(super) fn once_ready(tx: &mut impl TransactionSql) -> Result<Vec<InvocationId>, Error> {
    Ok(ready_page(tx, include_str!("ready_once.sql"), None, ROUTE_TASKS)?.ready)
}

pub(super) fn snapshot_in(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
) -> Result<Vec<TaskSnapshot>, Error> {
    let tasks = read_tasks(tx, deployment, None)?;
    if tasks.is_empty() {
        return Err(Error::Invariant);
    }
    Ok(tasks)
}

fn lock_plan_table(tx: &mut impl TransactionSql) -> Result<(), Error> {
    tx.batch_execute("LOCK TABLE flow_native_v1.invocation IN SHARE ROW EXCLUSIVE MODE")?;
    Ok(())
}

pub(super) fn prepare_fresh_plan(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
) -> Result<(), Error> {
    require_preview(tx, deployment)?;
    if placement::lock_head_state(tx, false)?
        .preview_revision()?
        .is_some()
    {
        return Err(Rejection::Conflict.into());
    }
    // Serialize installation against all inserts while allowing plain reads.
    require_empty_invocations(tx)?;
    lock_plan_table(tx)?;
    // READ COMMITTED: use a fresh statement after waiting for any writer.
    require_empty_invocations(tx)
}

pub(super) fn has_link(tx: &mut impl TransactionSql) -> Result<bool, Error> {
    Ok(rerun_target::read_link(tx)?.is_some())
}

/// Ordinary loss recovery outside a checkpoint root. A retry-safe checkpoint
/// root only re-enters its committed checkpoint; its own reader validates the
/// declaration and expired prefix, so a recovery copy may retain it.
fn has_ordinary_loss_recovery(tx: &mut impl TransactionSql) -> Result<bool, Error> {
    Ok(tx
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM flow_native_v1.invocation
                WHERE retry_safe AND NOT checkpoint_v1)",
            &[],
        )?
        .try_get(0)?)
}

fn has_loss_recovery(tx: &mut impl TransactionSql) -> Result<bool, Error> {
    Ok(tx
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM flow_native_v1.invocation WHERE retry_safe)",
            &[],
        )?
        .try_get(0)?)
}

pub(super) fn has_cutoff_evidence(tx: &mut impl TransactionSql) -> Result<bool, Error> {
    Ok(tx
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM flow_native_v1.invocation WHERE deadline_at_ms IS NOT NULL)
                 OR EXISTS (SELECT 1 FROM flow_native_v1.acceptance WHERE cutoff_accepted_at_ms IS NOT NULL)",
            &[],
        )?
        .try_get(0)?)
}

pub(super) fn insert_plan(
    tx: &mut impl TransactionSql,
    tasks: &[PreviewSubmission<'_>],
    bindings: &BTreeMap<String, Vec<u8>>,
) -> Result<(), Error> {
    insert_plan_with(tx, tasks, bindings, |task| {
        placement::CompletionPin::PreviewRetry(task.retry)
    })
}

pub(super) fn insert_plan_with(
    tx: &mut impl TransactionSql,
    tasks: &[PreviewSubmission<'_>],
    bindings: &BTreeMap<String, Vec<u8>>,
    pin: impl Fn(&PreviewSubmission<'_>) -> placement::CompletionPin<'static>,
) -> Result<(), Error> {
    for task in tasks {
        if !placement::submit_bound_in(
            tx,
            task.invocation,
            bindings.get(&task.invocation.id.task).map(Vec::as_slice),
            task.predecessors,
            None,
            None,
            Some(pin(task)),
        )? {
            return Err(Rejection::Conflict.into());
        }
    }
    Ok(())
}

fn require_empty_invocations(tx: &mut impl TransactionSql) -> Result<(), Error> {
    let populated: bool = tx
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM flow_native_v1.invocation)",
            &[],
        )?
        .try_get(0)?;
    if populated {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

pub(super) fn require_preview(
    tx: &mut impl TransactionSql,
    expected: &Deployment,
) -> Result<(), Error> {
    if preview_deployment(tx)? != *expected {
        return Err(Rejection::Inactive.into());
    }
    Ok(())
}

pub(super) fn require_unlinked_preview(
    tx: &mut impl TransactionSql,
    expected: &Deployment,
) -> Result<(), Error> {
    require_preview(tx, expected)?;
    if rerun_target::check_link_presence(tx)? {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

pub(super) fn require_preview_server(tx: &mut impl TransactionSql) -> Result<(), Error> {
    let supported: bool = tx
        .query_one(
            "SELECT current_setting('server_version_num')::int >= 160000",
            &[],
        )?
        .try_get(0)?;
    if !supported {
        return Err(Error::UnsupportedFormat);
    }
    Ok(())
}

fn require_preview_socket(tx: &mut impl TransactionSql) -> Result<(), Error> {
    if !tx
        .query_one("SELECT pg_catalog.inet_client_addr() IS NULL", &[])?
        .try_get::<_, bool>(0)?
    {
        return Err(Error::UnsupportedFormat);
    }
    Ok(())
}

pub(super) fn has_marker(tx: &mut impl TransactionSql) -> Result<bool, Error> {
    Ok(tx
        .query_one(
            "SELECT pg_catalog.to_regclass('flow_native_v1.local_preview_v1') IS NOT NULL",
            &[],
        )?
        .try_get(0)?)
}

pub(super) fn preview_deployment(tx: &mut impl TransactionSql) -> Result<Deployment, Error> {
    let (deployment, active) = preview_identity(tx)?;
    if !active {
        return Err(Error::UnsupportedFormat);
    }
    Ok(deployment)
}

fn preview_identity(tx: &mut impl TransactionSql) -> Result<(Deployment, bool), Error> {
    if !tx.verified(Verified::PreviewTables) {
        if !tx
            .query_one(
                "SELECT to_regclass('flow_native_v1.local_preview_v1') IS NOT NULL
                    AND to_regclass('flow_native_v1.deployment') IS NOT NULL
                    AND to_regclass('flow_native_v1.preview_materialization_v1') IS NULL",
                &[],
            )?
            .try_get::<_, bool>(0)?
        {
            return Err(Error::UnsupportedFormat);
        }
        tx.record_verified(Verified::PreviewTables);
    }
    check_format(tx)?;
    check_preview_objects(tx)?;
    let row = tx
        .query_opt(
            concat!(
                "SELECT d.incarnation, d.active AND d.physical_binding = ",
                physical_binding!(),
                " FROM flow_native_v1.deployment d
                 JOIN flow_native_v1.local_preview_v1 p USING (singleton, incarnation)
                 WHERE d.singleton AND d.namespace = $1"
            ),
            &[&NAMESPACE],
        )?
        .ok_or(Error::UnsupportedFormat)?;
    let deployment = Deployment {
        namespace: NAMESPACE.into(),
        incarnation: row.try_get(0)?,
    };
    if !valid_deployment(&deployment) {
        return Err(Error::UnsupportedFormat);
    }
    rerun_target::check_link_presence(tx)?;
    Ok((deployment, row.try_get(1)?))
}

pub(super) fn check_preview_objects(tx: &mut impl TransactionSql) -> Result<(), Error> {
    if tx.verified(Verified::PreviewObjects) {
        return Ok(());
    }
    if !tx
        .query_one(include_str!("local_preview/required_objects.sql"), &[])?
        .try_get::<_, bool>(0)?
    {
        return Err(Error::UnsupportedFormat);
    }
    tx.record_verified(Verified::PreviewObjects);
    Ok(())
}

fn read_tasks(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    required: Option<&InvocationId>,
) -> Result<Vec<TaskSnapshot>, Error> {
    let objects = ordinary_object::read(tx, deployment)?;
    ordinary_inputs::read(tx, deployment, objects.as_ref())?;
    read_tasks_with_objects(tx, deployment, required, objects.as_ref())
}

pub(super) fn read_tasks_with_objects(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    required: Option<&InvocationId>,
    objects: Option<&ordinary_object::RetainedPlan>,
) -> Result<Vec<TaskSnapshot>, Error> {
    let now = clock_ms(tx)?;
    read_tasks_at(tx, deployment, required, objects, now)
}

struct Route {
    head: Option<i64>,
    named: Option<stock_named::Retained>,
    linked: bool,
    control_graph: bool,
    scalar: bool,
    empty_control_inputs: Option<String>,
}

/// Route-level checks of the retained preview without reading task rows.
fn check_route(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    objects: Option<&ordinary_object::RetainedPlan>,
) -> Result<(), Error> {
    read_route(tx, deployment, objects).map(drop)
}

fn read_route(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    objects: Option<&ordinary_object::RetainedPlan>,
) -> Result<Route, Error> {
    let head = placement::read_head_state(tx)?.preview_revision()?;
    let linked = rerun_target::check_link_presence(tx)?;
    let named = stock_named::read_execution(tx, deployment)?;
    if (head.is_some() && objects.is_some_and(|plan| !plan.runner_managed()))
        || (head.is_some() && linked)
    {
        return Err(Error::Invariant);
    }
    if linked && objects.is_some() {
        // A linked graph may omit codec producers. Only its checked manifest
        // can justify the full source descriptor on this selected graph.
        rerun_target::read_validated_link(tx)?.ok_or(Error::Invariant)?;
    }
    let scalar = objects.is_none() && named.is_none() && !linked;
    let control_graph = predecessors::has_controls(tx)?;
    let empty_control_inputs = if control_graph {
        require_preview_socket(tx)?;
        require_active_snapshot(tx)?;
        if head.is_some()
            || linked
            || named.is_some()
            || objects.is_some_and(|plan| !plan.runner_managed())
        {
            return Err(Error::UnsupportedFormat);
        }
        Some(empty_control_input_pin()?)
    } else {
        None
    };
    Ok(Route {
        head,
        named,
        linked,
        control_graph,
        scalar,
        empty_control_inputs,
    })
}

fn read_tasks_at(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    required: Option<&InvocationId>,
    objects: Option<&ordinary_object::RetainedPlan>,
    now: i64,
) -> Result<Vec<TaskSnapshot>, Error> {
    let Route {
        head,
        named,
        linked,
        control_graph,
        scalar,
        empty_control_inputs,
    } = read_route(tx, deployment, objects)?;
    let contract = output_contract();
    let artifact_contract = artifact_output_contract();
    let rows = tx.query(
        include_str!("local_preview.sql"),
        &[
            &contract,
            &i64::from(MAX_PLAN_TASKS + 1),
            &deployment.incarnation,
            &head,
            &artifact_contract,
            &objects.map(|plan| plan.digest.as_str()),
            &ordinary_object::MAX_BUNDLE_BYTES,
            &scalar,
            &now,
            &named.as_ref().map(stock_named::Retained::producer_name),
            &ordinary_assets::PIN_PREFIX,
            &(ordinary_assets::MAX_BUNDLE_BYTES as i32),
        ],
    )?;
    if rows.len() > MAX_PLAN_TASKS as usize || (head.is_some() && rows.is_empty()) {
        return Err(Error::Invariant);
    }
    // Asset tasks join only a fresh, unconfigured scalar-bytes or local-CAS
    // object graph: no placement, link, named returns, joins or cutoffs.
    let mut asset_graph = false;
    for row in &rows {
        asset_graph |= row.try_get::<_, bool>("asset")?;
    }
    if asset_graph
        && (head.is_some()
            || linked
            || named.is_some()
            || control_graph
            || objects.is_some_and(|plan| !plan.local_cas()))
    {
        return Err(Error::Invariant);
    }
    let mut revision = None;
    let mut artifact_mode = None;
    let mut tasks = Vec::with_capacity(rows.len());
    let mut matched = required.is_none();
    for row in rows {
        let id = InvocationId {
            run: row.try_get(0)?,
            revision: row.try_get(1)?,
            task: row.try_get(2)?,
        };
        let inputs: &str = row.try_get("inputs")?;
        let predecessors: Vec<String> = row.try_get("predecessors")?;
        let artifacts: bool = row.try_get("artifacts")?;
        let mut asset = if row.try_get::<_, bool>("asset")? {
            Some(ordinary_assets::read(tx, &id)?.ok_or(Error::Invariant)?)
        } else {
            None
        };
        if !id.is_valid()
            || id.run != RUN
            || !valid_digest(&id.revision)
            || *revision.get_or_insert_with(|| id.revision.clone()) != id.revision
            || !valid_digest(inputs)
            || !row.try_get::<_, bool>("ordinary")?
            || (artifacts && head.is_some())
            // Asset tasks pin their own contract outside the shared mode.
            || (asset.is_none() && *artifact_mode.get_or_insert(artifacts) != artifacts)
            || !valid_binding(&id, row.try_get("placement")?, head)?
            || canonical_predecessors(&id, &predecessors).as_ref() != Some(&predecessors)
        {
            return Err(Error::Invariant);
        }
        let epoch: i64 = row.try_get("epoch")?;
        let checkpoint: bool = row.try_get("checkpoint_v1")?;
        let witness: bool = row.try_get("deferral_witness")?;
        let wake = if checkpoint || witness {
            // Only a placed local-CAS object graph has a checkpoint consumer.
            if objects.is_some_and(|plan| !plan.local_cas() || head.is_none())
                || named.is_some()
                || linked
            {
                return Err(Error::Invariant);
            }
            ordinary_deferral::wake(tx, deployment, &id)?
        } else {
            None
        };
        let invocation: &str = row.try_get("invocation_state")?;
        let attempt: Option<&str> = row.try_get("attempt_state")?;
        let commit: Option<&str> = row.try_get("commit_id")?;
        let has_prepared: bool = row.try_get("prepared_completion")?;
        let policy = ordinary_retry::decode_policy(
            row.try_get("ordinary_retry_delay_ms")?,
            row.try_get("ordinary_retry_max")?,
            row.try_get("ordinary_retry_exponential")?,
        )?;
        let retry_safe: bool = row.try_get("retry_safe")?;
        let terminal_rule = row
            .try_get::<_, Option<i32>>("terminal_rule")?
            .map(|code| TerminalRule::from_code(code).ok_or(Error::Invariant))
            .transpose()?;
        if asset_graph
            && (checkpoint
                || witness
                || retry_safe
                || policy.is_some()
                || row.try_get::<_, Option<i64>>("deadline_at_ms")?.is_some())
        {
            return Err(Error::Invariant);
        }
        // Scalar join graphs carry no cutoffs; a runner-managed object graph
        // may pin both.
        if control_graph
            && (artifacts
                || checkpoint
                || witness
                || retry_safe
                || (objects.is_none()
                    && row.try_get::<_, Option<i64>>("deadline_at_ms")?.is_some()))
        {
            return Err(Error::Invariant);
        }
        if terminal_rule.is_some()
            && (empty_control_inputs.as_deref() != Some(inputs)
                || predecessors.is_empty()
                || policy.is_some()
                || epoch > 1
                || (epoch > 0 && predecessors::terminal(tx, &id, &predecessors)?.is_none()))
        {
            return Err(Error::Invariant);
        }
        if let Some(plan) = objects
            && (id.revision != plan.revision
                || !plan.valid_attempt_history(
                    head.is_some(),
                    policy,
                    epoch,
                    checkpoint.then_some(if retry_safe {
                        LossPolicy::RetrySafe
                    } else {
                        LossPolicy::Hold
                    }),
                )
                || (plan.runner_managed()
                    && head.is_some()
                    && row.try_get::<_, Option<i64>>("deadline_at_ms")?.is_some()))
        {
            return Err(Error::Invariant);
        }
        // Each retry audit is checked against the pinned policy for its own
        // ordinal (the epoch of the failed attempt).
        let audit = |scheduled: &str, recorded: &str, eligible: &str, ordinal: i64| {
            if !row.try_get::<_, Option<bool>>(scheduled)?.unwrap_or(false) {
                return Ok::<_, Error>(None);
            }
            let recorded = row.try_get(recorded)?;
            let eligible = row.try_get(eligible)?;
            if policy.and_then(|p| p.eligible_for_retry(recorded, ordinal)) != Some(eligible) {
                return Err(Error::Invariant);
            }
            Ok(Some(eligible))
        };
        let eligible = audit("scheduled", "retry_recorded_ms", "retry_eligible_ms", epoch)?;
        if epoch >= 2 && !retry_safe && !checkpoint {
            let prior = audit(
                "prior_scheduled",
                "prior_recorded_ms",
                "prior_eligible_ms",
                epoch - 1,
            )?;
            let deadline: i64 = row.try_get("deadline_ms")?;
            if prior.is_none_or(|at| deadline <= at) {
                return Err(Error::Invariant);
            }
        }
        // Classified retry has the pinned bound. Loss recovery can fence
        // several expired dispatches under the same invocation without spending it.
        let budget = policy.map_or(1, |p| i64::from(p.max_retries));
        let attempted = (1..=budget.max(1) + 1).contains(&epoch) || (retry_safe && epoch > 0);
        let state = match (epoch, invocation, attempt, commit) {
            (0, "ready", None, None)
                if let Some(deadline_at_ms) =
                    row.try_get::<_, Option<i64>>("deadline_at_ms")?
                    && deadline_at_ms <= now =>
            {
                TaskState::DeadlineExpired { deadline_at_ms }
            }
            (0, "ready", None, None) => TaskState::Queued,
            // A lost continuation of a retry-safe checkpoint root waits to
            // re-enter its committed checkpoint.
            (2..=3, "ready", Some("expired"), None) if retry_safe && checkpoint => {
                TaskState::Deferred {
                    eligible_at_ms: wake.ok_or(Error::Invariant)?,
                }
            }
            (2..=3, "cancelled", Some("expired"), None)
                if retry_safe && checkpoint && wake.is_some() =>
            {
                TaskState::Cancelled
            }
            (_, "ready", Some("expired"), None) if retry_safe && !checkpoint => TaskState::Queued,
            (0, "cancelled", None, None) => TaskState::Cancelled,
            (1, "cancelled", Some("deferred"), None) if wake.is_some() => TaskState::Cancelled,
            (1, "deferral_waiting", Some("deferred"), None)
                if wake.is_some()
                    && let Some(deadline_at_ms) =
                        row.try_get::<_, Option<i64>>("deadline_at_ms")?
                    && deadline_at_ms <= now =>
            {
                TaskState::DeadlineExpired { deadline_at_ms }
            }
            (1, "deferral_waiting", Some("deferred"), None) => TaskState::Deferred {
                eligible_at_ms: wake.ok_or(Error::Invariant)?,
            },
            (1.., "retry_waiting", Some("retry_scheduled"), None) if epoch <= budget => {
                TaskState::RetryWaiting {
                    eligible_at_ms: eligible.ok_or(Error::Invariant)?,
                }
            }
            (1.., "held" | "cancel_held", Some("retry_scheduled"), None) if epoch <= budget => {
                TaskState::Held
            }
            (_, "active", Some("active"), None)
                if attempted && row.try_get::<_, i64>("deadline_ms")? > now =>
            {
                TaskState::InFlight
            }
            (2..=3, "active", Some("active"), None)
                if retry_safe && checkpoint && !has_prepared =>
            {
                TaskState::Queued
            }
            (_, "active", Some("active"), None) if retry_safe && !checkpoint && !has_prepared => {
                TaskState::Queued
            }
            (_, "held" | "cancel_held", Some("expired"), None) if retry_safe && !checkpoint => {
                TaskState::Held
            }
            (_, "active", Some("active"), None)
            | (_, "held" | "cancel_held", Some("held"), None)
                if attempted =>
            {
                TaskState::Held
            }
            (_, "complete", Some("complete"), Some(commit)) if attempted && valid_key(commit) => {
                let worker: String = row.try_get("worker")?;
                let outcome: &str = row.try_get("outcome")?;
                let bytes: Option<&[u8]> = row.try_get("bundle")?;
                if !row.try_get::<_, bool>("ordinary_acceptance")? {
                    return Err(Error::Invariant);
                }
                let producer = named.as_ref().filter(|plan| plan.is_producer(&id));
                let succeeded: bool = row.try_get("succeeded")?;
                if has_prepared
                    && (producer.is_none() || !succeeded)
                    && lookup_receipt(tx, commit, NAMESPACE)?.is_none()
                {
                    return Err(Error::Invariant);
                }
                if let Some(plan) = named.as_ref().filter(|_| producer.is_none()) {
                    plan.check_accepted_consumer(tx, deployment, commit, &id)?;
                }
                match (succeeded, bytes) {
                    (false, None)
                        if matches_scalar_failure(outcome)
                            || ((objects.is_some() || named.is_some())
                                && ordinary_object::matches_failure(outcome)) =>
                    {
                        if let Some(plan) = producer {
                            plan.check_producer_failure(tx, deployment, commit, &id)?;
                        }
                        failure_state(
                            worker.clone(),
                            outcome,
                            named.is_some() || objects.is_some_and(|plan| plan.runner_managed()),
                        )
                        .unwrap_or(TaskState::Failed {
                            worker,
                            resource: None,
                        })
                    }
                    (true, Some(bytes)) if let Some(contract) = asset.take() => {
                        let bundle =
                            ordinary_assets::decode_accepted(bytes, outcome, &contract, commit)?;
                        TaskState::AssetSucceeded {
                            worker,
                            commit: commit.to_owned(),
                            bundle,
                            contract,
                        }
                    }
                    (true, Some(_)) if let Some(plan) = producer => {
                        let (_, bundle) =
                            named_returns::read_local_accepted(tx, commit, deployment)?
                                .ok_or(Error::Invariant)?;
                        TaskState::StockNamedSucceeded {
                            worker,
                            bundle,
                            contract: plan.contract.clone(),
                        }
                    }
                    (true, Some(bytes)) => {
                        let bundle = if let Some(plan) = objects {
                            plan.decode_success(bytes, outcome, plan.objects.outputs.get(&id.task))?
                        } else {
                            let bundle = bundle::decode_bytes(bytes, outcome, NAMESPACE)?;
                            if !(bundle.is_inline_ordinary()
                                || artifacts && preview_artifact(&bundle).is_some())
                            {
                                return Err(Error::Invariant);
                            }
                            bundle
                        };
                        match objects
                            .filter(|plan| plan.runner_managed())
                            .and_then(|plan| plan.objects.outputs.get(&id.task))
                        {
                            Some(codec) => TaskState::ObjectSucceeded {
                                worker,
                                bundle,
                                codec: codec.clone(),
                            },
                            None => TaskState::Succeeded { worker, bundle },
                        }
                    }
                    _ => return Err(Error::Invariant),
                }
            }
            _ => return Err(Error::Invariant),
        };
        matched |= required == Some(&id);
        if epoch != 0 {
            let worker: &str = row.try_get("worker")?;
            let attempt: &str = row.try_get("attempt_id")?;
            if !valid_key(worker)
                || !valid_key(attempt)
                || row.try_get::<_, i64>("deadline_ms")? <= 0
            {
                return Err(Error::Invariant);
            }
        }
        tasks.push(TaskSnapshot {
            name: id.task,
            predecessors,
            terminal_rule,
            state,
        });
    }
    if !matched
        || (!linked
            && objects.is_some_and(|plan| {
                !plan
                    .objects
                    .outputs
                    .keys()
                    .all(|name| tasks.iter().any(|task| task.name == *name))
            }))
    {
        return Err(Error::Invariant);
    }
    validate_graph(&tasks)?;
    Ok(tasks)
}

fn valid_binding(
    id: &InvocationId,
    bytes: Option<&[u8]>,
    head: Option<i64>,
) -> Result<bool, Error> {
    match (bytes, head) {
        (None, None) => Ok(true),
        (Some(bytes), Some(_)) => {
            let binding: TaskPlacement =
                serde_json::from_slice(bytes).map_err(|_| Error::Invariant)?;
            Ok(binding.task == id.task
                && binding.encode_for_submit().map_err(|_| Error::Invariant)? == bytes)
        }
        _ => Ok(false),
    }
}

fn validate_graph(tasks: &[TaskSnapshot]) -> Result<(), Error> {
    let states: BTreeMap<_, _> = tasks.iter().map(|task| (&task.name, &task.state)).collect();
    for task in tasks {
        let (mut successes, mut failures) = (0, 0);
        for predecessor in &task.predecessors {
            let state = states.get(predecessor).ok_or(Error::Invariant)?;
            match state {
                TaskState::Succeeded { .. }
                | TaskState::ObjectSucceeded { .. }
                | TaskState::StockNamedSucceeded { .. }
                | TaskState::AssetSucceeded { .. } => successes += 1,
                TaskState::Failed { .. } | TaskState::ObjectFailed { .. } => failures += 1,
                _ => (),
            }
        }
        let parents = task.predecessors.len();
        if !matches!(
            task.state,
            TaskState::Queued | TaskState::Cancelled | TaskState::DeadlineExpired { .. }
        ) && (successes + failures != parents
            || !task.terminal_rule.map_or(successes == parents, |rule| {
                rule.applies(successes, parents)
            }))
        {
            return Err(Error::Invariant);
        }
    }
    let mut visited = BTreeSet::new();
    while visited.len() < tasks.len() {
        let before = visited.len();
        for task in tasks {
            if task.predecessors.iter().all(|name| visited.contains(name)) {
                visited.insert(&task.name);
            }
        }
        if visited.len() == before {
            return Err(Error::Invariant);
        }
    }
    Ok(())
}

pub(super) fn read_budgets(tx: &mut impl TransactionSql) -> Result<Option<PreviewBudgets>, Error> {
    let row = tx.query_one(
        "SELECT task_budget_ms, exchange_budget_ms, staging_budget_ms
         FROM flow_native_v1.local_preview_v1 WHERE singleton",
        &[],
    )?;
    budgets_from(&row)
}

fn budgets_from(row: &Row) -> Result<Option<PreviewBudgets>, Error> {
    let value = |index: usize| -> Result<Option<u32>, Error> {
        row.try_get::<_, Option<i32>>(index)?
            .map(|ms| u32::try_from(ms).map_err(|_| Error::Invariant))
            .transpose()
    };
    match (value(0)?, value(1)?, value(2)?) {
        (None, None, None) => Ok(None),
        (Some(task_ms), Some(exchange_ms), Some(staging_ms)) => {
            let budgets = PreviewBudgets {
                task_ms,
                exchange_ms,
                staging_ms,
            };
            validate(budgets.is_valid())?;
            Ok(Some(budgets))
        }
        _ => Err(Error::Invariant),
    }
}

/// Read the durable run-wide intent with each task's retained resolution.
fn read_run_cancellation(tx: &mut impl TransactionSql) -> Result<Option<RunCancellation>, Error> {
    if tx
        .query_opt(
            "SELECT 1 FROM flow_native_v1.local_preview_v1
             WHERE singleton AND run_cancel_requested_ms IS NOT NULL",
            &[],
        )?
        .is_none()
    {
        return Ok(None);
    }
    let rows = tx.query(
        "SELECT run, revision, task, state FROM flow_native_v1.invocation
         WHERE run = $1 ORDER BY revision, task LIMIT $2",
        &[&RUN, &i64::from(MAX_PLAN_TASKS + 1)],
    )?;
    if rows.is_empty() || rows.len() > MAX_PLAN_TASKS as usize {
        return Err(Error::Invariant);
    }
    let mut tasks = BTreeMap::new();
    for row in &rows {
        let id = invocation_id(row);
        let state: String = row.try_get(3)?;
        let resolution = match state.as_str() {
            "complete" => Cancellation::AlreadyAccepted,
            "cancelled" => Cancellation::CancelledBeforeDispatch,
            "held" | "cancel_held" if super::hold::exclusion_released(tx, &id)? => {
                Cancellation::ExclusionReleased
            }
            "held" | "cancel_held" => Cancellation::HeldForRecovery,
            // The intent and every per-task decision commit together.
            _ => return Err(Error::Invariant),
        };
        if tasks.insert(id.task, resolution).is_some() {
            return Err(Error::Invariant);
        }
    }
    Ok(Some(RunCancellation { tasks }))
}
