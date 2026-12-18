//! Closed stock named JSON history for passive read and selected rerun.
use super::*;

#[cfg(target_os = "linux")]
use flow_model::result_bundle::NamedReturnContract;
#[cfg(target_os = "linux")]
use flow_store::native_task::{
    LocalNamedInput,
    local_preview::{NamedRerunBackend, PreviewRerun, PreviewRerunError},
};

#[derive(PartialEq, Eq)]
pub(super) struct Cut {
    pub(super) origin: Deployment,
    plan: stock_named::Retained,
    tasks: Vec<TaskSnapshot>,
    outcomes: Vec<Outcome>,
    pub(super) references: BTreeMap<String, ArtifactRef>,
}

#[derive(PartialEq, Eq)]
struct Outcome {
    receipt: Receipt,
    deadline_ms: i64,
    pending: bool,
}

enum NamedHistory<'a> {
    Unconfigured { failed_consumer: Option<&'a str> },
    Placed { head: i64 },
}

pub(in crate::local_preview) fn read_tasks(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
) -> Result<Vec<TaskSnapshot>, Error> {
    let cut = match placement::read_head_state(tx)?.preview_revision()? {
        Some(head) => read_placed(tx, deployment, head, false)?,
        None => read(tx, deployment, false)?,
    };
    Ok(cut.tasks)
}

/// Read a closed or partly queued cut. A passive load or staged copy keeps
/// every admission under its one original incarnation. After a deliberate
/// activation, receipts are attributed to the recorded incarnation that
/// admitted them, and `origin` is the current deployment.
pub(super) fn read(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
    active: bool,
) -> Result<Cut, Error> {
    let (origin, single) = history_origin(tx, deployment, active, true)?;
    read_cut(
        tx,
        origin,
        single,
        NamedHistory::Unconfigured {
            failed_consumer: None,
        },
    )
}

/// A passive configured load keeps its original incarnation and is never
/// staged; only a deliberate activation gives it a fresh one.
pub(super) fn read_placed(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
    head: i64,
    active: bool,
) -> Result<Cut, Error> {
    let (origin, single) = history_origin(tx, deployment, active, false)?;
    validate(origin == *deployment)?;
    read_cut(tx, origin, single, NamedHistory::Placed { head })
}

fn history_origin(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
    active: bool,
    stageable: bool,
) -> Result<(Deployment, bool), Error> {
    // A staged passive copy of an unconfigured cut has a fresh inactive
    // identity with no workers of its own. Any other multi-incarnation
    // history follows a deliberate activation. It stays readable after that
    // activation is fenced again, so a restore of an activated copy is
    // another inactive copy under the incarnation it was fenced at. Every
    // admission remains attributed to the recorded incarnation that made it.
    let (recorded, staged): (i64, bool) = {
        let row = tx.query_one(
            "SELECT (SELECT count(*) FROM flow_native_v1.deployment_incarnation),
                    NOT EXISTS (SELECT 1 FROM flow_native_v1.worker WHERE deployment = $1)",
            &[&deployment.incarnation],
        )?;
        (row.try_get(0)?, row.try_get(1)?)
    };
    if recorded == 1 || (stageable && recorded == 2 && !active && staged) {
        return Ok((passive_origin(tx, deployment, active)?, true));
    }
    // A deliberate activation always follows accepted work admitted under an
    // earlier incarnation. A recorded identity with no such history is not
    // an activation. Without a physical binding, an inactive load whose
    // current identity admitted nothing must not also carry another unused
    // identity: that is the shape of a staged copy with a foreign record.
    validate(
        tx.query_one(
            "SELECT EXISTS (SELECT 1 FROM flow_native_v1.attempt a
                    JOIN flow_native_v1.worker w ON w.incarnation = a.worker
                    WHERE w.deployment <> $1)
                AND ($2 OR EXISTS (SELECT 1 FROM flow_native_v1.worker WHERE deployment = $1)
                    OR NOT EXISTS (SELECT 1 FROM flow_native_v1.deployment_incarnation i
                        WHERE i.id <> $1 AND NOT EXISTS (
                            SELECT 1 FROM flow_native_v1.worker w WHERE w.deployment = i.id)))",
            &[&deployment.incarnation, &active],
        )?
        .try_get(0)?,
    )?;
    Ok((deployment.clone(), false))
}

fn read_cut(
    tx: &mut Transaction<'_>,
    origin: Deployment,
    single: bool,
    history: NamedHistory<'_>,
) -> Result<Cut, Error> {
    let (plan, head, failed_consumer) = match history {
        NamedHistory::Unconfigured { failed_consumer } => {
            (stock_named::read(tx, &origin)?, None, failed_consumer)
        }
        NamedHistory::Placed { head } => {
            (stock_named::read_execution(tx, &origin)?, Some(head), None)
        }
    };
    let plan = plan.ok_or(Error::Invariant)?;
    validate(
        !outbox::local_history_bound(tx)?
            && !ordered_consumption::present(tx)?
            && !has_loss_recovery(tx)?
            && !has_cutoff_evidence(tx)?
            && !ordinary_deferral::has_evidence(tx)?
            && tx
                .query_one(
                    include_str!("../recovery.sql"),
                    &[&false, &head.is_some(), &false],
                )?
                .try_get(0)?
            && tx
                .query_one(
                    "SELECT NOT ($2 AND EXISTS (SELECT 1 FROM flow_native_v1.worker WHERE deployment <> $1))
                        AND NOT EXISTS (SELECT 1 FROM flow_native_v1.worker_checkpoint)
                        AND NOT EXISTS (SELECT 1 FROM flow_native_v1.daily_schedule_registration)
                        AND NOT EXISTS (SELECT 1 FROM flow_native_v1.daily_schedule_admission)
                        AND NOT EXISTS (SELECT 1 FROM flow_native_v1.history_batch)",
                    &[&origin.incarnation, &single],
                )?
                .try_get(0)?,
    )?;
    restore::validate_task_history(tx, &origin)?;
    // This projection checks every consumer's original stock fence and
    // resolves its pinned argument against the exact producer acceptance.
    let tasks = read_tasks_with_objects(tx, &origin, None, None)?;
    let accepted_tasks: Vec<_> = tasks
        .iter()
        .filter(|task| !matches!(task.state, TaskState::Cancelled | TaskState::Queued))
        .collect();
    let cancelled = tasks
        .iter()
        .filter(|task| matches!(task.state, TaskState::Cancelled))
        .count();
    let producer_accepted = tasks.iter().any(|task| {
        task.name == plan.producer_name()
            && matches!(task.state, TaskState::StockNamedSucceeded { .. })
    });
    // The full history scan proves that a cancelled or queued invocation is
    // at epoch zero and has neither attempts nor acceptance. The sealed plan
    // still accounts for its input binding and the placement history for its
    // task. A queued consumer follows an accepted producer and has never
    // been dispatched; only a deliberate activation can admit it.
    validate(
        producer_accepted
            && (cancelled == 0 || (head.is_some() && tasks.len() == 3 && cancelled == 1))
            && (failed_consumer.is_none() || accepted_tasks.len() == tasks.len()),
    )?;
    let rows = tx.query(
        "SELECT c.commit_id, a.deadline_ms, o.pending, a.id, a.worker, w.deployment
         FROM flow_native_v1.acceptance c
         JOIN flow_native_v1.outcome_outbox o USING (commit_id)
         JOIN flow_native_v1.attempt a ON a.id = c.attempt
         JOIN flow_native_v1.worker w ON w.incarnation = a.worker
         WHERE o.history_batch IS NULL ORDER BY c.task LIMIT $1",
        &[&(tasks.len() as i64 + 1)],
    )?;
    validate(rows.len() == accepted_tasks.len())?;
    let mut references = BTreeMap::new();
    let mut outcomes = Vec::with_capacity(accepted_tasks.len());
    for (task, row) in accepted_tasks.into_iter().zip(rows) {
        let commit: &str = row.try_get(0)?;
        let receipt = match &task.state {
            TaskState::StockNamedSucceeded { bundle, .. } if task.name == plan.producer_name() => {
                // Retain both declared slots even if only one is consumed.
                for reference in bundle.proposal().slots().values() {
                    remember(&mut references, reference.clone())?;
                }
                named_returns::read_local_accepted(tx, commit, &origin)?
                    .ok_or(Error::Invariant)?
                    .0
            }
            TaskState::Succeeded { bundle, .. }
                if failed_consumer != Some(task.name.as_str()) && bundle.is_inline_ordinary() =>
            {
                lookup_receipt(tx, commit, &origin.namespace)?.ok_or(Error::Invariant)?
            }
            TaskState::ObjectFailed {
                stage: flow_model::ordinary_object::ObjectFailure::InputRead,
                ..
            } if failed_consumer == Some(task.name.as_str())
                && task.name != plan.producer_name() =>
            {
                lookup_receipt(tx, commit, &origin.namespace)?.ok_or(Error::Invariant)?
            }
            _ => return Err(Rejection::Conflict.into()),
        };
        let fence = &receipt.completion.fence.deployment;
        // The receipt's own fence must name the stored attempt, its worker and
        // the incarnation that worker was registered under.
        validate(
            receipt.completion.fence.attempt == row.try_get::<_, &str>(3)?
                && receipt.completion.fence.worker_incarnation == row.try_get::<_, &str>(4)?
                && fence.incarnation == row.try_get::<_, &str>(5)?,
        )?;
        validate(
            receipt.completion.fence.invocation.task == task.name
                && if single {
                    *fence == origin
                } else {
                    fence.namespace == origin.namespace
                },
        )?;
        outcomes.push(Outcome {
            receipt,
            deadline_ms: row.try_get(1)?,
            pending: row.try_get(2)?,
        });
    }
    if let Some(head) = head {
        let names = tasks.iter().map(|task| task.name.clone()).collect();
        placed_json::validate_admissions(tx, &names, plan.revision(), head)?;
    }
    Ok(Cut {
        origin,
        plan,
        tasks,
        outcomes,
        references,
    })
}

#[cfg(target_os = "linux")]
impl PostgresTasks {
    /// Plan one explicitly selected stock named JSON consumer from the exact
    /// original active fanout. This does not verify CAS bytes or open a target.
    #[doc(hidden)]
    pub fn prepare_stock_named_rerun_source(
        &self,
        producer: &Invocation,
        contract: &NamedReturnContract,
        dependencies: &[(&Invocation, &LocalNamedInput)],
        selected: &str,
    ) -> Result<PreviewRerun, Error> {
        validate(dependencies.len() == 2)?;
        let (_, input) = dependencies
            .iter()
            .find(|(invocation, _)| invocation.id.task == selected)
            .ok_or(Rejection::Invalid)?;
        self.inspect_preview(|tx| {
            require_preview_socket(tx)?;
            let origin = passive_origin(tx, &self.deployment, true)?;
            let cut = read_cut(
                tx,
                origin,
                true,
                NamedHistory::Unconfigured {
                    failed_consumer: Some(selected),
                },
            )?;
            cut.plan.verify_expected(producer, contract, dependencies)?;
            let completion = |name| {
                cut.outcomes
                    .iter()
                    .find(|outcome| outcome.receipt.completion.fence.invocation.task == name)
                    .map(|outcome| outcome.receipt.completion.clone())
                    .ok_or(Error::Invariant)
            };
            let bundle = cut
                .tasks
                .iter()
                .find_map(|task| match &task.state {
                    TaskState::StockNamedSucceeded { bundle, .. }
                        if task.name == producer.id.task =>
                    {
                        Some(bundle)
                    }
                    _ => None,
                })
                .ok_or(Error::Invariant)?;
            Ok(PreviewRerun::from_stock_named(
                NamedRerunBackend::Postgres,
                completion(selected)?,
                completion(&producer.id.task)?,
                input,
                contract,
                bundle,
            )
            .map_err(PreviewRerunError::from)?)
        })
    }
}

impl Cut {
    pub(super) fn project_ancestry(
        &self,
        copy: &Deployment,
        root: &InvocationId,
        attempt: &str,
        run: &flow_store::native_task::CatalogAcceptedRun,
    ) -> Result<flow_store::native_task::OrdinaryAncestry, Error> {
        validate(
            self.plan.consumer_id(&root.task)? == *root
                && run.deployment == *copy
                && run.tasks.len() == self.outcomes.len()
                && self
                    .outcomes
                    .iter()
                    .all(|outcome| run.tasks.iter().any(|task| task.receipt == outcome.receipt)),
        )?;
        let graph = flow_store::native_task::OrdinaryAncestry::project_named(
            &self.origin,
            root.clone(),
            attempt,
            &self.tasks,
            self.plan.ancestry_binding(root)?,
            false,
            |id| {
                self.outcomes
                    .iter()
                    .find(|outcome| outcome.receipt.completion.fence.invocation == *id)
                    .map(|outcome| (outcome.receipt.completion.clone(), None))
                    .ok_or(Error::from(Rejection::Conflict))
            },
        )?;
        Ok(graph.with_passive_named_copy(copy)?)
    }
}
