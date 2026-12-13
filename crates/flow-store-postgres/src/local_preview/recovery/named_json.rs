//! Closed stock named JSON history for passive read and rekey only.
use super::*;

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

pub(in crate::local_preview) fn read_tasks(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
) -> Result<Vec<TaskSnapshot>, Error> {
    Ok(read(tx, deployment, false)?.tasks)
}

pub(super) fn read(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
    active: bool,
) -> Result<Cut, Error> {
    let origin = passive_origin(tx, deployment, active)?;
    let plan = stock_named::read(tx, &origin)?.ok_or(Error::Invariant)?;
    validate(
        !outbox::local_history_bound(tx)?
            && !ordered_consumption::present(tx)?
            && !has_loss_recovery(tx)?
            && !has_cutoff_evidence(tx)?
            && !ordinary_deferral::has_evidence(tx)?
            && tx
                .query_one(include_str!("../recovery.sql"), &[&false, &false, &false])?
                .try_get(0)?
            && tx
                .query_one(
                    "SELECT NOT EXISTS (SELECT 1 FROM flow_native_v1.worker WHERE deployment <> $1)
                        AND NOT EXISTS (SELECT 1 FROM flow_native_v1.worker_checkpoint)
                        AND NOT EXISTS (SELECT 1 FROM flow_native_v1.daily_schedule_registration)
                        AND NOT EXISTS (SELECT 1 FROM flow_native_v1.daily_schedule_admission)
                        AND NOT EXISTS (SELECT 1 FROM flow_native_v1.history_batch)",
                    &[&origin.incarnation],
                )?
                .try_get(0)?,
    )?;
    restore::validate_task_history(tx, &origin)?;
    // This projection checks every consumer's original stock fence and
    // resolves its pinned argument against the exact producer acceptance.
    let tasks = read_tasks_with_objects(tx, &origin, None, None)?;
    let rows = tx.query(
        "SELECT c.commit_id, a.deadline_ms, o.pending
         FROM flow_native_v1.acceptance c
         JOIN flow_native_v1.outcome_outbox o USING (commit_id)
         JOIN flow_native_v1.attempt a ON a.id = c.attempt
         WHERE o.history_batch IS NULL ORDER BY c.task LIMIT $1",
        &[&(tasks.len() as i64 + 1)],
    )?;
    validate(rows.len() == tasks.len())?;
    let mut references = BTreeMap::new();
    let mut outcomes = Vec::with_capacity(tasks.len());
    for (task, row) in tasks.iter().zip(rows) {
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
            TaskState::Succeeded { bundle, .. } if bundle.is_inline_ordinary() => {
                lookup_receipt(tx, commit, &origin.namespace)?.ok_or(Error::Invariant)?
            }
            _ => return Err(Rejection::Conflict.into()),
        };
        validate(
            receipt.completion.fence.invocation.task == task.name
                && receipt.completion.fence.deployment == origin,
        )?;
        outcomes.push(Outcome {
            receipt,
            deadline_ms: row.try_get(1)?,
            pending: row.try_get(2)?,
        });
    }
    Ok(Cut {
        origin,
        plan,
        tasks,
        outcomes,
        references,
    })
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
            |id| {
                self.outcomes
                    .iter()
                    .find(|outcome| outcome.receipt.completion.fence.invocation == *id)
                    .map(|outcome| outcome.receipt.completion.clone())
                    .ok_or(Error::from(Rejection::Conflict))
            },
        )?;
        Ok(graph.with_passive_named_copy(copy)?)
    }
}
