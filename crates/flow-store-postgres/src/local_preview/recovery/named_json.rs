//! Closed stock named pair history for passive read and rekey only.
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
    let consumer = plan.only_consumer()?;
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
    let tasks = read_tasks_with_objects(tx, &origin, Some(&consumer), None)?;
    let mut references = BTreeMap::new();
    for task in &tasks {
        match &task.state {
            TaskState::StockNamedSucceeded { bundle, .. } if task.name == plan.producer_name() => {
                for reference in bundle.proposal().slots().values() {
                    remember(&mut references, reference.clone())?;
                }
            }
            TaskState::Succeeded { bundle, .. }
                if task.name == consumer.task && bundle.is_inline_ordinary() => {}
            _ => return Err(Rejection::Conflict.into()),
        }
    }
    let (producer_receipt, _, _) = plan.accepted_argument(tx, &origin, &consumer)?;
    let rows = tx.query(
        "SELECT c.task, c.commit_id, a.deadline_ms, o.pending
         FROM flow_native_v1.acceptance c
         JOIN flow_native_v1.outcome_outbox o USING (commit_id)
         JOIN flow_native_v1.attempt a ON a.id = c.attempt
         WHERE o.history_batch IS NULL ORDER BY c.task LIMIT 3",
        &[],
    )?;
    validate(rows.len() == 2)?;
    let mut outcomes = Vec::with_capacity(2);
    for row in rows {
        let task: &str = row.try_get(0)?;
        let commit: &str = row.try_get(1)?;
        let receipt =
            if task == plan.producer_name() && commit == producer_receipt.completion.commit {
                producer_receipt.clone()
            } else if task == consumer.task {
                // The ordinary projection already checked this receipt's exact
                // stock fence, acceptance and predecessor.
                lookup_receipt(tx, commit, &origin.namespace)?.ok_or(Error::Invariant)?
            } else {
                return Err(Error::Invariant);
            };
        outcomes.push(Outcome {
            receipt,
            deadline_ms: row.try_get(2)?,
            pending: row.try_get(3)?,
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
