//! Read supplied DATA ancestry in one dedicated preview snapshot.

use super::*;
use flow_core::worker_policy::prebound::check_accepted;
use flow_store::native_task::OrdinaryAncestry;

impl PostgresTasks {
    pub fn read_ordinary_ancestry(
        client: &mut Client,
        task: &str,
        attempt: &str,
    ) -> Result<OrdinaryAncestry, Error> {
        validate(valid_key(task) && valid_key(attempt))?;
        let mut tx = read_transaction(client)?;
        require_preview_server(&mut tx)?;
        let deployment = preview_deployment(&mut tx)?;
        let head = placement::read_head_state(&mut tx)?.preview_revision()?;
        let objects = ordinary_object::read(&mut tx, &deployment)?;
        let inputs = ordinary_inputs::read(&mut tx, &deployment, objects.as_ref())?;
        let link = rerun_target::read_validated_link(&mut tx)?;
        let tasks = read_tasks_with_objects(&mut tx, &deployment, None, objects.as_ref())?;
        let accepted = |id: &InvocationId| accepted(&mut tx, &deployment, id, head);
        let graph = match link {
            Some(link) => {
                validate(inputs.is_none() && link.objects.is_some())?;
                OrdinaryAncestry::project_linked(
                    &deployment,
                    task,
                    attempt,
                    &tasks,
                    &link,
                    accepted,
                )?
            }
            None => {
                let (revision, bindings) = inputs.ok_or(Rejection::Conflict)?;
                let root = InvocationId {
                    run: RUN.into(),
                    revision,
                    task: task.into(),
                };
                OrdinaryAncestry::project(&deployment, root, attempt, &tasks, &bindings, accepted)?
            }
        };
        tx.commit()?;
        Ok(graph)
    }
}

fn accepted(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
    id: &InvocationId,
    head: Option<i64>,
) -> Result<Completion, Error> {
    let commit: String = tx.query_opt(
        "SELECT c.commit_id FROM flow_native_v1.acceptance c
         JOIN flow_native_v1.outcome_outbox o USING (commit_id)
         JOIN flow_native_v1.invocation i USING (run,revision,task)
         JOIN flow_native_v1.attempt a ON (a.run,a.revision,a.task,a.id) = (c.run,c.revision,c.task,c.attempt)
         WHERE (c.run,c.revision,c.task) = ($1,$2,$3)
           AND i.epoch = 1 AND i.state = 'complete' AND a.epoch = 1 AND a.state = 'complete'
           AND c.succeeded AND c.bundled AND NOT c.named_bundle AND NOT c.captured
           AND NOT c.reconciled AND c.consumption IS NULL AND c.cutoff_accepted_at_ms IS NULL",
        &params(id),
    )?.ok_or(Rejection::Conflict)?.try_get(0)?;
    let completion = lookup_receipt(tx, &commit, &deployment.namespace)?
        .ok_or(Error::Invariant)?
        .completion;
    if completion.fence.deployment != *deployment {
        return Err(Rejection::Conflict.into());
    }
    if let Some(head) = head {
        let row = tx.query_opt(
            "SELECT p.snapshot, i.placement, i.definition, w.logical_id
             FROM flow_native_v1.attempt t JOIN flow_native_v1.invocation i USING (run, revision, task)
             JOIN flow_native_v1.placement_policy p ON p.revision = t.placement_revision
             JOIN flow_native_v1.worker w ON w.incarnation = t.worker
             WHERE t.id = $1 AND w.deployment = $2 AND p.revision <= $3 AND $4 = 'local:' || t.id",
            &[&completion.fence.attempt, &deployment.incarnation, &head, &commit],
        )?.ok_or(Rejection::Conflict)?;
        validate(
            check_accepted(
                row.try_get(0)?,
                row.try_get(1)?,
                row.try_get(2)?,
                &completion.fence.worker_incarnation,
                row.try_get(3)?,
            )
            .is_ok(),
        )?;
    }
    Ok(completion)
}
