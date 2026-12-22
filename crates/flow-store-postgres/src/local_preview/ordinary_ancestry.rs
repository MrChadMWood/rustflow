//! Read supplied DATA ancestry in one dedicated preview snapshot.

use super::*;
use flow_store::native_task::{CatalogAcceptedRun, OrdinaryAncestry};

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
        let graph = read_ordinary_ancestry_at(&mut tx, &deployment, task, attempt, None)?;
        tx.commit()?;
        Ok(graph)
    }
}

/// Used only inside a pinned read transaction. Static publication narrows
/// the existing CLI reader to a configured unlinked JSON graph or a stock
/// named JSON consumer (including its exact linked target), and binds the
/// proof to the selected run's receipts.
pub(crate) fn read_ordinary_ancestry_at(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
    task: &str,
    attempt: &str,
    catalog: Option<(&InvocationId, &CatalogAcceptedRun)>,
) -> Result<OrdinaryAncestry, Error> {
    // The projection below proves required-success control edges.
    if predecessors::has_controls(tx)? {
        return Err(Error::UnsupportedFormat);
    }
    if let Some(named) = stock_named::read(tx, deployment)? {
        let root = named.consumer_id(task)?;
        validate(catalog.is_none_or(|(selected, _)| selected == &root))?;
        let tasks = read_tasks_with_objects(tx, deployment, Some(&root), None)?;
        let (producer, _, _) = named.accepted_argument(tx, deployment, &root)?;
        let binding = named.ancestry_binding(&root)?;
        return OrdinaryAncestry::project_named(deployment, root, attempt, &tasks, binding, |id| {
            let named_producer = named.is_producer(id);
            let completion = accepted(tx, deployment, id, named_producer)?;
            if named_producer {
                validate(completion == producer.completion)?;
            }
            check_catalog_receipt(catalog, completion)
        });
    }
    let objects = ordinary_object::read(tx, deployment)?;
    let inputs = ordinary_inputs::read(tx, deployment, objects.as_ref())?;
    let link = rerun_target::read_validated_link(tx)?;
    if catalog.is_some() && link.is_none() {
        return Err(Rejection::Invalid.into());
    }
    let tasks = read_tasks_with_objects(tx, deployment, None, objects.as_ref())?;
    if let Some(link) = link {
        validate(inputs.is_none() && link.objects.is_some())?;
        return OrdinaryAncestry::project_linked(deployment, task, attempt, &tasks, &link, |id| {
            let completion = accepted(tx, deployment, id, false)?;
            if let Some((selected, run)) = catalog {
                OrdinaryAncestry::bind_named_linked_catalog_receipt(
                    &link,
                    selected,
                    run,
                    &completion,
                )?;
            }
            Ok(completion)
        });
    }
    let (revision, bindings) = inputs.ok_or(Rejection::Conflict)?;
    let root = InvocationId {
        run: RUN.into(),
        revision,
        task: task.into(),
    };
    if let Some((selected, _)) = catalog {
        validate(selected == &root && bindings.get(task).is_some_and(|inputs| !inputs.is_empty()))?;
    }
    OrdinaryAncestry::project(deployment, root, attempt, &tasks, &bindings, |id| {
        let completion = accepted(tx, deployment, id, false)?;
        check_catalog_receipt(catalog, completion)
    })
}

fn check_catalog_receipt(
    catalog: Option<(&InvocationId, &CatalogAcceptedRun)>,
    completion: Completion,
) -> Result<Completion, Error> {
    if let Some((_, run)) = catalog {
        validate(
            run.tasks
                .iter()
                .any(|task| task.receipt.completion == completion),
        )?;
    }
    Ok(completion)
}

fn accepted(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
    id: &InvocationId,
    named_producer: bool,
) -> Result<Completion, Error> {
    let commit: String = tx.query_opt(
        "SELECT c.commit_id FROM flow_native_v1.acceptance c
         JOIN flow_native_v1.outcome_outbox o USING (commit_id)
         JOIN flow_native_v1.invocation i USING (run,revision,task)
         JOIN flow_native_v1.attempt a ON (a.run,a.revision,a.task,a.id) = (c.run,c.revision,c.task,c.attempt)
         WHERE (c.run,c.revision,c.task) = ($1,$2,$3)
            AND i.state = 'complete' AND a.epoch = i.epoch AND a.state = 'complete'
            AND a.epoch = 1
           AND c.succeeded AND c.bundled AND c.named_bundle = $4 AND NOT c.captured
           AND NOT c.reconciled AND c.consumption IS NULL AND c.cutoff_accepted_at_ms IS NULL",
         &[&id.run, &id.revision, &id.task, &named_producer],
    )?.ok_or(Rejection::Conflict)?.try_get(0)?;
    let receipt = if named_producer {
        named_returns::read_local_accepted(tx, &commit, deployment)?.map(|(receipt, _)| receipt)
    } else {
        lookup_receipt(tx, &commit, &deployment.namespace)?
    };
    let completion = receipt.ok_or(Error::Invariant)?.completion;
    if completion.fence.deployment != *deployment {
        return Err(Rejection::Conflict.into());
    }
    Ok(completion)
}
