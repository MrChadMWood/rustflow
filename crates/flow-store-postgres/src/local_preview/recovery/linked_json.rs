//! Passive proof of a settled linked JSON graph under its original authority.

use super::*;

pub(super) fn validate_settled(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
) -> Result<BTreeMap<String, ArtifactRef>, Error> {
    let link = rerun_target::read_validated_link(tx)?.ok_or(Error::Invariant)?;
    let objects = ordinary_object::read(tx, deployment)?.ok_or(Error::Invariant)?;
    let inputs = link.supplied_inputs.as_ref().ok_or(Error::Invariant)?;
    validate(
        inputs.parent_receipts().values().all(|receipt| {
            receipt.fence.deployment == link.parent
                && receipt.commit == format!("local:{}", receipt.fence.attempt)
                && receipt.fence.epoch == 1
        }) && tx
            .query_one(include_str!("../recovery.sql"), &[&false, &false, &false])?
            .try_get::<_, bool>(0)?
            && tx
                .query_one(include_str!("linked_json.sql"), &[&deployment.incarnation])?
                .try_get(0)?,
    )?;
    restore::validate_task_history(tx, deployment)?;
    ordinary_inputs::verify(tx, deployment, Some(&objects), None)?;

    let mut references = BTreeMap::new();
    for task in read_tasks_with_objects(tx, deployment, None, Some(&objects))? {
        match task.state {
            TaskState::ObjectSucceeded { bundle, .. } => {
                let reference = bundle::local_return(&bundle).ok_or(Error::Invariant)?;
                remember(&mut references, reference.clone())?;
            }
            TaskState::Succeeded { .. }
            | TaskState::Failed { .. }
            | TaskState::ObjectFailed { .. } => (),
            _ => return Err(Error::Invariant),
        }
    }
    // The sealed supplied-input map distinguishes original DATA producers
    // from control-only predecessors. Recomputed history is not target data.
    for (producer, retained) in link.tasks.iter().flat_map(|task| &task.retained) {
        if inputs.parent_receipts().contains_key(producer)
            && let Some(reference) = link.retained_object(producer, retained)
        {
            remember(&mut references, reference)?;
        }
    }
    Ok(references)
}
