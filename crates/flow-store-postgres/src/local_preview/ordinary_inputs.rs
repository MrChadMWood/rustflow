//! Supplied DATA input bindings for the dedicated, unlinked preview.

use super::*;
use flow_store::native_task::local_preview::{OrdinaryInputBindings, input_bindings_digest};
use serde::{Deserialize, Serialize};

// Canonical bindings of every task at the plan ceiling with short names.
const MAX_BYTES: i32 = 16 * 1024 * 1024;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Plan<T> {
    revision: String,
    bindings: T,
}

pub(crate) fn pin(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    revision: &str,
    bindings: Option<&OrdinaryInputBindings>,
) -> Result<(), Error> {
    let Some(bindings) = bindings else {
        return Ok(());
    };
    let objects = ordinary_object::read(tx, deployment)?;
    validate_bindings(tx, deployment, revision, bindings, objects.as_ref())?;
    write(
        tx,
        &Plan {
            revision: revision.into(),
            bindings,
        },
    )
}

pub(super) fn write(tx: &mut impl TransactionSql, plan: &impl Serialize) -> Result<(), Error> {
    let bytes = serde_json::to_vec(plan).map_err(|_| Rejection::Invalid)?;
    validate(bytes.len() <= MAX_BYTES as usize)?;
    validate(
        tx.execute(
            "UPDATE flow_native_v1.local_preview_v1
             SET ordinary_input_bindings = $1, ordinary_inputs_sealed = true
             WHERE singleton AND NOT ordinary_inputs_sealed AND NOT linked",
            &[&bytes],
        )? == 1,
    )
}

pub(crate) fn read(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    objects: Option<&ordinary_object::RetainedPlan>,
) -> Result<Option<(String, OrdinaryInputBindings)>, Error> {
    let Some(bytes) = read_bytes(tx)? else {
        return Ok(None);
    };
    if super::stock_named::has_prefix(&bytes) {
        return Ok(None);
    }
    let plan: Plan<OrdinaryInputBindings> =
        serde_json::from_slice(&bytes).map_err(|_| Error::Invariant)?;
    if serde_json::to_vec(&plan).map_err(|_| Error::Invariant)? != bytes {
        return Err(Error::Invariant);
    }
    validate_bindings(tx, deployment, &plan.revision, &plan.bindings, objects).map_err(
        |error| match error {
            Error::Rejected(Rejection::Invalid) => Error::Invariant,
            error => error,
        },
    )?;
    Ok(Some((plan.revision, plan.bindings)))
}

pub(super) fn read_bytes(tx: &mut impl TransactionSql) -> Result<Option<Vec<u8>>, Error> {
    let row = tx.query_one(
        "SELECT ordinary_inputs_sealed, ordinary_input_bindings IS NOT NULL,
                CASE WHEN octet_length(ordinary_input_bindings) BETWEEN 1 AND $1 THEN ordinary_input_bindings END
         FROM flow_native_v1.local_preview_v1 WHERE singleton",
        &[&MAX_BYTES],
    )?;
    let present: bool = row.try_get(1)?;
    if row.try_get::<_, bool>(0)? != present {
        return Err(Error::Invariant);
    }
    if !present {
        return Ok(None);
    }
    Ok(Some(
        row.try_get::<_, Option<Vec<u8>>>(2)?
            .ok_or(Error::Invariant)?,
    ))
}

pub(crate) fn verify(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    objects: Option<&ordinary_object::RetainedPlan>,
    expected: Option<&OrdinaryInputBindings>,
) -> Result<(), Error> {
    let retained = read(tx, deployment, objects)?;
    if retained.as_ref().map(|(_, bindings)| bindings) != expected {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

fn validate_bindings(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    revision: &str,
    bindings: &OrdinaryInputBindings,
    objects: Option<&ordinary_object::RetainedPlan>,
) -> Result<(), Error> {
    let placed = placement::read_head_state(tx)?
        .preview_revision()?
        .is_some();
    validate(
        !bindings.is_empty()
            && bindings.len() <= MAX_PLAN_TASKS as usize
            && valid_digest(revision)
            && deployment.namespace == NAMESPACE
            && (!placed || objects.is_some())
            && !rerun_target::check_link_presence(tx)?
            && objects.is_none_or(|plan| plan.runner_managed() && plan.revision == revision),
    )?;
    let rows = tx.query(
        "SELECT run, revision, task, inputs, predecessors,
                (NOT retry_safe OR (checkpoint_v1 AND $2)) AND NOT named_only
                AND named_returns IS NULL AND (placement IS NOT NULL) = $2 AND deadline_at_ms IS NULL
         FROM flow_native_v1.invocation
         -- A derived once replacement reuses its original's bound inputs.
         WHERE run <> 'local-preview-repeat-v1' LIMIT $1",
        &[&i64::from(MAX_PLAN_TASKS + 1), &placed],
    )?;
    validate(rows.len() == bindings.len())?;
    for row in rows {
        let id = invocation_id(&row);
        let digest: &str = row.try_get(3)?;
        let predecessors: Vec<String> = row.try_get(4)?;
        let inputs = bindings.get(&id.task).ok_or(Error::Invariant)?;
        validate(
            id.run == RUN
                && id.revision == revision
                && row.try_get::<_, bool>(5)?
                && inputs.len() <= flow_model::native_task::MAX_PREDECESSORS
                && canonical_predecessors(&id, &predecessors).as_ref() == Some(&predecessors)
                && inputs.iter().all(|(name, upstream)| {
                    valid_key(name) && predecessors.binary_search(upstream).is_ok()
                })
                && input_bindings_digest(inputs).map_err(|_| Error::Invariant)? == digest,
        )?;
    }
    Ok(())
}
