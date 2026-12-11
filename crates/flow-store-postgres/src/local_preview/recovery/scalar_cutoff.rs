//! Passive proof of a settled cutoff graph under its original authority.

use super::*;

pub(super) fn validate_settled(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
) -> Result<(), Error> {
    if !tx
        .query_one(include_str!("../recovery.sql"), &[&false, &false])?
        .try_get::<_, bool>(0)?
    {
        return Err(Error::Invariant);
    }
    restore::validate_task_history(tx, deployment)?;
    let captured_at_ms = clock_ms(tx)?;
    // The ordinary reader proves the receipt's cutoff <-> attempt relation
    // and validates its bundle. Here require original authority for every
    // admitted attempt and exclude cutoff evidence dated after this cut.
    if !tx
        .query_one(
            include_str!("scalar_cutoff.sql"),
            &[&output_contract(), &deployment.incarnation, &captured_at_ms],
        )?
        .try_get::<_, bool>(0)?
    {
        return Err(Error::Invariant);
    }
    ordinary_inputs::verify(tx, deployment, None, None)?;
    let tasks = read_tasks_at(tx, deployment, None, None, captured_at_ms)?;
    // Native history and the projection prove no dispatch or receipt for
    // epoch-zero cancellation and pre-dispatch expiry. A held or blocked task
    // does not become settled just because time passed.
    validate(
        !tasks.is_empty()
            && tasks.iter().all(|task| {
                matches!(
                    task.state,
                    TaskState::Succeeded { .. }
                        | TaskState::Failed { .. }
                        | TaskState::Cancelled
                        | TaskState::DeadlineExpired { .. }
                )
            }),
    )
}
