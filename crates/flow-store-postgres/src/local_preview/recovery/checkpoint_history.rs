//! Passive-only restore of one closed scalar checkpoint graph.

use super::*;

pub(in crate::local_preview) fn read(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
    active: bool,
) -> Result<Vec<TaskSnapshot>, Error> {
    let incarnations = tx.query(
        "SELECT id FROM flow_native_v1.deployment_incarnation ORDER BY (id <> $1) LIMIT 3",
        &[&deployment.incarnation],
    )?;
    let original = match incarnations.as_slice() {
        [current] if current.try_get::<_, &str>(0)? == deployment.incarnation => current,
        [current, prior] if !active && current.try_get::<_, &str>(0)? == deployment.incarnation => {
            prior
        }
        _ => return Err(Error::Invariant),
    };
    let history = Deployment {
        namespace: deployment.namespace.clone(),
        incarnation: original.try_get(0)?,
    };
    let head = placement::read_head_state(tx)?.preview_revision()?;
    let captured_at_ms = clock_ms(tx)?;
    validate(
        !outbox::local_history_bound(tx)?
            && !ordered_consumption::present(tx)?
            && !has_loss_recovery(tx)?
            && !has_link(tx)?
            && !ordinary_object::exists(tx)?
            && tx
                .query_one(
                    include_str!("../recovery.sql"),
                    &[&false, &head.is_some(), &true],
                )?
                .try_get(0)?
            && tx
                .query_one(
                    "SELECT NOT EXISTS (SELECT 1 FROM flow_native_v1.worker WHERE deployment <> $1)
                        AND NOT EXISTS (SELECT 1 FROM flow_native_v1.invocation
                            WHERE NOT (state = 'complete' OR (state = 'cancelled' AND epoch = 0))
                               OR output_contract <> $2
                               OR named_only OR named_returns IS NOT NULL)
                        AND NOT EXISTS (SELECT 1 FROM flow_native_v1.attempt
                            WHERE state NOT IN ('deferred', 'complete'))
                        AND NOT EXISTS (SELECT 1 FROM flow_native_v1.acceptance
                            WHERE commit_id <> 'local:' || attempt OR named_bundle)
                        AND NOT EXISTS (SELECT 1 FROM flow_native_v1.worker_checkpoint)
                        AND NOT EXISTS (SELECT 1 FROM flow_native_v1.daily_schedule_registration)
                        AND NOT EXISTS (SELECT 1 FROM flow_native_v1.daily_schedule_admission)
                        AND NOT EXISTS (SELECT 1 FROM flow_native_v1.history_batch)
                        AND EXISTS (SELECT 1 FROM flow_native_v1.ordinary_deferral d
                            JOIN flow_native_v1.acceptance c USING (run, revision, task)
                            WHERE d.eligible_at_ms <= $3
                              AND (c.cutoff_accepted_at_ms >= d.eligible_at_ms) IS NOT FALSE)",
                    &[&history.incarnation, &output_contract(), &captured_at_ms],
                )?
                .try_get(0)?,
    )?;
    restore::validate_checkpoint_preview_history(tx, &history)?;
    if has_cutoff_evidence(tx)? {
        scalar_cutoff::validate_evidence(tx, &history, captured_at_ms)?;
    }
    ordinary_inputs::verify(tx, &history, None, None)?;
    let root = ordinary_deferral::root(tx)?.ok_or(Error::Invariant)?;
    ordinary_deferral::require_continued(tx, &history, &root)?;
    let tasks = read_tasks_at(tx, &history, Some(&root), None, captured_at_ms)?;
    if let Some(head) = head {
        let names = tasks.iter().map(|task| task.name.clone()).collect();
        placed_json::validate_admissions(tx, &history, &names, head)?;
    }
    Ok(tasks)
}
