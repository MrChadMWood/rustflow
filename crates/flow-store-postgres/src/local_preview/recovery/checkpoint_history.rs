//! Restore of one scalar checkpoint graph, settled or with its continuation
//! still waiting, including a retry-safe root that re-entered its checkpoint
//! after lost continuations. A cut without an absolute cutoff can be activated.

use super::*;

pub(in crate::local_preview) fn read(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
    active: bool,
) -> Result<Vec<TaskSnapshot>, Error> {
    read_cut(tx, deployment, active).map(|(tasks, _)| tasks)
}

/// Read a settled cut, or a waiting one (reported as `true`) whose first
/// segment ended with one retained checkpoint and which has no live
/// continuation: none was dispatched, or each one was lost and expired before
/// a retry-safe re-entry. Without an absolute cutoff, history may span earlier
/// restore activations: each attempt stays attributed to the recorded
/// incarnation of the worker that it was admitted under.
pub(in crate::local_preview) fn read_cut(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
    active: bool,
) -> Result<(Vec<TaskSnapshot>, bool), Error> {
    let cutoff = has_cutoff_evidence(tx)?;
    // An absolute cutoff is never renewed by restore, so such a cut stays
    // with its one original deployment (and at most a staged passive one).
    let origin = if cutoff {
        Some(passive_origin(tx, deployment, active)?)
    } else {
        None
    };
    let history = origin.as_ref().unwrap_or(deployment);
    let head = placement::read_head_state(tx)?.preview_revision()?;
    let captured_at_ms = clock_ms(tx)?;
    validate(
        !outbox::local_history_bound(tx)?
            && !ordered_consumption::present(tx)?
            // Only the checkpoint root may declare retry-safe re-entry; the
            // deferral reader checks its declaration and expired prefix.
            && !has_ordinary_loss_recovery(tx)?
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
                    "SELECT EXISTS (SELECT 1 FROM flow_native_v1.deployment WHERE incarnation = $4)
                        AND ($5 OR NOT EXISTS (SELECT 1 FROM flow_native_v1.worker WHERE deployment <> $1))
                        AND NOT EXISTS (SELECT 1 FROM flow_native_v1.invocation
                            WHERE NOT (state = 'complete'
                                       OR (state IN ('cancelled', 'ready') AND epoch = 0)
                                       OR (state = 'deferral_waiting' AND epoch = 1 AND checkpoint_v1)
                                       OR (state = 'ready' AND epoch BETWEEN 2 AND 3
                                           AND checkpoint_v1 AND retry_safe))
                               OR output_contract <> $2
                               OR named_only OR named_returns IS NOT NULL)
                        AND NOT EXISTS (SELECT 1 FROM flow_native_v1.attempt
                            WHERE state NOT IN ('deferred', 'expired', 'complete'))
                        AND NOT EXISTS (SELECT 1 FROM flow_native_v1.acceptance
                            WHERE commit_id <> 'local:' || attempt OR named_bundle)
                        AND NOT EXISTS (SELECT 1 FROM flow_native_v1.worker_checkpoint)
                        AND NOT EXISTS (SELECT 1 FROM flow_native_v1.daily_schedule_registration)
                        AND NOT EXISTS (SELECT 1 FROM flow_native_v1.daily_schedule_admission)
                        AND NOT EXISTS (SELECT 1 FROM flow_native_v1.history_batch)
                        AND (EXISTS (SELECT 1 FROM flow_native_v1.ordinary_deferral d
                                JOIN flow_native_v1.acceptance c USING (run, revision, task)
                                WHERE d.eligible_at_ms <= $3
                                  AND (c.cutoff_accepted_at_ms >= d.eligible_at_ms) IS NOT FALSE)
                             OR EXISTS (SELECT 1 FROM flow_native_v1.ordinary_deferral d
                                JOIN flow_native_v1.invocation i USING (run, revision, task)
                                WHERE i.state = 'deferral_waiting'
                                   OR (i.state = 'ready' AND i.epoch > 0)))",
                    &[
                        &history.incarnation,
                        &output_contract(),
                        &captured_at_ms,
                        &deployment.incarnation,
                        &!cutoff,
                    ],
                )?
                .try_get(0)?,
    )?;
    restore::validate_checkpoint_preview_history(tx, deployment)?;
    if cutoff {
        scalar_cutoff::validate_evidence(tx, history, captured_at_ms)?;
    }
    ordinary_inputs::verify(tx, history, None, None)?;
    let root = ordinary_deferral::root(tx)?.ok_or(Error::Invariant)?;
    // The deferral reader attributes the writer to its admitting incarnation.
    let waiting = ordinary_deferral::retained_cut(tx, deployment, &root)?;
    let tasks = read_tasks_at(tx, deployment, Some(&root), None, captured_at_ms)?;
    if let Some(head) = head {
        let names = tasks.iter().map(|task| task.name.clone()).collect();
        placed_json::validate_admissions(tx, &names, &root.revision, head)?;
    }
    Ok((tasks, waiting))
}
