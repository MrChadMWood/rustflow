//! A classified CAS staging error on the standalone all-required batch spends
//! the producer's pinned one-retry policy through the ordinary native retry
//! lifecycle: the live attempt becomes `retry_failed` with a retained failure
//! row, and only a later claim after the delay can take a new attempt and fence.
//! The original write reservation spans both attempts; only success releases it.
//! Definitive output errors are accepted failures and never spend the retry.
//! Lease loss still follows the Hold loss policy.

use super::*;

const BASE: &str = "        AND scope_count = 0 AND gated_dispatch = 0\n    )),";
const STOCK: &str = "        AND gated_dispatch = 0 AND (scope_count = 0 OR (
            run = 'local-materialization-v1' AND required_outputs IS NOT NULL
            AND predecessors = '[]' AND retry_max = 1 AND retry_exponential = 0))\n    )),";

/// Stock Linux schema: the standalone materialization producer may retain the
/// fixed one-retry policy. Other scoped invocations still cannot.
pub(in crate::native_task) fn schema(schema: String) -> Result<String> {
    if schema.matches(BASE).count() != 1 {
        return Err(CommandError::Format);
    }
    Ok(schema.replace(BASE, STOCK))
}

/// The only supported pin: one fixed-delay retry on a standalone all-required
/// batch of 2–4 outputs, whose asset keys are retained for passive inspection.
pub(super) fn supports(plan: &PreviewMaterialization, policy: RetryPolicy) -> bool {
    plan.supports_staging_retry(policy)
}

/// Verify every earlier (or the current waiting) attempt is a classified
/// staging failure under the pinned policy, admitted to the same deployment
/// lineage and placement revision. Returns the number of retained failures.
pub(super) fn failures(
    tx: &Connection,
    deployment: &Deployment,
    plan: &PreviewMaterialization,
    stored: &StoredInvocation,
    current_failed: bool,
    placement_revision: Option<i64>,
) -> Result<i64> {
    let Some(policy) = stored.retry else {
        return Ok(0);
    };
    if !supports(plan, policy) {
        return Err(CommandError::Format);
    }
    let through = if current_failed {
        stored.epoch
    } else {
        (stored.epoch - 1).max(0)
    };
    if through > i64::from(policy.max_retries) {
        return Err(CommandError::Format);
    }
    if through == 0 {
        return Ok(0);
    }
    super::ordinary_deferral::closed_prefix(tx, stored, through, false)?
        .ok_or(CommandError::Format)?;
    let id = &plan.invocation.id;
    let admitted: i64 = tx.query_row(
        "SELECT count(*) FROM attempt a JOIN worker w ON w.incarnation = a.worker
         JOIN preview_retry_failure f USING (run, revision, task, epoch)
         WHERE (a.run, a.revision, a.task) = (?1, ?2, ?3) AND a.epoch <= ?4
           AND a.deployment = ?5 AND w.deployment = a.deployment
           AND a.placement_revision IS ?6 AND a.dispatch_gate IS NULL",
        params![
            id.run,
            id.revision,
            id.task,
            through,
            deployment.incarnation,
            placement_revision
        ],
        |r| r.get(0),
    )?;
    if admitted != through {
        return Err(CommandError::Format);
    }
    Ok(through)
}

/// The sole, original reservation of a retried standalone batch. A claim of a
/// later epoch reuses it instead of reserving again.
/// `epoch` is the claimed or completing attempt's epoch.
pub(in crate::native_task) fn retained_generation(
    tx: &Connection,
    id: &InvocationId,
    epoch: i64,
) -> Result<Option<i64>> {
    if id.run != RUN || epoch < 2 {
        return Ok(None);
    }
    let stored = read_invocation(tx, id)?.ok_or(CommandError::Format)?;
    if stored.retry.is_none() {
        return Ok(None);
    }
    let failures: i64 = tx.query_row(
        "SELECT count(*) FROM preview_retry_failure f JOIN attempt a USING (run, revision, task, epoch)
         WHERE (f.run, f.revision, f.task) = (?1, ?2, ?3) AND f.epoch < ?4 AND a.state = 'retry_failed'",
        params![id.run, id.revision, id.task, epoch],
        |r| r.get(0),
    )?;
    if failures != epoch - 1 {
        return Err(CommandError::Format);
    }
    Ok(Some(
        tx.query_row(
            "SELECT generation FROM write_reservation
             WHERE (run, revision, task, epoch) = (?1, ?2, ?3, 1) AND released = 0",
            params![id.run, id.revision, id.task],
            |r| r.get(0),
        )
        .optional()?
        .ok_or(CommandError::Format)?,
    ))
}

impl SqliteTaskStore {
    /// Called by the trusted local driver only after an actual CAS install of
    /// the producer's outputs failed on the exact live fence. With remaining
    /// pinned budget, retain the classified failure and staging observation,
    /// end the attempt as `retry_failed` and make the invocation claimable
    /// after the policy delay. `true` acknowledges history only (including an
    /// exact replay), never dispatch authority. `false` means no policy or no
    /// remaining retry: nothing changes and the attempt stays in flight.
    pub fn record_preview_materialization_staging_retry(&mut self, fence: &Fence) -> Result<bool> {
        require(valid_fence(fence) && fence.invocation.run == RUN && fence.epoch >= 1)?;
        require(matches!(self.schema, NativeSchema::Configured))?;
        self.write(|tx, deployment| {
            if deployment.namespace != NAMESPACE || dag::Graph::read(tx)?.is_some() {
                return Err(Rejection::Conflict.into());
            }
            let id = &fence.invocation;
            let retained = read_retained_assets(tx, id)?.ok_or(Rejection::Conflict)?;
            let plan = PreviewMaterialization::parse_retained_assets(id, &retained)?;
            let (plan, stored, check) = read_standalone_producer(tx, plan.asset())?;
            if check.is_some() || plan.invocation.id != *id {
                return Err(Rejection::Conflict.into());
            }
            let Some(policy) = stored.retry else {
                return Ok(false);
            };
            if !supports(&plan, policy) {
                return Err(CommandError::Format);
            }
            if &fence.deployment == deployment {
                let replay: bool = tx.query_row(
                    "SELECT EXISTS (SELECT 1 FROM preview_retry_failure f
                     JOIN attempt a USING (run, revision, task, epoch)
                     WHERE (f.run, f.revision, f.task, f.epoch) = (?1, ?2, ?3, ?4)
                       AND a.id = ?5 AND a.worker = ?6 AND a.deployment = ?7
                       AND a.state = 'retry_failed')",
                    params![
                        id.run,
                        id.revision,
                        id.task,
                        fence.epoch,
                        fence.attempt,
                        fence.worker_incarnation,
                        deployment.incarnation
                    ],
                    |r| r.get(0),
                )?;
                if replay {
                    // The full inspection proof still covers the retained row.
                    inspect_standalone(tx, deployment, plan.asset(), &plan, &stored, None)?;
                    return Ok(true);
                }
            }
            let (inspected, _) =
                inspect_standalone(tx, deployment, plan.asset(), &plan, &stored, None)?;
            if !matches!(inspected, ProducerInspection::NoSuccess("in_flight"))
                || stored.epoch != fence.epoch
            {
                return Err(Rejection::Stale.into());
            }
            let at = now(tx)?;
            active_deadline(tx, deployment, fence, at)?;
            if fence.epoch > i64::from(policy.max_retries) {
                return Ok(false);
            }
            let eligible = policy
                .eligible_for_retry(at, fence.epoch)
                .ok_or(CommandError::Format)?;
            tx.execute(
                "INSERT INTO preview_cas_staging_observation (attempt, kind)
                 SELECT ?1, 'cas_staging_install_error' WHERE NOT EXISTS
                 (SELECT 1 FROM preview_cas_staging_observation WHERE attempt = ?1)",
                [&fence.attempt],
            )?;
            if tx.execute(
                "INSERT INTO preview_retry_failure VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![id.run, id.revision, id.task, fence.epoch, at, eligible],
            )? != 1
                || tx.execute(
                    "UPDATE attempt SET state = 'retry_failed' WHERE id = ?1 AND state = 'dispatch'",
                    [&fence.attempt],
                )? != 1
                || tx.execute(
                    "UPDATE invocation SET state = 'ready'
                     WHERE (run, revision, task, epoch) = (?1, ?2, ?3, ?4) AND state = 'claimed'",
                    params![id.run, id.revision, id.task, fence.epoch],
                )? != 1
            {
                return Err(CommandError::Format);
            }
            Ok(true)
        })
    }
}
