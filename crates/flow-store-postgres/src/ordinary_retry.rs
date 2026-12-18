//! One explicit ordinary failure can spend the preview's immutable retry budget.

use super::*;
use flow_store::native_task::local_preview::{
    NAMESPACE, RUN, artifact_output_contract, failed_outcome, matches_scalar_failure,
    output_contract, preview_artifact,
};

impl PostgresTasks {
    /// Pin an ordinary preview invocation, its predecessor set, and its optional
    /// one-retry policy atomically. No later submit can change any of those pins.
    /// An extended budget or backoff requires the fresh complete-plan route.
    pub fn submit_preview_retry(
        &mut self,
        invocation: &Invocation,
        predecessors: &[String],
        retry: Option<RetryPolicy>,
    ) -> Result<(), Error> {
        validate(
            preview_invocation(invocation)
                && retry.is_none_or(|p| p.is_valid() && !p.is_extended()),
        )?;
        self.submit_bound(
            invocation,
            None,
            predecessors,
            None,
            None,
            Some(placement::CompletionPin::PreviewRetry(retry)),
        )
    }

    /// Compare exact retained pins in an active, read-only preview snapshot.
    /// This neither adopts missing work nor changes scheduling state.
    pub fn verify_preview_retry(
        &self,
        invocation: &Invocation,
        predecessors: &[String],
        retry: Option<RetryPolicy>,
    ) -> Result<(), Error> {
        validate(preview_invocation(invocation) && retry.is_none_or(|p| p.is_valid()))?;
        let predecessors =
            canonical_predecessors(&invocation.id, predecessors).ok_or(Rejection::Invalid)?;
        self.inspect_preview(|tx| {
            if placement::read_head(tx)?.is_some() {
                return Err(Rejection::Conflict.into());
            }
            verify_preview_pins(tx, invocation, &predecessors, retry, None)
        })
    }

    /// Schedule the next pinned retry for a known failure of a live, fenced
    /// preview attempt. Attempt `n` spends retry ordinal `n` of the immutable
    /// budget; its delay follows the pinned backoff. Exact replay acknowledges
    /// the retained decision, never a grant. `false` allows terminal failure
    /// handling for a fresh fence with no remaining budget.
    pub fn record_preview_retry(&mut self, fence: &Fence) -> Result<bool, Error> {
        validate_preview_retry(fence)?;
        self.command(|tx| record_preview_retry(tx, &self.deployment, fence))
    }
}

pub(super) fn validate_preview_retry(fence: &Fence) -> Result<(), Error> {
    validate(valid_fence(fence) && fence.invocation.run == RUN)
}

pub(super) fn record_preview_retry(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    fence: &Fence,
) -> Result<bool, Error> {
    if &fence.deployment != deployment {
        return Err(Rejection::Stale.into());
    }
    local_preview::require_preview(tx, deployment)?;
    // Match claim's placement-before-invocation lock order.
    let head = placement::lock_head_state(tx, false)?.preview_revision()?;
    let id = &fence.invocation;
    let invocation = lock_invocation(tx, id)?.ok_or(Rejection::Stale)?;
    check_retry_route(tx, deployment, &invocation, head.is_some())?;
    if !write_scope::matches_declaration(tx, id, None)? {
        return Err(Rejection::Conflict.into());
    }

    if fence.epoch >= 1
        && fence.epoch <= invocation.epoch
        && let Some(audit) = scheduled_at(tx, &invocation, fence.epoch)?
        && audit.attempt == fence.attempt
        && audit.worker == fence.worker_incarnation
        && audit.deployment == fence.deployment.incarnation
    {
        return Ok(true);
    }
    // A later classified attempt exists only after each earlier one scheduled
    // its retry; a gap is corruption, not a missing budget.
    if invocation.retry.is_some()
        && invocation.epoch >= 2
        && scheduled_at(tx, &invocation, invocation.epoch - 1)?.is_none()
    {
        return Err(Error::Invariant);
    }

    // The invocation and active attempt are locked before sampling the
    // clock; a lease may have elapsed while acquiring either lock.
    let (attempt, now) = active_fence(tx, Some(&invocation), fence)?;
    if attempt.preview_completion.is_some() {
        return Err(Rejection::Conflict.into());
    }
    let Some(policy) = invocation
        .retry
        .filter(|policy| (1..=i64::from(policy.max_retries)).contains(&invocation.epoch))
    else {
        return Ok(false);
    };
    let eligible = policy
        .eligible_for_retry(now, invocation.epoch)
        .ok_or(Error::Invariant)?;
    if tx.execute(
        "UPDATE flow_native_v1.attempt
                 SET state = 'retry_scheduled', retry_recorded_ms = $2, retry_eligible_ms = $3
                 WHERE id = $1",
        &[&attempt.id, &now, &eligible],
    )? != 1
    {
        return Err(Error::Invariant);
    }
    set_invocation_state(tx, id, "retry_waiting")?;
    Ok(true)
}

pub(super) fn verify_preview_pins(
    tx: &mut impl TransactionSql,
    invocation: &Invocation,
    predecessors: &[String],
    retry: Option<RetryPolicy>,
    binding: Option<&[u8]>,
) -> Result<(), Error> {
    verify_preview_pins_with_cutoff(tx, invocation, predecessors, retry, binding, None)
}

pub(super) fn verify_preview_pins_with_cutoff(
    tx: &mut impl TransactionSql,
    invocation: &Invocation,
    predecessors: &[String],
    retry: Option<RetryPolicy>,
    binding: Option<&[u8]>,
    cutoff: Option<i64>,
) -> Result<(), Error> {
    let prior = read_invocation(tx, &invocation.id, false)?.ok_or(Rejection::Stale)?;
    if !prior.ordinary
        || !prior.matches_submission(PreviewSubmission {
            invocation,
            predecessors,
            retry,
        })
        || prior.deadline_at_ms != cutoff
        || prior.placement.as_deref() != binding
        || !write_scope::matches_declaration(tx, &invocation.id, None)?
    {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

pub(super) fn preview_invocation(invocation: &Invocation) -> bool {
    invocation.is_valid()
        && invocation.id.run == RUN
        && invocation.id.revision == invocation.definition
        && (invocation.output_contract == output_contract()
            || invocation.output_contract == artifact_output_contract())
        && invocation.loss_policy == LossPolicy::Hold
}

fn check_retry_route(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    invocation: &LockedInvocation,
    placed: bool,
) -> Result<(), Error> {
    if !invocation.ordinary || invocation.checkpoint_v1 || invocation.placement.is_some() != placed
    {
        return Err(Rejection::Conflict.into());
    }
    if preview_invocation(&invocation.invocation) {
        if placed && invocation.invocation.output_contract == artifact_output_contract() {
            return Err(Rejection::Conflict.into());
        }
    } else {
        let plan = ordinary_object::read(tx, deployment)?
            .filter(ordinary_object::RetainedPlan::allows_retry)
            .ok_or(Rejection::Conflict)?;
        plan.codec(tx, invocation)?;
    }
    Ok(())
}

pub(super) fn decode_policy(
    delay: Option<i32>,
    max_retries: i16,
    exponential: bool,
) -> Result<Option<RetryPolicy>, Error> {
    let Some(delay) = delay else {
        return if max_retries == 1 && !exponential {
            Ok(None)
        } else {
            Err(Error::Invariant)
        };
    };
    let policy = RetryPolicy {
        delay_ms: u32::try_from(delay).map_err(|_| Error::Invariant)?,
        max_retries: u8::try_from(max_retries).map_err(|_| Error::Invariant)?,
        backoff: if exponential {
            flow_model::ordinary_retry::RetryBackoff::Exponential
        } else {
            flow_model::ordinary_retry::RetryBackoff::Fixed
        },
    };
    policy
        .is_valid()
        .then_some(Some(policy))
        .ok_or(Error::Invariant)
}

pub(super) struct Scheduled {
    pub(super) attempt: String,
    pub(super) worker: String,
    pub(super) deployment: String,
    pub(super) eligible: i64,
}

/// The first attempt's retry audit (the only one a fixed policy can record).
pub(super) fn scheduled(
    tx: &mut impl TransactionSql,
    invocation: &LockedInvocation,
) -> Result<Option<Scheduled>, Error> {
    scheduled_at(tx, invocation, 1)
}

/// The retry audit recorded by the attempt at `epoch`, checked against the
/// pinned policy for that retry ordinal.
pub(super) fn scheduled_at(
    tx: &mut impl TransactionSql,
    invocation: &LockedInvocation,
    epoch: i64,
) -> Result<Option<Scheduled>, Error> {
    let Some(policy) = invocation.retry else {
        return Ok(None);
    };
    let [run, revision, task] = params(&invocation.invocation.id);
    tx.query_opt(
        "SELECT a.id, a.worker, w.deployment, a.retry_recorded_ms, a.retry_eligible_ms, a.deadline_ms
         FROM flow_native_v1.attempt a JOIN flow_native_v1.worker w ON a.worker = w.incarnation
         WHERE (a.run, a.revision, a.task) = ($1, $2, $3) AND a.epoch = $4 AND a.state = 'retry_scheduled'",
        &[run, revision, task, &epoch],
    )?.map(|row| {
        let recorded = row.try_get(3)?;
        let eligible = row.try_get(4)?;
        if policy.eligible_for_retry(recorded, epoch) != Some(eligible)
            || recorded >= row.try_get(5)?
        {
            return Err(Error::Invariant);
        }
        Ok(Scheduled {
            attempt: row.try_get(0)?,
            worker: row.try_get(1)?,
            deployment: row.try_get(2)?,
            eligible,
        })
    }).transpose()
}

// Called with the invocation locked; reads the immutable audit and uses a
// fresh database clock, never the time of an earlier discovery page.
pub(super) fn claimable(
    tx: &mut impl TransactionSql,
    invocation: &LockedInvocation,
    deployment: &Deployment,
    placement: &placement::Head,
    scoped: bool,
) -> Result<bool, Error> {
    if invocation.retry.is_none() {
        return Ok(invocation.state == "ready");
    }
    if invocation.invocation.id.run == preview_materialization::RUN {
        // The standalone batch's classified staging retry keeps its original
        // reservation; the audit alone decides when a new claim is eligible.
        return match (invocation.state.as_str(), invocation.epoch) {
            ("ready", 0) => Ok(true),
            ("retry_waiting", 1) if scoped => {
                let audit = scheduled(tx, invocation)?.ok_or(Error::Invariant)?;
                if audit.deployment != deployment.incarnation {
                    return Err(Error::Invariant);
                }
                Ok(clock_ms(tx)? >= audit.eligible)
            }
            _ => Err(Error::Invariant),
        };
    }
    local_preview::require_preview(tx, deployment)?;
    if scoped {
        return Err(Rejection::Conflict.into());
    }
    check_retry_route(
        tx,
        deployment,
        invocation,
        placement.preview_revision()?.is_some(),
    )?;
    let budget = invocation
        .retry
        .map_or(0, |policy| i64::from(policy.max_retries));
    match (invocation.state.as_str(), invocation.epoch) {
        ("ready", 0) => Ok(true),
        ("retry_waiting", epoch) if (1..=budget).contains(&epoch) => {
            let audit = scheduled_at(tx, invocation, epoch)?.ok_or(Error::Invariant)?;
            // The audit is historical evidence, not dispatch authority. An
            // unconfigured preview can retain it across local recovery; the
            // new claim still requires a current-incarnation worker.
            if placement.revision.is_some() && audit.deployment != deployment.incarnation {
                return Err(Error::Invariant);
            }
            Ok(clock_ms(tx)? >= audit.eligible)
        }
        _ => Err(Error::Invariant),
    }
}

pub(super) fn validate_completion(
    invocation: &LockedInvocation,
    completion: &Completion,
    bundle: Option<&flow_model::result_bundle::ResultBundle>,
) -> Result<(), Error> {
    if invocation.retry.is_some()
        && invocation.invocation.id.run != preview_materialization::RUN
        && !(match completion.status {
            OutcomeStatus::Failed => {
                bundle.is_none() && matches_scalar_failure(&completion.outcome)
            }
            OutcomeStatus::Succeeded => bundle.is_some_and(|bundle| {
                bundle.is_inline_ordinary()
                    || invocation.ordinary
                        && invocation.placement.is_none()
                        && preview_invocation(&invocation.invocation)
                        && invocation.invocation.output_contract == artifact_output_contract()
                        && preview_artifact(bundle).is_some()
            }),
        })
    {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

pub(super) fn validate_restore(tx: &mut Transaction<'_>, copied: &Deployment) -> Result<(), Error> {
    let failed = std::iter::once(failed_outcome())
        .chain(flow_model::ordinary_object::ResourceFailure::ALL.map(|stage| stage.digest()))
        .collect::<Vec<_>>();
    if !tx
        .query_one(
            include_str!("ordinary_retry_restore.sql"),
            &[&copied.namespace, &NAMESPACE, &output_contract(), &failed],
        )?
        .try_get::<_, bool>(0)?
    {
        return Err(Error::Invariant);
    }
    Ok(())
}
