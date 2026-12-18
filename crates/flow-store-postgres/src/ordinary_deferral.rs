//! A clean cooperative end and an explicitly claimed continuation.

use super::*;
use flow_model::{identity::blob_digest, preview_submission::PreviewSubmission};
#[cfg(all(unix, feature = "unix-control"))]
use flow_store::native_task::local_preview::{DeferralWork, READY_PAGE};
use flow_store::native_task::{
    DeferredOrdinary,
    local_preview::{NAMESPACE, output_contract, valid_authored_checkpoint},
};
use std::collections::BTreeMap;

/// Highest epoch of a retry-safe root: the first segment, its continuation
/// and two re-entries from the same committed checkpoint.
const MAX_REENTRY_EPOCH: i64 = 4;

struct Retained {
    ack: DeferredOrdinary,
    delay_ms: u32,
    checkpoint: Vec<u8>,
    /// The fenced lease of a lost continuation that is now due to re-enter.
    reentry_at: Option<i64>,
}

/// A checkpoint root keeps the default hold, or declares `RetrySafe` to
/// re-enter its committed checkpoint after a lost continuation.
fn root_invocation(invocation: &flow_model::native_task::Invocation) -> bool {
    let mut held = invocation.clone();
    held.loss_policy = LossPolicy::Hold;
    ordinary_retry::preview_invocation(&held)
        && (invocation.loss_policy == LossPolicy::Hold
            || invocation.output_contract == output_contract())
}

/// Whether the root is the placed scalar-output consumer of a retained
/// local-CAS managed-object graph (`true`), or a scalar root with no object
/// plan (`false`). Any other shape is not a checkpoint root.
fn object_root(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    invocation: &LockedInvocation,
    head: Option<i64>,
) -> Result<bool, Error> {
    let pins = &invocation.invocation;
    let Some(plan) = ordinary_object::read(tx, deployment)? else {
        validate(
            root_invocation(pins)
                && pins.output_contract == output_contract()
                && invocation.predecessors.is_empty(),
        )
        .map_err(|_| Error::Invariant)?;
        return Ok(false);
    };
    // The object plan's own reader checks the pins, placement and the
    // bounded checkpoint attempt history.
    if !plan.local_cas()
        || head.is_none()
        || plan.codec(tx, invocation)?.is_some()
        || !pins.is_valid()
        || invocation.predecessors.is_empty()
        || !invocation
            .predecessors
            .iter()
            .any(|name| plan.objects.outputs.contains_key(name))
    {
        return Err(Error::Invariant);
    }
    Ok(true)
}

/// Loss policy applied when the root's dispatched attempt expires. A first
/// segment has no committed checkpoint and the last permitted epoch has no
/// further re-entry, so both stay held.
pub(super) fn expiry_policy(invocation: &LockedInvocation) -> LossPolicy {
    match invocation.invocation.loss_policy {
        LossPolicy::RetrySafe if (2..MAX_REENTRY_EPOCH).contains(&invocation.epoch) => {
            LossPolicy::RetrySafe
        }
        _ => LossPolicy::Hold,
    }
}

/// The lost continuation's checkpoint is due to re-enter on a new fence.
pub(super) fn reentry_ready(invocation: &LockedInvocation) -> bool {
    invocation.checkpoint_v1
        && invocation.invocation.loss_policy == LossPolicy::RetrySafe
        && invocation.state == "ready"
        && (2..MAX_REENTRY_EPOCH).contains(&invocation.epoch)
}

impl PostgresTasks {
    #[doc(hidden)]
    pub fn submit_local_preview_deferral_plan(
        &mut self,
        tasks: &[PreviewSubmission<'_>],
        deadlines: &BTreeMap<String, i64>,
        root: &InvocationId,
    ) -> Result<(), Error> {
        validate_plan(tasks, deadlines, root)?;
        self.command(|tx| {
            local_preview::submit_plan_in(
                tx,
                &self.deployment,
                tasks,
                None,
                deadlines,
                Some(root),
                &Default::default(),
                None,
            )
        })
    }

    #[doc(hidden)]
    pub fn defer_ordinary_preview(
        &mut self,
        fence: &Fence,
        delay_ms: u32,
        checkpoint: &[u8],
    ) -> Result<DeferredOrdinary, Error> {
        validate_end(fence, delay_ms, checkpoint)?;
        self.command(|tx| end(tx, &self.deployment, fence, delay_ms, checkpoint))
    }

    #[doc(hidden)]
    pub fn claim_deferred_ordinary_preview(
        &mut self,
        id: &InvocationId,
        worker: &str,
        lease_ms: u32,
    ) -> Result<Option<(Admission, Vec<u8>)>, Error> {
        self.command(|tx| claim(tx, &self.deployment, id, worker, lease_ms, None))
    }
}

pub(super) fn validate_plan(
    tasks: &[PreviewSubmission<'_>],
    deadlines: &BTreeMap<String, i64>,
    root: &InvocationId,
) -> Result<(), Error> {
    flow_model::preview_submission::validate_scalar_preview_plan(tasks)?;
    validate(
        tasks.iter().all(|task| {
            (ordinary_retry::preview_invocation(task.invocation)
                || (task.invocation.id == *root
                    && root_invocation(task.invocation)
                    && !deadlines.contains_key(&task.invocation.id.task)))
                && task.invocation.output_contract == output_contract()
                && task.retry.is_none()
        }) && tasks
            .iter()
            .any(|task| task.invocation.id == *root && task.predecessors.is_empty())
            && deadlines.iter().all(|(name, &cutoff)| {
                cutoff > 0 && tasks.iter().any(|task| task.invocation.id.task == *name)
            }),
    )
}

pub(super) fn validate_end(fence: &Fence, delay_ms: u32, checkpoint: &[u8]) -> Result<(), Error> {
    validate(
        valid_fence(fence)
            && (1..=60_000).contains(&delay_ms)
            && valid_authored_checkpoint(checkpoint),
    )
}

pub(super) fn end(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    fence: &Fence,
    delay_ms: u32,
    checkpoint: &[u8],
) -> Result<DeferredOrdinary, Error> {
    if deployment != &fence.deployment {
        return Err(Rejection::Stale.into());
    }
    // Same order as claim and cancellation: deployment, placement, invocation, attempt.
    placement::lock_head_state(tx, false)?;
    let id = &fence.invocation;
    let invocation = lock_invocation(tx, id)?.ok_or(Rejection::Stale)?;
    if !invocation.checkpoint_v1 {
        return Err(Rejection::Conflict.into());
    }
    if let Some(prior) = read(tx, deployment, &invocation)? {
        if prior.ack.writer != *fence {
            return Err(Rejection::Stale.into());
        }
        if prior.delay_ms != delay_ms || prior.checkpoint != checkpoint {
            return Err(Rejection::Conflict.into());
        }
        return Ok(prior.ack);
    }
    let (attempt, now) = active_fence(tx, Some(&invocation), fence)?;
    if attempt.preview_completion.is_some() {
        return Err(Rejection::Conflict.into());
    }
    let eligible_at_ms = now
        .checked_add(i64::from(delay_ms))
        .ok_or(Error::Invariant)?;
    if invocation
        .deadline_at_ms
        .is_some_and(|cutoff| eligible_at_ms >= cutoff)
    {
        return Err(Rejection::Conflict.into());
    }
    let [run, revision, task] = params(id);
    tx.execute(
        "INSERT INTO flow_native_v1.ordinary_deferral
          (run, revision, task, attempt, deferred_at_ms, delay_ms, eligible_at_ms, checkpoint, digest)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)",
        &[run, revision, task, &attempt.id, &now, &(delay_ms as i32), &eligible_at_ms,
            &checkpoint, &blob_digest(checkpoint)],
    )?;
    end_attempt(tx, id, &attempt.id, "deferred", "deferral_waiting")?;
    let ended = read_invocation(tx, id, false)?.ok_or(Error::Invariant)?;
    Ok(read(tx, deployment, &ended)?.ok_or(Error::Invariant)?.ack)
}

pub(super) fn claim(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    id: &InvocationId,
    worker: &str,
    lease_ms: u32,
    expected_policy: Option<i64>,
) -> Result<Option<(Admission, Vec<u8>)>, Error> {
    let head = placement::lock_head_state(tx, false)?.preview_revision()?;
    if head != expected_policy {
        return Ok(None);
    }
    let mut checkpoint = None;
    let request = protected::ClaimRequest::new(
        id,
        worker,
        lease_ms,
        protected::ClaimRoute::DeferredOrdinary(&mut checkpoint),
    )?
    .ok_or(Rejection::Invalid)?;
    match (request.decide(tx, deployment)?, checkpoint) {
        (Some(admission), Some(checkpoint)) => Ok(Some((admission, checkpoint))),
        (None, None) => Ok(None),
        _ => Err(Error::Invariant),
    }
}

pub(super) fn claimed_checkpoint(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    invocation: &LockedInvocation,
) -> Result<Option<Vec<u8>>, Error> {
    let retained = read(tx, deployment, invocation)?.ok_or(Rejection::Conflict)?;
    let now = clock_ms(tx)?;
    let due = if reentry_ready(invocation) {
        retained.reentry_at.is_some_and(|at| now >= at)
    } else {
        invocation.state == "deferral_waiting" && now >= retained.ack.eligible_at_ms
    };
    Ok(
        (due && invocation.deadline_at_ms.is_none_or(|cutoff| now < cutoff))
            .then_some(retained.checkpoint),
    )
}

// Either witness independently excludes a cold claim, including a corrupt cut
// in which the invocation or the other witness no longer records the end.
pub(super) fn bound(tx: &mut impl TransactionSql, id: &InvocationId) -> Result<bool, Error> {
    Ok(tx.query_one(
        "SELECT EXISTS (SELECT 1 FROM flow_native_v1.ordinary_deferral WHERE (run,revision,task)=($1,$2,$3))
            OR EXISTS (SELECT 1 FROM flow_native_v1.attempt WHERE (run,revision,task)=($1,$2,$3) AND state='deferred')",
        &params(id),
    )?.try_get(0)?)
}

pub(super) fn has_evidence(tx: &mut impl TransactionSql) -> Result<bool, Error> {
    Ok(tx.query_one(
        "SELECT EXISTS (SELECT 1 FROM flow_native_v1.ordinary_deferral)
            OR EXISTS (SELECT 1 FROM flow_native_v1.attempt WHERE state='deferred')
            OR EXISTS (SELECT 1 FROM flow_native_v1.invocation WHERE checkpoint_v1 OR state='deferral_waiting')",
        &[],
    )?.try_get(0)?)
}

pub(super) fn root(tx: &mut impl TransactionSql) -> Result<Option<InvocationId>, Error> {
    Ok(tx
        .query_opt(
            "SELECT run, revision, task FROM flow_native_v1.invocation WHERE checkpoint_v1",
            &[],
        )?
        .as_ref()
        .map(invocation_id))
}

pub(super) fn wake(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    id: &InvocationId,
) -> Result<Option<i64>, Error> {
    let invocation = read_invocation(tx, id, false)?.ok_or(Error::Invariant)?;
    Ok(read(tx, deployment, &invocation)?.map(|r| r.reentry_at.unwrap_or(r.ack.eligible_at_ms)))
}

/// A retained checkpoint root is either settled after its accepted
/// continuation (`false`) or still waiting with no live continuation
/// (`true`): none was dispatched, or a retry-safe root's lost continuation
/// expired and its re-entry is not yet dispatched. Live, held and cancelled
/// roots are neither.
pub(super) fn retained_cut(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    id: &InvocationId,
) -> Result<bool, Error> {
    let invocation = read_invocation(tx, id, false)?.ok_or(Error::Invariant)?;
    let waiting = match (invocation.epoch, invocation.state.as_str()) {
        (epoch, "complete") if (2..=MAX_REENTRY_EPOCH).contains(&epoch) => false,
        (1, "deferral_waiting") => true,
        (_, "ready") if reentry_ready(&invocation) => true,
        _ => return Err(Error::Invariant),
    };
    validate(read(tx, deployment, &invocation)?.is_some())?;
    Ok(waiting)
}

#[cfg(all(unix, feature = "unix-control"))]
pub(super) fn work(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    root: &InvocationId,
) -> Result<DeferralWork, Error> {
    let invocation = read_invocation(tx, root, false)?
        .filter(|inv| inv.checkpoint_v1)
        .ok_or(Rejection::Conflict)?;
    let retained = read(tx, deployment, &invocation)?;
    let now = clock_ms(tx)?;
    local_preview::snapshot_in(tx, deployment)?;
    let reentry = reentry_ready(&invocation);
    let continuation_due = (invocation.state == "deferral_waiting" || reentry)
        && retained.is_some_and(|r| r.reentry_at.unwrap_or(r.ack.eligible_at_ms) <= now)
        && invocation.deadline_at_ms.is_none_or(|cutoff| now < cutoff);
    let ordinary = ready_page(tx, include_str!("ready.sql"), None, READY_PAGE)?.ready;
    // Even expired active rows need the native recovery sweep.
    let active: bool = tx
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM flow_native_v1.attempt WHERE state='active')",
            &[],
        )?
        .try_get(0)?;
    let has_work = active || continuation_due || !ordinary.is_empty();
    Ok(DeferralWork {
        ordinary,
        continuation_due,
        has_work,
    })
}

pub(super) fn validate_dispatch(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    invocation: &LockedInvocation,
) -> Result<(), Error> {
    if invocation.checkpoint_v1 {
        read(tx, deployment, invocation)?;
    }
    Ok(())
}

#[cfg(all(
    unix,
    any(test, feature = "unix-control", feature = "remote-pg-startup")
))]
pub(super) fn lookup_exact(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    fence: &Fence,
    delay_ms: u32,
    checkpoint: &[u8],
) -> Result<Option<DeferredOrdinary>, Error> {
    let Some(invocation) = read_invocation(tx, &fence.invocation, false)? else {
        return Ok(None);
    };
    Ok(read(tx, deployment, &invocation)?
        .filter(|retained| {
            retained.ack.writer == *fence
                && retained.delay_ms == delay_ms
                && retained.checkpoint == checkpoint
        })
        .map(|retained| retained.ack))
}

fn read(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    invocation: &LockedInvocation,
) -> Result<Option<Retained>, Error> {
    let id = &invocation.invocation.id;
    if !invocation.checkpoint_v1 {
        return if bound(tx, id)? {
            Err(Error::Invariant)
        } else {
            Ok(None)
        };
    }
    let head = placement::read_head_state(tx)?.preview_revision()?;
    if deployment.namespace != NAMESPACE
        || !invocation.ordinary
        || (invocation.invocation.loss_policy == LossPolicy::RetrySafe
            && invocation.deadline_at_ms.is_some())
        || invocation.retry.is_some()
        || invocation.placement.is_some() != head.is_some()
        || (head.is_some() && invocation.deadline_at_ms.is_some())
        || !local_preview::has_marker(tx)?
        || local_preview::has_link(tx)?
        || !write_scope::matches_declaration(tx, id, None)?
        || worker_checkpoint::has_pin(tx, id)?
    {
        return Err(Error::Invariant);
    }
    // Object inputs are the producers' immutable accepted receipts: the
    // continuation's claim reads the same exact commits as the first segment.
    // A managed-object graph pins its input bindings; a scalar root has none.
    let objects = object_root(tx, deployment, invocation, head)?;
    if tx
        .query_opt(
            "SELECT 1 FROM flow_native_v1.local_preview_v1 p
             JOIN flow_native_v1.deployment d USING (singleton, incarnation)
             WHERE singleton AND NOT linked AND ordinary_inputs_sealed = $2 AND
               (incarnation=$1 OR (NOT d.active AND EXISTS (
                  SELECT 1 FROM flow_native_v1.deployment_incarnation WHERE id=$1)))",
            &[&deployment.incarnation, &objects],
        )?
        .is_none()
    {
        return Err(Error::Invariant);
    }
    let attempts = tx.query(
        "SELECT a.id, a.state, a.epoch, a.worker, a.deadline_ms, w.deployment,
                a.dispatch_gate IS NULL
                   AND a.retry_recorded_ms IS NULL AND a.retry_eligible_ms IS NULL
                   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.write_reservation r
                        WHERE (r.run,r.revision,r.task,r.epoch)=(a.run,a.revision,a.task,a.epoch))
                   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.once_guard g WHERE g.attempt=a.id)
                   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.protected_key k
                        WHERE (k.run,k.revision,k.task,k.epoch)=(a.run,a.revision,a.task,a.epoch)),
                EXISTS (SELECT 1 FROM flow_native_v1.acceptance c WHERE c.attempt=a.id),
                a.placement_revision, w.logical_id
         FROM flow_native_v1.attempt a JOIN flow_native_v1.worker w ON a.worker=w.incarnation
         WHERE (a.run,a.revision,a.task)=($1,$2,$3) ORDER BY a.epoch LIMIT 5",
        &params(id),
    )?;
    let evidence = tx.query_opt(
        "SELECT attempt, deferred_at_ms, delay_ms, eligible_at_ms, checkpoint, digest
         FROM flow_native_v1.ordinary_deferral WHERE (run,revision,task)=($1,$2,$3)",
        &params(id),
    )?;
    // Only a retry-safe root has continuation epochs after the second; every
    // continuation before the current one expired and was fenced.
    let last = if invocation.invocation.loss_policy == LossPolicy::RetrySafe {
        MAX_REENTRY_EPOCH
    } else {
        2
    };
    let reentry = last > 2 && (2..last).contains(&invocation.epoch);
    let expected_head = match (
        invocation.epoch,
        invocation.state.as_str(),
        evidence.is_some(),
    ) {
        (0, "ready" | "cancelled", false) => None,
        (1, "deferral_waiting" | "cancelled", true) => None,
        (_, "ready" | "cancelled", true) if reentry => Some("expired"),
        (1, "active", false) => Some("active"),
        (1, "held" | "cancel_held", false) => Some("held"),
        (1, "complete", false) => Some("complete"),
        (epoch, "active", true) if (2..=last).contains(&epoch) => Some("active"),
        (epoch, "held" | "cancel_held", true) if (2..=last).contains(&epoch) => Some("held"),
        (epoch, "complete", true) if (2..=last).contains(&epoch) => Some("complete"),
        _ => return Err(Error::Invariant),
    };
    if attempts.len() as i64 != invocation.epoch {
        return Err(Error::Invariant);
    }
    let mut previous_policy = None;
    for (index, attempt) in attempts.iter().enumerate() {
        let state = if index == 0 && evidence.is_some() {
            Some("deferred")
        } else if (index as i64) + 1 < invocation.epoch {
            Some("expired")
        } else {
            expected_head
        };
        let deadline: i64 = attempt.try_get(4)?;
        let policy: Option<i64> = attempt.try_get(8)?;
        // A live continuation belongs to the current incarnation. Ended and
        // held attempts stay attributed to the recorded incarnation whose
        // worker they were admitted under, including one before a restore.
        if Some(attempt.try_get::<_, &str>(1)?) != state
            || attempt.try_get::<_, i64>(2)? != index as i64 + 1
            || (state == Some("active") && attempt.try_get::<_, &str>(5)? != deployment.incarnation)
            || !valid_key(attempt.try_get(0)?)
            || !valid_key(attempt.try_get(3)?)
            || !attempt.try_get::<_, bool>(6)?
            || attempt.try_get::<_, bool>(7)? != (state == Some("complete"))
            || policy.is_some() != head.is_some()
            || policy < previous_policy
            || policy > head
            || deadline <= 0
            || invocation
                .deadline_at_ms
                .is_some_and(|cutoff| deadline > cutoff)
        {
            return Err(Error::Invariant);
        }
        if let Some(policy) = policy {
            // Evaluate each attempt against its own admitted declarations.
            // Replacement cannot rebase the writer or the continuation.
            placement::check_claim(
                tx,
                Some(policy),
                invocation,
                attempt.try_get(3)?,
                attempt.try_get(9)?,
            )?;
        }
        previous_policy = policy;
    }
    let Some(evidence) = evidence else {
        return Ok(None);
    };
    let first = attempts.first().ok_or(Error::Invariant)?;
    let attempt: String = evidence.try_get(0)?;
    let at: i64 = evidence.try_get(1)?;
    let delay_ms = u32::try_from(evidence.try_get::<_, i32>(2)?).map_err(|_| Error::Invariant)?;
    let eligible_at_ms: i64 = evidence.try_get(3)?;
    let checkpoint: Vec<u8> = evidence.try_get(4)?;
    if attempt != first.try_get::<_, &str>(0)?
        || at <= 0
        || at >= first.try_get(4)?
        || !(1..=60_000).contains(&delay_ms)
        || at.checked_add(i64::from(delay_ms)) != Some(eligible_at_ms)
        || invocation
            .deadline_at_ms
            .is_some_and(|cutoff| eligible_at_ms >= cutoff)
        || !valid_authored_checkpoint(&checkpoint)
        || blob_digest(&checkpoint) != evidence.try_get::<_, &str>(5)?
    {
        return Err(Error::Invariant);
    }
    if let Some(next) = attempts.get(1)
        && next.try_get::<_, i64>(4)? <= eligible_at_ms
    {
        return Err(Error::Invariant);
    }
    // Each re-entry's lease starts after the lost lease it replaces.
    let mut reentry_at = None;
    for pair in attempts.windows(2).skip(1) {
        if pair[1].try_get::<_, i64>(4)? <= pair[0].try_get::<_, i64>(4)? {
            return Err(Error::Invariant);
        }
    }
    if expected_head == Some("expired") && invocation.state == "ready" {
        reentry_at = Some(attempts.last().ok_or(Error::Invariant)?.try_get(4)?);
    }
    Ok(Some(Retained {
        ack: DeferredOrdinary {
            // The writer fence is history under its admitting incarnation:
            // a replay or claim under it after a restore activation is stale.
            writer: Fence {
                invocation: id.clone(),
                deployment: Deployment {
                    namespace: deployment.namespace.clone(),
                    incarnation: first.try_get(5)?,
                },
                epoch: 1,
                attempt,
                worker_incarnation: first.try_get(3)?,
            },
            eligible_at_ms,
        },
        delay_ms,
        checkpoint,
        reentry_at,
    }))
}
