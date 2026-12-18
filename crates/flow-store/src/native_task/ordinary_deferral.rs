//! Ordinary cooperative continuation and its native record.

use super::{local_preview as preview, *};
use flow_model::{Limits, identity::blob_digest, json::validate_canonical};

const MAX_DELAY_MS: u32 = 60_000;
/// Highest epoch a `RetrySafe` checkpoint root can reach: the first segment,
/// its continuation and two re-entries from the same committed checkpoint.
pub(super) const MAX_REENTRY_EPOCH: i64 = 4;
const CHECKPOINT_LIMITS: Limits = Limits {
    bytes: 4096,
    depth: 16,
    nodes: 256,
    integer_digits: 16,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeferredOrdinary {
    pub writer: Fence,
    pub eligible_at_ms: i64,
}

pub(super) struct Retained {
    ack: DeferredOrdinary,
    delay_ms: u32,
    pub(super) checkpoint: Vec<u8>,
    pub(super) next_wake: Option<i64>,
    pub(super) inputs: Option<Vec<PredecessorEvidence>>,
}

const MAX_INPUT_PIN_BYTES: usize = 65536;

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct InputPin {
    predecessor: PredecessorEvidence,
    artifact: Option<serde_json::Value>,
}

/// Resolve only exact commit IDs. The immutable invocation and object plan
/// bind the producer, consumer and codec independently of the receipt pin.
fn resolve_inputs(
    tx: &Connection,
    fence: &Fence,
    stored: &StoredInvocation,
    inputs: &[PredecessorEvidence],
) -> Result<Vec<InputPin>> {
    let plan = super::ordinary_object::read(tx)?.ok_or(CommandError::Format)?;
    require(plan.codec(tx, &fence.invocation)?.is_none())?;
    let names = serde_json::to_string(&inputs.iter().map(|input| &input.task).collect::<Vec<_>>())
        .map_err(|_| CommandError::Format)?;
    let bindings = super::ordinary_inputs::read(tx)?.ok_or(CommandError::Format)?;
    let bindings = bindings
        .get(&fence.invocation.task)
        .ok_or(CommandError::Format)?;
    require(
        names == stored.predecessors
            && inputs.len() <= flow_model::native_task::MAX_PREDECESSORS
            && bindings.values().any(|upstream| {
                plan.objects
                    .outputs
                    .get(upstream)
                    .is_some_and(|codec| codec.id == flow_model::ordinary_object::CodecId::Custom)
            }),
    )?;
    inputs
        .iter()
        .map(|input| {
            require(valid_key(&input.commit) && valid_digest(&input.outcome))?;
            let receipt = lookup(tx, &fence.deployment.namespace, &input.commit)?
                .ok_or(CommandError::Format)?
                .completion;
            let producer = &receipt.fence.invocation;
            require(
                receipt.status == OutcomeStatus::Succeeded
                    && receipt.outcome == input.outcome
                    && receipt.fence.deployment == fence.deployment
                    && producer.run == fence.invocation.run
                    && producer.revision == fence.invocation.revision
                    && producer.task == input.task,
            )?;
            let bundle =
                SqliteTaskStore::read_bundle_at(tx, &fence.deployment.namespace, &input.commit)?
                    .ok_or(CommandError::Format)?;
            require(
                bundle.outcome_digest() == input.outcome
                    && super::ordinary_object::matches_success(&bundle, plan.codec(tx, producer)?),
            )?;
            Ok(InputPin {
                predecessor: input.clone(),
                artifact: super::bundle::artifact_return(&bundle)
                    .map(|reference| reference.to_value()),
            })
        })
        .collect()
}

pub(super) fn retain_inputs(
    tx: &Connection,
    fence: &Fence,
    inputs: &[PredecessorEvidence],
) -> Result<()> {
    let stored = read_invocation(tx, &fence.invocation)?.ok_or(CommandError::Format)?;
    require(fence.epoch == 1 && plain_route(tx, &fence.deployment, &stored)?)?;
    let pins = resolve_inputs(tx, fence, &stored, inputs)?;
    let bytes = serde_json::to_vec(&pins).map_err(|_| CommandError::Format)?;
    require(bytes.len() <= MAX_INPUT_PIN_BYTES)?;
    tx.execute(
        "INSERT INTO ordinary_deferral_input VALUES (?1, ?2)",
        params![fence.attempt, bytes],
    )?;
    Ok(())
}

fn retained_inputs(
    tx: &Connection,
    fence: &Fence,
    stored: &StoredInvocation,
) -> Result<Vec<PredecessorEvidence>> {
    let bytes: Option<Vec<u8>> = tx
        .query_row(
            "SELECT CASE WHEN length(pins) <= ?2 THEN pins END
         FROM ordinary_deferral_input WHERE attempt = ?1",
            params![fence.attempt, MAX_INPUT_PIN_BYTES as i64],
            |row| row.get(0),
        )
        .optional()?
        .flatten();
    let bytes = bytes.ok_or(CommandError::Format)?;
    let pins: Vec<InputPin> = serde_json::from_slice(&bytes).map_err(|_| CommandError::Format)?;
    let inputs: Vec<_> = pins.iter().map(|pin| pin.predecessor.clone()).collect();
    let resolved = resolve_inputs(tx, fence, stored, &inputs)?;
    require(serde_json::to_vec(&resolved).map_err(|_| CommandError::Format)? == bytes)?;
    Ok(inputs)
}

pub(super) fn enabled(tx: &Connection) -> Result<bool> {
    let version: i32 = tx.pragma_query_value(None, "user_version", |row| row.get(0))?;
    Ok(version == ORDINARY_FORMAT_VERSION)
}

pub(super) fn placed_root(tx: &Connection) -> Result<Option<InvocationId>> {
    if !enabled(tx)? {
        return Ok(None);
    }
    let root = tx
        .query_row(
            "SELECT run, revision, task FROM placed_deferral_root",
            [],
            read_id,
        )
        .optional()?;
    if root.as_ref().is_some_and(|id| !id.is_valid()) {
        return Err(CommandError::Format);
    }
    Ok(root)
}

/// The unconfigured scalar root that declared `RetrySafe` when its plan was
/// created. Unlike a generic retry-safe task, it never restarts from the
/// beginning: only a lost continuation re-enters its committed checkpoint.
pub(super) fn unplaced_root(tx: &Connection) -> Result<Option<InvocationId>> {
    if !enabled(tx)? {
        return Ok(None);
    }
    let root = tx
        .query_row(
            "SELECT run, revision, task FROM unplaced_reentry_root",
            [],
            read_id,
        )
        .optional()?;
    if root.as_ref().is_some_and(|id| !id.is_valid()) {
        return Err(CommandError::Format);
    }
    Ok(root)
}

/// The durably identified checkpoint root whose `RetrySafe` declaration
/// authorizes only re-entry: the placed root, or the unplaced scalar root.
pub(super) fn checkpoint_root(tx: &Connection) -> Result<Option<InvocationId>> {
    match (placed_root(tx)?, unplaced_root(tx)?) {
        (Some(_), Some(_)) => Err(CommandError::Format),
        (placed, unplaced) => Ok(placed.or(unplaced)),
    }
}

/// The durable root that declared `RetrySafe`. Its declaration authorizes
/// only re-entry from the committed checkpoint after a lost continuation.
pub(super) fn reentry_root(tx: &Connection, stored: &StoredInvocation) -> Result<bool> {
    Ok(stored.invocation.loss_policy == LossPolicy::RetrySafe
        && checkpoint_root(tx)?.as_ref() == Some(&stored.invocation.id))
}

/// Loss policy applied when a dispatched attempt of a deferral root expires.
/// A first segment has no committed checkpoint and the last permitted epoch
/// has no further re-entry, so both stay held even under `RetrySafe`.
pub(super) fn expiry_policy(
    tx: &Connection,
    deployment: &Deployment,
    stored: &StoredInvocation,
) -> Result<LossPolicy> {
    if !enabled(tx)? || stored.invocation.loss_policy != LossPolicy::RetrySafe {
        return Ok(stored.invocation.loss_policy);
    }
    let bound = bound(tx, &stored.invocation.id)?;
    let root = checkpoint_root(tx)?.as_ref() == Some(&stored.invocation.id);
    if !bound && !root {
        return Ok(LossPolicy::RetrySafe);
    }
    if !root {
        return Err(CommandError::Format);
    }
    if !(2..MAX_REENTRY_EPOCH).contains(&stored.epoch) || stored.state != "claimed" {
        return Ok(LossPolicy::Hold);
    }
    // Re-validate the retained checkpoint and its closed prefix first.
    read(tx, deployment, stored)?.ok_or(CommandError::Format)?;
    Ok(LossPolicy::RetrySafe)
}

pub(super) fn replacement_ready(tx: &Connection, id: &InvocationId) -> Result<bool> {
    if !predecessors::object_graph(tx)? {
        return Ok(true);
    }
    // Every re-entry needs a replacement newer than the latest attempt's.
    let original: i64 = tx.query_row(
        "SELECT max(placement_revision) FROM attempt WHERE (run, revision, task) = (?1, ?2, ?3)",
        params![id.run, id.revision, id.task],
        |row| {
            row.get::<_, Option<i64>>(0)?
                .ok_or(rusqlite::Error::InvalidQuery)
        },
    )?;
    let (_, current) = super::preview_placement::mode(tx)?.ok_or(CommandError::Format)?;
    Ok(current > original)
}

/// Enumerate at most two distinct witnesses, including a marker with no row
/// or an orphaned row. The authored route admits at most one exact binding.
pub(super) fn single_binding(
    tx: &Connection,
    deployment: &Deployment,
    expected: Option<&InvocationId>,
) -> Result<Option<(InvocationId, Retained)>> {
    if !enabled(tx)? {
        return Ok(None);
    }
    let mut stmt = tx.prepare(
        "SELECT run, revision, task FROM ordinary_deferral
         UNION ALL SELECT a.run, a.revision, a.task FROM attempt a
             WHERE a.state = 'deferred' AND NOT EXISTS (
                 SELECT 1 FROM ordinary_deferral d WHERE
                     (d.run,d.revision,d.task,d.epoch) = (a.run,a.revision,a.task,a.epoch)
             )
         LIMIT 2",
    )?;
    let mut rows = stmt.query([])?;
    let Some(row) = rows.next()? else {
        return Ok(None);
    };
    let id = read_id(row)?;
    if !id.is_valid() || expected.is_some_and(|expected| expected != &id) || rows.next()?.is_some()
    {
        return Err(CommandError::Format);
    }
    let stored = read_invocation(tx, &id)?.ok_or(CommandError::Format)?;
    let retained = read(tx, deployment, &stored)?.ok_or(CommandError::Format)?;
    if retained.checkpoint.len() > preview::MAX_AUTHORED_CHECKPOINT_BYTES {
        return Err(CommandError::Format);
    }
    Ok(Some((id, retained)))
}

// The ordinary and mapped schema builders share the base SQL. Apply this
// delta only where the exact reviewed base constraints are still present.
pub(super) fn schema(mut schema: String) -> Result<String> {
    for (old, new) in [
        ("AND epoch <= retry_max + 1", "AND epoch <= retry_max + 2"),
        (
            "'dispatch', 'expired', 'held', 'accepted', 'retry_failed'))",
            "'dispatch', 'expired', 'held', 'accepted', 'retry_failed', 'deferred')\n        AND (state != 'deferred' OR epoch = 1))",
        ),
        ("epoch BETWEEN 1 AND 3", "epoch BETWEEN 1 AND 4"),
    ] {
        if schema.matches(old).count() != 1 {
            return Err(CommandError::Format);
        }
        schema = schema.replacen(old, new, 1);
    }
    schema.push_str(include_str!("ordinary_deferral.sql"));
    Ok(schema)
}

impl SqliteTaskStore {
    /// Settle a quiesced ordinary first segment, or acknowledge its exact
    /// historical command. The acknowledgement cannot dispatch a successor.
    #[doc(hidden)]
    pub fn defer_ordinary_preview(
        &mut self,
        fence: &Fence,
        delay_ms: u32,
        checkpoint: &[u8],
    ) -> Result<DeferredOrdinary> {
        require(valid_fence(fence) && (1..=MAX_DELAY_MS).contains(&delay_ms))?;
        if !valid_checkpoint(checkpoint) {
            return Err(Rejection::Invalid.into());
        }
        self.write(|tx, deployment| {
            if !enabled(tx)? {
                return Err(CommandError::Format);
            }
            if &fence.deployment != deployment {
                return Err(Rejection::Stale.into());
            }
            let id = &fence.invocation;
            let stored = read_invocation(tx, id)?.ok_or(Rejection::Stale)?;
            if let Some(prior) = read(tx, deployment, &stored)? {
                if prior.ack.writer != *fence {
                    return Err(Rejection::Stale.into());
                }
                if prior.delay_ms != delay_ms || prior.checkpoint != checkpoint {
                    return Err(Rejection::Conflict.into());
                }
                return Ok(prior.ack);
            }
            let supported = fence.epoch == 1 && plain_route(tx, deployment, &stored)?;
            let now = now(tx)?;
            let lease = active_deadline(tx, deployment, fence, now)?;
            if !supported {
                return Err(Rejection::Conflict.into());
            }
            if predecessors::object_graph(tx)? {
                let slot = placement::registered_slot(tx, deployment, &fence.worker_incarnation)?;
                placement::check_claim(tx, &stored.invocation, stored.placement.as_deref(),
                                       &fence.worker_incarnation, &slot)?;
                retained_inputs(tx, fence, &stored)?;
            }
            let eligible_at_ms = now.checked_add(i64::from(delay_ms)).ok_or(Rejection::Invalid)?;
            if lease.cutoff.is_some_and(|cutoff| eligible_at_ms >= cutoff) {
                return Err(Rejection::Conflict.into());
            }
            if tx.execute(
                "INSERT INTO ordinary_deferral VALUES (?1, ?2, ?3, 1, ?4, ?5, ?6, ?7, ?8)",
                params![id.run, id.revision, id.task, now, delay_ms, eligible_at_ms, checkpoint, blob_digest(checkpoint)],
            )? != 1
                || tx.execute("UPDATE attempt SET state = 'deferred' WHERE id = ?1 AND state = 'dispatch'", [&fence.attempt])? != 1
                || tx.execute(
                    "UPDATE invocation SET state = 'ready' WHERE (run,revision,task,epoch) = (?1,?2,?3,1) AND state = 'claimed'",
                    params![id.run, id.revision, id.task],
                )? != 1
            {
                return Err(CommandError::Format);
            }
            let ended = read_invocation(tx, id)?.ok_or(CommandError::Format)?;
            Ok(read(tx, deployment, &ended)?.ok_or(CommandError::Format)?.ack)
        })
    }

    /// Reserve the normal execution slot and return the original checkpoint
    /// together. Neither is observable to the caller before commit.
    #[doc(hidden)]
    pub fn claim_deferred_ordinary_preview(
        &mut self,
        id: &InvocationId,
        worker_incarnation: &str,
        lease_ms: u32,
    ) -> Result<Option<(Admission, Vec<u8>)>> {
        let mut checkpoint = None;
        let admission = self.claim_inner(
            id,
            worker_incarnation,
            lease_ms,
            None,
            None,
            protected::ClaimRoute::DeferredOrdinary(&mut checkpoint),
        )?;
        match (admission, checkpoint) {
            (Some(admission), Some(checkpoint)) => Ok(Some((admission, checkpoint))),
            (None, None) => Ok(None),
            _ => Err(CommandError::Format),
        }
    }

    /// Passive exact acknowledgement of the first cooperative end; does not
    /// acknowledge a later failed retry or make the waiting work claimable.
    #[doc(hidden)]
    pub fn lookup_ordinary_deferral(&self, id: &InvocationId) -> Result<Option<DeferredOrdinary>> {
        Ok(self.read_ordinary_deferral(id)?.map(|r| r.ack))
    }

    /// Return the current waiting segment's persisted schedule (including
    /// classified retry backoff). A due time is not a claim or deadline check.
    #[doc(hidden)]
    pub fn next_deferred_ordinary_preview_wake(&self, id: &InvocationId) -> Result<Option<i64>> {
        Ok(self.read_ordinary_deferral(id)?.and_then(|r| r.next_wake))
    }

    fn read_ordinary_deferral(&self, id: &InvocationId) -> Result<Option<Retained>> {
        require(id.is_valid())?;
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        let retained = match read_invocation(&tx, id)? {
            Some(stored) => read(&tx, &self.deployment, &stored)?,
            None => None,
        };
        tx.commit()?;
        Ok(retained)
    }
}

pub(super) fn valid_checkpoint(bytes: &[u8]) -> bool {
    bytes.first() == Some(&b'{') && validate_canonical(bytes, CHECKPOINT_LIMITS).is_ok()
}

fn plain_route(
    tx: &Connection,
    deployment: &Deployment,
    stored: &StoredInvocation,
) -> Result<bool> {
    let invocation = &stored.invocation;
    let id = &invocation.id;
    let objects = super::ordinary_object::read(tx)?;
    if deployment.namespace != preview::NAMESPACE
        || id.run != preview::RUN
        || invocation.definition != id.revision
        || (objects.is_none() && invocation.output_contract != preview::output_contract())
        || (invocation.loss_policy != LossPolicy::Hold
            && (stored.retry.is_some()
                || stored.deadline_at_ms.is_some()
                || checkpoint_root(tx)?.as_ref() != Some(id)))
        || stored.all_done
        || super::named_returns::local_graph(tx)?
        || super::preview_rerun_target::read_link(tx)?.is_some()
        || super::executable_origin::guarded(tx, id)?
        || !super::preview_retry::ordinary_route(tx, id)?
    {
        return Ok(false);
    }
    let eligible = if stored.placement.is_some() {
        (if let Some(plan) = &objects {
            plan.supports_placement() && stored.retry.is_none() && plan.codec(tx, id)?.is_none()
        } else {
            stored.predecessors == "[]"
        }) && placed_root(tx)?.as_ref() == Some(id)
            && super::preview_placement::mode(tx)?
                .is_some_and(|(installed, _)| installed.graph_revision == id.revision)
            && !predecessors::control_graph(tx)?
            && !predecessors::deadline_graph(tx)?
            && !preview::loss_recovery_graph(tx)?
            && stored.retry.is_none_or(|policy| !policy.is_extended())
    } else {
        objects.is_none()
            && placement::head(tx)?.is_none()
            && super::preview_placement::installed(tx)?.is_none()
            && placed_root(tx)?.is_none()
            && unplaced_root(tx)?.is_none_or(|root| &root == id)
    };
    Ok(eligible
        && tx.query_row(
            "SELECT NOT (
             EXISTS (SELECT 1 FROM declared_write WHERE (run,revision,task) = (?1,?2,?3))
            OR EXISTS (SELECT 1 FROM write_reservation WHERE (run,revision,task) = (?1,?2,?3))
        )",
            params![id.run, id.revision, id.task],
            |r| r.get(0),
        )?)
}

pub(super) fn bound(tx: &Connection, id: &InvocationId) -> Result<bool> {
    if !enabled(tx)? {
        return Ok(false);
    }
    Ok(tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM ordinary_deferral WHERE (run,revision,task) = (?1,?2,?3))
             OR EXISTS (SELECT 1 FROM attempt WHERE (run,revision,task,epoch) = (?1,?2,?3,1)
                         AND state = 'deferred')",
        params![id.run, id.revision, id.task],
        |r| r.get(0),
    )?)
}

pub(super) fn refuse_present(tx: &Connection) -> Result<()> {
    if present(tx)? {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

pub(super) fn present(tx: &Connection) -> Result<bool> {
    if !enabled(tx)? {
        return Ok(false);
    }
    Ok(tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM ordinary_deferral)
                OR EXISTS (SELECT 1 FROM attempt WHERE state = 'deferred')
                OR EXISTS (SELECT 1 FROM placed_deferral_root)
                OR EXISTS (SELECT 1 FROM unplaced_reentry_root)",
        [],
        |r| r.get(0),
    )?)
}

pub(super) fn read(
    tx: &Connection,
    deployment: &Deployment,
    stored: &StoredInvocation,
) -> Result<Option<Retained>> {
    if !enabled(tx)? {
        return Ok(None);
    }
    let id = &stored.invocation.id;
    let Some((attempt, worker, incarnation, lease, at, delay_ms, eligible_at_ms, checkpoint, digest, ordinary_writer)) = tx.query_row(
        "SELECT a.id,a.worker,a.deployment,a.deadline,d.deferred_at_ms,d.delay_ms,d.eligible_at_ms,
                CASE WHEN length(d.checkpoint) BETWEEN 2 AND ?4 THEN d.checkpoint END,
                d.checkpoint_digest,
                 a.state = 'deferred' AND a.dispatch_gate IS NULL
                AND a.deployment = w.deployment AND h.incarnation IS NOT NULL
         FROM ordinary_deferral d LEFT JOIN attempt a USING (run,revision,task,epoch)
         LEFT JOIN worker w ON w.incarnation = a.worker
         LEFT JOIN deployment_history h ON h.incarnation = a.deployment
         WHERE (d.run,d.revision,d.task) = (?1,?2,?3) AND d.epoch = 1",
        params![id.run, id.revision, id.task, CHECKPOINT_LIMITS.bytes as i64],
        |r| Ok((r.get::<_, Option<String>>(0)?,r.get::<_, Option<String>>(1)?,r.get::<_, Option<String>>(2)?,
                r.get::<_, Option<i64>>(3)?,r.get::<_, i64>(4)?,r.get::<_, u32>(5)?,r.get::<_, i64>(6)?,
                r.get::<_, Option<Vec<u8>>>(7)?,r.get::<_, String>(8)?,r.get::<_, Option<bool>>(9)?)),
    ).optional()? else {
        if bound(tx, id)? {
            return Err(CommandError::Format);
        }
        return Ok(None);
    };
    // The writer stays attributed to the recorded incarnation that admitted
    // it. After a deliberate restore activation that is an earlier one, and
    // its fence is history only: a later claim or replay under it is stale.
    let writer = Fence {
        invocation: id.clone(),
        deployment: Deployment {
            namespace: deployment.namespace.clone(),
            incarnation: incarnation.ok_or(CommandError::Format)?,
        },
        epoch: 1,
        attempt: attempt.ok_or(CommandError::Format)?,
        worker_incarnation: worker.ok_or(CommandError::Format)?,
    };
    let checkpoint = checkpoint.ok_or(CommandError::Format)?;
    if ordinary_writer != Some(true)
        || !valid_fence(&writer)
        || at <= 0
        || lease.is_none_or(|lease| lease <= at)
        || !(1..=MAX_DELAY_MS).contains(&delay_ms)
        || at.checked_add(i64::from(delay_ms)) != Some(eligible_at_ms)
        || stored
            .deadline_at_ms
            .is_some_and(|cutoff| eligible_at_ms >= cutoff)
        || !valid_checkpoint(&checkpoint)
        || blob_digest(&checkpoint) != digest
        || !plain_route(tx, deployment, stored)?
        || !(1..=if stored.invocation.loss_policy == LossPolicy::RetrySafe {
            MAX_REENTRY_EPOCH
        } else {
            i64::from(stored.retry.map_or(0, |p| p.max_retries)) + 2
        })
            .contains(&stored.epoch)
    {
        return Err(CommandError::Format);
    }
    let expected_head = match stored.state.as_str() {
        "ready" | "cancelled" => None,
        "claimed" if stored.epoch > 1 => Some("dispatch"),
        "accepted" if stored.epoch > 1 => Some("accepted"),
        "held" | "cancel_held" if stored.epoch > 1 => Some("held"),
        _ => return Err(CommandError::Format),
    };
    if let Some(expected_head) = expected_head {
        let matches: bool = tx.query_row(
            "SELECT EXISTS (SELECT 1 FROM attempt a JOIN worker w ON w.incarnation = a.worker
                WHERE (a.run,a.revision,a.task,a.epoch) = (?1,?2,?3,?4)
                  AND a.state = ?5 AND w.deployment = a.deployment
                  -- A live continuation belongs to the current incarnation; an
                  -- ended or held one may predate a restore activation.
                  AND (a.deployment = ?6 OR (?5 <> 'dispatch' AND EXISTS (
                       SELECT 1 FROM deployment_history h WHERE h.incarnation = a.deployment)))
                   AND a.dispatch_gate IS NULL
                   AND (a.placement_revision IS NOT NULL) = ?7)",
            params![
                id.run,
                id.revision,
                id.task,
                stored.epoch,
                expected_head,
                deployment.incarnation,
                stored.placement.is_some()
            ],
            |r| r.get(0),
        )?;
        if !matches {
            return Err(CommandError::Format);
        }
    }
    let last_retry = closed_prefix(
        tx,
        stored,
        stored.epoch - i64::from(expected_head.is_some()),
        true,
    )?;
    let object_checkpoint = predecessors::object_graph(tx)?;
    validate_attempt_placement(tx, stored, object_checkpoint)?;
    let next_wake = if stored.state == "ready" {
        Some(if stored.epoch == 1 {
            eligible_at_ms
        } else {
            last_retry.ok_or(CommandError::Format)?
        })
    } else {
        None
    };
    let inputs = object_checkpoint
        .then(|| retained_inputs(tx, &writer, stored))
        .transpose()?;
    Ok(Some(Retained {
        ack: DeferredOrdinary {
            writer,
            eligible_at_ms,
        },
        delay_ms,
        checkpoint,
        next_wake,
        inputs,
    }))
}

/// Replay eligibility against each attempt's admitted policy, including the
/// checkpoint writer, even after those worker incarnations leave the cohort.
fn validate_attempt_placement(
    tx: &Connection,
    stored: &StoredInvocation,
    object_checkpoint: bool,
) -> Result<()> {
    let id = &stored.invocation.id;
    if let Some(binding) = &stored.placement {
        let mut stmt = tx.prepare(
            "SELECT a.placement_revision, a.worker, w.logical_id, p.snapshot
             FROM attempt a JOIN worker w ON w.incarnation = a.worker
             JOIN placement_policy p ON p.revision = a.placement_revision
             JOIN deployment_history h ON h.incarnation = a.deployment
             WHERE (a.run,a.revision,a.task) = (?1,?2,?3)
               AND w.deployment = a.deployment AND a.dispatch_gate IS NULL
             ORDER BY a.epoch LIMIT 4",
        )?;
        let mut rows = stmt.query(params![id.run, id.revision, id.task])?;
        let mut previous = 0;
        for _ in 0..stored.epoch {
            let row = rows.next()?.ok_or(CommandError::Format)?;
            let revision: i64 = row.get(0)?;
            let worker: String = row.get(1)?;
            let slot: String = row.get(2)?;
            let snapshot: Vec<u8> = row.get(3)?;
            if revision < previous
                || (object_checkpoint && revision == previous)
                || flow_core::worker_policy::prebound::check_accepted(
                    &snapshot,
                    Some(binding),
                    &stored.invocation.definition,
                    &worker,
                    &slot,
                )
                .is_err()
            {
                return Err(CommandError::Format);
            }
            previous = revision;
        }
        if rows.next()?.is_some() {
            return Err(CommandError::Format);
        }
    } else {
        let placed_attempt: bool = tx.query_row(
            "SELECT EXISTS (SELECT 1 FROM attempt WHERE (run,revision,task) = (?1,?2,?3)
                            AND placement_revision IS NOT NULL)",
            params![id.run, id.revision, id.task],
            |row| row.get(0),
        )?;
        if placed_attempt {
            return Err(CommandError::Format);
        }
    }
    Ok(())
}

/// Revalidate every ended predecessor epoch, including the lack of a terminal
/// receipt. This also prevents a missing deferral's later fixed retry from
/// being mistaken for a normal retry, which may have identical delay math.
pub(super) fn closed_prefix(
    tx: &Connection,
    stored: &StoredInvocation,
    through: i64,
    deferred: bool,
) -> Result<Option<i64>> {
    let id = &stored.invocation.id;
    if !(0..=4).contains(&through) {
        return Err(CommandError::Format);
    }
    // Only the durable RetrySafe root re-enters after loss; plain_route binds it.
    let reentry = deferred && stored.invocation.loss_policy == LossPolicy::RetrySafe;
    let mut stmt = tx.prepare(
        "SELECT a.epoch, a.state, a.deadline, f.failed_at_ms, f.eligible_at_ms,
                EXISTS (SELECT 1 FROM accepted c WHERE
                  (c.run,c.revision,c.task,c.epoch) = (a.run,a.revision,a.task,a.epoch))
         FROM attempt a LEFT JOIN preview_retry_failure f USING (run,revision,task,epoch)
         WHERE (a.run,a.revision,a.task) = (?1,?2,?3) AND a.epoch <= ?4 ORDER BY a.epoch",
    )?;
    let mut rows = stmt.query(params![id.run, id.revision, id.task, through])?;
    let mut eligible = None;
    for epoch in 1..=through {
        let row = rows.next()?.ok_or(CommandError::Format)?;
        let state = row.get_ref(1)?.as_str().map_err(|_| CommandError::Format)?;
        let failed_at: Option<i64> = row.get(3)?;
        eligible = row.get(4)?;
        if row.get::<_, i64>(0)? != epoch || row.get::<_, bool>(5)? {
            return Err(CommandError::Format);
        }
        if deferred && epoch == 1 {
            if state != "deferred" || failed_at.is_some() || eligible.is_some() {
                return Err(CommandError::Format);
            }
            continue;
        }
        let lease: i64 = row.get(2)?;
        if reentry {
            // A lost continuation that expired. Its fence can never complete;
            // the next segment is due once the lease that fenced it ended.
            if state != "expired" || failed_at.is_some() || eligible.is_some() || lease <= 0 {
                return Err(CommandError::Format);
            }
            eligible = Some(lease);
            continue;
        }
        if state != "retry_failed"
            || failed_at.is_none_or(|at| at >= lease)
            || eligible.is_none()
            || failed_at.and_then(|at| {
                stored
                    .retry?
                    .eligible_for_retry(at, epoch - i64::from(deferred))
            }) != eligible
        {
            return Err(CommandError::Format);
        }
    }
    Ok(eligible)
}

pub(super) fn cancel_waiting(
    tx: &Connection,
    deployment: &Deployment,
    stored: &StoredInvocation,
) -> Result<bool> {
    if stored.state != "ready" || read(tx, deployment, stored)?.is_none() {
        return Ok(false);
    }
    let id = &stored.invocation.id;
    if tx.execute(
        "UPDATE invocation SET state = 'cancelled' WHERE (run,revision,task,epoch) = (?1,?2,?3,?4)
         AND state = 'ready'",
        params![id.run, id.revision, id.task, stored.epoch],
    )? != 1
    {
        return Err(CommandError::Format);
    }
    Ok(true)
}
