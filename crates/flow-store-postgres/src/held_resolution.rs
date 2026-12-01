//! Exact operator audits that leave native write exclusion intact.
use super::*;
use flow_model::{
    native_hold::{
        HeldResolutionAction, HeldResolutionDecision, HeldResolutionRequest, HeldResolutionState,
        HoldDetails, HoldReason, HoldSummary, decide_held_resolution,
    },
    protected_admission::{StableKey, WriteScope, WriteSet},
};

type Audit = (HeldResolutionRequest, i64);

impl flow_model::native_hold::HeldResolutionRecording for PostgresTasks {
    fn record_held_resolution(&mut self, request: &HeldResolutionRequest) -> Result<i64, Error> {
        PostgresTasks::record_held_resolution(self, request)
    }
}

impl PostgresTasks {
    /// Trusted command; exact replay returns the retained audit generation.
    pub fn record_held_resolution(
        &mut self,
        request: &HeldResolutionRequest,
    ) -> Result<i64, Error> {
        validate(request.is_valid())?;
        self.command(|tx| {
            use HeldResolutionDecision::*;
            let authority = &self.deployment;
            if authority != &request.authority {
                return Err(Rejection::Stale.into());
            }
            let id = &request.hold.summary.invocation;
            let preview_head = if id.run == preview_materialization::RUN {
                Some(placement::lock_head_state(tx, false)?)
            } else {
                None
            };
            lock_invocation(tx, id)?.ok_or(Rejection::Stale)?;
            if let Some(head) = preview_head
                && preview_materialization::verify_route(tx, authority, id, &head)?
                    == preview_materialization::Role::MixedProducer
            {
                return Err(Rejection::Conflict.into());
            }
            let audits = read_audits(tx, &authority.namespace, id)?;
            let find = |action| audits.iter().find(|(r, _)| r.action == action);
            let live = hold::details(tx, &authority.namespace, id, false)?;
            match decide_held_resolution(
                request,
                &HeldResolutionState {
                    active_authority: Some(authority),
                    live_hold: live.as_ref(),
                    kept: find(HeldResolutionAction::KeepHeld).map(|(r, _)| r),
                    abandoned: find(HeldResolutionAction::Abandon).map(|(r, _)| r),
                },
            ) {
                Retained => {
                    return find(request.action)
                        .map(|(_, g)| *g)
                        .ok_or(Error::Invariant);
                }
                Stale => return Err(Rejection::Stale.into()),
                Conflict => return Err(Rejection::Conflict.into()),
                Invalid => return Err(Rejection::Invalid.into()),
                Record => (),
            }
            let generation: i64 = tx
                .query_one(
                    "SELECT nextval('flow_native_v1.write_reservation_generation_seq'::regclass)",
                    &[],
                )?
                .try_get(0)?;
            let (reason, failure) = hold_reason(&request.hold.summary.reason);
            if tx.execute(
                "INSERT INTO flow_native_v1.held_resolution VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)",
                &[
                    &request.hold.summary.generation,
                    &action_label(request.action),
                    &generation,
                    &authority.incarnation,
                    &request.actor.as_str(),
                    &request.reason.as_str(),
                    &reason,
                    &failure,
                    &digest(request, generation)?,
                ],
            )? != 1
            {
                return Err(Error::Invariant);
            }
            Ok(generation)
        })
    }

    /// Passive history, including after resolution and on inactive restores.
    pub fn lookup_held_resolutions(&self, id: &InvocationId) -> Result<Vec<Audit>, Error> {
        validate(id.is_valid())?;
        self.inspect(|tx| read_audits(tx, &self.deployment.namespace, id))
    }
}

fn action_label(action: HeldResolutionAction) -> &'static str {
    match action {
        HeldResolutionAction::KeepHeld => "keep_held",
        HeldResolutionAction::Abandon => "abandon",
    }
}

fn hold_reason(reason: &HoldReason) -> (&'static str, Option<&str>) {
    match reason {
        HoldReason::PriorDispatchUnresolved => ("unresolved", None),
        HoldReason::CancelledAfterAdmission => ("cancelled", None),
        HoldReason::AcceptedFailure { commit } => ("failed", Some(commit)),
    }
}

fn digest(request: &HeldResolutionRequest, generation: i64) -> Result<String, Error> {
    let hold = &request.hold.summary;
    let writes: Vec<_> = request
        .hold
        .writes
        .scopes()
        .iter()
        .map(|scope| match scope {
            WriteScope::Resource(key) => ("resource", key.as_str(), None),
            WriteScope::Asset { asset, partition } => (
                "asset",
                asset.as_str(),
                partition.as_ref().map(StableKey::as_str),
            ),
        })
        .collect();
    let bytes = serde_json::to_vec(&(
        "rustflow/held-resolution/v1",
        &request.authority,
        &hold.invocation,
        &hold.attempt,
        hold.epoch,
        hold.generation,
        hold_reason(&hold.reason),
        writes,
        generation,
        action_label(request.action),
        request.actor.as_str(),
        request.reason.as_str(),
    ))
    .map_err(|_| Error::Invariant)?;
    Ok(flow_model::identity::blob_digest(&bytes))
}

pub(super) fn abandoned(
    tx: &mut Transaction<'_>,
    namespace: &str,
    id: &InvocationId,
    generation: i64,
) -> Result<bool, Error> {
    Ok(read_audits(tx, namespace, id)?.iter().any(|(audit, _)| {
        audit.action == HeldResolutionAction::Abandon && audit.hold.summary.generation == generation
    }))
}

fn read_audits(
    tx: &mut Transaction<'_>,
    namespace: &str,
    id: &InvocationId,
) -> Result<Vec<Audit>, Error> {
    let rows = tx.query("SELECT h.action,h.audit_generation,h.authority,h.actor,h.reason,h.hold_reason,h.failure_commit,h.digest,
        r.generation,r.epoch,a.id,
        EXISTS(SELECT 1 FROM flow_native_v1.non_start_use u WHERE u.original_attempt = a.id)
          OR EXISTS(SELECT 1 FROM flow_native_v1.deliberate_repeat_use u WHERE u.attempt = a.id)
          OR EXISTS(SELECT 1 FROM flow_native_v1.once_recovery_use u WHERE u.hold_generation = r.generation),
        NOT EXISTS(SELECT 1 FROM flow_native_v1.write_reservation w WHERE w.generation = h.audit_generation)
          AND NOT EXISTS(SELECT 1 FROM flow_native_v1.write_exclusion_release x WHERE x.release_generation = h.audit_generation)
          AND NOT EXISTS(SELECT 1 FROM flow_native_v1.consumption_reconciliation q WHERE q.resolution_generation = h.audit_generation)
        FROM flow_native_v1.write_reservation r JOIN flow_native_v1.held_resolution h ON h.hold_generation = r.generation
        JOIN flow_native_v1.attempt a USING (run,revision,task,epoch)
        WHERE (r.run,r.revision,r.task) = ($1,$2,$3) ORDER BY h.audit_generation LIMIT 3", &params(id))?;
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    let scopes = write_scope::declaration(tx, id)?
        .iter()
        .map(hold::scope)
        .collect::<Result<Vec<_>, _>>()?;
    let writes = WriteSet::new(
        StableKey::new(namespace).map_err(|_| Error::Invariant)?,
        &scopes,
    )
    .map_err(|_| Error::Invariant)?;
    let mut audits = Vec::new();
    for row in rows {
        let action = match row.try_get::<_, &str>(0)? {
            "keep_held" => HeldResolutionAction::KeepHeld,
            "abandon" => HeldResolutionAction::Abandon,
            _ => return Err(Error::Invariant),
        };
        let reason = match (
            row.try_get::<_, &str>(5)?,
            row.try_get::<_, Option<String>>(6)?,
        ) {
            ("unresolved", None) => HoldReason::PriorDispatchUnresolved,
            ("cancelled", None) => HoldReason::CancelledAfterAdmission,
            ("failed", Some(commit)) => HoldReason::AcceptedFailure { commit },
            _ => return Err(Error::Invariant),
        };
        let key = |i| StableKey::new(row.try_get::<_, &str>(i)?).map_err(|_| Error::Invariant);
        let generation: i64 = row.try_get(1)?;
        let request = HeldResolutionRequest {
            authority: Deployment {
                namespace: namespace.into(),
                incarnation: row.try_get(2)?,
            },
            hold: HoldDetails {
                summary: HoldSummary {
                    invocation: id.clone(),
                    attempt: row.try_get(10)?,
                    epoch: row.try_get(9)?,
                    generation: row.try_get(8)?,
                    reason,
                },
                writes: writes.clone(),
            },
            action,
            actor: key(3)?,
            reason: key(4)?,
        };
        if !request.is_valid()
            || generation <= request.hold.summary.generation
            || (action == HeldResolutionAction::Abandon && row.try_get::<_, bool>(11)?)
            || !row.try_get::<_, bool>(12)?
            || (!audits.is_empty()
                && (audits.len() != 1 || action != HeldResolutionAction::Abandon))
            || row.try_get::<_, &str>(7)? != digest(&request, generation)?
        {
            return Err(Error::Invariant);
        }
        audits.push((request, generation));
    }
    Ok(audits)
}

pub(super) fn validate_history(tx: &mut Transaction<'_>, namespace: &str) -> Result<(), Error> {
    tx.batch_execute(
        "DECLARE restored_held_resolution NO SCROLL CURSOR FOR
        SELECT DISTINCT r.run,r.revision,r.task FROM flow_native_v1.held_resolution h
        JOIN flow_native_v1.write_reservation r ON h.hold_generation = r.generation",
    )?;
    loop {
        let rows = tx.query("FETCH FORWARD 64 FROM restored_held_resolution", &[])?;
        if rows.is_empty() {
            break;
        }
        for row in &rows {
            if read_audits(tx, namespace, &invocation_id(row))?.is_empty() {
                return Err(Error::Invariant);
            }
        }
    }
    tx.batch_execute("CLOSE restored_held_resolution")?;
    Ok(())
}
