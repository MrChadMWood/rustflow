//! Audit a replacement decision without releasing exclusion or changing claims.
use super::*;
use flow_model::{
    native_non_start::{
        GatedConsumptionPins, NonStartEligibilityRequest, validate_non_start_eligibility,
    },
    protected_admission::StableKey,
};

impl PostgresTasks {
    /// Trusted operator command. Exact replay returns false, not a grant.
    pub fn record_non_start_eligibility(
        &mut self,
        request: &NonStartEligibilityRequest,
    ) -> Result<bool, Error> {
        validate(
            request.original.is_valid()
                && request.replacement.is_valid()
                && request.original != request.replacement,
        )?;
        self.command(|tx| {
            let authority = &self.deployment;
            if authority != &request.authority { return Err(Rejection::Stale.into()); }
            let mut ids = [&request.original, &request.replacement];
            ids.sort_by(|a,b| (&a.run,&a.revision,&a.task).cmp(&(&b.run,&b.revision,&b.task)));
            for id in ids { lock_invocation(tx, id)?.ok_or(Rejection::Stale)?; }
            if let Some(prior) = read_decision(tx, &authority.namespace, &request.original)? {
                return if &prior == request { Ok(false) } else { Err(Rejection::Conflict.into()) };
            }
            check_pins(tx, request, true)?;
            let id = &request.replacement;
            let inserted = tx.execute("INSERT INTO flow_native_v1.non_start_eligibility VALUES ($1,$2,$3,$4,$5,$6,$7) ON CONFLICT DO NOTHING",
                &[&request.attempt.as_str(), &authority.incarnation, &request.actor.as_str(), &request.reason.as_str(), &id.run,&id.revision,&id.task])?;
            if inserted != 1 { return Err(Rejection::Conflict.into()); }
            Ok(true)
        })
    }

    /// Inspect an audited decision, including on inactive restore. Not authority.
    pub fn lookup_non_start_eligibility(
        &self,
        original: &InvocationId,
    ) -> Result<Option<NonStartEligibilityRequest>, Error> {
        validate(original.is_valid())?;
        self.inspect(|tx| read_decision(tx, &self.deployment.namespace, original))
    }
}

fn check_pins(
    tx: &mut Transaction<'_>,
    request: &NonStartEligibilityRequest,
    new: bool,
) -> Result<(), Error> {
    let namespace = &request.authority.namespace;
    let seal =
        dispatch_gate::read_seal(tx, namespace, &request.original)?.ok_or(Rejection::Stale)?;
    let original = read_invocation(tx, &request.original, false)?.ok_or(Error::Invariant)?;
    let replacement = read_invocation(tx, &request.replacement, false)?.ok_or(Rejection::Stale)?;
    if !replacement.gated_dispatch
        || replacement.epoch != 0
        || (new && replacement.state != "ready")
        || !write_scope::matches_declaration(tx, &request.replacement, Some(&seal.original.writes))?
    {
        return Err(Rejection::Conflict.into());
    }
    let (old_binding, original_intent) =
        consumption::read_protected_pins(tx, &original.invocation, namespace)?;
    let (new_binding, replacement_intent) =
        consumption::read_protected_pins(tx, &replacement.invocation, namespace)?;
    protected::validate_attempt_keys(
        tx,
        &request.original,
        seal.original.summary.epoch,
        &old_binding,
        namespace,
    )?;
    validate_non_start_eligibility(
        request,
        &seal,
        &GatedConsumptionPins {
            invocation: &original.invocation,
            intent: original_intent.as_ref().ok_or(Error::Invariant)?,
            writes: &seal.original.writes,
            protected_binding: &old_binding,
        },
        &GatedConsumptionPins {
            invocation: &replacement.invocation,
            intent: replacement_intent.as_ref().ok_or(Error::Invariant)?,
            writes: &seal.original.writes,
            protected_binding: &new_binding,
        },
    )
    .map_err(|_| Rejection::Conflict.into())
}

fn read_decision(
    tx: &mut Transaction<'_>,
    namespace: &str,
    original: &InvocationId,
) -> Result<Option<NonStartEligibilityRequest>, Error> {
    let Some(row) = tx.query_opt("SELECT e.authority,e.attempt,s.hold_generation,e.actor,e.reason,e.run,e.revision,e.task
      FROM flow_native_v1.non_start_eligibility e JOIN flow_native_v1.dispatch_gate_seal s USING (attempt)
      JOIN flow_native_v1.attempt a ON a.id = e.attempt WHERE (a.run,a.revision,a.task) = ($1,$2,$3) LIMIT 2", &params(original))? else { return Ok(None); };
    let key = |index| StableKey::new(row.try_get(index)?).map_err(|_| Error::Invariant);
    let result = NonStartEligibilityRequest {
        authority: Deployment {
            namespace: namespace.into(),
            incarnation: row.try_get(0)?,
        },
        original: original.clone(),
        attempt: key(1)?,
        hold_generation: row.try_get(2)?,
        actor: key(3)?,
        reason: key(4)?,
        replacement: InvocationId {
            run: row.try_get(5)?,
            revision: row.try_get(6)?,
            task: row.try_get(7)?,
        },
    };
    check_pins(tx, &result, false).map_err(|_| Error::Invariant)?;
    Ok(Some(result))
}

pub(super) fn validate_history(tx: &mut Transaction<'_>, namespace: &str) -> Result<(), Error> {
    // Restore holds the deployment lock; keep the audit walk bounded in memory.
    let mut after = String::new();
    loop {
        let batch = tx.query(
            "SELECT a.run,a.revision,a.task,e.attempt FROM flow_native_v1.non_start_eligibility e
          JOIN flow_native_v1.attempt a ON a.id = e.attempt WHERE e.attempt > $1
          ORDER BY e.attempt LIMIT 64",
            &[&after],
        )?;
        if batch.is_empty() {
            return Ok(());
        }
        for row in batch {
            let id = InvocationId {
                run: row.try_get(0)?,
                revision: row.try_get(1)?,
                task: row.try_get(2)?,
            };
            read_decision(tx, namespace, &id)?.ok_or(Error::Invariant)?;
            after = row.try_get(3)?;
        }
    }
}
