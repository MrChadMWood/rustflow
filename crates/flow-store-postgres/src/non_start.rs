//! Exact non-start eligibility audit and separately selected replacement claim.
use super::*;
use flow_model::{
    native_consumption::ProtectedConsumptionIntent,
    native_dispatch_gate::DispatchGateSealRecord,
    native_non_start::{
        EligibilityRecording, GatedConsumptionPins, NonStartEligibilityRequest,
        validate_non_start_eligibility,
    },
    protected_admission::{StableKey, WriteSet},
};

impl EligibilityRecording for PostgresTasks {
    fn lookup_dispatch_gate_seal(
        &self,
        id: &InvocationId,
    ) -> Result<Option<DispatchGateSealRecord>, Error> {
        PostgresTasks::lookup_dispatch_gate_seal(self, id)
    }

    fn record_bound_non_start_eligibility(
        &mut self,
        request: &NonStartEligibilityRequest,
        seal: &DispatchGateSealRecord,
    ) -> Result<bool, Error> {
        self.record_eligibility_inner(request, Some(seal))
    }
}

impl flow_model::native_non_start::NonStartReplacementCommands for PostgresTasks {
    fn reserve_non_start_replacement_exact(
        &mut self,
        request: &NonStartEligibilityRequest,
        worker: &str,
        lease_ms: u32,
        intent: &ProtectedConsumptionIntent,
        writes: &WriteSet,
    ) -> Result<Option<Fence>, Error> {
        PostgresTasks::reserve_non_start_replacement_exact(
            self, request, worker, lease_ms, intent, writes,
        )
    }
}

impl PostgresTasks {
    /// Trusted operator command. Exact replay returns false, not a grant.
    pub fn record_non_start_eligibility(
        &mut self,
        request: &NonStartEligibilityRequest,
    ) -> Result<bool, Error> {
        self.record_eligibility_inner(request, None)
    }

    fn record_eligibility_inner(
        &mut self,
        request: &NonStartEligibilityRequest,
        expected: Option<&DispatchGateSealRecord>,
    ) -> Result<bool, Error> {
        validate(
            request.original.is_valid()
                && request.replacement.is_valid()
                && request.original != request.replacement,
        )?;
        self.command(|tx| {
            let authority = &self.deployment;
            if authority != &request.authority { return Err(Rejection::Stale.into()); }
            lock_invocations(tx, request)?;
            if let Some(seal) = expected
                && dispatch_gate::read_seal(tx, &authority.namespace, &request.original)?.as_ref() != Some(seal)
            { return Err(Rejection::Stale.into()); }
            if let Some(prior) = read_decision(tx, &authority.namespace, &request.original)? {
                if &prior != request { return Err(Rejection::Conflict.into()); }
                validate_decision(tx, &prior)?;
                return Ok(false);
            }
            if repeat::is_selected_replacement(tx, &request.replacement)?
                || held_resolution::abandoned(tx, &authority.namespace, &request.original, request.hold_generation)?
            {
                return Err(Rejection::Conflict.into());
            }
            let (replacement, _, used) = check_pins(tx, request)?;
            if used || replacement.state != "ready" { return Err(Rejection::Conflict.into()); }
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
        self.inspect(|tx| {
            let decision = read_decision(tx, &self.deployment.namespace, original)?;
            if let Some(request) = &decision {
                validate_decision(tx, request)?;
            }
            Ok(decision)
        })
    }

    /// Use the exact retained non-start decision once, transferring exclusion.
    /// The returned fence still needs fresh gated dispatch authorization.
    /// Callers dispatching independently prepared work must use
    /// [`Self::reserve_non_start_replacement_exact`] instead.
    pub fn reserve_non_start_replacement(
        &mut self,
        request: &NonStartEligibilityRequest,
        worker: &str,
        lease_ms: u32,
    ) -> Result<Option<Fence>, Error> {
        self.reserve_non_start_replacement_inner(request, worker, lease_ms, None)
    }

    /// Reserve only if the independently prepared intent and full write set
    /// match the retained replacement pins. A mismatch leaves eligibility and
    /// exclusion unchanged. The fence still needs fresh dispatch authorization.
    pub fn reserve_non_start_replacement_exact(
        &mut self,
        request: &NonStartEligibilityRequest,
        worker: &str,
        lease_ms: u32,
        intent: &ProtectedConsumptionIntent,
        writes: &WriteSet,
    ) -> Result<Option<Fence>, Error> {
        self.reserve_non_start_replacement_inner(request, worker, lease_ms, Some((intent, writes)))
    }

    fn reserve_non_start_replacement_inner(
        &mut self,
        request: &NonStartEligibilityRequest,
        worker: &str,
        lease_ms: u32,
        expected: Option<(&ProtectedConsumptionIntent, &WriteSet)>,
    ) -> Result<Option<Fence>, Error> {
        validate(
            request.original.is_valid()
                && request.replacement.is_valid()
                && request.original != request.replacement
                && request.hold_generation > 0
                && valid_key(worker)
                && (1..=MAX_LEASE_MS).contains(&lease_ms),
        )?;
        self.command(|tx| {
            if self.deployment != request.authority {
                return Err(Rejection::Stale.into());
            }
            // Same order as ordinary claims: placement/worker, invocation(s),
            // ordered write anchors, then the exact consumption progress scope.
            let policy = placement::lock_head(tx, false)?;
            let slot = placement::registered_slot(tx, &self.deployment, worker)?;
            lock_invocations(tx, request)?;
            let Some(prior) = read_decision(tx, &self.deployment.namespace, &request.original)?
            else {
                return Err(Rejection::Stale.into());
            };
            if prior != *request {
                return Err(Rejection::Conflict.into());
            }
            let (replacement, intent, used) = validate_decision(tx, request)?;
            let id = &request.replacement;
            // The invocation locks protect the immutable intent and declaration
            // through commit. Compare the full pins before transfer/use.
            if let Some((expected_intent, writes)) = expected
                && (expected_intent != &intent
                    || writes.namespace().as_str() != self.deployment.namespace
                    || !write_scope::matches_declaration(tx, id, Some(writes))?)
            {
                return Err(Rejection::Conflict.into());
            }
            if used
                || replacement.state != "ready"
                || held_resolution::abandoned(
                    tx,
                    &self.deployment.namespace,
                    &request.original,
                    request.hold_generation,
                )?
            {
                return Ok(None);
            }
            if predecessors::successful(tx, id, &replacement.predecessors)?.is_none() {
                return Ok(None);
            }
            if let Some(revision) = policy {
                placement::check_claim(tx, revision, &replacement, worker, &slot)?;
            }
            match write_scope::check_claim(tx, id, Some(request.hold_generation))? {
                Some(true) => (),
                None => return Ok(None),
                Some(false) => return Err(Error::Invariant),
            }
            coverage::validate_pin(tx, &replacement.invocation, &self.deployment.namespace)?;
            if !consumption::still_pending(tx, &intent)? {
                return Ok(None);
            }

            if tx.execute(
                "UPDATE flow_native_v1.write_reservation SET released = true
                WHERE generation = $1 AND NOT released",
                &[&request.hold_generation],
            )? != 1
            {
                return Err(Error::Invariant);
            }
            let (attempt, _, generation) =
                protected::insert_claim(tx, &replacement, 1, worker, lease_ms, policy, true)?
                    .ok_or(Error::Invariant)?;
            let generation = generation.ok_or(Error::Invariant)?;
            if tx.execute(
                "INSERT INTO flow_native_v1.non_start_use VALUES ($1,$2,$3)",
                &[&request.attempt.as_str(), &attempt, &generation],
            )? != 1
            {
                return Err(Error::Invariant);
            }
            Ok(Some(Fence {
                deployment: self.deployment.clone(),
                invocation: id.clone(),
                worker_incarnation: worker.into(),
                attempt,
                epoch: 1,
            }))
        })
    }
}

fn lock_invocations(
    tx: &mut Transaction<'_>,
    request: &NonStartEligibilityRequest,
) -> Result<(), Error> {
    lock_pair(tx, &request.original, &request.replacement)
}

pub(super) fn lock_pair(
    tx: &mut Transaction<'_>,
    original: &InvocationId,
    replacement: &InvocationId,
) -> Result<(), Error> {
    let mut ids = [original, replacement];
    ids.sort_by(|a, b| (&a.run, &a.revision, &a.task).cmp(&(&b.run, &b.revision, &b.task)));
    for id in ids {
        lock_invocation(tx, id)?.ok_or(Rejection::Stale)?;
    }
    Ok(())
}

fn validate_decision(
    tx: &mut Transaction<'_>,
    request: &NonStartEligibilityRequest,
) -> Result<(LockedInvocation, ProtectedConsumptionIntent, bool), Error> {
    check_pins(tx, request).map_err(|err| match err {
        Error::Rejected(_) => Error::Invariant,
        other => other,
    })
}

fn check_pins(
    tx: &mut Transaction<'_>,
    request: &NonStartEligibilityRequest,
) -> Result<(LockedInvocation, ProtectedConsumptionIntent, bool), Error> {
    let namespace = &request.authority.namespace;
    let seal =
        dispatch_gate::read_seal(tx, namespace, &request.original)?.ok_or(Rejection::Stale)?;
    let original = read_invocation(tx, &request.original, false)?.ok_or(Error::Invariant)?;
    let replacement = read_invocation(tx, &request.replacement, false)?.ok_or(Rejection::Stale)?;
    if !original.gated_dispatch
        || original.once_only
        || repeat::is_selected_replacement(tx, &request.original)?
        || !replacement.gated_dispatch
        || replacement.once_only
        || original.epoch != seal.original.summary.epoch
        || !write_scope::matches_declaration(tx, &request.replacement, Some(&seal.original.writes))?
    {
        return Err(Rejection::Conflict.into());
    }
    let (old_binding, original_intent) =
        consumption::read_protected_pins(tx, &original.invocation, namespace)?;
    let (new_binding, replacement_intent) =
        consumption::read_protected_pins(tx, &replacement.invocation, namespace)?;
    let replacement_intent = replacement_intent.ok_or(Error::Invariant)?;
    ordered_consumption::refuse_transfer(tx, original_intent.as_ref().ok_or(Error::Invariant)?)?;
    ordered_consumption::refuse_transfer(tx, &replacement_intent)?;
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
            intent: &replacement_intent,
            writes: &seal.original.writes,
            protected_binding: &new_binding,
        },
    )
    .map_err(|_| Rejection::Conflict)?;

    let id = &request.replacement;
    let row = tx.query_one("SELECT r.released, u.original_attempt IS NOT NULL,
          (t.run,t.revision,t.task,t.epoch) = ($2,$3,$4,$5)
              AND (t.run,t.revision,t.task,t.epoch) = (n.run,n.revision,n.task,n.epoch)
              AND n.generation > r.generation AND w.deployment = $6 AS use_valid,
          prior.original_attempt IS NULL AND a.state = 'held' AND x.hold_generation IS NULL
              AND c.commit_id IS NULL AS original_valid,
          NOT EXISTS (SELECT 1 FROM flow_native_v1.protected_key k WHERE (k.run,k.revision,k.task) = ($2,$3,$4)) AS new_unowned
      FROM flow_native_v1.attempt a JOIN flow_native_v1.write_reservation r USING (run,revision,task,epoch)
      LEFT JOIN flow_native_v1.non_start_use prior ON prior.replacement_attempt = a.id
      LEFT JOIN flow_native_v1.write_exclusion_release x ON x.hold_generation = r.generation
      LEFT JOIN flow_native_v1.acceptance c USING (run,revision,task)
      LEFT JOIN flow_native_v1.non_start_use u ON u.original_attempt = a.id
      LEFT JOIN flow_native_v1.attempt t ON t.id = u.replacement_attempt
      LEFT JOIN flow_native_v1.worker w ON w.incarnation = t.worker
      LEFT JOIN flow_native_v1.write_reservation n ON n.generation = u.replacement_generation
      WHERE a.id = $1 AND r.generation = $7",
        &[&request.attempt.as_str(), &id.run, &id.revision, &id.task, &replacement.epoch,
          &request.authority.incarnation, &request.hold_generation])?;
    let used: bool = row.try_get(1)?;
    if !row.try_get::<_, bool>(3)? || !row.try_get::<_, bool>(4)? {
        return Err(Rejection::Conflict.into());
    }
    if row.try_get::<_, bool>(0)? != used
        || if used {
            replacement.epoch != 1 || row.try_get::<_, Option<bool>>(2)? != Some(true)
        } else {
            replacement.epoch != 0 || !matches!(replacement.state.as_str(), "ready" | "cancelled")
        }
    {
        return Err(Rejection::Conflict.into());
    }
    protected::validate_owned_keys(
        tx,
        &request.original,
        seal.original.summary.epoch,
        &old_binding,
        namespace,
    )?;
    Ok((replacement, replacement_intent, used))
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
    Ok(Some(result))
}

pub(super) fn validate_replacement_keys(
    tx: &mut Transaction<'_>,
    namespace: &str,
    replacement: &InvocationId,
    epoch: i64,
) -> Result<bool, Error> {
    let Some(row) = tx.query_opt(
        "SELECT a.run,a.revision,a.task FROM flow_native_v1.non_start_use u
        JOIN flow_native_v1.attempt a ON a.id = u.original_attempt
        JOIN flow_native_v1.attempt t ON t.id = u.replacement_attempt
        WHERE (t.run,t.revision,t.task,t.epoch) = ($1,$2,$3,$4)",
        &[
            &replacement.run,
            &replacement.revision,
            &replacement.task,
            &epoch,
        ],
    )?
    else {
        return Ok(false);
    };
    let original = invocation_id(&row);
    let request = read_decision(tx, namespace, &original)?.ok_or(Error::Invariant)?;
    if &request.replacement != replacement || !validate_decision(tx, &request)?.2 {
        return Err(Error::Invariant);
    }
    Ok(true)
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
            let request = read_decision(tx, namespace, &id)?.ok_or(Error::Invariant)?;
            validate_decision(tx, &request)?;
            after = row.try_get(3)?;
        }
    }
}
