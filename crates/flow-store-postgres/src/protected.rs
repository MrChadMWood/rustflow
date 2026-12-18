//! Explicit native admission; no external dispatch or recovery resolution.
use super::*;
use flow_model::{
    native_consumption::ProtectedConsumptionIntent,
    native_dispatch_gate::DispatchGate,
    protected_admission::{MAX_APPLICATIONS, ProtectedAdmission},
};

pub(super) enum ClaimRoute<'a> {
    Ordinary,
    /// An operator-approved run. Carries the worker's exact plan-pin digest.
    Approved(&'a str),
    OwnedOrdinary(owned_domain::DomainGrant<'a>),
    #[cfg(target_os = "linux")]
    StockNamed {
        expected: &'a Invocation,
        argument: &'a mut Option<local_preview::stock_named::Resolved>,
    },
    DeferredOrdinary(&'a mut Option<Vec<u8>>),
    PreviewMaterialization,
    Protected(ProtectedClaim<'a>),
    Once {
        gated: bool,
    },
}

pub(super) struct ProtectedClaim<'a> {
    pub(super) admission: &'a ProtectedAdmission,
    pub(super) intent: Option<&'a ProtectedConsumptionIntent>,
    pub(super) gated: bool,
    pub(super) ordered: bool,
}

fn keys(raw: &str, namespace: &str) -> Result<(String, Vec<String>), Error> {
    let (bound_namespace, operation, applications): (String, String, Vec<String>) =
        serde_json::from_str(raw).map_err(|_| Error::Invariant)?;
    if bound_namespace != namespace
        || !valid_key(&operation)
        || applications.len() > MAX_APPLICATIONS
        || !applications.iter().all(|key| valid_digest(key))
        || applications.windows(2).any(|p| p[0] >= p[1])
        || serde_json::to_string(&(&bound_namespace, &operation, &applications))
            .map_err(|_| Error::Invariant)?
            != raw
    {
        return Err(Error::Invariant);
    }
    Ok((operation, applications))
}

pub(super) fn read_binding(
    tx: &mut impl TransactionSql,
    id: &InvocationId,
) -> Result<Option<String>, Error> {
    Ok(tx.query_one(
        "SELECT protected_binding FROM flow_native_v1.invocation WHERE (run,revision,task) = ($1,$2,$3)",
        &params(id),
    )?.try_get(0)?)
}

fn reserve_keys(
    tx: &mut impl TransactionSql,
    id: &InvocationId,
    epoch: i64,
    operation: &str,
    applications: &[String],
) -> Result<bool, Error> {
    let [run, rev, task] = params(id);
    // Claims on disjoint writes can still overlap application keys. Use the
    // unique index to arbitrate, taking keys in one fixed order across claims.
    // If any key already exists, discard every new key before returning None.
    tx.with_savepoint("protected_keys", |keys| {
        let inserted = keys.execute(
            "INSERT INTO flow_native_v1.protected_key (kind,key,run,revision,task,epoch)
         SELECT kind,key,$1,$2,$3,$4 FROM (
             SELECT 'operation' AS kind, $5::text AS key
             UNION ALL SELECT 'application', unnest($6::text[])
         ) k ORDER BY kind COLLATE \"C\", key COLLATE \"C\"
         ON CONFLICT (kind,key) DO NOTHING",
            &[run, rev, task, &epoch, &operation, &applications],
        )?;
        Ok(inserted == 1 + applications.len() as u64)
    })
}

impl PostgresTasks {
    /// Pin the canonical operation and exact-input applications for a root
    /// invocation with hold-on-loss and a complete declared write set. The
    /// trusted planner validates input references and their processing generation.
    pub fn submit_protected(
        &mut self,
        invocation: &Invocation,
        admission: &ProtectedAdmission,
    ) -> Result<(), Error> {
        self.submit_protected_route(invocation, admission, None)
    }

    /// Pin protected admission together with trusted task placement. Under an
    /// active placement policy the claim validates the current revision in
    /// the claim transaction, exactly as for ordinary placed work; placement
    /// never relaxes the operation keys, write exclusion or hold-on-loss.
    pub fn submit_protected_placed(
        &mut self,
        invocation: &Invocation,
        admission: &ProtectedAdmission,
        placement: &TaskPlacement,
    ) -> Result<(), Error> {
        let bytes = placement.encode_for_submit()?;
        self.submit_protected_route(invocation, admission, Some(&bytes))
    }

    fn submit_protected_route(
        &mut self,
        invocation: &Invocation,
        admission: &ProtectedAdmission,
        placement: Option<&[u8]>,
    ) -> Result<(), Error> {
        self.submit_bound(
            invocation,
            placement,
            &[],
            Some(admission.writes()),
            None,
            Some(placement::CompletionPin::Protected(
                &admission.binding_pin(),
            )),
        )
    }

    /// Reserve native admission explicitly. Ordinary workers cannot discover
    /// or claim this task. This command does not dispatch an external operation.
    /// A trusted consumption runner uses `ProtectedConsumptionCommands` instead
    /// to require an exact match against the persisted consumption intent.
    pub fn claim_protected(
        &mut self,
        id: &InvocationId,
        worker: &str,
        lease_ms: u32,
        admission: &ProtectedAdmission,
    ) -> Result<Option<Admission>, Error> {
        self.claim_inner(
            id,
            worker,
            lease_ms,
            ClaimRoute::Protected(ProtectedClaim {
                admission,
                intent: None,
                gated: false,
                ordered: false,
            }),
        )
    }

    /// Reserve exact gated consumption. The returned fence is not dispatch authority.
    pub fn reserve_gated_consumption(
        &mut self,
        id: &InvocationId,
        worker: &str,
        lease_ms: u32,
        admission: &ProtectedAdmission,
        intent: &ProtectedConsumptionIntent,
    ) -> Result<Option<Fence>, Error> {
        self.claim_inner(
            id,
            worker,
            lease_ms,
            ClaimRoute::Protected(ProtectedClaim {
                admission,
                intent: Some(intent),
                gated: true,
                ordered: false,
            }),
        )
        .map(|value| value.map(|admission| admission.fence))
    }

    pub(super) fn claim_inner(
        &mut self,
        id: &InvocationId,
        worker_incarnation: &str,
        lease_ms: u32,
        route: ClaimRoute<'_>,
    ) -> Result<Option<Admission>, Error> {
        let Some(request) = ClaimRequest::new(id, worker_incarnation, lease_ms, route)? else {
            return Ok(None);
        };
        self.command(|tx| request.decide(tx, &self.deployment))
    }
}

pub(super) struct ClaimRequest<'a> {
    id: &'a InvocationId,
    worker_incarnation: &'a str,
    lease_ms: u32,
    route: ClaimRoute<'a>,
}

impl<'a> ClaimRequest<'a> {
    pub(super) fn new(
        id: &'a InvocationId,
        worker_incarnation: &'a str,
        lease_ms: u32,
        route: ClaimRoute<'a>,
    ) -> Result<Option<Self>, Error> {
        validate(
            id.is_valid()
                && valid_key(worker_incarnation)
                && (1..=MAX_LEASE_MS).contains(&lease_ms),
        )?;
        let materialization = matches!(&route, ClaimRoute::PreviewMaterialization);
        if (id.run == preview_materialization::RUN) != materialization {
            return Ok(None);
        }
        Ok(Some(Self {
            id,
            worker_incarnation,
            lease_ms,
            route,
        }))
    }

    /// The transaction owner must lock the active deployment first and must
    /// acknowledge the commit before returning an admission or a miss.
    pub(super) fn decide(
        self,
        tx: &mut impl TransactionSql,
        deployment: &Deployment,
    ) -> Result<Option<Admission>, Error> {
        self.decide_with_submission(tx, deployment, None)
    }

    pub(super) fn decide_with_submission(
        self,
        tx: &mut impl TransactionSql,
        deployment: &Deployment,
        expected_submission: Option<PreviewSubmission<'_>>,
    ) -> Result<Option<Admission>, Error> {
        let Self {
            id,
            worker_incarnation,
            lease_ms,
            route,
        } = self;
        let materialization = matches!(&route, ClaimRoute::PreviewMaterialization);
        let mut checkpoint = None;
        #[allow(unused_mut)]
        let mut named_output: Option<(
            &Invocation,
            &mut Option<local_preview::stock_named::Resolved>,
        )> = None;
        let mut domain = None;
        let mut approved = None;
        let (protected, once_only, gated) = match route {
            ClaimRoute::Approved(pins) => {
                approved = Some(pins);
                (None, false, false)
            }
            ClaimRoute::OwnedOrdinary(grant) => {
                domain = Some(grant);
                (None, false, false)
            }
            ClaimRoute::DeferredOrdinary(bytes) => {
                checkpoint = Some(bytes);
                (None, false, false)
            }
            ClaimRoute::Ordinary | ClaimRoute::PreviewMaterialization => (None, false, false),
            #[cfg(target_os = "linux")]
            ClaimRoute::StockNamed { expected, argument } => {
                named_output = Some((expected, argument));
                (None, false, false)
            }
            ClaimRoute::Protected(claim) => {
                let gated = claim.gated;
                (Some(claim), false, gated)
            }
            ClaimRoute::Once { gated } => (None, true, gated),
        };
        let ordered = protected.as_ref().is_some_and(|claim| claim.ordered);
        // Approved runs are admitted only through their route, after the
        // current unrevoked approval is share-locked in this transaction.
        match (
            flow_model::preview_submission::is_approved_run(&id.run),
            approved,
        ) {
            (true, Some(pins)) => plan_approval::require_current(tx, deployment, id, pins)?,
            (false, None) => (),
            (true, None) => return Err(Error::NotApproved),
            (false, Some(_)) => return Err(Rejection::Conflict.into()),
        }
        let policy = placement::lock_head_state(tx, false)?;
        if !owned_domain::admits(tx, &policy, id, worker_incarnation, domain)? {
            return Ok(None);
        }
        let (slot, runtime) = placement::registered_worker(tx, deployment, worker_incarnation)?;
        let Some(invocation) = lock_invocation(tx, id)? else {
            return Ok(None);
        };
        if expected_submission.is_some_and(|expected| !invocation.matches_submission(expected)) {
            return Err(Rejection::Conflict.into());
        }
        if checkpoint.is_some() {
            if !invocation.checkpoint_v1 {
                return Err(Rejection::Conflict.into());
            }
            if invocation.state != "deferral_waiting"
                && !ordinary_deferral::reentry_ready(&invocation)
            {
                return Ok(None);
            }
        } else {
            if !matches!(invocation.state.as_str(), "ready" | "retry_waiting")
                || ordinary_deferral::bound(tx, id)?
            {
                return Ok(None);
            }
            if invocation.checkpoint_v1 {
                ordinary_deferral::validate_dispatch(tx, deployment, &invocation)?;
            }
        }
        if !invocation.invocation.is_valid() {
            return Err(Error::Invariant);
        }
        ordinary_object::check_cutoff_route(tx, deployment, &invocation)?;
        if materialization
            && invocation.epoch != 0
            && !(invocation.epoch == 1
                && invocation.retry.is_some()
                && invocation.state == "retry_waiting")
        {
            return Err(Error::Invariant);
        }
        if invocation.once_only != once_only || invocation.gated_dispatch != gated {
            return Ok(None);
        }
        if gated
            && (repeat::is_selected_replacement(tx, id)?
                || (once_only && once_recovery::is_selected_replacement(tx, id)?))
        {
            return Ok(None);
        }
        let (retained, consumption_intent) = match (invocation.protected, protected) {
            (false, None) => (None, None),
            (
                true,
                Some(ProtectedClaim {
                    admission, intent, ..
                }),
            ) => {
                // This row is locked through commit. Validate its canonical
                // pin and compare the full intent, not just its repeat keys.
                let (raw, persisted) = consumption::read_protected_pins(
                    tx,
                    &invocation.invocation,
                    &deployment.namespace,
                )?;
                if let Some(expected) = intent {
                    let Some(persisted) = &persisted else {
                        return Ok(None);
                    };
                    if persisted != expected {
                        return Err(Rejection::Conflict.into());
                    }
                }
                if admission.writes().namespace().as_str() != deployment.namespace
                    || raw != admission.binding_pin()
                    || !write_scope::matches_declaration(tx, id, Some(admission.writes()))?
                {
                    return Err(Rejection::Conflict.into());
                }
                (Some(keys(&raw, &deployment.namespace)?), persisted)
            }
            _ => return Ok(None),
        };
        let predecessors = if materialization {
            preview_materialization::claim_predecessors(tx, deployment, &invocation, &policy)?
        } else if invocation.all_done.ok_or(Error::Invariant)? {
            local_preview::claim_control(tx, deployment, &invocation, &policy)?
        } else {
            predecessors::successful(tx, id, &invocation.predecessors)?
        };
        let Some(predecessors) = predecessors else {
            return Ok(None);
        };
        let named_argument = local_preview::stock_named::check_claim(
            tx,
            deployment,
            &invocation,
            named_output.as_ref().map(|(expected, _)| *expected),
            &predecessors,
        )?;
        placement::check_claim_observed(
            tx,
            policy.revision,
            &invocation,
            worker_incarnation,
            &slot,
            runtime,
        )?;
        // A retried standalone materialization batch keeps its reservation.
        let transfer = if materialization {
            preview_materialization::retained_generation(tx, &invocation, invocation.epoch + 1)?
        } else {
            None
        };
        let Some(scoped) = write_scope::check_claim(tx, id, transfer)? else {
            return Ok(None);
        };
        coverage::validate_pin(tx, &invocation.invocation, &deployment.namespace)?;
        if let Some(intent) = &consumption_intent
            && !consumption::still_pending(tx, intent)?
        {
            return Ok(None);
        }
        // still_pending holds the progress lock through this fresh order read.
        if !PostgresTasks::order_allows(
            tx,
            &deployment.namespace,
            id,
            consumption_intent.as_ref(),
            ordered,
        )? || (consumption_intent.is_none()
            && ordered_consumption::present(tx)?
            && consumption::has_contract(tx, id)?)
        {
            return Ok(None);
        }
        let checkpoint_bytes = if checkpoint.is_some() {
            if scoped {
                return Err(Rejection::Conflict.into());
            }
            let Some(bytes) = ordinary_deferral::claimed_checkpoint(tx, deployment, &invocation)?
            else {
                return Ok(None);
            };
            Some(bytes)
        } else if ordinary_retry::claimable(tx, &invocation, deployment, &policy, scoped)? {
            None
        } else {
            return Ok(None);
        };
        let epoch = invocation.epoch.checked_add(1).ok_or(Error::Invariant)?;
        if let Some((operation, applications)) = retained
            && !reserve_keys(tx, id, epoch, &operation, &applications)?
        {
            return Ok(None);
        }
        let Some((attempt, lease_until_ms, _)) = insert_claim(
            tx,
            &invocation,
            epoch,
            worker_incarnation,
            lease_ms,
            policy.revision,
            scoped && transfer.is_none(),
        )?
        else {
            return Ok(None);
        };
        if once_only {
            once::retain(tx, id, &deployment.namespace, &attempt)?;
        }
        if let Some(checkpoint) = checkpoint {
            *checkpoint = checkpoint_bytes;
        }
        if let Some((_, output)) = named_output {
            *output = named_argument;
        }
        Ok(Some(Admission {
            fence: Fence {
                deployment: deployment.clone(),
                invocation: id.clone(),
                worker_incarnation: worker_incarnation.to_owned(),
                attempt,
                epoch,
            },
            invocation: invocation.invocation,
            lease_until_ms,
            predecessors,
        }))
    }
}

type InsertedClaim = (String, i64, Option<i64>);

pub(super) fn insert_claim(
    tx: &mut impl TransactionSql,
    invocation: &LockedInvocation,
    epoch: i64,
    worker: &str,
    lease_ms: u32,
    policy: Option<i64>,
    scoped: bool,
) -> Result<Option<InsertedClaim>, Error> {
    let id = &invocation.invocation.id;
    if scoped && (invocation.checkpoint_v1 || ordinary_deferral::bound(tx, id)?) {
        return Err(Rejection::Conflict.into());
    }
    let [run, rev, task] = params(id);
    let now = clock_ms(tx)?;
    let deadline = cap_lease(now + i64::from(lease_ms), invocation.deadline_at_ms);
    if deadline <= now {
        return Ok(None);
    }
    let gate = invocation
        .gated_dispatch
        .then_some(DispatchGate::Reserved.label());
    let attempt = tx.query_one("INSERT INTO flow_native_v1.attempt (run, revision, task, epoch, worker, deadline_ms, placement_revision, dispatch_gate)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8) RETURNING id",
        &[run, rev, task, &epoch, &worker, &deadline, &policy, &gate])?.try_get(0)?;
    let generation = scoped
        .then(|| write_scope::reserve(tx, id, epoch))
        .transpose()?;
    if tx.execute("UPDATE flow_native_v1.invocation SET state = 'active', epoch = $4 WHERE (run, revision, task) = ($1, $2, $3)",
        &[run, rev, task, &epoch])? != 1 {
        return Err(Error::Invariant);
    }
    Ok(Some((attempt, deadline, generation)))
}

pub(super) fn validate_attempt_keys(
    tx: &mut Transaction<'_>,
    id: &InvocationId,
    epoch: i64,
    binding: &str,
    namespace: &str,
) -> Result<(), Error> {
    if repeat::validate_replacement_keys(tx, namespace, id, epoch)?
        || non_start::validate_replacement_keys(tx, namespace, id, epoch)?
    {
        // The use link and exact immutable pins resolve ownership to the
        // original attempt. The replacement never acquires repeat keys.
        if read_binding(tx, id)?.as_deref() != Some(binding) {
            return Err(Error::Invariant);
        }
        return Ok(());
    }
    validate_owned_keys(tx, id, epoch, binding, namespace)
}

pub(super) fn validate_owned_keys(
    tx: &mut Transaction<'_>,
    id: &InvocationId,
    epoch: i64,
    binding: &str,
    namespace: &str,
) -> Result<(), Error> {
    let (operation, applications) = keys(binding, namespace)?;
    let recorded = tx.query(
        "SELECT kind,key FROM flow_native_v1.protected_key
         WHERE (run,revision,task,epoch) = ($1,$2,$3,$4) ORDER BY kind DESC,key LIMIT $5",
        &[
            &id.run,
            &id.revision,
            &id.task,
            &epoch,
            &((MAX_APPLICATIONS + 2) as i64),
        ],
    )?;
    if epoch == 0 && recorded.is_empty() {
        return Ok(());
    }
    if recorded.len() != 1 + applications.len() {
        return Err(Error::Invariant);
    }
    let expected = std::iter::once(("operation", operation))
        .chain(applications.into_iter().map(|key| ("application", key)));
    for (row, (kind, key)) in recorded.iter().zip(expected) {
        if (row.try_get(0)?, row.try_get(1)?) != (kind, key.as_str()) {
            return Err(Error::Invariant);
        }
    }
    Ok(())
}

pub(super) fn validate_history(tx: &mut Transaction<'_>, namespace: &str) -> Result<(), Error> {
    let invalid_gate: bool = tx.query_one(
        "SELECT EXISTS(SELECT 1 FROM flow_native_v1.attempt a JOIN flow_native_v1.invocation i USING (run,revision,task)
         LEFT JOIN flow_native_v1.dispatch_gate_seal s ON s.attempt = a.id
        LEFT JOIN flow_native_v1.write_reservation r ON r.generation = s.hold_generation
        LEFT JOIN flow_native_v1.non_start_use u ON u.original_attempt = s.attempt
        LEFT JOIN flow_native_v1.once_recovery_use ou ON ou.hold_generation = s.hold_generation
         WHERE i.gated_dispatch <> (a.dispatch_gate IS NOT NULL)
            OR (i.gated_dispatch AND a.state = 'complete' AND a.dispatch_gate IS DISTINCT FROM 'authorized')
            OR (a.dispatch_gate IS NOT DISTINCT FROM 'sealed_without_authorization') <> (s.attempt IS NOT NULL)
            OR (s.attempt IS NOT NULL AND (a.state <> 'held' OR r.released <> (u.original_attempt IS NOT NULL OR ou.hold_generation IS NOT NULL)
                OR i.state NOT IN ('held', 'cancel_held')
                OR (s.original_hold_reason = 'cancelled_after_admission' AND i.state <> 'cancel_held')
                OR (a.run,a.revision,a.task,a.epoch) <> (r.run,r.revision,r.task,r.epoch))))", &[])?.try_get(0)?;
    if invalid_gate {
        return Err(Error::Invariant);
    }
    let unexpected: bool = tx
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM flow_native_v1.protected_key k
         JOIN flow_native_v1.invocation i USING (run,revision,task)
         WHERE i.protected_binding IS NULL OR i.epoch <> k.epoch)",
            &[],
        )?
        .try_get(0)?;
    if unexpected {
        return Err(Error::Invariant);
    }
    tx.batch_execute(
        "DECLARE restored_protected NO SCROLL CURSOR FOR
        SELECT run,revision,task,epoch,protected_binding FROM flow_native_v1.invocation
        WHERE protected_binding IS NOT NULL",
    )?;
    loop {
        let rows = tx.query("FETCH FORWARD 64 FROM restored_protected", &[])?;
        if rows.is_empty() {
            break;
        }
        for row in rows {
            validate_attempt_keys(
                tx,
                &invocation_id(&row),
                row.try_get(3)?,
                row.try_get(4)?,
                namespace,
            )?;
        }
    }
    tx.batch_execute("CLOSE restored_protected")?;
    Ok(())
}
