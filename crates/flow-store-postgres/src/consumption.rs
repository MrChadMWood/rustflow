//! Exact protected consumption admission and destination-confirmed progress.
//! These commands never dispatch destination work.
use super::*;
use flow_model::{
    native_consumption::{
        ConsumptionConfirmation, ConsumptionScope, DestinationEvidence, HeldConsumption,
        ProtectedConsumptionCommands, ProtectedConsumptionHistory, ProtectedConsumptionIntent,
        contract_digest, protected_admission,
    },
    native_selection::{CaptureSelection, CaptureSelectionRequest},
    protected_admission::{ProtectedAdmission, WriteSet},
};

impl PostgresTasks {
    /// Inspect exact pending S3 versions after closing the metadata snapshot.
    pub fn inspect_pending_s3_inputs(
        &self,
        request: &CaptureSelectionRequest<'_>,
        reader: &impl flow_store::artifact_verification::S3VersionReader,
        byte_limit: u64,
        deadline: std::time::Instant,
    ) -> Result<flow_store::artifact_verification::PendingInputAvailability, Error> {
        use flow_store::artifact_verification::{
            inspect_pending_inputs, observe_configured_s3_version,
        };
        let selection = self.plan_pending_capture_inputs(request)?;
        inspect_pending_inputs(selection, byte_limit, deadline, |reference| {
            observe_configured_s3_version(reader, reference, reference.byte_count(), deadline)
        })
        .map_err(Error::Artifact)
    }

    /// Read pending inputs from one bounded capture scan and consumption snapshot.
    pub fn plan_pending_capture_inputs(
        &self,
        request: &CaptureSelectionRequest<'_>,
    ) -> Result<flow_model::native_selection::PendingCaptureSelection, Error> {
        Ok(self.read_pending_capture_page(request, false)?.selection)
    }

    /// Read pending inputs and their recorded expiry gaps in one snapshot.
    pub fn pending_capture_page(
        &self,
        request: &CaptureSelectionRequest<'_>,
    ) -> Result<PendingCapturePage, Error> {
        self.read_pending_capture_page(request, true)
    }

    fn read_pending_capture_page(
        &self,
        request: &CaptureSelectionRequest<'_>,
        include_gaps: bool,
    ) -> Result<PendingCapturePage, Error> {
        validate(request.is_valid() && request.exact_inputs.is_none())?;
        let namespace = &self.deployment.namespace;
        let scope = ConsumptionScope::new(
            namespace,
            request.consumer,
            request.target,
            request.target_incarnation,
            request.generation,
        )
        .map_err(Error::Selection)?;
        // The stock local ordered consumers read locally verified orders
        // landings, exactly as their protected selection does.
        let local = ordered_consumption::local_orders_kind(request.target, request.consumer, None)?
            .is_some();
        self.inspect(|tx| {
            let page = Self::read_capture_batches_for(tx, &self.deployment.namespace, request.source, request.cut, request.after, request.limit, local)?;
            let ids: Vec<_> = page.batches.iter().flat_map(|batch| &batch.materializations).map(|m| m.id.as_str()).collect();
            let confirmed = tx.query("SELECT materialization FROM flow_native_v1.consumed_input WHERE scope = $1 AND materialization = ANY($2)",
                &[&scope.digest(), &ids])?.into_iter().map(|row| row.try_get(0)).collect::<Result<_,_>>()?;
            let selection = flow_model::native_selection::PendingCaptureSelection::from_scan(namespace, request, page, &confirmed)
                .map_err(Error::Selection)?;
            let gaps = if include_gaps { retention_gap::read_pending(tx, &selection)? } else { Vec::new() };
            Ok(PendingCapturePage { selection, gaps })
        })
    }

    /// Pin the exact selection and operation for a confirmation-only invocation.
    /// Its claim does not authorize executing or repeating destination work.
    pub fn submit_consumption(
        &mut self,
        invocation: &Invocation,
        request: &CaptureSelectionRequest<'_>,
        operation: &str,
        writes: &WriteSet,
    ) -> Result<(), Error> {
        validate(
            ordered_consumption::local_orders_kind(
                request.target,
                request.consumer,
                Some(&invocation.id.run),
            )?
            .is_none(),
        )?;
        let selection = self.plan_capture_inputs(request)?;
        let pin = contract_digest(&selection, operation).map_err(Error::Selection)?;
        validate(invocation.inputs == selection.digest() && invocation.output_contract == pin)?;
        self.submit_bound(
            invocation,
            None,
            &[],
            Some(writes),
            None,
            Some(placement::CompletionPin::Consumption(&pin)),
        )
    }

    /// Pin protected admission and the required confirmation together, deriving
    /// application keys from explicit exact inputs read from accepted history.
    /// The caller must authorize the logical consumer, operation, generation and
    /// complete write set. Submission does not claim or dispatch the operation.
    pub fn submit_protected_consumption(
        &mut self,
        invocation: &Invocation,
        request: &CaptureSelectionRequest<'_>,
        operation: &str,
        writes: &WriteSet,
    ) -> Result<ProtectedAdmission, Error> {
        self.submit_protected_consumption_route(invocation, request, operation, writes, false)
    }

    /// Pin a route that requires separate dispatch authorization.
    pub fn submit_gated_consumption(
        &mut self,
        invocation: &Invocation,
        request: &CaptureSelectionRequest<'_>,
        operation: &str,
        writes: &WriteSet,
    ) -> Result<ProtectedAdmission, Error> {
        self.submit_protected_consumption_route(invocation, request, operation, writes, true)
    }

    fn submit_protected_consumption_route(
        &mut self,
        invocation: &Invocation,
        request: &CaptureSelectionRequest<'_>,
        operation: &str,
        writes: &WriteSet,
        gated_dispatch: bool,
    ) -> Result<ProtectedAdmission, Error> {
        validate(
            ordered_consumption::local_orders_kind(
                request.target,
                request.consumer,
                Some(&invocation.id.run),
            )?
            .is_none(),
        )?;
        let selection = self.plan_protected_inputs(request)?;
        let intent = ProtectedConsumptionIntent::for_selection(&selection, operation)
            .map_err(Error::Selection)?;
        let pin = intent.contract_digest();
        validate(
            invocation.inputs == intent.selection_digest() && invocation.output_contract == pin,
        )?;
        let admission =
            protected_admission(&selection, operation, writes.clone()).map_err(Error::Selection)?;
        self.submit_bound(
            invocation,
            None,
            &[],
            Some(admission.writes()),
            None,
            Some(placement::CompletionPin::ProtectedConsumption {
                consumption: &pin,
                binding: &admission.binding_pin(),
                intent: &intent.canonical_json(),
                gated_dispatch,
            }),
        )?;
        Ok(admission)
    }

    /// Verify the original operation against durable destination state outside
    /// SQL. The trusted verifier must not dispatch or retry destination work.
    pub fn complete_consumption(
        &mut self,
        completion: &Completion,
        request: &CaptureSelectionRequest<'_>,
        evidence: &DestinationEvidence<'_>,
        verify: impl FnOnce(&ConsumptionConfirmation) -> Result<(), flow_model::Error>,
    ) -> Result<Receipt, Error> {
        validate(
            valid_fence(&completion.fence)
                && valid_key(&completion.commit)
                && completion.status == OutcomeStatus::Succeeded,
        )?;
        let local = ordered_consumption::local_orders_kind(
            request.target,
            request.consumer,
            Some(&completion.fence.invocation.run),
        )?
        .is_some();
        let selection = if local {
            self.plan_protected_inputs(request)?
        } else {
            self.plan_capture_inputs(request)?
        };
        let confirmation = ConsumptionConfirmation::for_selection(&selection, evidence)
            .map_err(Error::Selection)?;
        validate(confirmation.outcome_digest() == completion.outcome)?;
        if self.lookup(&completion.commit)?.is_none() {
            verify(&confirmation).map_err(|_| {
                Error::Selection(flow_model::Error("DESTINATION_CONFIRMATION_FAILED"))
            })?;
        }
        self.complete_evidence(completion, None, None, Some(&confirmation))
    }

    /// Read exact confirmation progress without granting dispatch authority.
    pub fn consumed_input(
        &self,
        scope: &ConsumptionScope,
        materialization: &str,
    ) -> Result<Option<String>, Error> {
        validate(scope.application_digest(materialization).is_ok())?;
        self.inspect(|tx| consumed_input(tx, scope, materialization))
    }
}

pub(super) fn consumed_input(
    tx: &mut impl TransactionSql,
    scope: &ConsumptionScope,
    materialization: &str,
) -> Result<Option<String>, Error> {
    Ok(tx
        .query_opt(
            "SELECT commit_id FROM flow_native_v1.consumed_input WHERE scope = $1 AND materialization = $2",
            &[&scope.digest(), &materialization],
        )?
        .map(|row| row.try_get(0))
        .transpose()?)
}

impl ProtectedConsumptionHistory for PostgresTasks {
    type Error = Error;

    fn inspect_held_consumption(
        &self,
        id: &InvocationId,
    ) -> Result<Option<HeldConsumption>, Error> {
        validate(id.is_valid())?;
        let namespace = &self.deployment.namespace;
        self.inspect(|tx| Ok(held_attempt(tx, namespace, id)?.map(|(held, _)| held)))
    }
}

pub(super) fn held_attempt(
    tx: &mut Transaction<'_>,
    namespace: &str,
    id: &InvocationId,
) -> Result<Option<(HeldConsumption, Fence)>, Error> {
    // Check eligibility before decoding intent or scopes. In particular, an
    // expired active attempt is not held until recovery transitions it.
    let Some(row) = tx.query_opt(
        "SELECT i.protected_consumption, i.consumption_contract, i.protected_binding,
                i.inputs, i.output_contract, t.state, t.worker, w.deployment
         FROM flow_native_v1.invocation i
         LEFT JOIN flow_native_v1.attempt t USING (run, revision, task, epoch)
         LEFT JOIN flow_native_v1.worker w ON t.worker = w.incarnation
         LEFT JOIN flow_native_v1.write_reservation r USING (run, revision, task, epoch)
         LEFT JOIN flow_native_v1.write_exclusion_release x ON x.hold_generation = r.generation
         LEFT JOIN flow_native_v1.acceptance a USING (run, revision, task)
         WHERE (i.run, i.revision, i.task) = ($1, $2, $3)
           AND i.state IN ('held', 'cancel_held')
           AND (NOT i.gated_dispatch OR t.dispatch_gate = 'authorized')
           AND (i.protected_consumption IS NOT NULL OR
                (i.consumption_contract IS NOT NULL AND i.protected_binding IS NOT NULL))
           AND r.released IS NOT TRUE AND x.hold_generation IS NULL AND a.commit_id IS NULL",
        &params(id),
    )?
    else {
        return Ok(None);
    };
    if row.try_get::<_, Option<&str>>(5)? != Some("held") {
        return Err(Error::Invariant);
    }
    let binding: &str = row.try_get::<_, Option<&str>>(2)?.ok_or(Error::Invariant)?;
    let intent = retained_intent(
        row.try_get(0)?,
        row.try_get(1)?,
        Some(binding),
        row.try_get(3)?,
        row.try_get(4)?,
        namespace,
    )?
    .ok_or(Error::Invariant)?;
    ordered_consumption::local_orders_kind(
        intent.scope().target(),
        intent.scope().consumer(),
        Some(&id.run),
    )?;
    let hold = hold::details(tx, namespace, id, false)?.ok_or(Error::Invariant)?;
    protected::validate_attempt_keys(tx, id, hold.summary.epoch, binding, namespace)?;
    let fence = Fence {
        deployment: Deployment {
            namespace: namespace.to_owned(),
            incarnation: row.try_get(7)?,
        },
        invocation: id.clone(),
        worker_incarnation: row.try_get(6)?,
        attempt: hold.summary.attempt.clone(),
        epoch: hold.summary.epoch,
    };
    if !valid_fence(&fence) {
        return Err(Error::Invariant);
    }
    Ok(Some((HeldConsumption { hold, intent }, fence)))
}

impl ProtectedConsumptionCommands for PostgresTasks {
    fn plan_protected_inputs(
        &self,
        request: &CaptureSelectionRequest<'_>,
    ) -> Result<CaptureSelection, Error> {
        validate(request.exact_inputs.is_some())?;
        if ordered_consumption::local_orders_kind(request.target, request.consumer, None)?.is_some()
        {
            validate(request.is_valid())?;
            return self.inspect(|tx| {
                let page = Self::read_capture_batches_for(
                    tx,
                    &self.deployment.namespace,
                    request.source,
                    request.cut,
                    request.after,
                    request.limit,
                    true,
                )?;
                CaptureSelection::from_page(&self.deployment.namespace, request, page)
                    .map_err(Error::Selection)
            });
        }
        self.plan_capture_inputs(request)
    }

    fn claim_consumption(
        &mut self,
        id: &InvocationId,
        worker: &str,
        lease_ms: u32,
        admission: &ProtectedAdmission,
        intent: &ProtectedConsumptionIntent,
    ) -> Result<Option<Admission>, Error> {
        self.claim_inner(
            id,
            worker,
            lease_ms,
            protected::ClaimRoute::Protected(protected::ProtectedClaim {
                admission,
                intent: Some(intent),
                gated: false,
                ordered: false,
            }),
        )
    }

    fn confirm_consumption(
        &mut self,
        completion: &Completion,
        request: &CaptureSelectionRequest<'_>,
        evidence: &DestinationEvidence<'_>,
        verify: impl FnOnce(&ConsumptionConfirmation) -> Result<(), flow_model::Error>,
    ) -> Result<Receipt, Error> {
        self.complete_consumption(completion, request, evidence, verify)
    }
}

fn read_pins(tx: &mut impl TransactionSql, id: &InvocationId) -> Result<Row, Error> {
    tx.query_one("SELECT consumption_contract,protected_consumption,protected_binding FROM flow_native_v1.invocation WHERE (run,revision,task) = ($1,$2,$3)", &params(id))
}

pub(super) fn has_contract(tx: &mut impl TransactionSql, id: &InvocationId) -> Result<bool, Error> {
    Ok(read_pins(tx, id)?.try_get::<_, Option<&str>>(0)?.is_some())
}

pub(super) fn matches_pins(
    tx: &mut impl TransactionSql,
    id: &InvocationId,
    contract: Option<&str>,
    intent: Option<&str>,
) -> Result<bool, Error> {
    let row = read_pins(tx, id)?;
    Ok(row.try_get::<_, Option<&str>>(0)? == contract
        && row.try_get::<_, Option<&str>>(1)? == intent)
}

pub(super) fn retained_intent(
    raw: Option<&str>,
    contract: Option<&str>,
    binding: Option<&str>,
    inputs: &str,
    output_contract: &str,
    namespace: &str,
) -> Result<Option<ProtectedConsumptionIntent>, Error> {
    match (raw, contract, binding) {
        (None, Some(_), Some(_)) => Err(Error::Invariant),
        (None, _, _) => Ok(None),
        (Some(raw), Some(contract), Some(binding)) => {
            let intent = ProtectedConsumptionIntent::parse_retained(raw, namespace)
                .map_err(|_| Error::Invariant)?;
            if intent.selection_digest() != inputs
                || intent.contract_digest() != contract
                || output_contract != contract
                || intent.binding_pin().map_err(|_| Error::Invariant)? != binding
            {
                return Err(Error::Invariant);
            }
            Ok(Some(intent))
        }
        _ => Err(Error::Invariant),
    }
}

pub(super) fn read_protected_pins(
    tx: &mut impl TransactionSql,
    invocation: &Invocation,
    namespace: &str,
) -> Result<(String, Option<ProtectedConsumptionIntent>), Error> {
    let row = read_pins(tx, &invocation.id)?;
    let binding = row.try_get::<_, Option<&str>>(2)?.ok_or(Error::Invariant)?;
    let intent = retained_intent(
        row.try_get(1)?,
        row.try_get(0)?,
        Some(binding),
        &invocation.inputs,
        &invocation.output_contract,
        namespace,
    )?;
    Ok((binding.to_owned(), intent))
}

pub(super) fn still_pending(
    tx: &mut impl TransactionSql,
    intent: &ProtectedConsumptionIntent,
) -> Result<bool, Error> {
    let scope = intent.scope_digest();
    retention_gap::lock_scope(tx, &scope)?;
    // READ COMMITTED needs a fresh statement after waiting for the scope lock.
    Ok(tx.query_opt("SELECT 1 FROM flow_native_v1.consumed_input WHERE scope = $1 AND materialization = ANY($2) LIMIT 1",
        &[&scope, &intent.inputs()])?.is_none())
}

pub(super) fn validate_completion(
    tx: &mut impl TransactionSql,
    invocation: &Invocation,
    completion: &Completion,
    confirmation: Option<&ConsumptionConfirmation>,
) -> Result<bool, Error> {
    let row = read_pins(tx, &invocation.id)?;
    let pinned: Option<&str> = row.try_get(0)?;
    let Some(confirmation) = confirmation else {
        if pinned.is_some() && completion.status == OutcomeStatus::Succeeded {
            return Err(Rejection::Conflict.into());
        }
        return Ok(false);
    };
    let expected = confirmation.contract_digest();
    let kind = ordered_consumption::local_orders_kind(
        confirmation.scope().target(),
        confirmation.scope().consumer(),
        Some(&invocation.id.run),
    )?;
    if pinned != Some(expected.as_str())
        || invocation.output_contract != expected
        || invocation.inputs != confirmation.selection_digest()
    {
        return Err(Rejection::Conflict.into());
    }
    let intent = retained_intent(
        row.try_get(1)?,
        pinned,
        row.try_get(2)?,
        &invocation.inputs,
        &invocation.output_contract,
        &completion.fence.deployment.namespace,
    )?;
    if kind.is_some() && intent.is_none() {
        return Err(Rejection::Conflict.into());
    }
    if intent
        .as_ref()
        .is_some_and(|intent| !intent.matches_confirmation(confirmation))
    {
        return Err(Rejection::Conflict.into());
    }
    Ok(intent.is_some())
}

fn protected_overlap(
    tx: &mut impl TransactionSql,
    confirmation: &ConsumptionConfirmation,
) -> Result<bool, Error> {
    let keys = confirmation
        .application_keys()
        .map_err(|_| Error::Invariant)?;
    let scope = serde_json::to_string(confirmation.scope()).map_err(|_| Error::Invariant)?;
    // Application keys do not include every field of the progress scope.
    // Look up owners without taking invocation locks, and match the exact scope.
    Ok(tx
        .query_opt(
            "SELECT 1 FROM flow_native_v1.protected_key k
        JOIN flow_native_v1.invocation i USING (run,revision,task)
        WHERE k.kind = 'application' AND k.key = ANY($1)
        AND i.protected_consumption::jsonb -> 'scope' = $2::text::jsonb LIMIT 1",
            &[&keys, &scope],
        )?
        .is_some())
}

pub(super) fn record(
    tx: &mut impl TransactionSql,
    commit: &str,
    confirmation: &ConsumptionConfirmation,
    protected: bool,
) -> Result<(), Error> {
    let scope = confirmation.scope().digest();
    retention_gap::lock_scope(tx, &scope)?;
    if !protected && protected_overlap(tx, confirmation)? {
        return Err(Rejection::Conflict.into());
    }
    // Acquire unique keys in one stable order even when plans group the same
    // input differently. A conflicting subset rolls back the whole acceptance.
    let written = tx.execute(
        "INSERT INTO flow_native_v1.consumed_input (scope,materialization,commit_id)
        SELECT $1, input, $3 FROM unnest($2::text[]) AS items(input) ORDER BY input COLLATE \"C\"
        ON CONFLICT (scope,materialization) DO NOTHING",
        &[&scope, &confirmation.applied(), &commit],
    )?;
    if written != confirmation.applied().len() as u64 {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

pub(super) fn validate_history(tx: &mut Transaction<'_>, namespace: &str) -> Result<(), Error> {
    let invalid: bool = tx.query_one("SELECT EXISTS (
        SELECT 1 FROM flow_native_v1.invocation WHERE (consumption_contract IS NOT NULL AND consumption_contract != output_contract)
            OR (protected_consumption IS NOT NULL) != (consumption_contract IS NOT NULL AND protected_binding IS NOT NULL)
        UNION ALL SELECT 1 FROM flow_native_v1.acceptance a JOIN flow_native_v1.invocation i USING (run,revision,task)
            WHERE (a.consumption IS NOT NULL) != (a.succeeded AND i.consumption_contract IS NOT NULL)
        UNION ALL SELECT 1 FROM flow_native_v1.consumed_input c JOIN flow_native_v1.acceptance a USING (commit_id) WHERE a.consumption IS NULL)", &[])?.try_get(0)?;
    if invalid {
        return Err(Error::Invariant);
    }
    tx.batch_execute(
        "DECLARE restored_consumption_intents NO SCROLL CURSOR FOR
        SELECT protected_consumption,consumption_contract,protected_binding,inputs,output_contract
        FROM flow_native_v1.invocation WHERE protected_consumption IS NOT NULL",
    )?;
    loop {
        let rows = tx.query("FETCH FORWARD 16 FROM restored_consumption_intents", &[])?;
        if rows.is_empty() {
            break;
        }
        for row in rows {
            retained_intent(
                row.try_get(0)?,
                row.try_get(1)?,
                row.try_get(2)?,
                row.try_get(3)?,
                row.try_get(4)?,
                namespace,
            )?;
        }
    }
    tx.batch_execute("CLOSE restored_consumption_intents")?;
    tx.batch_execute(
        "DECLARE restored_consumption NO SCROLL CURSOR FOR
        SELECT a.commit_id,a.consumption,a.outcome,i.inputs,i.consumption_contract,i.protected_consumption
        FROM flow_native_v1.acceptance a JOIN flow_native_v1.invocation i USING (run,revision,task)
        WHERE a.consumption IS NOT NULL",
    )?;
    loop {
        let rows = tx.query("FETCH FORWARD 16 FROM restored_consumption", &[])?;
        if rows.is_empty() {
            break;
        }
        for row in rows {
            let commit: &str = row.try_get(0)?;
            let confirmation = ConsumptionConfirmation::parse_retained(row.try_get(1)?, namespace)
                .map_err(|_| Error::Invariant)?;
            if confirmation.outcome_digest() != row.try_get::<_, &str>(2)?
                || confirmation.selection_digest() != row.try_get::<_, &str>(3)?
                || confirmation.contract_digest() != row.try_get::<_, &str>(4)?
            {
                return Err(Error::Invariant);
            }
            if let Some(raw) = row.try_get::<_, Option<&str>>(5)? {
                let intent = ProtectedConsumptionIntent::parse_retained(raw, namespace)
                    .map_err(|_| Error::Invariant)?;
                if !intent.matches_confirmation(&confirmation) {
                    return Err(Error::Invariant);
                }
            } else if protected_overlap(tx, &confirmation)? {
                return Err(Error::Invariant);
            }
            let scope = confirmation.scope().digest();
            let (total, matching) = {
                let count = tx.query_one("SELECT count(*), count(*) FILTER (WHERE scope = $2 AND materialization = ANY($3))
                    FROM flow_native_v1.consumed_input WHERE commit_id = $1", &[&commit,&scope,&confirmation.applied()])?;
                (count.try_get::<_, i64>(0)?, count.try_get::<_, i64>(1)?)
            };
            if total != matching || matching != confirmation.applied().len() as i64 {
                return Err(Error::Invariant);
            }
        }
    }
    tx.batch_execute("CLOSE restored_consumption")?;
    Ok(())
}
