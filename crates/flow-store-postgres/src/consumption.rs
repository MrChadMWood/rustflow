//! Destination-confirmed progress, not protected external dispatch.
use super::*;
use flow_model::{
    native_consumption::{
        ConsumptionConfirmation, ConsumptionScope, DestinationEvidence, contract_digest,
        protected_admission,
    },
    native_selection::CaptureSelectionRequest,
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
        self.inspect(|tx| {
            let page = self.read_capture_batches(tx, request.source, request.cut, request.after, request.limit)?;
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
        validate(request.exact_inputs.is_some())?;
        let selection = self.plan_capture_inputs(request)?;
        let pin = contract_digest(&selection, operation).map_err(Error::Selection)?;
        validate(invocation.inputs == selection.digest() && invocation.output_contract == pin)?;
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
        let selection = self.plan_capture_inputs(request)?;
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
        self.inspect(|tx| Ok(tx.query_opt("SELECT commit_id FROM flow_native_v1.consumed_input WHERE scope = $1 AND materialization = $2",
            &[&scope.digest(), &materialization])?.map(|row| row.try_get(0)).transpose()?))
    }
}

pub(super) fn read_contract(
    tx: &mut Transaction<'_>,
    id: &InvocationId,
) -> Result<Option<String>, Error> {
    Ok(tx.query_one("SELECT consumption_contract FROM flow_native_v1.invocation WHERE (run,revision,task) = ($1,$2,$3)", &params(id))?.try_get(0)?)
}

pub(super) fn validate_completion(
    tx: &mut Transaction<'_>,
    invocation: &Invocation,
    completion: &Completion,
    confirmation: Option<&ConsumptionConfirmation>,
) -> Result<(), Error> {
    let pinned = read_contract(tx, &invocation.id)?;
    let Some(confirmation) = confirmation else {
        if pinned.is_some() && completion.status == OutcomeStatus::Succeeded {
            return Err(Rejection::Conflict.into());
        }
        return Ok(());
    };
    let expected = confirmation.contract_digest();
    if pinned.as_deref() != Some(expected.as_str())
        || invocation.output_contract != expected
        || invocation.inputs != confirmation.selection_digest()
    {
        return Err(Rejection::Conflict.into());
    }
    let binding = protected::read_binding(tx, &invocation.id)?;
    if !binding_matches(confirmation, binding.as_deref()).map_err(Error::Selection)? {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

fn binding_matches(
    confirmation: &ConsumptionConfirmation,
    pin: Option<&str>,
) -> Result<bool, flow_model::Error> {
    match pin {
        Some(pin) => Ok(confirmation.protected_binding_pin()? == pin),
        None => Ok(true), // Confirmation-only invocations do not reserve protected keys.
    }
}

pub(super) fn record(
    tx: &mut Transaction<'_>,
    commit: &str,
    confirmation: &ConsumptionConfirmation,
) -> Result<(), Error> {
    let scope = confirmation.scope().digest();
    super::retention_gap::lock_scope(tx, &scope)?;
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
        SELECT 1 FROM flow_native_v1.invocation WHERE consumption_contract IS NOT NULL AND consumption_contract != output_contract
        UNION ALL SELECT 1 FROM flow_native_v1.acceptance a JOIN flow_native_v1.invocation i USING (run,revision,task)
            WHERE (a.consumption IS NOT NULL) != (a.succeeded AND i.consumption_contract IS NOT NULL)
        UNION ALL SELECT 1 FROM flow_native_v1.consumed_input c JOIN flow_native_v1.acceptance a USING (commit_id) WHERE a.consumption IS NULL)", &[])?.try_get(0)?;
    if invalid {
        return Err(Error::Invariant);
    }
    tx.batch_execute(
        "DECLARE restored_consumption NO SCROLL CURSOR FOR
        SELECT a.commit_id,a.consumption,a.outcome,i.inputs,i.consumption_contract,i.protected_binding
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
                || !binding_matches(&confirmation, row.try_get(5)?).map_err(|_| Error::Invariant)?
            {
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
