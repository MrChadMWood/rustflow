//! Trusted SQLite execution for combined destination and local output evidence.
use crate::protected_consumption::{
    DestinationLookup, Dispatch, DispatchError, DispatchResult, ProtectedDestination,
};
use flow_model::{
    Error,
    identity::blob_digest,
    native_consumption::{
        CombinedConsumptionContract, ConsumptionConfirmation, ProtectedConsumptionIntent,
    },
    native_dispatch_gate::DispatchGate,
    native_selection::{CaptureSelection, CaptureSelectionRequest},
    native_task::{
        Completion, Deployment, Fence, InvocationId, OutcomeStatus, Receipt, Rejection,
        TaskCommands, valid_key,
    },
    protected_admission::WriteSet,
    result_bundle::{MaterializedOutputContract, ResultBundle},
};
use flow_store::{
    native_artifacts::LocalArtifacts,
    native_task::{CombinedConsumptionHold, CommandError, SqliteTaskStore},
};
use std::time::Instant;

/// Complete pins resolved by the deploying planner, never by a worker or
/// operator request. Submission and matching cannot reserve or dispatch.
pub struct CombinedPlannerBinding<'a, 'selection> {
    pub deployment: &'a Deployment,
    pub invocation: &'a InvocationId,
    pub definition: &'a str,
    pub predecessors: &'a [String],
    pub request: &'a CaptureSelectionRequest<'selection>,
    pub operation: &'a str,
    pub outputs: &'a MaterializedOutputContract,
    pub writes: &'a WriteSet,
}

impl CombinedPlannerBinding<'_, '_> {
    pub fn submit(&self, store: &mut SqliteTaskStore) -> Result<(), CommandError> {
        self.check_deployment(store)?;
        store.submit_planned_combined_consumption(
            self.invocation.clone(),
            self.definition.into(),
            self.predecessors,
            self.request,
            self.operation,
            self.outputs,
            self.writes,
        )
    }

    /// A match confirms immutable metadata only, not artifact availability,
    /// readiness or dispatch authorization. A missing or other route is a miss.
    pub fn check(
        &self,
        store: &SqliteTaskStore,
    ) -> Result<Option<CombinedConsumptionContract>, CommandError> {
        self.check_deployment(store)?;
        store.recover_planned_combined_consumption(
            self.invocation,
            self.definition,
            self.predecessors,
            self.request,
            self.operation,
            self.outputs,
            self.writes,
        )
    }

    fn check_deployment(&self, store: &SqliteTaskStore) -> Result<(), CommandError> {
        if store.deployment() != self.deployment {
            return Err(Rejection::Stale.into());
        }
        Ok(())
    }
}

/// Expected binding from trusted destination configuration, not from the hold.
pub struct CombinedHoldBinding<'a> {
    pub intent: &'a ProtectedConsumptionIntent,
    pub writes: &'a WriteSet,
}

pub enum CombinedHoldObservation {
    NoHold,
    Unresolved(Box<CombinedConsumptionHold>),
    /// Verified consumption evidence only. No native outputs were verified or
    /// accepted, and the observation is not proof against late effects.
    Confirmed {
        held: Box<CombinedConsumptionHold>,
        confirmation: Box<ConsumptionConfirmation>,
    },
}

/// Observe one exact hold through a read-only destination adapter. The
/// adapter must be provisioned for the expected binding. Native inspection
/// finishes before destination I/O; this observation may race hold changes.
/// No result releases exclusion, proves non-start, or authorizes a repeat.
pub fn observe_combined_hold(
    store: &SqliteTaskStore,
    destination: &mut impl DestinationLookup,
    id: &InvocationId,
    binding: CombinedHoldBinding<'_>,
) -> Result<CombinedHoldObservation, CommandError> {
    let Some(held) = store.inspect_combined_consumption_hold(id)? else {
        return Ok(CombinedHoldObservation::NoHold);
    };
    let held = Box::new(held);
    let intent = held.contract.intent();
    let writes = held.contract.writes();
    if held.dispatch_gate != DispatchGate::Authorized
        || intent != binding.intent
        || writes != binding.writes
    {
        return Ok(CombinedHoldObservation::Unresolved(held));
    }
    let confirmation = destination
        .lookup_original(intent, writes)
        .filter(|candidate| {
            intent.matches_confirmation(candidate)
                && destination.verify_confirmation(candidate).is_ok()
        });
    Ok(match confirmation {
        Some(confirmation) => CombinedHoldObservation::Confirmed {
            held,
            confirmation: Box::new(confirmation),
        },
        None => CombinedHoldObservation::Unresolved(held),
    })
}

/// Reservation, authorization, and provenance must acknowledge fresh commits.
/// Completion verifies both evidence halves outside SQL before native acceptance.
pub trait CombinedConsumptionCommands: TaskCommands<Error = CommandError> {
    fn plan_capture_inputs(
        &self,
        request: &CaptureSelectionRequest<'_>,
    ) -> Result<CaptureSelection, CommandError>;
    fn reserve_combined_consumption(
        &mut self,
        id: &InvocationId,
        worker: &str,
        lease_ms: u32,
        request: &CaptureSelectionRequest<'_>,
        contract: &CombinedConsumptionContract,
    ) -> Result<Option<Fence>, CommandError>;
    fn authorize_gated_dispatch(&mut self, fence: &Fence) -> Result<bool, CommandError>;
    /// Bind the complete original bundle to the live authorized fence. Only a
    /// newly recorded bundle returns `true`; an exact replay returns `false`.
    fn record_combined_output_provenance(
        &mut self,
        fence: &Fence,
        bundle: &ResultBundle,
    ) -> Result<bool, CommandError>;
    #[allow(clippy::too_many_arguments)]
    fn complete_local_combined_consumption(
        &mut self,
        completion: &Completion,
        bundle: &ResultBundle,
        confirmation: &ConsumptionConfirmation,
        verify: impl FnOnce(&ConsumptionConfirmation) -> Result<(), Error>,
        artifacts: &LocalArtifacts,
        byte_limit: u64,
        deadline: Instant,
    ) -> Result<Receipt, CommandError>;
}

impl CombinedConsumptionCommands for SqliteTaskStore {
    fn plan_capture_inputs(
        &self,
        request: &CaptureSelectionRequest<'_>,
    ) -> Result<CaptureSelection, CommandError> {
        SqliteTaskStore::plan_capture_inputs(self, request)
    }

    fn reserve_combined_consumption(
        &mut self,
        id: &InvocationId,
        worker: &str,
        lease_ms: u32,
        request: &CaptureSelectionRequest<'_>,
        contract: &CombinedConsumptionContract,
    ) -> Result<Option<Fence>, CommandError> {
        SqliteTaskStore::reserve_combined_consumption(self, id, worker, lease_ms, request, contract)
    }

    fn authorize_gated_dispatch(&mut self, fence: &Fence) -> Result<bool, CommandError> {
        SqliteTaskStore::authorize_gated_dispatch(self, fence)
    }

    fn record_combined_output_provenance(
        &mut self,
        fence: &Fence,
        bundle: &ResultBundle,
    ) -> Result<bool, CommandError> {
        SqliteTaskStore::record_combined_output_provenance(self, fence, bundle)
    }

    fn complete_local_combined_consumption(
        &mut self,
        completion: &Completion,
        bundle: &ResultBundle,
        confirmation: &ConsumptionConfirmation,
        verify: impl FnOnce(&ConsumptionConfirmation) -> Result<(), Error>,
        artifacts: &LocalArtifacts,
        byte_limit: u64,
        deadline: Instant,
    ) -> Result<Receipt, CommandError> {
        SqliteTaskStore::complete_local_combined_consumption(
            self,
            completion,
            bundle,
            confirmation,
            verify,
            artifacts,
            byte_limit,
            deadline,
        )
    }
}

pub struct CombinedDispatch<'a, 'selection> {
    pub dispatch: Dispatch<'a, 'selection>,
    pub outputs: &'a MaterializedOutputContract,
    pub artifacts: &'a LocalArtifacts,
    pub byte_limit: u64,
    pub deadline: Instant,
}

/// Run one exact staged plan. Input availability must be read-only; output
/// preparation may stage immutable artifacts but must not perform destination
/// writes. Record the prepared bundle under the original fence before native
/// acceptance. Ambiguous apply, failed preparation, or unconfirmed provenance
/// leaves native exclusion in place. No fallback lookup, reapply, or partial
/// acceptance.
/// `NotAdmitted` means no destination call was made, not that no reservation
/// or grant committed. The deadline does not interrupt an in-flight callback.
pub fn dispatch_combined(
    store: &mut impl CombinedConsumptionCommands,
    destination: &mut impl ProtectedDestination,
    combined: CombinedDispatch<'_, '_>,
    inputs_available: impl FnOnce(&CaptureSelection) -> bool,
    prepare_outputs: impl FnOnce(&ConsumptionConfirmation) -> Result<ResultBundle, Error>,
) -> Result<DispatchResult, DispatchError<CommandError>> {
    let dispatch = combined.dispatch;
    if dispatch.request.exact_inputs.is_none() {
        return Err(DispatchError::InvalidIntent(Error(
            "COMBINED_EXACT_INPUTS_REQUIRED",
        )));
    }
    let selection = store
        .plan_capture_inputs(dispatch.request)
        .map_err(DispatchError::Preflight)?;
    let contract = CombinedConsumptionContract::for_selection(
        &selection,
        dispatch.operation,
        combined.outputs,
        dispatch.writes,
    )
    .map_err(DispatchError::InvalidIntent)?;
    if !inputs_available(&selection) {
        return Err(DispatchError::InputsUnavailable);
    }
    if Instant::now() >= combined.deadline {
        return Ok(DispatchResult::NotAdmitted);
    }
    let deployment = store.deployment().clone();
    let Some(fence) = store
        .reserve_combined_consumption(
            dispatch.id,
            dispatch.worker,
            dispatch.lease_ms,
            dispatch.request,
            &contract,
        )
        .map_err(DispatchError::Claim)?
    else {
        return Ok(DispatchResult::NotAdmitted);
    };
    if fence.invocation != *dispatch.id
        || fence.deployment != deployment
        || &deployment != store.deployment()
        || fence.worker_incarnation != dispatch.worker
        || fence.epoch != 1
        || !valid_key(&fence.attempt)
    {
        return Err(DispatchError::InvalidIntent(Error(
            "COMBINED_RESERVATION_MISMATCH",
        )));
    }
    if Instant::now() >= combined.deadline
        || !store
            .authorize_gated_dispatch(&fence)
            .map_err(DispatchError::Authorization)?
        || Instant::now() >= combined.deadline
    {
        return Ok(DispatchResult::NotAdmitted);
    }
    let Some(confirmation) = destination
        .apply_once(contract.intent(), &selection, contract.writes())
        .filter(|candidate| contract.intent().matches_confirmation(candidate))
    else {
        return Ok(DispatchResult::Uncertain);
    };
    if Instant::now() >= combined.deadline {
        return Ok(DispatchResult::Uncertain);
    }
    let Ok(bundle) = prepare_outputs(&confirmation) else {
        return Ok(DispatchResult::Uncertain);
    };
    if Instant::now() >= combined.deadline {
        return Ok(DispatchResult::Uncertain);
    }
    let Ok(outcome) = contract.outcome_digest(&confirmation, &bundle) else {
        return Ok(DispatchResult::Uncertain);
    };
    if Instant::now() >= combined.deadline
        || !store
            .record_combined_output_provenance(&fence, &bundle)
            .map_err(DispatchError::Provenance)?
        || Instant::now() >= combined.deadline
    {
        return Ok(DispatchResult::Uncertain);
    }
    let completion = Completion {
        commit: blob_digest(
            format!(
                "rustflow/combined-consumption-commit/v1\0{}\0{}\0{}",
                deployment.namespace, deployment.incarnation, fence.attempt
            )
            .as_bytes(),
        ),
        fence,
        status: OutcomeStatus::Succeeded,
        outcome,
    };
    let receipt = match store.complete_local_combined_consumption(
        &completion,
        &bundle,
        &confirmation,
        |candidate| destination.verify_confirmation(candidate),
        combined.artifacts,
        combined.byte_limit,
        combined.deadline,
    ) {
        Ok(receipt) if receipt.completion == completion => receipt,
        result => {
            return Err(DispatchError::Acceptance {
                commit: completion.commit,
                source: result.err().unwrap_or(CommandError::Format),
            });
        }
    };
    Ok(DispatchResult::Accepted(Box::new(receipt)))
}
