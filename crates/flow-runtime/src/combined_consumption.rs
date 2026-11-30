//! Trusted SQLite execution for combined destination and local output evidence.
use crate::protected_consumption::{Dispatch, DispatchError, DispatchResult, ProtectedDestination};
use flow_model::{
    Error,
    identity::blob_digest,
    native_consumption::{CombinedConsumptionContract, ConsumptionConfirmation},
    native_selection::{CaptureSelection, CaptureSelectionRequest},
    native_task::{
        Completion, Fence, InvocationId, OutcomeStatus, Receipt, TaskCommands, valid_key,
    },
    result_bundle::{MaterializedOutputContract, ResultBundle},
};
use flow_store::{
    native_artifacts::LocalArtifacts,
    native_task::{CommandError, SqliteTaskStore},
};
use std::time::Instant;

/// Reservation and authorization must acknowledge fresh commits. Completion
/// verifies both evidence halves outside SQL before native acceptance.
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
/// writes. Ambiguous apply or failed preparation leaves native exclusion in
/// place. No fallback destination lookup, reapply, or partial acceptance.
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
