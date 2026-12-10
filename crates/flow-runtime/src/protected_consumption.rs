//! Trusted, preplanned protected dispatch. No automatic retry of destination writes.
use flow_model::{
    Error,
    identity::blob_digest,
    native_consumption::{
        ConsumptionConfirmation, DestinationEvidence, GatedConsumptionCommands, HeldConsumption,
        ProtectedConsumptionCommands, ProtectedConsumptionHistory, ProtectedConsumptionIntent,
        ProtectedConsumptionReconciliation, ReconcileConsumption, ReconciledConsumption,
        protected_admission,
    },
    native_non_start::{NonStartEligibilityRequest, NonStartReplacementCommands},
    native_repeat::{DeliberateRepeatRequest, DeliberateRepeatReservation},
    native_selection::{CaptureSelection, CaptureSelectionRequest},
    native_task::{Completion, Fence, InvocationId, LossPolicy, OutcomeStatus, Receipt, valid_key},
    protected_admission::{ProtectedAdmission, WriteSet},
};
use flow_store::native_task::{CommandError, SqliteTaskStore};
use std::fmt;

/// Trusted, read-only lookup and verification for the exact retained intent
/// and complete write set. `None` means no usable receipt, not proof of
/// non-start. Keep raw receipts and destination secrets out of the evidence.
pub trait DestinationLookup {
    fn lookup_original(
        &mut self,
        intent: &ProtectedConsumptionIntent,
        writes: &WriteSet,
    ) -> Option<ConsumptionConfirmation>;
    fn verify_confirmation(&mut self, confirmation: &ConsumptionConfirmation) -> Result<(), Error>;
}

/// `apply_once` must use the stable operation in the intent and must not
/// hide ambiguous retries.
pub trait ProtectedDestination: DestinationLookup {
    fn apply_once(
        &mut self,
        intent: &ProtectedConsumptionIntent,
        selection: &CaptureSelection,
        writes: &WriteSet,
    ) -> Option<ConsumptionConfirmation>;
}

/// Stronger than receipt lookup: verify that the original operation is
/// durably complete for every pinned scope and cannot produce late effects.
/// This method is read-only and never applies work or requests a retry.
pub trait DestinationReconciliation {
    fn verify_final_outcome(&mut self, request: &ReconcileConsumption) -> Result<(), Error>;
}

#[derive(Debug, PartialEq, Eq)]
pub enum HeldLookup {
    NoHeldConsumption,
    Unresolved(Box<HeldConsumption>),
    /// Verified destination observation; nothing has been accepted or released.
    Confirmed {
        held: Box<HeldConsumption>,
        confirmation: Box<ConsumptionConfirmation>,
    },
}

/// Look up the exact original operation from retained native state. The
/// read-only adapter must bind its credentials to the pinned destination.
/// The result may race a resolution; any eventual write must compare the
/// original hold again. Neither input artifact reads nor dispatch are needed.
pub fn lookup_held<S: ProtectedConsumptionHistory>(
    store: &S,
    destination: &mut impl DestinationLookup,
    id: &InvocationId,
) -> Result<HeldLookup, S::Error> {
    let Some(held) = store.inspect_held_consumption(id)? else {
        return Ok(HeldLookup::NoHeldConsumption);
    };
    let confirmation = destination
        .lookup_original(&held.intent, &held.hold.writes)
        .filter(|confirmation| {
            held.intent.matches_confirmation(confirmation)
                && destination.verify_confirmation(confirmation).is_ok()
        });
    let held = Box::new(held);
    Ok(match confirmation {
        Some(confirmation) => HeldLookup::Confirmed {
            held,
            confirmation: Box::new(confirmation),
        },
        None => HeldLookup::Unresolved(held),
    })
}

/// Accept a lookup observation through the audited operator command. Authenticate
/// the actor before entry, including on exact replay. New decisions require
/// authorization for the exact hold and read-only final-effect verification. A
/// receipt alone is not proof against late effects. Exact replay may return the
/// retained receipt without invoking either callback.
pub fn reconcile_held<S: ProtectedConsumptionReconciliation>(
    store: &mut S,
    destination: &mut impl DestinationReconciliation,
    request: &ReconcileConsumption,
    authorize: impl FnOnce(&ReconcileConsumption) -> bool,
) -> Result<ReconciledConsumption, S::Error> {
    store.reconcile_consumption(request, |candidate| {
        authorize(candidate) && destination.verify_final_outcome(candidate).is_ok()
    })
}

pub struct Dispatch<'a, 'selection> {
    pub id: &'a InvocationId,
    pub worker: &'a str,
    pub lease_ms: u32,
    pub request: &'a CaptureSelectionRequest<'selection>,
    pub operation: &'a str,
    pub writes: &'a WriteSet,
}

pub enum DispatchError<E> {
    Preflight(E),
    InvalidIntent(Error),
    InputsUnavailable,
    /// Even if committed, no acknowledged admission means no destination call.
    Claim(E),
    /// A grant may have committed, but no destination call was made.
    Authorization(E),
    /// Combined output provenance was not acknowledged. The destination may
    /// have acted and the record may have committed. Do not retry dispatch.
    Provenance(E),
    /// Destination may have acted. Do not retry dispatch on this error.
    Acceptance {
        commit: String,
        source: E,
    },
}

impl<E> fmt::Debug for DispatchError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Preflight(_) => "DispatchError::Preflight",
            Self::InvalidIntent(_) => "DispatchError::InvalidIntent",
            Self::InputsUnavailable => "DispatchError::InputsUnavailable",
            Self::Claim(_) => "DispatchError::Claim",
            Self::Authorization(_) => "DispatchError::Authorization",
            Self::Provenance(_) => "DispatchError::Provenance",
            Self::Acceptance { .. } => "DispatchError::Acceptance",
        })
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum DispatchResult {
    NotAdmitted,
    Accepted(Box<Receipt>),
    /// Evidence or a fresh acknowledgment is missing. The runner does not
    /// release the native write reservation or retry dispatch.
    Uncertain,
}

/// Run one declared protected writer. The trusted planner authorizes the
/// operation, consumer/generation and full scope set before calling; ordinary
/// task APIs are not a dispatch path for this adapter. `inputs_available`
/// verifies the exact accepted artifacts and must not act on the destination.
/// Ambiguity triggers at most one original-operation lookup, never re-apply.
pub fn dispatch<S: ProtectedConsumptionCommands>(
    store: &mut S,
    destination: &mut impl ProtectedDestination,
    dispatch: Dispatch<'_, '_>,
    inputs_available: impl FnOnce(&CaptureSelection) -> bool,
) -> Result<DispatchResult, DispatchError<S::Error>> {
    let (selection, intent, declaration) = prepare(store, &dispatch, inputs_available)?;
    let Some(admitted) = store
        .claim_consumption(
            dispatch.id,
            dispatch.worker,
            dispatch.lease_ms,
            &declaration,
            &intent,
        )
        .map_err(DispatchError::Claim)?
    else {
        return Ok(DispatchResult::NotAdmitted);
    };
    if admitted.invocation.id != *dispatch.id
        || admitted.invocation.inputs != intent.selection_digest()
        || admitted.invocation.output_contract != intent.contract_digest()
        || admitted.invocation.loss_policy != LossPolicy::Hold
        || !matches_fence(store, &dispatch, &admitted.fence)
    {
        return Err(DispatchError::InvalidIntent(Error(
            "PROTECTED_ADMISSION_MISMATCH",
        )));
    }
    apply_admitted(
        store,
        destination,
        dispatch,
        selection,
        intent,
        admitted.fence,
    )
}

/// Only a newly acknowledged gate grant permits even the first destination call.
pub fn dispatch_gated<S: GatedConsumptionCommands>(
    store: &mut S,
    destination: &mut impl ProtectedDestination,
    dispatch: Dispatch<'_, '_>,
    inputs_available: impl FnOnce(&CaptureSelection) -> bool,
) -> Result<DispatchResult, DispatchError<S::Error>> {
    dispatch_with_reservation(
        store,
        destination,
        dispatch,
        |_, selection| inputs_available(selection),
        |store, d, declaration, intent| {
            store.reserve_gated_consumption(d.id, d.worker, d.lease_ms, declaration, intent)
        },
    )
}

/// Dispatch one exact, previously declared SQLite ordered consumption.
/// The native reservation checks the retained predecessor and reserves the
/// application and write scopes together. Only a fresh grant permits effects.
pub fn dispatch_ordered_sqlite(
    store: &mut SqliteTaskStore,
    destination: &mut impl ProtectedDestination,
    dispatch: Dispatch<'_, '_>,
    inputs_available: impl FnOnce(&CaptureSelection) -> bool,
) -> Result<DispatchResult, DispatchError<CommandError>> {
    dispatch_with_reservation(
        store,
        destination,
        dispatch,
        |_, selection| inputs_available(selection),
        |store, d, declaration, intent| {
            store.reserve_ordered_gated_consumption(d.id, d.worker, d.lease_ms, declaration, intent)
        },
    )
}

pub(crate) fn dispatch_with_reservation<S: GatedConsumptionCommands, D: ProtectedDestination>(
    store: &mut S,
    destination: &mut D,
    dispatch: Dispatch<'_, '_>,
    prepare_inputs: impl FnOnce(&mut D, &CaptureSelection) -> bool,
    reserve: impl FnOnce(
        &mut S,
        &Dispatch<'_, '_>,
        &ProtectedAdmission,
        &ProtectedConsumptionIntent,
    ) -> Result<Option<Fence>, S::Error>,
) -> Result<DispatchResult, DispatchError<S::Error>> {
    let (selection, intent, declaration) = prepare(store, &dispatch, |selection| {
        prepare_inputs(destination, selection)
    })?;
    let Some(fence) =
        reserve(store, &dispatch, &declaration, &intent).map_err(DispatchError::Claim)?
    else {
        return Ok(DispatchResult::NotAdmitted);
    };
    authorize_and_apply(store, destination, dispatch, selection, intent, fence)
}

/// Run the one named replacement after verified non-start. A lost reservation
/// or authorization response never permits a destination call or lookup.
pub fn dispatch_non_start_replacement<S: NonStartReplacementCommands>(
    store: &mut S,
    destination: &mut impl ProtectedDestination,
    decision: &NonStartEligibilityRequest,
    dispatch: Dispatch<'_, '_>,
    inputs_available: impl FnOnce(&CaptureSelection) -> bool,
) -> Result<DispatchResult, DispatchError<S::Error>> {
    if dispatch.id != &decision.replacement || store.deployment() != &decision.authority {
        return Err(DispatchError::InvalidIntent(Error(
            "NON_START_REPLACEMENT_MISMATCH",
        )));
    }
    let (selection, intent, _) = prepare(store, &dispatch, inputs_available)?;
    let Some(fence) = store
        .reserve_non_start_replacement_exact(
            decision,
            dispatch.worker,
            dispatch.lease_ms,
            &intent,
            dispatch.writes,
        )
        .map_err(DispatchError::Claim)?
    else {
        return Ok(DispatchResult::NotAdmitted);
    };
    authorize_and_apply(store, destination, dispatch, selection, intent, fence)
}

/// Run the one named deliberate repeat after possible execution. The decision
/// accepts possible duplicate effects; it does not establish physical stop.
/// Neither an ambiguous reservation nor an ambiguous grant permits destination I/O.
pub fn dispatch_deliberate_repeat<S: DeliberateRepeatReservation>(
    store: &mut S,
    destination: &mut impl ProtectedDestination,
    decision: &DeliberateRepeatRequest,
    dispatch: Dispatch<'_, '_>,
    inputs_available: impl FnOnce(&CaptureSelection) -> bool,
) -> Result<DispatchResult, DispatchError<S::Error>> {
    if dispatch.id != &decision.replacement || store.deployment() != &decision.authority {
        return Err(DispatchError::InvalidIntent(Error(
            "DELIBERATE_REPEAT_MISMATCH",
        )));
    }
    let (selection, intent, _) = prepare(store, &dispatch, inputs_available)?;
    let Some(fence) = store
        .reserve_deliberate_repeat_exact(
            decision,
            dispatch.worker,
            dispatch.lease_ms,
            &intent,
            dispatch.writes,
        )
        .map_err(DispatchError::Claim)?
    else {
        return Ok(DispatchResult::NotAdmitted);
    };
    authorize_and_apply(store, destination, dispatch, selection, intent, fence)
}

fn authorize_and_apply<S: GatedConsumptionCommands>(
    store: &mut S,
    destination: &mut impl ProtectedDestination,
    dispatch: Dispatch<'_, '_>,
    selection: CaptureSelection,
    intent: ProtectedConsumptionIntent,
    fence: Fence,
) -> Result<DispatchResult, DispatchError<S::Error>> {
    if !matches_fence(store, &dispatch, &fence) {
        return Err(DispatchError::InvalidIntent(Error(
            "PROTECTED_ADMISSION_MISMATCH",
        )));
    }
    if !store
        .authorize_gated_dispatch(&fence)
        .map_err(DispatchError::Authorization)?
    {
        return Ok(DispatchResult::Uncertain);
    }
    apply_admitted(store, destination, dispatch, selection, intent, fence)
}

fn prepare<S: ProtectedConsumptionCommands>(
    store: &S,
    dispatch: &Dispatch<'_, '_>,
    inputs_available: impl FnOnce(&CaptureSelection) -> bool,
) -> Result<
    (
        CaptureSelection,
        ProtectedConsumptionIntent,
        ProtectedAdmission,
    ),
    DispatchError<S::Error>,
> {
    let selection = store
        .plan_protected_inputs(dispatch.request)
        .map_err(DispatchError::Preflight)?;
    let intent = ProtectedConsumptionIntent::for_selection(&selection, dispatch.operation)
        .map_err(DispatchError::InvalidIntent)?;
    let declaration = protected_admission(&selection, dispatch.operation, dispatch.writes.clone())
        .map_err(DispatchError::InvalidIntent)?;
    if !inputs_available(&selection) {
        return Err(DispatchError::InputsUnavailable);
    }
    Ok((selection, intent, declaration))
}

fn matches_fence(
    store: &impl ProtectedConsumptionCommands,
    dispatch: &Dispatch<'_, '_>,
    fence: &Fence,
) -> bool {
    fence.invocation == *dispatch.id
        && fence.worker_incarnation == dispatch.worker
        && &fence.deployment == store.deployment()
        && fence.epoch > 0
        && valid_key(&fence.attempt)
}

fn apply_admitted<S: ProtectedConsumptionCommands>(
    store: &mut S,
    destination: &mut impl ProtectedDestination,
    dispatch: Dispatch<'_, '_>,
    selection: CaptureSelection,
    intent: ProtectedConsumptionIntent,
    fence: Fence,
) -> Result<DispatchResult, DispatchError<S::Error>> {
    let confirmation = destination
        .apply_once(&intent, &selection, dispatch.writes)
        .filter(|candidate| intent.matches_confirmation(candidate))
        .or_else(|| {
            destination
                .lookup_original(&intent, dispatch.writes)
                .filter(|candidate| intent.matches_confirmation(candidate))
        });
    let Some(confirmation) = confirmation else {
        return Ok(DispatchResult::Uncertain);
    };
    let evidence = DestinationEvidence {
        scope: confirmation.scope(),
        operation: confirmation.operation(),
        selection_digest: confirmation.selection_digest(),
        receipt_digest: confirmation.receipt_digest(),
        applied: confirmation.applied(),
        changed_rows: confirmation.changed_rows(),
    };
    let commit = blob_digest(
        format!(
            "rustflow/protected-consumption-commit/v1\0{}\0{}\0{}",
            fence.deployment.namespace, fence.deployment.incarnation, fence.attempt
        )
        .as_bytes(),
    );
    let completion = Completion {
        fence,
        commit,
        status: OutcomeStatus::Succeeded,
        outcome: confirmation.outcome_digest(),
    };
    let receipt =
        match store.confirm_consumption(&completion, dispatch.request, &evidence, |candidate| {
            destination.verify_confirmation(candidate)
        }) {
            Ok(receipt) => receipt,
            Err(source) => match store.lookup(&completion.commit) {
                Ok(Some(receipt)) if receipt.completion == completion => receipt,
                _ => {
                    return Err(DispatchError::Acceptance {
                        commit: completion.commit,
                        source,
                    });
                }
            },
        };
    Ok(DispatchResult::Accepted(Box::new(receipt)))
}
