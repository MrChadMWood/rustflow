//! Binding and reservation contract for a deliberate exception after possible execution.
//! This is not a stop assessment, a non-start seal, or dispatch authority.

use crate::{
    Error,
    native_consumption::{GatedConsumptionCommands, ProtectedConsumptionIntent},
    native_dispatch_gate::DispatchGate,
    native_hold::{HoldDetails, HoldReason},
    native_non_start::{GatedConsumptionPins, validate_exact_replacement_pins},
    native_task::{Deployment, Fence, InvocationId, TaskCommands, valid_key},
    protected_admission::{StableKey, WriteSet},
};

const INVALID: Error = Error("INVALID_DELIBERATE_REPEAT");

/// Required, explicit acknowledgment. An old process or delayed request may
/// still act; native fencing does not establish external exclusion.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RepeatRisk {
    AcceptPossibleOverlapAndDuplicateEffects,
}

/// Exact operator decision data. A trusted adapter must authenticate the
/// operator and obtain explicit risk acceptance. This request proves neither.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeliberateRepeatRequest {
    pub authority: Deployment,
    pub original: HoldDetails,
    pub replacement: InvocationId,
    pub actor: StableKey,
    pub reason: StableKey,
    pub risk: RepeatRisk,
}

/// Trusted audit-only port. Recheck authority and the full expected live hold
/// inside the recording transaction. Exact retained replay grants nothing.
pub trait RepeatRecording: TaskCommands {
    fn inspect_hold_for_repeat(
        &self,
        id: &InvocationId,
    ) -> Result<Option<HoldDetails>, Self::Error>;
    fn record_deliberate_repeat(
        &mut self,
        request: &DeliberateRepeatRequest,
    ) -> Result<bool, Self::Error>;
}

/// Explicit one-shot reservation, never an ordinary claim or a dispatch grant.
/// Under native locks, revalidate the selected decision, live hold, full pins,
/// ready candidate, worker eligibility, predecessors, pending inputs, and all
/// write exclusions except the exact reservation being replaced. Commit the
/// use link and transfer of native exclusion with a fresh `Reserved` attempt
/// and reservation generation, or change nothing. Preserve the original keys,
/// gate, audit and accepted outcomes. If reconciliation or release wins first,
/// the decision remains history only. If reservation wins, the original hold
/// cannot subsequently be reconciled or released through its old reservation.
/// Neither failure nor cancellation of the replacement refunds the use or
/// permits a chain through either replacement route. The transfer does not
/// establish physical stop or exclude delayed destination effects.
pub trait DeliberateRepeatReservation: GatedConsumptionCommands {
    /// Only a fresh committed reservation may return a fence. Retained use is
    /// never a new fence. Missing or ambiguous acknowledgment permits no
    /// destination call; even an acknowledged fence needs a separate, freshly
    /// acknowledged gate authorization.
    fn reserve_deliberate_repeat_exact(
        &mut self,
        decision: &DeliberateRepeatRequest,
        worker: &str,
        lease_ms: u32,
        intent: &ProtectedConsumptionIntent,
        writes: &WriteSet,
    ) -> Result<Option<Fence>, Self::Error>;
}

/// Facts read under the same native locks as the reservation. None of these
/// are worker-supplied assertions. A successful check is not a reservation.
pub struct RepeatReservationState<'a> {
    pub active_authority: &'a Deployment,
    pub retained: &'a DeliberateRepeatRequest,
    /// Absent after release or reconciliation. Successful original acceptance
    /// must not be treated as an unresolved hold.
    pub original: Option<HeldRepeatOriginal<'a>>,
    pub replacement: GatedConsumptionPins<'a>,
    pub replacement_ready_unclaimed: bool,
    pub original_owns_complete_keys: bool,
    pub original_is_replacement: bool,
    pub decision_used: bool,
}

/// Check the exact one-shot binding before the backend transfers exclusion.
/// This does not replace backend arbitration or worker/input readiness checks.
pub fn validate_deliberate_repeat_reservation(
    decision: &DeliberateRepeatRequest,
    state: &RepeatReservationState<'_>,
    intent: &ProtectedConsumptionIntent,
    writes: &WriteSet,
) -> Result<(), Error> {
    if decision != state.retained
        || &decision.authority != state.active_authority
        || state.decision_used
        || !state.replacement_ready_unclaimed
        || !state.original_owns_complete_keys
        || state.original_is_replacement
        || intent != state.replacement.intent
        || writes != state.replacement.writes
    {
        return Err(INVALID);
    }
    validate_deliberate_repeat(
        decision,
        state.original.as_ref().ok_or(INVALID)?,
        &state.replacement,
    )
}

/// Evidence from the original attempt and its still-unresolved hold, read
/// together by the native store. Never derive this from operator input.
pub struct HeldRepeatOriginal<'a> {
    pub authority: &'a Deployment,
    pub hold: &'a HoldDetails,
    pub gate: Option<DispatchGate>,
    pub pins: GatedConsumptionPins<'a>,
}

/// Validate one bounded route: a still-held, explicitly authorized gated
/// attempt and an exact replacement in the same deployment incarnation. This
/// checks the binding only. Recording must separately arbitrate current
/// authority, hold/reconciliation, intact protected keys, replacement route
/// and unclaimed state, and prior decisions in one native transaction.
/// A released hold is not this route. No state is modified by validation.
pub fn validate_deliberate_repeat(
    request: &DeliberateRepeatRequest,
    original: &HeldRepeatOriginal<'_>,
    replacement: &GatedConsumptionPins<'_>,
) -> Result<(), Error> {
    let hold = &original.hold.summary;
    let namespace = &request.authority.namespace;
    if !valid_key(namespace)
        || !valid_key(&request.authority.incarnation)
        || &request.authority != original.authority
        || original.gate != Some(DispatchGate::Authorized)
        || &request.original != original.hold
        || !valid_key(&hold.attempt)
        || hold.epoch <= 0
        || hold.generation <= 0
        || matches!(&hold.reason, HoldReason::AcceptedFailure { commit } if !valid_key(commit))
        || original.pins.invocation.id != hold.invocation
        || original.pins.writes != &original.hold.writes
        || replacement.invocation.id != request.replacement
    {
        return Err(INVALID);
    }
    validate_exact_replacement_pins(namespace, &original.pins, replacement).ok_or(INVALID)
}
