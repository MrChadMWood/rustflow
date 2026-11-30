//! Model-only binding for a deliberate exception after possible execution.
//! This is not a stop assessment, a non-start seal, or dispatch authority.

use crate::{
    Error,
    native_dispatch_gate::DispatchGate,
    native_hold::{HoldDetails, HoldReason},
    native_non_start::{GatedConsumptionPins, validate_exact_replacement_pins},
    native_task::{Deployment, InvocationId, TaskCommands, valid_key},
    protected_admission::StableKey,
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
