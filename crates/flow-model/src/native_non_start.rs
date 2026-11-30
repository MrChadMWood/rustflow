//! Exact binding for a separate non-start eligibility decision.
//!
//! These checks do not authorize an operator, establish non-start, or make work
//! eligible. The backend must supply the retained records under its native locks.

use crate::{
    Error,
    native_consumption::{GatedConsumptionCommands, ProtectedConsumptionIntent},
    native_dispatch_gate::{DispatchGateSealRecord, seal_hold_reason_label},
    native_task::{
        Deployment, Fence, Invocation, InvocationId, LossPolicy, TRIGGER_RUN_PREFIX, TaskCommands,
        valid_key,
    },
    protected_admission::{StableKey, WriteSet},
};

const INVALID: Error = Error("INVALID_NON_START_ELIGIBILITY");

/// The authenticated operator selects one replacement, not a reusable retry
/// token. The current authority may differ from the historical seal authority.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NonStartEligibilityRequest {
    pub authority: Deployment,
    pub original: InvocationId,
    pub attempt: StableKey,
    pub hold_generation: i64,
    pub replacement: InvocationId,
    pub actor: StableKey,
    pub reason: StableKey,
}

/// Trusted eligibility recording. Compare the expected retained seal again
/// under native locks before recording or acknowledging an exact replay.
pub trait EligibilityRecording: TaskCommands {
    fn lookup_dispatch_gate_seal(
        &self,
        original: &InvocationId,
    ) -> Result<Option<DispatchGateSealRecord>, Self::Error>;

    fn record_bound_non_start_eligibility(
        &mut self,
        request: &NonStartEligibilityRequest,
        seal: &DispatchGateSealRecord,
    ) -> Result<bool, Self::Error>;
}

/// Trusted replacement reservation. Compare the independently prepared pins
/// inside the claim transaction before consuming the decision. The returned
/// fence is only a reservation; authorization is a separate command.
pub trait NonStartReplacementCommands: GatedConsumptionCommands {
    fn reserve_non_start_replacement_exact(
        &mut self,
        request: &NonStartEligibilityRequest,
        worker: &str,
        lease_ms: u32,
        intent: &ProtectedConsumptionIntent,
        writes: &WriteSet,
    ) -> Result<Option<Fence>, Self::Error>;
}

/// Immutable pins read from the store for an explicitly gated consumption route.
/// The backend checks the route and lifecycle separately from these pins.
pub struct GatedConsumptionPins<'a> {
    pub invocation: &'a Invocation,
    pub intent: &'a ProtectedConsumptionIntent,
    pub writes: &'a WriteSet,
    pub protected_binding: &'a str,
}

/// Verify only the exact binding. Under the same locks, the backend must check
/// active authority, an unreleased sealed hold with intact repeat keys, an
/// unclaimed replacement, and absence of a prior eligibility decision. At claim
/// time recheck the retained binding, pending inputs, and all other exclusions.
pub fn validate_non_start_eligibility(
    request: &NonStartEligibilityRequest,
    seal: &DispatchGateSealRecord,
    original: &GatedConsumptionPins<'_>,
    replacement: &GatedConsumptionPins<'_>,
) -> Result<(), Error> {
    let hold = &seal.original.summary;
    let namespace = &request.authority.namespace;
    if !valid_key(namespace)
        || !valid_key(&request.authority.incarnation)
        || seal.authority.namespace != *namespace
        || !valid_key(&seal.authority.incarnation)
        || request.original != hold.invocation
        || request.attempt.as_str() != hold.attempt
        || request.hold_generation <= 0
        || request.hold_generation != hold.generation
        || hold.epoch <= 0
        || seal_hold_reason_label(&hold.reason).is_none()
        || original.invocation.id != request.original
        || replacement.invocation.id != request.replacement
        || original.writes != &seal.original.writes
    {
        return Err(INVALID);
    }
    validate_exact_replacement_pins(namespace, original, replacement).ok_or(INVALID)
}

/// Verify common immutable pins, independent of the recovery decision or gate.
pub(crate) fn validate_exact_replacement_pins(
    namespace: &str,
    original: &GatedConsumptionPins<'_>,
    replacement: &GatedConsumptionPins<'_>,
) -> Option<()> {
    if original.invocation.id == replacement.invocation.id
        || replacement
            .invocation
            .id
            .run
            .starts_with(TRIGGER_RUN_PREFIX)
        || original.invocation.definition != replacement.invocation.definition
        || original.intent != replacement.intent
        || replacement.writes != original.writes
        || original.writes.namespace().as_str() != namespace
        || original.writes.scopes().is_empty()
    {
        return None;
    }
    let intent = original.intent;
    ProtectedConsumptionIntent::parse_retained(&intent.canonical_json(), namespace).ok()?;
    let binding = intent.binding_pin().ok()?;
    let contract = intent.contract_digest();
    for pins in [original, replacement] {
        if !pins.invocation.is_valid()
            || pins.invocation.loss_policy != LossPolicy::Hold
            || pins.invocation.inputs != intent.selection_digest()
            || pins.invocation.output_contract != contract
            || pins.protected_binding != binding
        {
            return None;
        }
    }
    Some(())
}
