//! Trusted authorization for recording one exact non-start replacement decision.
use flow_model::{
    native_dispatch_gate::DispatchGateSealRecord,
    native_non_start::{EligibilityRecording, NonStartEligibilityRequest},
    native_task::{Deployment, InvocationId, valid_key},
    protected_admission::StableKey,
};
use std::os::unix::net::UnixStream;

/// Names a decision without supplying a seal, scopes, actor, or reason.
pub struct EligibilitySelection {
    pub deployment: Deployment,
    pub original: InvocationId,
    pub attempt: StableKey,
    pub hold_generation: i64,
    pub replacement: InvocationId,
}

/// Separate service-owned policy. The expected seal includes the complete
/// original hold and write set. Never construct this from a request payload.
pub struct PeerEligibilityGrant {
    pub uid: u32,
    pub decision: NonStartEligibilityRequest,
    pub seal: DispatchGateSealRecord,
}

#[derive(Debug, PartialEq, Eq)]
pub enum EligibilityResult {
    Recorded,
    Retained,
}

#[derive(Debug, PartialEq, Eq)]
pub enum EligibilityError {
    Denied,
    StaleSelection,
    ReadRejected,
    /// Consult passive history; the response does not prove non-commit.
    DecisionUnconfirmed,
}

/// The caller binds the selector to this same accepted connection. No
/// destination, reservation, or dispatch work is performed by this adapter.
pub fn record_selected(
    stream: &UnixStream,
    grant: &PeerEligibilityGrant,
    store: &mut impl EligibilityRecording,
    selection: &EligibilitySelection,
) -> Result<EligibilityResult, EligibilityError> {
    use EligibilityError::*;
    let decision = &grant.decision;
    if !rustix::net::sockopt::socket_peercred(stream)
        .is_ok_and(|peer| peer.uid.as_raw() == grant.uid)
        || selection.deployment != decision.authority
        || !valid_key(&selection.deployment.namespace)
        || !valid_key(&selection.deployment.incarnation)
        || selection.original != decision.original
        || selection.replacement != decision.replacement
        || !selection.original.is_valid()
        || !selection.replacement.is_valid()
        || selection.original == selection.replacement
        || selection.attempt != decision.attempt
        || selection.hold_generation <= 0
        || selection.hold_generation != decision.hold_generation
    {
        return Err(Denied);
    }
    if store.deployment() != &decision.authority
        || store
            .lookup_dispatch_gate_seal(&decision.original)
            .map_err(|_| ReadRejected)?
            .as_ref()
            != Some(&grant.seal)
    {
        return Err(StaleSelection);
    }
    match store.record_bound_non_start_eligibility(decision, &grant.seal) {
        Ok(true) => Ok(EligibilityResult::Recorded),
        Ok(false) => Ok(EligibilityResult::Retained),
        Err(_) => Err(DecisionUnconfirmed),
    }
}
