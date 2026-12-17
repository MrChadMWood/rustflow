//! Deployment-owned authorization for sealing a protected dispatch gate.
use flow_model::{
    native_dispatch_gate::{DispatchGateSealing, SealDecision, SealDispatchGate, SealRefusal},
    native_task::{Deployment, InvocationId},
    protected_admission::StableKey,
};
use std::os::unix::net::UnixStream;

/// Names a retained hold, without claiming non-start or supplying audit data.
pub struct SealGateSelection {
    pub deployment: Deployment,
    pub invocation: InvocationId,
    pub attempt: StableKey,
    pub hold_generation: i64,
}

/// A separate, exact deployment policy grant, never deserialized from the
/// operator request. The expected hold includes all scopes and its reason.
pub struct PeerSealGrant {
    pub uid: u32,
    pub decision: SealDispatchGate,
}

#[derive(Debug, PartialEq, Eq)]
pub enum SealGateError {
    Denied,
    StaleSelection,
    ReadRejected,
    /// The gate was authorized, so non-start cannot be proven. Decided by the
    /// native command before any write: no seal exists. Use reconciliation or
    /// a held-resolution decision instead.
    GateAuthorized,
    /// The native command definitively refused this seal before any write
    /// (route, plan, a different retained decision or inactive deployment).
    Refused,
    /// The native outcome could not be confirmed. Inspect passive seal
    /// history; this is not proof that no seal committed.
    SealUnconfirmed,
}

#[derive(Debug, PartialEq, Eq)]
pub enum SealGateResult {
    Sealed,
    Retained,
}

/// Bind authorization to the accepted connection that supplied the selector.
/// The service owns the socket and grant. Neither result changes exclusion or
/// repeat eligibility; this does not start a listener or expose a wire command.
pub fn seal_selected(
    stream: &UnixStream,
    grant: &PeerSealGrant,
    store: &mut impl DispatchGateSealing,
    selection: &SealGateSelection,
) -> Result<SealGateResult, SealGateError> {
    use SealGateError::*;
    let decision = &grant.decision;
    let hold = &decision.hold.summary;
    if !rustix::net::sockopt::socket_peercred(stream)
        .is_ok_and(|peer| peer.uid.as_raw() == grant.uid)
        || !decision.is_valid()
        || selection.deployment != decision.authority
        || selection.invocation != hold.invocation
        || selection.attempt.as_str() != hold.attempt
        || selection.hold_generation != hold.generation
    {
        return Err(Denied);
    }
    if store.deployment() != &decision.authority
        || store
            .inspect_hold_for_seal(&selection.invocation)
            .map_err(|_| ReadRejected)?
            .as_ref()
            != Some(&decision.hold)
    {
        return Err(StaleSelection);
    }
    match store.seal_dispatch_without_authorization(decision) {
        Ok(SealDecision::Sealed) => Ok(SealGateResult::Sealed),
        Ok(SealDecision::Retained) => Ok(SealGateResult::Retained),
        Ok(SealDecision::Refused(SealRefusal::GateAuthorized)) => Err(GateAuthorized),
        Ok(SealDecision::Refused(SealRefusal::Stale)) => Err(StaleSelection),
        Ok(SealDecision::Refused(SealRefusal::NotSealable)) => Err(Refused),
        Err(_) => Err(SealUnconfirmed),
    }
}
