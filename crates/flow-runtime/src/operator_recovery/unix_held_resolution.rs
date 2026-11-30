//! Trusted Linux Unix-peer authorization for one exact held resolution.
use flow_model::{
    native_hold::{HeldResolutionRecording, HeldResolutionRequest},
    native_task::{Deployment, InvocationId},
    protected_admission::StableKey,
};
use std::os::unix::net::UnixStream;

/// Identifies the hold without specifying the action, actor, reason or scopes.
pub struct HeldResolutionSelection {
    pub deployment: Deployment,
    pub invocation: InvocationId,
    pub attempt: StableKey,
    pub hold_generation: i64,
}

/// Deployment-owned policy; never construct this grant from request bytes.
pub struct PeerHeldResolutionGrant {
    pub uid: u32,
    pub decision: HeldResolutionRequest,
}

#[derive(Debug, PartialEq, Eq)]
pub enum HeldResolutionError {
    Denied,
    StaleSelection,
    /// Consult passive history; this does not prove that nothing committed.
    DecisionUnconfirmed,
}

/// The selector must have arrived on this accepted stream. The store checks
/// live authority and full hold in its transaction, allowing exact retained
/// replay without a preflight read. Neither action calls the destination.
pub fn record_selected(
    stream: &UnixStream,
    grant: &PeerHeldResolutionGrant,
    store: &mut impl HeldResolutionRecording,
    selection: &HeldResolutionSelection,
) -> Result<i64, HeldResolutionError> {
    use HeldResolutionError::*;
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
    if store.deployment() != &decision.authority {
        return Err(StaleSelection);
    }
    store
        .record_held_resolution(decision)
        .map_err(|_| DecisionUnconfirmed)
}
