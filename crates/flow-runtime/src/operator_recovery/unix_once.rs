//! Trusted Linux Unix-peer authorization for one exact write-once audit.
use flow_model::{
    native_task::{Deployment, InvocationId, TRIGGER_RUN_PREFIX, valid_key},
    once_admission::OnceAdmission,
    once_recovery::{OnceRecoveryRecording, OnceRecoveryRequest},
    protected_admission::StableKey,
};
use std::os::unix::net::UnixStream;

pub mod wire;

/// Exact selection only. Deployment identifies the target, not the actor's
/// authority. The selection cannot choose the action or supply evidence.
pub struct OnceRecoverySelection {
    pub deployment: Deployment,
    pub invocation: InvocationId,
    pub attempt: StableKey,
    pub hold_generation: i64,
    pub replacement: InvocationId,
}

/// Deployment-owned grant, never constructed from operator request bytes.
pub struct PeerOnceRecoveryGrant {
    pub uid: u32,
    pub decision: OnceRecoveryRequest,
}

#[derive(Debug, PartialEq, Eq)]
pub enum OnceRecoveryError {
    Denied,
    StaleSelection,
    ReadRejected,
    /// Consult passive history; this does not establish non-commit.
    DecisionUnconfirmed,
}

#[derive(Debug, PartialEq, Eq)]
pub enum OnceRecoveryResult {
    Recorded,
    Retained,
}

/// The selector must have arrived on this same accepted connection. The
/// store rechecks the live hold, authority, evidence and pins atomically
/// for a fresh audit. This adapter cannot reserve or dispatch a replacement.
pub fn record_selected(
    stream: &UnixStream,
    grant: &PeerOnceRecoveryGrant,
    store: &mut impl OnceRecoveryRecording,
    selection: &OnceRecoverySelection,
) -> Result<OnceRecoveryResult, OnceRecoveryError> {
    use OnceRecoveryError::*;
    let decision = &grant.decision;
    let hold = &decision.original.summary;
    if !rustix::net::sockopt::socket_peercred(stream)
        .is_ok_and(|peer| peer.uid.as_raw() == grant.uid)
        || selection.deployment != decision.authority
        || !valid_key(&decision.authority.incarnation)
        || decision.original.writes.namespace().as_str() != decision.authority.namespace
        || selection.invocation != hold.invocation
        || selection.replacement != decision.replacement
        || !selection.invocation.is_valid()
        || !selection.replacement.is_valid()
        || selection.invocation == selection.replacement
        || selection.replacement.run.starts_with(TRIGGER_RUN_PREFIX)
        || selection.attempt.as_str() != hold.attempt
        || hold.epoch != 1
        || selection.hold_generation <= 0
        || selection.hold_generation != hold.generation
        || OnceAdmission::for_writes(&decision.original.writes).is_err()
    {
        return Err(Denied);
    }
    if store.deployment() != &decision.authority
        || store
            .inspect_hold_for_once_recovery(&selection.invocation)
            .map_err(|_| ReadRejected)?
            .as_ref()
            != Some(&decision.original)
    {
        return Err(StaleSelection);
    }
    match store.record_once_recovery(decision) {
        Ok(true) => Ok(OnceRecoveryResult::Recorded),
        Ok(false) => Ok(OnceRecoveryResult::Retained),
        Err(_) => Err(DecisionUnconfirmed),
    }
}
