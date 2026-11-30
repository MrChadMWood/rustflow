//! Trusted Linux operator authorization to record one deliberate-repeat audit.
use flow_model::{
    native_repeat::{DeliberateRepeatRequest, RepeatRecording},
    native_task::{Deployment, InvocationId, valid_key},
    protected_admission::StableKey,
};
use std::os::unix::net::UnixStream;

/// Names the exact held attempt and replacement; carries no risk acceptance,
/// evidence, actor, reason, or write set.
pub struct RepeatSelection {
    pub deployment: Deployment,
    pub original: InvocationId,
    pub attempt: StableKey,
    pub hold_generation: i64,
    pub replacement: InvocationId,
}

/// Separate deployment-owned policy with the full expected hold and explicit
/// risk acceptance for one replacement. Never derive it from wire input.
pub struct PeerRepeatGrant {
    pub uid: u32,
    pub decision: DeliberateRepeatRequest,
}

#[derive(Debug, PartialEq, Eq)]
pub enum RepeatResult {
    Recorded,
    Retained,
}

#[derive(Debug, PartialEq, Eq)]
pub enum RepeatError {
    Denied,
    StaleSelection,
    ReadRejected,
    /// Consult passive history; this does not prove non-commit.
    DecisionUnconfirmed,
}

/// The selector must come from this same accepted stream. No destination or
/// dispatch commands run here. After the hold resolves, use passive history.
pub fn record_selected(
    stream: &UnixStream,
    grant: &PeerRepeatGrant,
    store: &mut impl RepeatRecording,
    selection: &RepeatSelection,
) -> Result<RepeatResult, RepeatError> {
    use RepeatError::*;
    let decision = &grant.decision;
    let hold = &decision.original.summary;
    if !rustix::net::sockopt::socket_peercred(stream)
        .is_ok_and(|peer| peer.uid.as_raw() == grant.uid)
        || selection.deployment != decision.authority
        || !valid_key(&selection.deployment.namespace)
        || !valid_key(&selection.deployment.incarnation)
        || selection.original != hold.invocation
        || selection.replacement != decision.replacement
        || !selection.original.is_valid()
        || !selection.replacement.is_valid()
        || selection.original == selection.replacement
        || selection.attempt.as_str() != hold.attempt
        || selection.hold_generation <= 0
        || selection.hold_generation != hold.generation
    {
        return Err(Denied);
    }
    if store.deployment() != &decision.authority
        || store
            .inspect_hold_for_repeat(&selection.original)
            .map_err(|_| ReadRejected)?
            .as_ref()
            != Some(&decision.original)
    {
        return Err(StaleSelection);
    }
    match store.record_deliberate_repeat(decision) {
        Ok(true) => Ok(RepeatResult::Recorded),
        Ok(false) => Ok(RepeatResult::Retained),
        Err(_) => Err(DecisionUnconfirmed),
    }
}
