//! Durable unresolved write exclusion and distinct operator resolutions.

use crate::{
    native_task::{Deployment, InvocationId, TaskCommands, valid_digest, valid_key},
    protected_admission::{StableKey, WriteSet},
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HoldReason {
    /// Native authority ended without proof that the prior work stopped. A
    /// recovered lease and restore cutover can both produce this state.
    PriorDispatchUnresolved,
    CancelledAfterAdmission,
    AcceptedFailure {
        commit: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HoldSummary {
    pub invocation: InvocationId,
    pub attempt: String,
    pub epoch: i64,
    pub generation: i64,
    pub reason: HoldReason,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HoldDetails {
    pub summary: HoldSummary,
    pub writes: WriteSet,
}

/// Neither action releases exclusion, proves physical stop, or edits an
/// accepted outcome. Abandon additionally closes replacement for this hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeldResolutionAction {
    KeepHeld,
    Abandon,
}

/// Trusted operator request. The adapter authenticates the actor and checks
/// permission for the complete hold; this value is not evidence of either.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeldResolutionRequest {
    pub authority: Deployment,
    pub hold: HoldDetails,
    pub action: HeldResolutionAction,
    pub actor: StableKey,
    pub reason: StableKey,
}

/// Trusted recording port; a fresh decision must compare the entire hold
/// under native locks. Exact replay returns the original audit generation.
pub trait HeldResolutionRecording: TaskCommands {
    fn record_held_resolution(
        &mut self,
        request: &HeldResolutionRequest,
    ) -> Result<i64, Self::Error>;
}

impl HeldResolutionRequest {
    pub fn is_valid(&self) -> bool {
        let hold = &self.hold.summary;
        valid_key(&self.authority.incarnation)
            && self.hold.writes.namespace().as_str() == self.authority.namespace
            && !self.hold.writes.scopes().is_empty()
            && hold.invocation.is_valid()
            && valid_key(&hold.attempt)
            && hold.epoch > 0
            && hold.generation > 0
            && match &hold.reason {
                HoldReason::AcceptedFailure { commit } => valid_key(commit),
                _ => true,
            }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeldResolutionDecision {
    /// Append the audit under the same native locks as the competing resolution.
    Record,
    /// Exact replay acknowledges an existing record, never a fresh decision.
    Retained,
    Stale,
    Conflict,
    Invalid,
}

/// The backend reads these facts under its native resolution locks, for the
/// exact original attempt and hold generation. It validates retained audits
/// before passing them here. An inactive deployment supplies no authority.
pub struct HeldResolutionState<'a> {
    pub active_authority: Option<&'a Deployment>,
    /// None after reconciliation, release or transfer to a replacement.
    pub live_hold: Option<&'a HoldDetails>,
    pub kept: Option<&'a HeldResolutionRequest>,
    pub abandoned: Option<&'a HeldResolutionRequest>,
}

/// Test only the abandon veto, not eligibility. The store supplies both facts
/// from the same coordination namespace. Match the reservation rather than its
/// mutable reason or the operator's historical incarnation.
pub fn blocks_hold_replacement(audit: &HeldResolutionRequest, hold: &HoldSummary) -> bool {
    let original = &audit.hold.summary;
    audit.action == HeldResolutionAction::Abandon
        && original.invocation == hold.invocation
        && original.attempt == hold.attempt
        && original.epoch == hold.epoch
        && original.generation == hold.generation
}

/// Keep-held records the operator's choice without blocking later resolution.
/// Abandon closes future replacement recording and use, including use of a
/// previously recorded eligibility or repeat decision. This veto is scoped
/// to the original hold and survives restore. Reconciliation and separately
/// justified exclusion release remain possible; neither lifts the veto.
/// Backends must enforce the veto in those replacement transactions, not in
/// a prior read. Existing accepted outcomes, keys, and reservations are intact.
pub fn decide_held_resolution(
    request: &HeldResolutionRequest,
    state: &HeldResolutionState<'_>,
) -> HeldResolutionDecision {
    use HeldResolutionDecision::*;
    if !request.is_valid() {
        return Invalid;
    }
    if state.active_authority != Some(&request.authority) {
        return Stale;
    }
    let prior = match request.action {
        HeldResolutionAction::KeepHeld => state.kept,
        HeldResolutionAction::Abandon => state.abandoned,
    };
    if let Some(prior) = prior {
        return if prior == request { Retained } else { Conflict };
    }
    if state.live_hold != Some(&request.hold) {
        return Stale;
    }
    if state.abandoned.is_some() {
        return Conflict;
    }
    Record
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HoldPage {
    pub holds: Vec<HoldSummary>,
    /// Unreleased reservation candidates scanned, including active attempts.
    pub scanned: u32,
    /// Resume strictly after this reservation generation. A full page can be
    /// empty after filtering. Restart from the beginning for a fresh sweep:
    /// this is not a snapshot across calls or a change watermark.
    pub next: Option<i64>,
}

/// A trusted operator adapter must authenticate the actor and verify that
/// the historical execution and delayed requests can no longer affect any
/// pinned scope, and that partial effects were assessed. This request is not
/// itself that evidence and must never be accepted directly from an operator.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoppedAndAssessed {
    /// Current authority, which can differ from the attempt's incarnation.
    pub deployment: Deployment,
    pub hold: HoldDetails,
    pub actor: StableKey,
    /// Secret-free reason code. The evidence contains the detailed assessment.
    pub reason: StableKey,
    /// Digest of the retained adapter assessment, not an opaque credential.
    /// The verifier binds it to the historical destination operation and hold.
    pub evidence: String,
}

impl StoppedAndAssessed {
    pub fn is_valid(&self) -> bool {
        let hold = &self.hold.summary;
        valid_key(&self.deployment.incarnation)
            && self.hold.writes.namespace().as_str() == self.deployment.namespace
            && !self.hold.writes.scopes().is_empty()
            && hold.invocation.is_valid()
            && valid_key(&hold.attempt)
            && hold.epoch == 1
            && hold.generation > 0
            && match &hold.reason {
                HoldReason::AcceptedFailure { commit } => valid_key(commit),
                _ => true,
            }
            && valid_digest(&self.evidence)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HoldReleaseReceipt {
    /// Original reservation generation; remains the identity of the hold.
    pub hold_generation: i64,
    /// Native ordering of this decision, not a destination fence or repeat permit.
    pub release_generation: i64,
}

/// Exact selection by a trusted local deployment operator. This is neither
/// evidence of stop/non-start nor a request to authorize another attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExclusionReleaseSelection {
    pub authority: Deployment,
    pub invocation: InvocationId,
    pub attempt: StableKey,
    pub hold_generation: i64,
    pub actor: StableKey,
    pub reason: StableKey,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExclusionReleaseRecord {
    pub authority: Deployment,
    pub hold: HoldDetails,
    pub receipt: HoldReleaseReceipt,
    pub actor: StableKey,
    pub reason: StableKey,
}

/// One retained stopped-and-assessed decision. This is historical evidence,
/// not current deployment authority, an external proof of stop, or a permit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HoldReleaseRecord {
    /// Deployment identity that accepted the release, not the reader's identity.
    pub authority: Deployment,
    pub hold: HoldDetails,
    pub receipt: HoldReleaseReceipt,
    pub actor: StableKey,
    pub reason: StableKey,
    /// Digest of the assessed evidence; the evidence bytes are not stored here.
    pub evidence: String,
}
