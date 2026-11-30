//! Durable unresolved write exclusion and an exclusion-only resolution request.

use crate::{
    native_task::{Deployment, InvocationId, valid_digest, valid_key},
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
