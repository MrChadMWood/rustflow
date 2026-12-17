//! Shared state machine for a protected route with a separate dispatch gate.
//!
//! These are transition rules, not proof objects. A backend must install the
//! initial gate atomically with the exact admission, then serialize commands
//! on that admission. Only a fresh authorization whose commit is acknowledged
//! to the worker can permit dispatch. A replay, inspection, or restored gate
//! never does. A route that doesn't enforce the gate cannot use this evidence.

use crate::{
    native_hold::{HoldDetails, HoldReason},
    native_task::{Deployment, InvocationId, Rejection, TaskCommands, valid_key},
    protected_admission::StableKey,
};

/// A trusted operator command, not client-supplied proof of non-start.
pub struct SealDispatchGate {
    pub authority: Deployment,
    pub hold: HoldDetails,
    pub actor: StableKey,
    pub reason: StableKey,
}

/// Trusted service port. The mutation must recheck active authority and the
/// entire hold even if the caller has just inspected it.
pub trait DispatchGateSealing: TaskCommands {
    fn inspect_hold_for_seal(&self, id: &InvocationId) -> Result<Option<HoldDetails>, Self::Error>;

    /// `Sealed` for a fresh seal and `Retained` for exact retained replay.
    /// Neither grants permission to dispatch or changes the held reservation.
    /// `Refused` is definite: the command decided it before writing anything
    /// and rolled back. An error is uncertain and calls for a history read.
    fn seal_dispatch_without_authorization(
        &mut self,
        request: &SealDispatchGate,
    ) -> Result<SealDecision, Self::Error>;
}

/// Outcome of a trusted seal command that reached a native decision.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SealDecision {
    Sealed,
    Retained,
    /// Nothing was written; no seal exists for this request.
    Refused(SealRefusal),
}

/// Why a seal was definitively refused before any write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SealRefusal {
    /// The attempt's gate was authorized: a worker may have received dispatch
    /// authority, so non-start cannot be proven. Use reconciliation or a
    /// held-resolution decision instead.
    GateAuthorized,
    /// The exact hold or authority no longer matches the request.
    Stale,
    /// The route, plan, retained decision or deployment state refuses this
    /// seal (for example a once-only or ungated route, a different retained
    /// seal, or an inactive deployment).
    NotSealable,
}

impl SealRefusal {
    /// Classify a domain rejection a backend returned before any write.
    pub const fn from_rejection(rejection: Rejection) -> Self {
        match rejection {
            Rejection::Stale => Self::Stale,
            Rejection::Invalid | Rejection::Conflict | Rejection::Inactive => Self::NotSealable,
        }
    }
}

/// Passive history, not a grant, release, or permit for another attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DispatchGateSealRecord {
    pub authority: Deployment,
    pub original: HoldDetails,
    pub actor: StableKey,
    pub reason: StableKey,
}

pub fn seal_hold_reason_label(reason: &HoldReason) -> Option<&'static str> {
    match reason {
        HoldReason::PriorDispatchUnresolved => Some("prior_dispatch_unresolved"),
        HoldReason::CancelledAfterAdmission => Some("cancelled_after_admission"),
        HoldReason::AcceptedFailure { .. } => None,
    }
}

/// Decode the original reason against the current held lifecycle. Native
/// cancellation may change unresolved to cancelled, not the reverse.
pub fn retained_seal_hold_reason(label: &str, current: &HoldReason) -> Option<HoldReason> {
    match (label, current) {
        (
            "prior_dispatch_unresolved",
            HoldReason::PriorDispatchUnresolved | HoldReason::CancelledAfterAdmission,
        ) => Some(HoldReason::PriorDispatchUnresolved),
        ("cancelled_after_admission", HoldReason::CancelledAfterAdmission) => {
            Some(HoldReason::CancelledAfterAdmission)
        }
        _ => None,
    }
}

impl SealDispatchGate {
    pub fn is_valid(&self) -> bool {
        let hold = &self.hold.summary;
        valid_key(&self.authority.incarnation)
            && self.authority.namespace == self.hold.writes.namespace().as_str()
            && !self.hold.writes.scopes().is_empty()
            && hold.invocation.is_valid()
            && valid_key(&hold.attempt)
            && hold.epoch > 0
            && hold.generation > 0
            && !matches!(hold.reason, HoldReason::AcceptedFailure { .. })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DispatchGate {
    /// Explicitly reserved under a gated route; not dispatch authority.
    Reserved,
    /// A worker may have received authority. Not proof that dispatch happened.
    Authorized,
    /// No authorization was issued, and this attempt cannot obtain one later.
    SealedWithoutAuthorization,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GateCommand {
    Authorize,
    SealWithoutAuthorization,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GateDecision {
    /// The backend must durably compare-and-set from `Reserved` before
    /// reporting a fresh decision. A lost commit response conveys no grant.
    Advance(DispatchGate),
    /// Exact same decision was already made. This is history, not a grant.
    Retained,
    /// No tracked gate or a different terminal decision already won.
    Refused,
}

impl DispatchGate {
    /// Stable storage labels; missing data is not equivalent to `Reserved`.
    pub const fn label(self) -> &'static str {
        match self {
            Self::Reserved => "reserved",
            Self::Authorized => "authorized",
            Self::SealedWithoutAuthorization => "sealed_without_authorization",
        }
    }

    pub fn parse(label: &str) -> Result<Self, crate::Error> {
        match label {
            "reserved" => Ok(Self::Reserved),
            "authorized" => Ok(Self::Authorized),
            "sealed_without_authorization" => Ok(Self::SealedWithoutAuthorization),
            _ => Err(crate::Error("INVALID_DISPATCH_GATE")),
        }
    }
}

/// Evaluate after checking the exact attempt, immutable route and native
/// authority. Authorization additionally needs a live fence, and sealing needs
/// the exact unresolved hold and an authorized, audited operator decision.
/// Neither decision itself releases repeat keys or changes invocation state.
pub const fn decide(current: Option<DispatchGate>, command: GateCommand) -> GateDecision {
    use DispatchGate::*;
    use GateCommand as Command;
    use GateDecision::*;
    match (current, command) {
        (Some(Reserved), Command::Authorize) => Advance(Authorized),
        (Some(Reserved), Command::SealWithoutAuthorization) => Advance(SealedWithoutAuthorization),
        (Some(Authorized), Command::Authorize)
        | (Some(SealedWithoutAuthorization), Command::SealWithoutAuthorization) => Retained,
        _ => Refused,
    }
}
