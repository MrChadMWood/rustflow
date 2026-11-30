//! Exact, audit-only binding for a write-once recovery exception.
//! No store transition, proof of non-start, or dispatch authority lives here.

use crate::{
    Error,
    native_dispatch_gate::{
        DispatchGate, DispatchGateSealRecord, retained_seal_hold_reason, seal_hold_reason_label,
    },
    native_hold::HoldDetails,
    native_repeat::RepeatRisk,
    native_task::{
        Deployment, Invocation, InvocationId, LossPolicy, TRIGGER_RUN_PREFIX, valid_key,
    },
    once_admission::{OnceAdmission, OnceTarget},
    protected_admission::{StableKey, WriteSet},
};

const INVALID: Error = Error("INVALID_ONCE_RECOVERY");

/// Trusted audit-only port. Recording must recheck the full decision under
/// native arbitration; inspection is not a substitute for that check.
pub trait OnceRecoveryRecording: crate::native_task::TaskCommands {
    fn inspect_hold_for_once_recovery(
        &self,
        id: &InvocationId,
    ) -> Result<Option<HoldDetails>, Self::Error>;
    fn record_once_recovery(&mut self, decision: &OnceRecoveryRequest)
    -> Result<bool, Self::Error>;
}

/// Trusted command port. Return a reservation only after a fresh committed
/// use, and `true` only for a freshly committed authorization. An ambiguous
/// response must not be recovered into dispatch authority by replay.
pub trait OnceReplacementCommands: crate::native_task::TaskCommands {
    fn reserve_once_recovery(
        &mut self,
        decision: &OnceRecoveryRequest,
        worker: &str,
        lease_ms: u32,
    ) -> Result<Option<crate::native_task::Fence>, Self::Error>;

    fn authorize_gated_dispatch(
        &mut self,
        fence: &crate::native_task::Fence,
    ) -> Result<bool, Self::Error>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OnceRecoveryAction {
    /// Bind the exact independently retained native seal, not a caller assertion.
    NonStart {
        seal: Box<DispatchGateSealRecord>,
    },
    DeliberateRepeat {
        risk: RepeatRisk,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OnceRecoveryRequest {
    pub authority: Deployment,
    pub original: HoldDetails,
    pub replacement: InvocationId,
    pub actor: StableKey,
    pub reason: StableKey,
    pub action: OnceRecoveryAction,
}

/// Positive route evidence from storage. An absent or unreadable gate is not
/// enough to classify an attempt as either ungated or sealed.
#[derive(Clone, Copy)]
pub enum OnceDispatch<'a> {
    Unknown,
    Ungated,
    Gated(DispatchGate),
    Sealed(&'a DispatchGateSealRecord),
}

/// Projections read under native arbitration, not a worker's assertions.
pub struct OnceRecoveryState<'a> {
    pub active_authority: &'a Deployment,
    pub original_authority: &'a Deployment,
    /// Absent after resolution, release, or transfer.
    pub live_hold: Option<&'a HoldDetails>,
    pub original: &'a Invocation,
    pub replacement: &'a Invocation,
    /// Present only for an explicitly gated once replacement route.
    pub replacement_writes: Option<&'a WriteSet>,
    pub original_dispatch: OnceDispatch<'a>,
    /// All guards owned by the original attempt, in canonical OnceTarget order.
    /// The backend must separately check for other overlapping guards.
    pub owned_guards: &'a [OnceTarget],
    pub other_guard_overlap: bool,
    pub replacement_ready_unclaimed: bool,
    pub original_is_replacement: bool,
    pub abandoned: bool,
}

/// Validate a fresh audit's exact binding. The backend still arbitrates
/// competing decisions and must authenticate the actor and risk acceptance.
pub fn validate_once_recovery(
    request: &OnceRecoveryRequest,
    state: &OnceRecoveryState<'_>,
) -> Result<(), Error> {
    let hold = &request.original.summary;
    let namespace = request.original.writes.namespace().as_str();
    let original = state.original;
    let replacement = state.replacement;
    if state.active_authority != &request.authority
        || request.authority.namespace != namespace
        || state.original_authority.namespace != namespace
        || !valid_key(&request.authority.incarnation)
        || !valid_key(&state.original_authority.incarnation)
        || state.live_hold != Some(&request.original)
        || state.abandoned
        || state.original_is_replacement
        || state.other_guard_overlap
        || !state.replacement_ready_unclaimed
        || !valid_key(&hold.attempt)
        || hold.epoch != 1
        || hold.generation <= 0
        || matches!(&hold.reason, crate::native_hold::HoldReason::AcceptedFailure { commit } if !valid_key(commit))
        || original.id != hold.invocation
        || replacement.id != request.replacement
        || original.id == replacement.id
        || replacement.id.run.starts_with(TRIGGER_RUN_PREFIX)
        || !original.is_valid()
        || !replacement.is_valid()
        || original.loss_policy != LossPolicy::Hold
        || replacement.loss_policy != LossPolicy::Hold
        || original.definition != replacement.definition
        || original.inputs != replacement.inputs
        || original.output_contract != replacement.output_contract
        || state.replacement_writes != Some(&request.original.writes)
        || OnceAdmission::for_writes(&request.original.writes)
            .map_err(|_| INVALID)?
            .targets()
            != state.owned_guards
    {
        return Err(INVALID);
    }
    match (&request.action, state.original_dispatch) {
        (OnceRecoveryAction::NonStart { seal }, OnceDispatch::Sealed(retained))
            if seal.as_ref() == retained
                && retained.authority.namespace == namespace
                && valid_key(&retained.authority.incarnation)
                && retained.original.writes == request.original.writes
                && retained.original.summary.invocation == hold.invocation
                && retained.original.summary.attempt == hold.attempt
                && retained.original.summary.epoch == hold.epoch
                && retained.original.summary.generation == hold.generation
                && seal_hold_reason_label(&retained.original.summary.reason)
                    .and_then(|label| retained_seal_hold_reason(label, &hold.reason))
                    .is_some() =>
        {
            Ok(())
        }
        (
            OnceRecoveryAction::DeliberateRepeat { .. },
            OnceDispatch::Ungated | OnceDispatch::Gated(DispatchGate::Authorized),
        ) if state.original_authority == &request.authority => Ok(()),
        _ => Err(INVALID),
    }
}

/// An unused exact audit is necessary but not sufficient for reservation.
/// Under native locks, atomically record the use and transfer only exclusion;
/// retain original guard ownership, and require a fresh acknowledged gate
/// grant for the replacement. No exception applies to other guard owners.
pub fn validate_once_recovery_use(
    request: &OnceRecoveryRequest,
    retained: &OnceRecoveryRequest,
    used: bool,
    state: &OnceRecoveryState<'_>,
) -> Result<(), Error> {
    if used || request != retained {
        return Err(INVALID);
    }
    validate_once_recovery(request, state)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        identity::blob_digest,
        native_hold::{HoldReason, HoldSummary},
        protected_admission::WriteScope,
    };

    fn key(s: &str) -> StableKey {
        StableKey::new(s).unwrap()
    }

    fn exercise(non_start: bool) {
        let authority = Deployment {
            namespace: "space".into(),
            incarnation: "live".into(),
        };
        let historical = Deployment {
            namespace: "space".into(),
            incarnation: "old".into(),
        };
        let original = Invocation {
            id: InvocationId {
                run: "run".into(),
                revision: "rev".into(),
                task: "write".into(),
            },
            definition: blob_digest(b"def"),
            inputs: blob_digest(b"inputs"),
            output_contract: blob_digest(b"output"),
            loss_policy: LossPolicy::Hold,
        };
        let mut replacement = original.clone();
        replacement.id.run = "new-run".into();
        let writes = WriteSet::new(
            key("space"),
            &[
                WriteScope::Asset {
                    asset: key("orders"),
                    partition: Some(key("day-1")),
                },
                WriteScope::Asset {
                    asset: key("totals"),
                    partition: None,
                },
                WriteScope::Resource(key("warehouse")),
            ],
        )
        .unwrap();
        let hold = HoldDetails {
            summary: HoldSummary {
                invocation: original.id.clone(),
                attempt: "attempt".into(),
                epoch: 1,
                generation: 4,
                reason: HoldReason::CancelledAfterAdmission,
            },
            writes: writes.clone(),
        };
        let mut seal = DispatchGateSealRecord {
            authority: historical.clone(),
            original: hold.clone(),
            actor: key("sealer"),
            reason: key("never-granted"),
        };
        seal.original.summary.reason = HoldReason::PriorDispatchUnresolved;
        let mut request = OnceRecoveryRequest {
            authority: authority.clone(),
            original: hold.clone(),
            replacement: replacement.id.clone(),
            actor: key("operator"),
            reason: key("reviewed"),
            action: if non_start {
                OnceRecoveryAction::NonStart {
                    seal: Box::new(seal.clone()),
                }
            } else {
                OnceRecoveryAction::DeliberateRepeat {
                    risk: RepeatRisk::AcceptPossibleOverlapAndDuplicateEffects,
                }
            },
        };
        let targets = OnceAdmission::for_writes(&writes).unwrap();
        let mut state = OnceRecoveryState {
            active_authority: &authority,
            original_authority: if non_start { &historical } else { &authority },
            live_hold: Some(&hold),
            original: &original,
            replacement: &replacement,
            replacement_writes: Some(&writes),
            original_dispatch: if non_start {
                OnceDispatch::Sealed(&seal)
            } else {
                OnceDispatch::Ungated
            },
            owned_guards: targets.targets(),
            other_guard_overlap: false,
            replacement_ready_unclaimed: true,
            original_is_replacement: false,
            abandoned: false,
        };
        assert_eq!(validate_once_recovery(&request, &state), Ok(()));
        assert_eq!(
            validate_once_recovery_use(&request, &request, false, &state),
            Ok(())
        );
        assert_eq!(
            validate_once_recovery_use(&request, &request, true, &state),
            Err(INVALID)
        );
        let mut altered_audit = request.clone();
        altered_audit.reason = key("changed");
        assert_eq!(
            validate_once_recovery_use(&request, &altered_audit, false, &state),
            Err(INVALID)
        );
        let changed = OnceDispatch::Gated(DispatchGate::Reserved);
        let original_dispatch = state.original_dispatch;
        for unavailable in [
            OnceDispatch::Unknown,
            changed,
            OnceDispatch::Gated(DispatchGate::SealedWithoutAuthorization),
        ] {
            state.original_dispatch = unavailable;
            assert_eq!(validate_once_recovery(&request, &state), Err(INVALID));
        }
        state.original_dispatch = if non_start {
            OnceDispatch::Ungated
        } else {
            OnceDispatch::Sealed(&seal)
        };
        assert_eq!(validate_once_recovery(&request, &state), Err(INVALID));
        state.original_dispatch = original_dispatch;
        if let OnceRecoveryAction::NonStart { seal } = &mut request.action {
            seal.original.summary.generation += 1;
            assert_eq!(validate_once_recovery(&request, &state), Err(INVALID));
            // Restore the independently read seal for remaining checks.
            let OnceDispatch::Sealed(retained) = original_dispatch else {
                unreachable!()
            };
            request.action = OnceRecoveryAction::NonStart {
                seal: Box::new(retained.clone()),
            };
        } else {
            state.original_dispatch = OnceDispatch::Gated(DispatchGate::Authorized);
            assert_eq!(validate_once_recovery(&request, &state), Ok(()));
            state.original_authority = &historical;
            assert_eq!(validate_once_recovery(&request, &state), Err(INVALID));
            state.original_authority = &authority;
        }
        state.live_hold = None;
        assert_eq!(validate_once_recovery(&request, &state), Err(INVALID));
        state.live_hold = Some(&hold);
        state.owned_guards = &targets.targets()[..1];
        assert_eq!(validate_once_recovery(&request, &state), Err(INVALID));
        state.owned_guards = targets.targets();
        state.other_guard_overlap = true;
        assert_eq!(validate_once_recovery(&request, &state), Err(INVALID));
        state.other_guard_overlap = false;
        state.abandoned = true;
        assert_eq!(validate_once_recovery(&request, &state), Err(INVALID));
        state.abandoned = false;
        state.original_is_replacement = true;
        assert_eq!(validate_once_recovery(&request, &state), Err(INVALID));
        state.original_is_replacement = false;
        let narrowed = WriteSet::new(key("space"), &[writes.scopes()[0].clone()]).unwrap();
        state.replacement_writes = Some(&narrowed);
        assert_eq!(validate_once_recovery(&request, &state), Err(INVALID));
        state.replacement_writes = Some(&writes);
        let mut edited = replacement.clone();
        edited.inputs = blob_digest(b"later inputs");
        state.replacement = &edited;
        assert_eq!(validate_once_recovery(&request, &state), Err(INVALID));
    }

    #[test]
    fn non_start_requires_matching_native_seal_and_complete_live_binding() {
        exercise(true);
    }

    #[test]
    fn deliberate_repeat_requires_known_possible_execution_and_full_live_binding() {
        exercise(false);
    }
}
