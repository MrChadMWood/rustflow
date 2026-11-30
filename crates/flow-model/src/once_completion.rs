//! Structural binding for accepting a held gated write-once result, not proof
//! of execution or finality and not a native transition.
use crate::{
    Error,
    native_dispatch_gate::DispatchGate,
    native_hold::{HoldDetails, HoldReason},
    native_task::{
        Completion, Deployment, Fence, Invocation, LossPolicy, OutcomeStatus, TRIGGER_RUN_PREFIX,
        valid_digest, valid_key,
    },
    once_admission::{OnceAdmission, OnceTarget},
    protected_admission::StableKey,
};

const INVALID: Error = Error("INVALID_ONCE_COMPLETION_RECONCILIATION");

/// A proposal to accept the original prepared result without rerunning it.
/// The original prepared completion is not rewritten under the operator's
/// deployment or assigned a new attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReconcileOnceCompletion {
    pub authority: Deployment,
    pub hold: HoldDetails,
    pub invocation: Invocation,
    pub completion: Completion,
    pub actor: StableKey,
    pub reason: StableKey,
    /// Identifies independent evidence that the effects across the complete
    /// held write set are final. A syntactically valid digest proves nothing.
    pub finality_digest: String,
}

/// Trusted native observations for the fresh path. The backend additionally
/// arbitrates existing acceptances, releases and transferred reservations.
pub struct OnceCompletionState<'a> {
    pub authority: &'a Deployment,
    pub live_hold: &'a HoldDetails,
    pub original_invocation: &'a Invocation,
    pub original_fence: &'a Fence,
    pub dispatch_gate: DispatchGate,
    /// Positive proof of ordinary gated write-once routing for the original
    /// attempt; a combined or recovery replacement attempt is not eligible.
    pub original_gated_once: bool,
    pub owned_guards: &'a [OnceTarget],
}

impl ReconcileOnceCompletion {
    /// This is a structural check only. A fresh decision must authenticate the
    /// actor, verify independently attributable original output and finality,
    /// and recheck native state atomically before accepting or releasing.
    pub fn validate(&self, state: &OnceCompletionState<'_>) -> Result<(), Error> {
        let hold = &self.hold.summary;
        let fence = &self.completion.fence;
        if &self.authority != state.authority
            || self.authority.namespace != self.hold.writes.namespace().as_str()
            || !valid_key(&self.authority.incarnation)
            || &self.hold != state.live_hold
            || !matches!(
                hold.reason,
                HoldReason::PriorDispatchUnresolved | HoldReason::CancelledAfterAdmission
            )
            || hold.generation <= 0
            || hold.epoch != 1
            || &self.invocation != state.original_invocation
            || !self.invocation.is_valid()
            || self.invocation.loss_policy != LossPolicy::Hold
            || self.invocation.id != hold.invocation
            || self.invocation.id.run.starts_with(TRIGGER_RUN_PREFIX)
            || fence != state.original_fence
            || !valid_key(&fence.deployment.incarnation)
            || !valid_key(&fence.worker_incarnation)
            || !valid_key(&fence.attempt)
            || fence.deployment.namespace != self.authority.namespace
            || fence.invocation != hold.invocation
            || fence.attempt != hold.attempt
            || fence.epoch != hold.epoch
            || !state.original_gated_once
            || state.dispatch_gate != DispatchGate::Authorized
            || self.completion.status != OutcomeStatus::Succeeded
            || !valid_key(&self.completion.commit)
            || !valid_digest(&self.completion.outcome)
            || !valid_digest(&self.finality_digest)
        {
            return Err(INVALID);
        }
        let admission = OnceAdmission::for_writes(&self.hold.writes).map_err(|_| INVALID)?;
        if admission.targets() != state.owned_guards {
            return Err(INVALID);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        identity::blob_digest,
        native_hold::HoldSummary,
        native_task::InvocationId,
        protected_admission::{WriteScope, WriteSet},
    };

    #[test]
    fn original_fence_survives_activation_but_only_exact_authorized_evidence_matches() {
        let key = |key: &str| StableKey::new(key).unwrap();
        let writes = WriteSet::new(
            key("space"),
            &[
                WriteScope::Asset {
                    asset: key("counts"),
                    partition: None,
                },
                WriteScope::Asset {
                    asset: key("orders"),
                    partition: Some(key("day")),
                },
                WriteScope::Resource(key("warehouse")),
            ],
        )
        .unwrap();
        let admission = OnceAdmission::for_writes(&writes).unwrap();
        let id = InvocationId {
            run: "run".into(),
            revision: "rev".into(),
            task: "load".into(),
        };
        let request = ReconcileOnceCompletion {
            authority: Deployment {
                namespace: "space".into(),
                incarnation: "active".into(),
            },
            hold: HoldDetails {
                summary: HoldSummary {
                    invocation: id.clone(),
                    attempt: "attempt".into(),
                    epoch: 1,
                    generation: 3,
                    reason: HoldReason::PriorDispatchUnresolved,
                },
                writes,
            },
            invocation: Invocation {
                id: id.clone(),
                definition: blob_digest(b"definition"),
                inputs: blob_digest(b"inputs"),
                output_contract: blob_digest(b"output"),
                loss_policy: LossPolicy::Hold,
            },
            completion: Completion {
                fence: Fence {
                    deployment: Deployment {
                        namespace: "space".into(),
                        incarnation: "original".into(),
                    },
                    invocation: id,
                    worker_incarnation: "worker".into(),
                    attempt: "attempt".into(),
                    epoch: 1,
                },
                commit: "original-commit".into(),
                status: OutcomeStatus::Succeeded,
                outcome: blob_digest(b"false"),
            },
            actor: key("operator"),
            reason: key("reviewed"),
            finality_digest: blob_digest(b"independent evidence label"),
        };
        let state = OnceCompletionState {
            authority: &request.authority,
            live_hold: &request.hold,
            original_invocation: &request.invocation,
            original_fence: &request.completion.fence,
            dispatch_gate: DispatchGate::Authorized,
            original_gated_once: true,
            owned_guards: admission.targets(),
        };
        assert_eq!(request.validate(&state), Ok(()));
        for state in [
            OnceCompletionState {
                dispatch_gate: DispatchGate::Reserved,
                ..state
            },
            OnceCompletionState {
                original_gated_once: false,
                ..state
            },
            OnceCompletionState {
                owned_guards: &admission.targets()[..1],
                ..state
            },
        ] {
            assert!(request.validate(&state).is_err());
        }
        let mut changed = request.clone();
        changed.completion.fence.deployment = request.authority.clone();
        assert!(changed.validate(&state).is_err());
        changed = request.clone();
        changed.invocation.inputs = blob_digest(b"changed inputs");
        assert!(changed.validate(&state).is_err());
        changed = request.clone();
        changed.hold.summary.generation += 1;
        assert!(changed.validate(&state).is_err());
        changed = request.clone();
        changed.completion.status = OutcomeStatus::Failed;
        assert!(changed.validate(&state).is_err());
    }
}
