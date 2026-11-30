//! Trusted Linux peer authorization for exact SQLite combined reconciliation.
use flow_model::{
    Error,
    combined_reconciliation::ReconcileCombinedConsumption,
    native_consumption::ReconciledConsumption,
    native_task::{Deployment, InvocationId, valid_key},
    protected_admission::StableKey,
};
use flow_store::{native_artifacts::LocalArtifacts, native_task::SqliteTaskStore};
use std::{os::unix::net::UnixStream, time::Instant};

pub mod wire;

/// Select the exact original hold without supplying evidence or authority.
pub struct CombinedReconciliationSelection {
    pub deployment: Deployment,
    pub invocation: InvocationId,
    pub attempt: StableKey,
    pub hold_generation: i64,
}

/// Deployment-owned policy binding one kernel UID to the complete decision,
/// including the actor, exact scopes and evidence. Never build it from a request.
pub struct PeerCombinedReconciliationGrant {
    pub uid: u32,
    pub decision: ReconcileCombinedConsumption,
}

/// Independently verify destination finality (including no late effects) and
/// original output provenance for this exact decision. The implementation
/// must be read-only and deployment-provisioned. A receipt, the supplied
/// digest, or artifact availability alone is not sufficient evidence.
pub trait CombinedReconciliationVerifier {
    fn verify_original(&mut self, request: &ReconcileCombinedConsumption) -> Result<(), Error>;
}

#[derive(Debug, PartialEq, Eq)]
pub enum CombinedOperatorError {
    Denied,
    /// Consult passive history; this does not establish non-commit.
    DecisionUnconfirmed,
}

/// The selection must arrive on this accepted stream. Authenticate every
/// call before entering native arbitration, including exact replay. The store
/// verifies local artifact bytes, calls the independent verifier only on the
/// fresh path, and rechecks the full hold and evidence under its write lock.
/// This adapter does not listen, dispatch, or retry.
#[allow(clippy::too_many_arguments)]
pub fn reconcile_selected(
    stream: &UnixStream,
    grant: &PeerCombinedReconciliationGrant,
    store: &mut SqliteTaskStore,
    selection: &CombinedReconciliationSelection,
    verifier: &mut impl CombinedReconciliationVerifier,
    artifacts: &LocalArtifacts,
    byte_limit: u64,
    deadline: Instant,
) -> Result<ReconciledConsumption, CombinedOperatorError> {
    let decision = &grant.decision;
    let hold = &decision.hold.summary;
    if !rustix::net::sockopt::socket_peercred(stream)
        .is_ok_and(|peer| peer.uid.as_raw() == grant.uid)
        || selection.deployment != decision.authority
        || !valid_key(&decision.authority.incarnation)
        || decision.hold.writes.namespace().as_str() != decision.authority.namespace
        || !selection.invocation.is_valid()
        || selection.invocation != hold.invocation
        || selection.attempt.as_str() != hold.attempt
        || hold.epoch != 1
        || selection.hold_generation <= 0
        || selection.hold_generation != hold.generation
    {
        return Err(CombinedOperatorError::Denied);
    }
    store
        .reconcile_combined_consumption(
            decision,
            |candidate| verifier.verify_original(candidate).is_ok(),
            artifacts,
            byte_limit,
            deadline,
        )
        .map_err(|_| CombinedOperatorError::DecisionUnconfirmed)
}
