//! Service boundary for deployment-owned operator authentication and reconciliation.
use crate::protected_consumption::{DestinationLookup, DestinationReconciliation};
use flow_model::{
    native_consumption::{
        HeldConsumption, ProtectedConsumptionReconciliation, ReconcileConsumption,
        ReconciledConsumption,
    },
    native_task::{Deployment, InvocationId, TaskCommands, valid_key},
    protected_admission::StableKey,
};

#[cfg(target_os = "linux")]
pub mod inbox_combined;
#[cfg(target_os = "linux")]
pub mod unix_combined;
#[cfg(target_os = "linux")]
pub mod unix_eligibility;
#[cfg(target_os = "linux")]
pub mod unix_held_resolution;
#[cfg(target_os = "linux")]
pub mod unix_inbox;
#[cfg(target_os = "linux")]
pub mod unix_inbox_stop;
#[cfg(target_os = "linux")]
pub mod unix_once;
#[cfg(target_os = "linux")]
pub mod unix_peer;
#[cfg(target_os = "linux")]
pub mod unix_repeat;
#[cfg(target_os = "linux")]
pub mod unix_seal;
#[cfg(target_os = "linux")]
mod unix_wire;

/// The only values an operator transport needs to accept. This is not proof,
/// and carries neither the actor nor a destination address or credentials.
#[derive(Clone)]
pub struct ReconcileHeldSelection {
    pub deployment: Deployment,
    pub invocation: InvocationId,
    pub attempt: StableKey,
    pub hold_generation: i64,
    pub reason: StableKey,
    pub commit: StableKey,
}

/// Deployment-owned session authentication and authorization, never supplied
/// by an operator payload. The implementation binds the actor to the current
/// transport principal, not to a caller-selected name or role.
pub trait OperatorAccess {
    fn authenticated_actor(&mut self) -> Option<StableKey>;
    fn permits_inspection(
        &mut self,
        actor: &StableKey,
        deployment: &Deployment,
        invocation: &InvocationId,
    ) -> bool;
    fn permits_reconciliation(
        &mut self,
        actor: &StableKey,
        selection: &ReconcileHeldSelection,
        held: &HeldConsumption,
    ) -> bool;
}

/// Sanitized failures at the service boundary. Do not relay database or
/// destination diagnostics to the untrusted caller.
#[derive(Debug, PartialEq, Eq)]
pub enum OperatorRecoveryError {
    Denied,
    InvalidSelection,
    StaleSelection,
    UnresolvedDestination,
    StoreRejected,
}

/// Resolve only the selected retained hold. The service supplies the access
/// implementation and a read-only adapter configured for the pinned destination.
/// The store rechecks authority and the complete hold in its write transaction.
/// After an ambiguous response, use authorized passive history; this entry
/// point does not reconstruct a mutation from a completed decision.
pub fn reconcile_selected<S>(
    store: &mut S,
    access: &mut impl OperatorAccess,
    destination: &mut (impl DestinationLookup + DestinationReconciliation),
    selection: ReconcileHeldSelection,
) -> Result<ReconciledConsumption, OperatorRecoveryError>
where
    S: ProtectedConsumptionReconciliation + TaskCommands,
{
    use OperatorRecoveryError::*;
    let actor = access.authenticated_actor().ok_or(Denied)?;
    if !selection.invocation.is_valid()
        || selection.hold_generation <= 0
        || !valid_key(&selection.deployment.namespace)
        || !valid_key(&selection.deployment.incarnation)
    {
        return Err(InvalidSelection);
    }
    if !access.permits_inspection(&actor, &selection.deployment, &selection.invocation) {
        return Err(Denied);
    }
    if store.deployment() != &selection.deployment {
        return Err(StaleSelection);
    }
    let held = store
        .inspect_held_consumption(&selection.invocation)
        .map_err(|_| StoreRejected)?
        .ok_or(StaleSelection)?;
    if held.hold.summary.invocation != selection.invocation
        || held.hold.summary.attempt != selection.attempt.as_str()
        || held.hold.summary.generation != selection.hold_generation
    {
        return Err(StaleSelection);
    }
    if !access.permits_reconciliation(&actor, &selection, &held) {
        return Err(Denied);
    }
    store
        .check_reconciliation_authority()
        .map_err(|_| StaleSelection)?;

    let confirmation = destination
        .lookup_original(&held.intent, &held.hold.writes)
        .filter(|candidate| held.intent.matches_confirmation(candidate))
        .ok_or(UnresolvedDestination)?;
    let request = ReconcileConsumption {
        authority: selection.deployment,
        held,
        actor,
        reason: selection.reason,
        commit: selection.commit,
        confirmation,
    };
    if !request.is_valid() {
        return Err(UnresolvedDestination);
    }
    // The native API can return an exact concurrent replay without calling
    // its verifier. Enforce finality before entering that replay boundary.
    destination
        .verify_final_outcome(&request)
        .map_err(|_| UnresolvedDestination)?;
    store
        .reconcile_consumption(&request, |candidate| candidate == &request)
        .map_err(|_| StoreRejected)
}
