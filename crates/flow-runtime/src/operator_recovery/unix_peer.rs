//! Linux session binding for a deployment-owned Unix socket listener.
use super::{
    Deployment, HeldConsumption, InvocationId, OperatorAccess, ReconcileHeldSelection, StableKey,
};
use flow_model::protected_admission::WriteSet;
use std::os::unix::net::UnixStream;

/// One exact policy grant from deployment configuration, not from the wire.
pub struct PeerReconciliationGrant {
    pub uid: u32,
    pub actor: StableKey,
    pub deployment: Deployment,
    pub invocation: InvocationId,
    pub writes: WriteSet,
    /// Digest of the pinned consumption scope, including target incarnation.
    pub destination_scope: String,
    pub reason: StableKey,
}

/// Authorizes a single accepted transport session, not an independently
/// supplied UID. The server binds this to the same stream it reads requests
/// from; use a restricted listener and do not let clients pass session FDs.
pub struct UnixPeerAccess<'session> {
    _stream: &'session UnixStream,
    grant: &'session PeerReconciliationGrant,
}

impl<'session> UnixPeerAccess<'session> {
    /// Capture kernel peer credentials from the accepted connection. No
    /// username, environment variable or request can substitute for the UID.
    pub fn authenticate(
        stream: &'session UnixStream,
        grant: &'session PeerReconciliationGrant,
    ) -> Option<Self> {
        use flow_model::native_task::{valid_digest, valid_key};
        if !grant.invocation.is_valid()
            || !valid_key(&grant.deployment.incarnation)
            || grant.writes.namespace().as_str() != grant.deployment.namespace
            || grant.writes.scopes().is_empty()
            || !valid_digest(&grant.destination_scope)
            || rustix::net::sockopt::socket_peercred(stream)
                .ok()?
                .uid
                .as_raw()
                != grant.uid
        {
            return None;
        }
        Some(Self {
            _stream: stream,
            grant,
        })
    }
}

impl OperatorAccess for UnixPeerAccess<'_> {
    fn authenticated_actor(&mut self) -> Option<StableKey> {
        Some(self.grant.actor.clone())
    }

    fn permits_inspection(
        &mut self,
        actor: &StableKey,
        deployment: &Deployment,
        invocation: &InvocationId,
    ) -> bool {
        actor == &self.grant.actor
            && deployment == &self.grant.deployment
            && invocation == &self.grant.invocation
    }

    fn permits_reconciliation(
        &mut self,
        actor: &StableKey,
        selection: &ReconcileHeldSelection,
        held: &HeldConsumption,
    ) -> bool {
        self.permits_inspection(actor, &selection.deployment, &selection.invocation)
            && held.hold.summary.invocation == self.grant.invocation
            && held.hold.writes == self.grant.writes
            && held.intent.scope_digest() == self.grant.destination_scope
            && selection.reason == self.grant.reason
    }
}
