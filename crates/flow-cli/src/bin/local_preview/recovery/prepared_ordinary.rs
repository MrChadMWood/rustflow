//! Recovery evidence for one ordinary shared return. Not acceptance authority.

#[cfg(any(test, feature = "operator-shared-worker"))]
use flow_model::result_bundle::{ProposedOutcome, ReturnValue};
use flow_model::{
    Error,
    artifact_ref::ArtifactRef,
    identity,
    native_task::{Deployment, Receipt, valid_key},
};
#[cfg(test)]
use flow_model::{json, native_task::Completion, result_bundle::ResultBundle};
use flow_store::native_artifacts::LocalArtifacts;
use flow_store_postgres::{Error as PostgresError, owned_control::Acceptance};
#[cfg(test)]
use serde_json::json as object;
use std::time::Instant;

#[path = "prepared_ordinary/record.rs"]
mod record;
pub(in crate::runner) use record::PreparedOrdinary;
use record::{INVALID, WIRE};

#[path = "prepared_ordinary/inventory.rs"]
pub(in crate::runner) mod inventory;

impl PreparedOrdinary {
    /// Durably install only envelope metadata. The caller must separately
    /// retain the returned pin in trusted operation inventory *before* asking
    /// native acceptance to decide; installation alone is not that inventory.
    pub(in crate::runner) fn retain(
        &self,
        cas: &LocalArtifacts,
        until: Instant,
    ) -> Result<ArtifactRef, Error> {
        let bytes = self.canonical_bytes()?;
        let pin = ArtifactRef::local(
            self.bundle.workspace(),
            &identity::blob_digest(&bytes),
            bytes.len() as u64,
        )?;
        cas.restore_exact(&pin, &bytes, WIRE.bytes as u64, until)?;
        Ok(pin)
    }

    /// `pin` must come from trusted inventory for the original deployment and
    /// commit; a digest authenticates bytes only relative to that trusted pin.
    /// `None` means the pinned bytes are unavailable, not that SQL rolled back.
    /// Corruption, identity mismatch and other read failures are errors.
    pub(in crate::runner) fn reopen(
        cas: &LocalArtifacts,
        deployment: &Deployment,
        commit: &str,
        pin: &ArtifactRef,
        until: Instant,
    ) -> Result<Option<Self>, Error> {
        if pin.workspace_id() != deployment.namespace || !valid_key(commit) {
            return Err(INVALID);
        }
        let bytes = match cas.read_verified(pin, WIRE.bytes as u64, until) {
            Err(Error("ARTIFACT_UNAVAILABLE")) => return Ok(None),
            result => result?,
        };
        let prepared = Self::decode(&bytes)?;
        if &prepared.completion.fence.deployment != deployment
            || prepared.completion.commit != commit
        {
            return Err(INVALID);
        }
        Ok(Some(prepared))
    }

    /// Use a separately attached owner of the original deployment. A miss
    /// is unresolved; never fall through to `complete_s3_bundle` on recovery.
    pub(in crate::runner) fn replay(
        &self,
        owner: &mut Acceptance,
        until: Instant,
    ) -> Result<Option<Receipt>, PostgresError> {
        owner.replay_s3_bundle(&self.completion, &self.bundle, until)
    }
}

/// Give the shared ordinary consumer an input only when the authenticated
/// inventory and native replay agree with the exact acknowledged claim edge.
/// A pin alone may describe a provisional upload whose ACK was lost.
#[cfg(any(
    all(test, feature = "remote-pg-inventory-test"),
    feature = "operator-shared-worker"
))]
pub(in crate::runner) fn resolve_claimed_input<'a>(
    prepared: &'a PreparedOrdinary,
    claim: &flow_model::native_task::Admission,
    evidence: &flow_model::native_task::PredecessorEvidence,
    replay: &mut Acceptance,
    until: Instant,
) -> Result<&'a ArtifactRef, PostgresError> {
    use flow_model::native_task::{OutcomeStatus, Rejection};

    let (completion, bundle) = prepared.envelope();
    let original = &completion.fence.invocation;
    let downstream = &claim.invocation.id;
    if !claim.predecessors.iter().any(|pin| pin == evidence)
        || completion.commit != evidence.commit
        || completion.outcome != evidence.outcome
        || completion.status != OutcomeStatus::Succeeded
        || completion.fence.deployment != claim.fence.deployment
        || original.run != downstream.run
        || original.revision != downstream.revision
        || original.task != evidence.task
    {
        return Err(Rejection::Invalid.into());
    }
    let Some(receipt) = prepared.replay(replay, until)? else {
        return Err(PostgresError::ControlUnacknowledged);
    };
    if receipt.completion != *completion {
        return Err(Rejection::Invalid.into());
    }
    let ProposedOutcome::Succeeded {
        returned: Some(ReturnValue::Artifact(reference)),
        ..
    } = bundle.proposal()
    else {
        return Err(Rejection::Invalid.into());
    };
    Ok(reference)
}

#[cfg(test)]
#[path = "prepared_ordinary/tests.rs"]
mod tests;
