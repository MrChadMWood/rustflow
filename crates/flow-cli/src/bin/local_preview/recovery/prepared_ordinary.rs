//! Recovery evidence for one ordinary shared return. Not acceptance authority.

#[cfg(test)]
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

#[cfg(test)]
#[path = "prepared_ordinary/tests.rs"]
mod tests;
