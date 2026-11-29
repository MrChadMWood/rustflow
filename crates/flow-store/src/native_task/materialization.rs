//! Bounded native materializations backed by the canonical accepted bundle.
use super::*;
pub use flow_model::result_bundle::NativeMaterialization;
use flow_model::result_bundle::{
    Coverage, MaterializedOutputContract, OutputEvidence, ResultBundle,
};

pub(super) fn local_outputs(bundle: &ResultBundle) -> Option<&[OutputEvidence]> {
    bundle.materialized_outputs().filter(|outputs| {
        outputs.iter().all(|o| {
        matches!(&o.coverage, Coverage::Materialized(reference) if reference.s3_object().is_none())
    })
    })
}

impl SqliteTaskStore {
    /// Pin required artifact-producing outputs and their whole-asset scopes.
    pub fn submit_materialized_outputs(
        &mut self,
        invocation: &Invocation,
        contract: &MaterializedOutputContract,
    ) -> Result<()> {
        require(invocation.output_contract == contract.digest())?;
        let writes = contract
            .writes(&self.deployment.namespace)
            .map_err(|_| Rejection::Invalid)?;
        self.submit_bound(
            invocation,
            None,
            &[],
            Some(&writes),
            Some(&contract.canonical_json()),
        )
    }

    /// Verify and sync every local object before atomically accepting its reference.
    /// The byte limit covers the whole proposal. Use the configured immutable CAS.
    #[cfg(target_os = "linux")]
    pub fn complete_local_materializations(
        &mut self,
        completion: &Completion,
        bundle: &ResultBundle,
        artifacts: &crate::native_artifacts::LocalArtifacts,
        byte_limit: u64,
        deadline: std::time::Instant,
    ) -> Result<Receipt> {
        require(
            valid_fence(&completion.fence)
                && valid_key(&completion.commit)
                && bundle.workspace() == self.deployment.namespace
                && bundle.status() == completion.status
                && bundle.outcome_digest() == completion.outcome
                && local_outputs(bundle).is_some(),
        )?;
        if lookup(&self.conn, &self.deployment.namespace, &completion.commit)?.is_none() {
            let mut remaining = byte_limit;
            for reference in bundle.artifacts() {
                remaining = remaining
                    .checked_sub(reference.byte_count())
                    .ok_or(CommandError::Artifact(flow_model::Error("RESOURCE_LIMIT")))?;
            }
            for reference in bundle.artifacts() {
                artifacts
                    .verify_durable(reference, reference.byte_count(), deadline)
                    .map_err(CommandError::Artifact)?;
            }
        }
        self.complete_prepared(completion, Some(bundle), None)
    }

    /// Read a commit's accepted materializations without storage I/O. Their
    /// identities distinguish publication from byte identity and logical change.
    pub fn materializations(&self, commit: &str) -> Result<Vec<NativeMaterialization>> {
        let Some(bundle) = self.lookup_bundle(commit)? else {
            return Ok(Vec::new());
        };
        Ok(NativeMaterialization::from_accepted_bundle(commit, &bundle))
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests;
