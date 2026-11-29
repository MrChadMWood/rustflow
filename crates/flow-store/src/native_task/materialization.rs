//! Bounded native materializations backed by the canonical accepted bundle.
use super::*;
use flow_model::{
    artifact_ref::ArtifactRef,
    identity::blob_digest,
    result_bundle::{Coverage, MaterializedOutputContract, OutputEvidence, ResultBundle},
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativeMaterialization {
    pub id: String,
    pub commit: String,
    pub binding: String,
    pub coordinate: String,
    pub artifact: ArtifactRef,
}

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
        let Some(outputs) = local_outputs(&bundle) else {
            return Ok(Vec::new());
        };
        outputs
            .iter()
            .map(|output| {
                let Coverage::Materialized(artifact) = &output.coverage else {
                    return Err(CommandError::Format);
                };
                let digest = blob_digest(
                    format!(
                        "rustflow/native-materialization/v1\0{}\0{}\0{}",
                        bundle.workspace(),
                        commit,
                        output.coordinate
                    )
                    .as_bytes(),
                );
                Ok(NativeMaterialization {
                    id: format!("materialization:{digest}"),
                    commit: commit.into(),
                    binding: output.binding.clone(),
                    coordinate: output.coordinate.clone(),
                    artifact: artifact.clone(),
                })
            })
            .collect()
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests;
