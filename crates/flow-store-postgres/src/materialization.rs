//! Required materializations backed by exact S3 versions.
use super::*;
use flow_model::result_bundle::{
    Coverage, MaterializedOutputContract, OutputEvidence, ResultBundle,
};
use flow_store::artifact_verification::{S3VersionReader, verify_configured_s3_version};
use std::time::Instant;

pub(super) fn s3_outputs(bundle: &ResultBundle) -> Option<&[OutputEvidence]> {
    bundle.materialized_outputs().filter(|outputs| outputs.iter().all(|output|
        matches!(&output.coverage, Coverage::Materialized(reference) if reference.s3_object().is_some())))
}

impl PostgresTasks {
    /// Pin required materialization coordinates and their whole-asset scopes.
    pub fn submit_materialized_outputs(
        &mut self,
        invocation: &Invocation,
        contract: &MaterializedOutputContract,
    ) -> Result<(), Error> {
        validate(invocation.output_contract == contract.digest())?;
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

    /// Verify all exact versions using trusted deployment storage before SQL.
    /// The byte limit and deadline apply to the whole proposal.
    pub fn complete_s3_materializations(
        &mut self,
        completion: &Completion,
        bundle: &ResultBundle,
        reader: &impl S3VersionReader,
        byte_limit: u64,
        deadline: Instant,
    ) -> Result<Receipt, Error> {
        validate(
            valid_fence(&completion.fence)
                && valid_key(&completion.commit)
                && bundle.workspace() == self.deployment.namespace
                && bundle.status() == completion.status
                && bundle.outcome_digest() == completion.outcome
                && s3_outputs(bundle).is_some(),
        )?;
        if self.lookup(&completion.commit)?.is_none() {
            let mut remaining = byte_limit;
            for reference in bundle.artifacts() {
                remaining = remaining
                    .checked_sub(reference.byte_count())
                    .ok_or(Error::Artifact(flow_model::Error("RESOURCE_LIMIT")))?;
            }
            for reference in bundle.artifacts() {
                verify_configured_s3_version(reader, reference, reference.byte_count(), deadline)
                    .map_err(Error::Artifact)?;
            }
        }
        self.complete_inner(completion, None, Some(bundle))
    }

    /// Read accepted per-coordinate materializations without object I/O.
    pub fn materializations(&self, commit: &str) -> Result<Vec<NativeMaterialization>, Error> {
        Ok(self.lookup_bundle(commit)?.map_or_else(Vec::new, |bundle| {
            NativeMaterialization::from_accepted_bundle(commit, &bundle)
        }))
    }
}
