//! Required materializations backed by exact S3 versions.
use super::*;
use flow_model::native_task::EmptyCapture;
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
        self.submit_materialized(invocation, contract, None)
    }

    /// Pin the required output set and source revision before dispatch.
    pub fn submit_capture_batch(
        &mut self,
        invocation: &Invocation,
        contract: &MaterializedOutputContract,
        source: &str,
        expected_revision: i64,
    ) -> Result<(), Error> {
        let pin =
            EmptyCapture::contract_for(source, expected_revision).ok_or(Rejection::Invalid)?;
        self.submit_materialized(invocation, contract, Some(&pin))
    }

    fn submit_materialized(
        &mut self,
        invocation: &Invocation,
        contract: &MaterializedOutputContract,
        pin: Option<&str>,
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
            pin.map(placement::CompletionPin::Capture),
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
        self.complete_s3_batch(completion, bundle, reader, byte_limit, deadline, None)
    }

    /// Accept exact S3-backed outputs and advance their source in one commit.
    pub fn complete_s3_capture_batch(
        &mut self,
        completion: &Completion,
        bundle: &ResultBundle,
        capture: &EmptyCapture,
        reader: &impl S3VersionReader,
        byte_limit: u64,
        deadline: Instant,
    ) -> Result<Receipt, Error> {
        self.complete_s3_batch(
            completion,
            bundle,
            reader,
            byte_limit,
            deadline,
            Some(capture),
        )
    }

    fn complete_s3_batch(
        &mut self,
        completion: &Completion,
        bundle: &ResultBundle,
        reader: &impl S3VersionReader,
        byte_limit: u64,
        deadline: Instant,
        capture: Option<&EmptyCapture>,
    ) -> Result<Receipt, Error> {
        let digest = bundle.outcome_digest();
        let outcome = match capture {
            Some(capture) => capture
                .batch_outcome_digest(&digest)
                .ok_or(Rejection::Invalid)?,
            None => digest,
        };
        validate(
            valid_fence(&completion.fence)
                && valid_key(&completion.commit)
                && bundle.workspace() == self.deployment.namespace
                && bundle.status() == completion.status
                && outcome == completion.outcome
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
        self.complete_inner(completion, capture, Some(bundle))
    }

    /// Read accepted per-coordinate materializations without object I/O.
    pub fn materializations(&self, commit: &str) -> Result<Vec<NativeMaterialization>, Error> {
        Ok(self.lookup_bundle(commit)?.map_or_else(Vec::new, |bundle| {
            NativeMaterialization::from_accepted_bundle(commit, &bundle)
        }))
    }
}
