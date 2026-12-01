//! Required materializations backed by exact S3 versions, with optional pinned checks.
use super::*;
use flow_model::native_task::EmptyCapture;
use flow_model::result_bundle::{
    CheckedOutputContract, Coverage, MaterializedOutputContract, OutputEvidence, ProposedCheck,
    ProposedOutcome, ResultBundle,
};
use flow_store::artifact_verification::{S3VersionReader, verify_configured_s3_version};
use flow_store::native_task::local_preview::RUN;
use std::time::Instant;

pub(super) fn s3_outputs(bundle: &ResultBundle) -> Option<&[OutputEvidence]> {
    s3_only(bundle.materialized_outputs())
}

pub(super) fn checked_s3_outputs(bundle: &ResultBundle) -> Option<&[OutputEvidence]> {
    s3_only(bundle.checked_materialized_outputs())
}

fn s3_only(outputs: Option<&[OutputEvidence]>) -> Option<&[OutputEvidence]> {
    outputs.filter(|outputs| outputs.iter().all(|output|
        matches!(&output.coverage, Coverage::Materialized(reference) if reference.s3_object().is_some())))
}

/// Resolve each pin by acceptance primary key, without reading any artifact.
/// Only earlier check-free materializations can be subjects of this route.
pub(super) fn subjects_exist(
    tx: &mut Transaction<'_>,
    id: &InvocationId,
    namespace: &str,
    contract: &CheckedOutputContract,
) -> Result<bool, Error> {
    for slot in contract.check_slots() {
        let Some(row) = tx.query_opt(
            "SELECT a.run, a.revision, a.task, a.bundle, coalesce(c.batch_digest, a.outcome)
             FROM flow_native_v1.acceptance a
             JOIN flow_native_v1.attempt t
                 ON (t.run,t.revision,t.task,t.id) = (a.run,a.revision,a.task,a.attempt)
             JOIN flow_native_v1.write_reservation r
                 ON (r.run,r.revision,r.task,r.epoch) = (t.run,t.revision,t.task,t.epoch)
             LEFT JOIN flow_native_v1.source_capture c USING (commit_id)
             WHERE a.commit_id = $1 AND a.succeeded AND a.bundled
                 AND NOT a.reconciled AND a.consumption IS NULL AND r.released
                 AND NOT EXISTS (SELECT 1 FROM flow_native_v1.write_reservation w
                     WHERE (w.run,w.revision,w.task) = ($2,$3,$4) AND w.generation <= r.generation)",
            &[&slot.subject_commit, &id.run, &id.revision, &id.task],
        )? else {
            return Ok(false);
        };
        if invocation_id(&row) == *id {
            return Ok(false);
        }
        let subject_bundle = bundle::decode_bytes(row.try_get(3)?, row.try_get(4)?, namespace)?;
        if (subject_bundle.materialized_outputs().is_none()
            && subject_bundle.mixed_outputs().is_none())
            || !NativeMaterialization::from_accepted_bundle(&slot.subject_commit, &subject_bundle)
                .iter()
                .any(|record| record.check_subject() == slot.subject)
        {
            return Ok(false);
        }
    }
    Ok(true)
}

impl PostgresTasks {
    /// Pin exact materialized outputs and check slots for prior accepted subjects.
    pub fn submit_checked_outputs(
        &mut self,
        invocation: &Invocation,
        contract: &CheckedOutputContract,
    ) -> Result<(), Error> {
        validate(invocation.id.run != RUN && invocation.output_contract == contract.digest())?;
        let writes = contract
            .writes(&self.deployment.namespace)
            .map_err(|_| Rejection::Invalid)?;
        self.submit_bound(
            invocation,
            None,
            &[],
            Some(&writes),
            Some(&contract.canonical_json()),
            Some(placement::CompletionPin::Checked(contract)),
        )
    }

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
        let checked = capture.is_none() && checked_s3_outputs(bundle).is_some();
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
                && (checked || s3_outputs(bundle).is_some()),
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
        if checked {
            self.complete_verified_checked_s3(completion, bundle)
        } else {
            self.complete_inner(completion, capture, Some(bundle))
        }
    }

    /// Read the accepted verdicts from the canonical bundle, without object I/O.
    pub fn checks(&self, commit: &str) -> Result<Vec<ProposedCheck>, Error> {
        let bundle = self.lookup_bundle(commit)?;
        match bundle.as_ref().map(ResultBundle::proposal) {
            Some(ProposedOutcome::Succeeded { checks, .. }) => Ok(checks.clone()),
            _ => Ok(Vec::new()),
        }
    }

    /// Read accepted per-coordinate materializations without object I/O.
    pub fn materializations(&self, commit: &str) -> Result<Vec<NativeMaterialization>, Error> {
        Ok(self.lookup_bundle(commit)?.map_or_else(Vec::new, |bundle| {
            NativeMaterialization::from_accepted_bundle(commit, &bundle)
        }))
    }
}
