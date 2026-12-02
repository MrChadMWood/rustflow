//! Managed outputs and non-authoritative reports backed by exact S3 versions.
use super::*;
use flow_model::native_task::EmptyCapture;
use flow_model::result_bundle::{
    CheckedOutputContract, Coverage, MaterializedOutputContract, OutputEvidence, ProposedCheck,
    ProposedOutcome, ResultBundle, late_reported_output_contract,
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

pub(super) fn late_s3_outputs(bundle: &ResultBundle) -> Option<&[OutputEvidence]> {
    bundle.late_reported_materializations().filter(|outputs| {
        outputs.iter().all(|output| matches!(&output.coverage,
            Coverage::LateReportedMaterialization { artifact, .. } if artifact.s3_object().is_some()))
    })
}

pub(super) fn is_late_pin(digest: &str) -> bool {
    static PIN: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    digest == PIN.get_or_init(late_reported_output_contract)
}

fn standalone_run(run: &str) -> bool {
    run != RUN
        && run != preview_materialization::RUN
        && !run.starts_with(flow_model::native_task::TRIGGER_RUN_PREFIX)
}

/// Validate only the reporter's route. Never read or lock an overlapping owner.
pub(super) fn late_route(tx: &mut impl TransactionSql, id: &InvocationId) -> Result<bool, Error> {
    let Some(row) = read_invocation(tx, id, false)? else {
        return Ok(false);
    };
    Ok(standalone_run(&id.run)
        && is_late_pin(&row.invocation.output_contract)
        && row.ordinary
        && row.retry.is_none()
        && row.placement.is_none()
        && row.predecessors.is_empty()
        && write_scope::matches_declaration(tx, id, None)?
        && !tx
            .query_one(
                "SELECT EXISTS (SELECT 1 FROM flow_native_v1.write_reservation
              WHERE (run,revision,task) = ($1,$2,$3))",
                &params(id),
            )?
            .try_get::<_, bool>(0)?)
}

fn s3_only(outputs: Option<&[OutputEvidence]>) -> Option<&[OutputEvidence]> {
    outputs.filter(|outputs| outputs.iter().all(|output|
        matches!(&output.coverage, Coverage::Materialized(reference) if reference.s3_object().is_some())))
}

/// Resolve each pin by acceptance primary key, without reading any artifact.
/// Only earlier check-free materializations can be subjects of this route.
pub(super) fn subjects_exist(
    tx: &mut impl TransactionSql,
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

    /// Pin required materialization coordinates and their exact whole-asset or slice scopes.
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
        validate(
            invocation.output_contract == contract.digest()
                && (!contract.is_sliced() || (pin.is_none() && standalone_run(&invocation.id.run))),
        )?;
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

    /// Submit a standalone hold-on-loss reporter with no declared writes.
    /// A report cannot grant exclusion, release another hold, or publish managed outputs.
    pub fn submit_late_reported_materializations(
        &mut self,
        invocation: &Invocation,
    ) -> Result<(), Error> {
        validate(
            standalone_run(&invocation.id.run)
                && is_late_pin(&invocation.output_contract)
                && invocation.loss_policy == LossPolicy::Hold,
        )?;
        self.submit_bound(
            invocation,
            None,
            &[],
            None,
            None,
            Some(placement::CompletionPin::LateReported),
        )
    }

    /// Verify the reporter's exact versions before SQL, then atomically retain
    /// the attributed evidence, receipt and outbox event under its task fence.
    pub fn complete_s3_late_reported_materializations(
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
                && late_s3_outputs(bundle).is_some(),
        )?;
        if self.lookup(&completion.commit)?.is_some() {
            return self.replay_s3_late(completion, bundle);
        }
        verify_s3_outputs(bundle, reader, byte_limit, deadline)?;
        self.complete_verified_s3_late(completion, bundle)
    }

    /// Read an accepted report and its original attribution in one snapshot,
    /// including on an inactive restore. No artifact or destination I/O.
    pub fn lookup_late_reported_materializations(
        &self,
        commit: &str,
    ) -> Result<Option<(Receipt, ResultBundle)>, Error> {
        validate(valid_key(commit))?;
        self.inspect(|tx| {
            let Some(row) = tx.query_opt(LOOKUP, &[&commit])? else {
                return Ok(None);
            };
            let Some(bundle) = bundle::read_bundle(tx, commit, &self.deployment)? else {
                return Ok(None);
            };
            Ok(late_s3_outputs(&bundle)
                .is_some()
                .then(|| (receipt(row, &self.deployment.namespace), bundle)))
        })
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
            verify_s3_outputs(bundle, reader, byte_limit, deadline)?;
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

fn verify_s3_outputs(
    bundle: &ResultBundle,
    reader: &impl S3VersionReader,
    byte_limit: u64,
    deadline: Instant,
) -> Result<(), Error> {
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
    Ok(())
}
