//! One local UTF-8 equality check over an independently owner-pinned subject.
use super::super::preview_materialization;
use super::*;
use crate::native_artifacts::LocalArtifacts;
use flow_model::{
    Limits,
    check::{CONTRACT_KIND, CheckContract, CheckSubject, Predicate, Verdict},
    identity::blob_digest,
    protected_admission::StableKey,
    result_bundle::{CheckSlot, EmptyOutputSlot},
};
use serde_json::json;
use std::time::Instant;

const REVISION: &str = "local-artifact-utf8-v1";
const MAX_SUBJECT_BYTES: u64 = 16 * 1024;
const MAX_REPORT_BYTES: u64 = 4096;
const LIMITS: Limits = Limits {
    bytes: 32 * 1024,
    depth: 12,
    nodes: 64,
    integer_digits: 20,
};

/// Configuration supplied by the trusted native deployment owner. The selected
/// commit and subject pair must come from independent retained approval.
pub struct LocalTextCheck {
    pub evaluation_commit: StableKey,
    pub subject_commit: StableKey,
    pub subject: CheckSubject,
    pub definition: CheckContract,
    pub report_output: EmptyOutputSlot,
}

/// Exact readback of a preview producer and the native check bound to it.
/// Preparing this binding does not admit an invocation, verify artifact bytes,
/// or create a verdict.
pub struct PreviewLocalTextCheckBinding {
    pub producer: Receipt,
    pub subject: NativeMaterialization,
    pub evaluation_commit: StableKey,
    pub evaluation: Invocation,
    pub contract: CheckedOutputContract,
}

struct PreparedCheck<'a> {
    slot: CheckSlot,
    contract: CheckedOutputContract,
    invocation: Invocation,
    text: &'a str,
}

impl LocalTextCheck {
    fn prepare(&self) -> Result<PreparedCheck<'_>> {
        let Predicate::ValueEquals { subject, expected } = &self.definition.predicate else {
            return Err(Rejection::Invalid.into());
        };
        let text = expected["value"].as_str().ok_or(Rejection::Invalid)?;
        require(
            self.definition.kind == CONTRACT_KIND
                && self.definition.revision == REVISION
                && subject == "payload"
                && expected["tag"] == "text"
                && text.len() as u64 <= MAX_SUBJECT_BYTES,
        )?;
        let definition = self
            .definition
            .record(LIMITS)
            .map_err(|_| Rejection::Invalid)?;
        let contract_id = definition["record_id"]
            .as_str()
            .ok_or(CommandError::Format)?;
        let slot = CheckSlot {
            contract: contract_id.into(),
            subject_commit: self.subject_commit.as_str().into(),
            subject: self.subject.clone(),
        };
        let outputs = MaterializedOutputContract::new(vec![self.report_output.clone()])
            .map_err(|_| Rejection::Invalid)?;
        let contract = CheckedOutputContract::new(outputs, vec![slot.clone()])
            .map_err(|_| Rejection::Invalid)?;
        let invocation = Invocation {
            id: InvocationId {
                run: format!(
                    "local-text-check-v1:{}",
                    blob_digest(self.evaluation_commit.as_str().as_bytes())
                ),
                revision: REVISION.into(),
                task: "evaluate".into(),
            },
            definition: contract_id
                .strip_prefix("contract:")
                .ok_or(CommandError::Format)?
                .into(),
            inputs: blob_digest(&serde_json::to_vec(&slot).map_err(|_| Rejection::Invalid)?),
            output_contract: contract.digest(),
            loss_policy: LossPolicy::Hold,
        };
        Ok(PreparedCheck {
            slot,
            contract,
            invocation,
            text,
        })
    }

    fn require_subject(&self, subject: &NativeMaterialization) -> Result<()> {
        if subject.commit != self.subject_commit.as_str()
            || subject.check_subject() != self.subject
            || subject.coordinate == self.report_output.coordinate
        {
            return Err(Rejection::Conflict.into());
        }
        Ok(())
    }
}

impl SqliteTaskStore {
    /// Check eligibility against the intact stock SQLite producer graph in a
    /// single passive read cut. The owner supplies the expected deployment and
    /// exact version; the asset key selects the graph output to validate.
    pub fn prepare_preview_local_text_check(
        &self,
        deployment: &Deployment,
        asset: &str,
        check: &LocalTextCheck,
    ) -> Result<PreviewLocalTextCheckBinding> {
        executable_origin::require_deployment(self.deployment(), deployment)?;
        let PreparedCheck {
            contract,
            invocation,
            ..
        } = check.prepare()?;
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, deployment)?;
        let (producer_id, subject) =
            preview_materialization::read_single_materialized_producer(&tx, deployment, asset)?;
        check.require_subject(&subject)?;
        if check.evaluation_commit == check.subject_commit {
            return Err(Rejection::Conflict.into());
        }
        let producer =
            lookup(&tx, &deployment.namespace, &subject.commit)?.ok_or(CommandError::Format)?;
        if producer.completion.fence.invocation != producer_id {
            return Err(CommandError::Format);
        }
        tx.commit()?;
        Ok(PreviewLocalTextCheckBinding {
            producer,
            subject,
            evaluation_commit: check.evaluation_commit.clone(),
            evaluation: invocation,
            contract,
        })
    }

    /// Verify the exact accepted local subject bytes, evaluate a reviewed text
    /// equality predicate, and accept its report through the ordinary native
    /// checked-output fence. `None` means no claim could be taken; a held
    /// attempt is never replaced. Exact accepted replay needs no CAS access.
    /// This native operation requires a standalone store, not a preview graph.
    pub fn evaluate_local_text_check(
        &mut self,
        deployment: &Deployment,
        check: &LocalTextCheck,
        artifacts: &LocalArtifacts,
        deadline: Instant,
    ) -> Result<Option<Receipt>> {
        executable_origin::require_deployment(self.deployment(), deployment)?;
        let PreparedCheck {
            slot,
            contract,
            invocation,
            text,
        } = check.prepare()?;
        let commit = check.evaluation_commit.as_str();
        let subject = {
            let tx = self.conn.unchecked_transaction()?;
            require_active(&tx, deployment)?;
            if preview_materialization::exists(&tx)?
                || tx.query_row(
                    "SELECT EXISTS (SELECT 1 FROM invocation WHERE run = ?1)",
                    [local_preview::RUN],
                    |row| row.get::<_, bool>(0),
                )?
            {
                return Err(Rejection::Conflict.into());
            }
            let (subject, evaluation) = self
                .read_catalog_version_check_at(
                    &tx,
                    &CatalogExactCheckSelection {
                        subject_commit: slot.subject_commit.clone(),
                        materialization_id: slot.subject.materialization_id.clone(),
                        evaluation_commit: commit.into(),
                    },
                )?
                .ok_or(Rejection::Conflict)?;
            check.require_subject(&subject)?;
            if let Some((receipt, checks)) = evaluation {
                let fence = &receipt.completion.fence;
                if fence.deployment != *deployment
                    || fence.invocation != invocation.id
                    || read_invocation(&tx, &invocation.id)?.map(|row| row.invocation)
                        != Some(invocation)
                    || !matches!(&checks[..], [recorded] if recorded.contract == slot.contract
                        && matches!(recorded.verdict, Verdict::Pass | Verdict::Fail))
                {
                    return Err(Rejection::Conflict.into());
                }
                tx.commit()?;
                return Ok(Some(receipt));
            }
            tx.commit()?;
            subject
        };
        let bytes = artifacts
            .read_verified(&subject.artifact, MAX_SUBJECT_BYTES, deadline)
            .map_err(CommandError::Artifact)?;
        let actual = std::str::from_utf8(&bytes).map_err(|_| Rejection::Invalid)?;
        let verdict = if actual == text {
            Verdict::Pass
        } else {
            Verdict::Fail
        };
        let report = serde_json::to_vec(&json!({
            "format": REVISION, "check": slot, "verdict": verdict,
        }))
        .map_err(|_| CommandError::Format)?;

        self.submit_checked_outputs(&invocation, &contract)?;
        let worker = self.register_worker("local-text-check")?;
        let Some(admission) = self.claim(&invocation.id, &worker, 60_000)? else {
            return Ok(None);
        };
        let artifact = artifacts
            .install(report.as_slice(), MAX_REPORT_BYTES, deadline)
            .map_err(CommandError::Artifact)?;
        let bundle = ResultBundle::new(
            &deployment.namespace,
            ProposedOutcome::Succeeded {
                returned: None,
                outputs: vec![OutputEvidence {
                    binding: check.report_output.binding.clone(),
                    coordinate: check.report_output.coordinate.clone(),
                    coverage: Coverage::Materialized(artifact),
                }],
                checks: vec![ProposedCheck {
                    contract: slot.contract,
                    subject: slot.subject,
                    verdict,
                }],
            },
        )
        .map_err(|_| Rejection::Invalid)?;
        self.complete_local_materializations(
            &Completion {
                fence: admission.fence,
                commit: commit.into(),
                status: OutcomeStatus::Succeeded,
                outcome: bundle.outcome_digest(),
            },
            &bundle,
            artifacts,
            MAX_REPORT_BYTES,
            deadline,
        )
        .map(Some)
    }
}
