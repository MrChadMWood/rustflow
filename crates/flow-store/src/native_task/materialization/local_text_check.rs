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
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::time::Instant;

const REVISION: &str = "local-artifact-utf8-v1";
const MAX_SUBJECT_BYTES: u64 = 16 * 1024;
const MAX_REPORT_BYTES: u64 = 4096;
pub(in crate::native_task) const PREVIEW_CHECK_RUN: &str = "local-preview-materialization-check-v1";
const PREVIEW_CHECK_PIN: &str = "rustflow/preview-local-text-check-pin/v1";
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

/// The original producer receipt and the exact check invocation and contract.
/// A binding is not a claim or a verdict.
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

// A distinct envelope keeps even earlier format-79 generic claimers closed:
// their coverage validator does not admit this as a generic checked pin.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct RetainedPreviewCheck {
    format: String,
    producer: Receipt,
    evaluation_commit: String,
    checked_output: String,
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

impl PreviewLocalTextCheckBinding {
    fn retained_pin(&self) -> Result<String> {
        serde_json::to_string(&RetainedPreviewCheck {
            format: PREVIEW_CHECK_PIN.into(),
            producer: self.producer.clone(),
            evaluation_commit: self.evaluation_commit.as_str().into(),
            checked_output: self.contract.canonical_json(),
        })
        .map_err(|_| CommandError::Format)
    }

    fn new(
        producer: Receipt,
        subject: NativeMaterialization,
        evaluation_commit: StableKey,
        contract: CheckedOutputContract,
    ) -> Result<Self> {
        let [slot] = contract.check_slots() else {
            return Err(CommandError::Format);
        };
        let output_contract = contract.digest();
        let pin = serde_json::to_vec(&(
            PREVIEW_CHECK_PIN,
            &producer,
            evaluation_commit.as_str(),
            &output_contract,
        ))
        .map_err(|_| CommandError::Format)?;
        let evaluation = Invocation {
            id: InvocationId {
                run: PREVIEW_CHECK_RUN.into(),
                revision: REVISION.into(),
                task: evaluation_commit.as_str().into(),
            },
            inputs: blob_digest(&pin),
            definition: slot
                .contract
                .strip_prefix("contract:")
                .ok_or(CommandError::Format)?
                .into(),
            output_contract,
            loss_policy: LossPolicy::Hold,
        };
        Ok(Self {
            producer,
            subject,
            evaluation_commit,
            evaluation,
            contract,
        })
    }
}

pub(in crate::native_task) fn read_preview_check(
    tx: &Connection,
    producer: Receipt,
    subject: NativeMaterialization,
    asset: &str,
    stored: StoredInvocation,
) -> Result<PreviewLocalTextCheckBinding> {
    let id = &stored.invocation.id;
    let raw = coverage::read_contract(tx, id)?.ok_or(CommandError::Format)?;
    let retained: RetainedPreviewCheck =
        serde_json::from_str(&raw).map_err(|_| CommandError::Format)?;
    let contract =
        CheckedOutputContract::parse(&retained.checked_output).map_err(|_| CommandError::Format)?;
    let [slot] = contract.check_slots() else {
        return Err(CommandError::Format);
    };
    let [output] = contract.output_slots() else {
        return Err(CommandError::Format);
    };
    let plain: bool = tx.query_row(
        "SELECT scope_count = 1 AND origin_required = 0 AND executable_origin IS NULL
            AND named_returns IS NULL AND named_only = 0
         FROM invocation WHERE (run, revision, task) = (?1, ?2, ?3)",
        params![id.run, id.revision, id.task],
        |row| row.get(0),
    )?;
    if !plain
        || stored.epoch != 0
        || stored.state != "ready"
        || stored.all_done
        || stored.deadline_at_ms.is_some()
        || !coverage::standalone_output_route(tx, id)?
        || slot.subject_commit != subject.commit
        || slot.subject != subject.check_subject()
        || output.coordinate == subject.coordinate
        || output.asset == asset
        || id.task == subject.commit
    {
        return Err(CommandError::Format);
    }
    let namespace = &producer.completion.fence.deployment.namespace;
    let writes = contract
        .writes(namespace)
        .map_err(|_| CommandError::Format)?;
    if !write_scope::matches_declaration(tx, id, Some(&writes))?
        || !coverage::checked_subjects_match(tx, id, namespace, &contract)?
    {
        return Err(CommandError::Format);
    }
    let commit = StableKey::new(&id.task).map_err(|_| CommandError::Format)?;
    let binding = PreviewLocalTextCheckBinding::new(producer, subject, commit, contract)?;
    if binding.evaluation != stored.invocation || binding.retained_pin()? != raw {
        return Err(CommandError::Format);
    }
    Ok(binding)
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
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, deployment)?;
        let (binding, _) = prepare_preview_check_at(&tx, deployment, asset, check)?;
        tx.commit()?;
        Ok(binding)
    }

    /// Durably admit one exact owner-approved check to the closed producer graph.
    /// This verifies the owner's complete producer receipt and is idempotent
    /// for the same evaluation commit and contract. Dispatch is closed.
    pub fn admit_preview_local_text_check(
        &mut self,
        producer: &Receipt,
        asset: &str,
        check: &LocalTextCheck,
    ) -> Result<PreviewLocalTextCheckBinding> {
        executable_origin::require_deployment(
            self.deployment(),
            &producer.completion.fence.deployment,
        )?;
        self.write(|tx, deployment| {
            let (binding, retained) = prepare_preview_check_at(tx, deployment, asset, check)?;
            if &binding.producer != producer {
                return Err(Rejection::Conflict.into());
            }
            if !retained {
                let raw = binding.retained_pin()?;
                let writes = binding
                    .contract
                    .writes(&deployment.namespace)
                    .map_err(|_| Rejection::Invalid)?;
                Self::prepare_bound_submission(
                    &binding.evaluation,
                    None,
                    &[],
                    Some(&writes),
                    Some(&raw),
                    Some(placement::CompletionPin::PreviewLocalTextCheck),
                )?(tx, deployment)?;
            }
            Ok(binding)
        })
    }

    /// Read the retained binding without checking the CAS or granting dispatch.
    /// This also accepts an inactive original-incarnation producer database.
    pub fn read_preview_local_text_check(
        &self,
        asset: &str,
    ) -> Result<Option<PreviewLocalTextCheckBinding>> {
        let tx = self.conn.unchecked_transaction()?;
        let (_, _, binding) = preview_materialization::read_single_materialized_producer(
            &tx,
            &self.deployment,
            asset,
        )?;
        tx.commit()?;
        Ok(binding)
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

fn prepare_preview_check_at(
    tx: &Connection,
    deployment: &Deployment,
    asset: &str,
    check: &LocalTextCheck,
) -> Result<(PreviewLocalTextCheckBinding, bool)> {
    let (producer, subject, retained) =
        preview_materialization::read_single_materialized_producer(tx, deployment, asset)?;
    check.require_subject(&subject)?;
    if check.evaluation_commit == check.subject_commit || check.report_output.asset == asset {
        return Err(Rejection::Conflict.into());
    }
    let prepared = check.prepare()?;
    let candidate = PreviewLocalTextCheckBinding::new(
        producer,
        subject,
        check.evaluation_commit.clone(),
        prepared.contract,
    )?;
    if let Some(binding) = retained {
        if binding.evaluation != candidate.evaluation
            || binding.contract.canonical_json() != candidate.contract.canonical_json()
        {
            return Err(Rejection::Conflict.into());
        }
        return Ok((binding, true));
    }
    Ok((candidate, false))
}
