//! One local UTF-8 equality check over an independently owner-pinned subject.
use super::super::preview_materialization;
use super::*;
use crate::native_artifacts::LocalArtifacts;
use flow_model::{
    Limits,
    artifact_ref::ArtifactRef,
    check::{CONTRACT_KIND, CheckContract, CheckSubject, Predicate, Verdict},
    identity::blob_digest,
    protected_admission::StableKey,
    result_bundle::{CheckSlot, EmptyOutputSlot},
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::borrow::Borrow;
use std::time::Instant;

pub(in crate::native_task) mod capture;

const REVISION: &str = "local-artifact-utf8-v1";
const MAX_SUBJECT_BYTES: u64 = 16 * 1024;
const MAX_REPORT_BYTES: u64 = 4096;
pub(in crate::native_task) const PREVIEW_CHECK_RUN: &str = "local-preview-materialization-check-v1";
const PREVIEW_CHECK_PIN: &str = "rustflow/preview-local-text-check-pin/v1";
const PREVIEW_CHECK_PIN_WITH_ASSET: &str = "rustflow/preview-local-text-check-pin/v2";
const CAPTURE_CHECK_PIN: &str = "rustflow/scheduled-capture-local-text-check-pin/v1";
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

/// The original producer receipt, the exact check contract and invocation,
/// and the evaluation's passive readback state.
pub struct PreviewLocalTextCheckBinding {
    pub producer: Receipt,
    pub subject: NativeMaterialization,
    pub evaluation_commit: StableKey,
    pub evaluation: Invocation,
    pub contract: CheckedOutputContract,
    pub state: PreviewTextCheckState,
    retained_asset: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PreviewTextCheckState {
    Pending,
    InFlight,
    Held,
    Cancelled,
    Accepted {
        receipt: Box<Receipt>,
        report: ArtifactRef,
        verdict: Verdict,
    },
}

/// Only the bounded evaluator can construct dispatch/completion authority.
pub(in crate::native_task) struct PreviewCheckAuthority<'a> {
    asset: &'a str,
    binding: &'a PreviewLocalTextCheckBinding,
    verdict: Verdict,
}

impl PreviewCheckAuthority<'_> {
    pub(in crate::native_task) fn validate_claim(
        &self,
        tx: &Connection,
        deployment: &Deployment,
        id: &InvocationId,
    ) -> Result<()> {
        let mut binding = self.validate(tx, deployment, id)?;
        if binding.retained_asset.is_none() {
            // Attach the validated selector to the original approval in the
            // first claim, without changing its receipt, commit or contract.
            let prior = binding.retained_pin()?;
            binding.retained_asset = Some(self.asset.into());
            if tx.execute(
                "UPDATE invocation SET required_outputs = ?4
                 WHERE (run,revision,task) = (?1,?2,?3) AND required_outputs = ?5",
                params![id.run, id.revision, id.task, binding.retained_pin()?, prior],
            )? != 1
            {
                return Err(Rejection::Conflict.into());
            }
        }
        Ok(())
    }

    fn validate(
        &self,
        tx: &Connection,
        deployment: &Deployment,
        id: &InvocationId,
    ) -> Result<PreviewLocalTextCheckBinding> {
        let binding = if deployment.namespace == local_preview::NAMESPACE {
            preview_materialization::read_single_materialized_producer(tx, deployment, self.asset)?
                .2
        } else {
            capture::read_exact_check(tx, deployment, &id.task)?
        }
        .ok_or(Rejection::Conflict)?;
        if binding.evaluation.id != *id || !binding.same_pin(self.binding) {
            return Err(Rejection::Conflict.into());
        }
        Ok(binding)
    }

    pub(in crate::native_task) fn validate_completion(
        &self,
        tx: &Connection,
        deployment: &Deployment,
        completion: &Completion,
        bundle: &ResultBundle,
    ) -> Result<()> {
        let binding = self.validate(tx, deployment, &completion.fence.invocation)?;
        if binding.evaluation_commit.as_str() != completion.commit
            || completion.status != OutcomeStatus::Succeeded
            || completion.outcome != bundle.outcome_digest()
        {
            return Err(Rejection::Conflict.into());
        }
        let (_, verdict) = binding.report_evidence(bundle)?;
        if verdict != self.verdict {
            return Err(Rejection::Conflict.into());
        }
        Ok(())
    }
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    producer_asset: Option<String>,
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
    fn capture_subject(&self) -> bool {
        self.producer.completion.fence.deployment.namespace != local_preview::NAMESPACE
    }

    fn same_pin(&self, other: &Self) -> bool {
        self.evaluation == other.evaluation
            && self.producer == other.producer
            && self.contract.canonical_json() == other.contract.canonical_json()
    }

    pub(in crate::native_task) fn report_evidence(
        &self,
        bundle: &ResultBundle,
    ) -> Result<(ArtifactRef, Verdict)> {
        let ProposedOutcome::Succeeded {
            returned: None,
            outputs,
            checks,
        } = bundle.proposal()
        else {
            return Err(CommandError::Format);
        };
        let ([output], [check]) = (outputs.as_slice(), checks.as_slice()) else {
            return Err(CommandError::Format);
        };
        let Coverage::Materialized(report) = &output.coverage else {
            return Err(CommandError::Format);
        };
        let bytes = report_bytes(&self.contract.check_slots()[0], &check.verdict)?;
        if !matches!(check.verdict, Verdict::Pass | Verdict::Fail)
            || !self.contract.matches(bundle)
            || bundle.workspace() != self.producer.completion.fence.deployment.namespace
            || report.s3_object().is_some()
            || report.byte_count() != bytes.len() as u64
            || report.blob_digest() != blob_digest(&bytes)
        {
            return Err(CommandError::Format);
        }
        Ok((report.clone(), check.verdict.clone()))
    }

    fn retained_pin(&self) -> Result<String> {
        serde_json::to_string(&RetainedPreviewCheck {
            format: if self.capture_subject() {
                CAPTURE_CHECK_PIN
            } else if self.retained_asset.is_some() {
                PREVIEW_CHECK_PIN_WITH_ASSET
            } else {
                PREVIEW_CHECK_PIN
            }
            .into(),
            producer: self.producer.clone(),
            evaluation_commit: self.evaluation_commit.as_str().into(),
            checked_output: self.contract.canonical_json(),
            producer_asset: self.retained_asset.clone(),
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
            if producer.completion.fence.deployment.namespace == local_preview::NAMESPACE {
                PREVIEW_CHECK_PIN
            } else {
                CAPTURE_CHECK_PIN
            },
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
            state: PreviewTextCheckState::Pending,
            retained_asset: None,
        })
    }
}

pub(in crate::native_task) fn retained_preview_asset(raw: &str) -> Result<Option<String>> {
    let pin: RetainedPreviewCheck = serde_json::from_str(raw).map_err(|_| CommandError::Format)?;
    match (pin.format.as_str(), pin.producer_asset) {
        (PREVIEW_CHECK_PIN, None) => Ok(None),
        (PREVIEW_CHECK_PIN_WITH_ASSET, Some(asset)) => Ok(Some(asset)),
        _ => Err(CommandError::Format),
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
    let mut binding = PreviewLocalTextCheckBinding::new(producer, subject, commit, contract)?;
    if let Some(retained_asset) = retained.producer_asset {
        if retained_asset != asset {
            return Err(CommandError::Format);
        }
        binding.retained_asset = Some(retained_asset);
    } else if stored.epoch != 0 || binding.capture_subject() {
        return Err(CommandError::Format);
    }
    if binding.evaluation != stored.invocation || binding.retained_pin()? != raw {
        return Err(CommandError::Format);
    }
    Ok(binding)
}

impl SqliteTaskStore {
    /// Resolve the exact checked output against a stock SQLite producer in
    /// one passive read cut. Admission also validates the workspace lifecycle.
    pub fn prepare_preview_local_text_check(
        &self,
        deployment: &Deployment,
        asset: &str,
        check: &LocalTextCheck,
    ) -> Result<PreviewLocalTextCheckBinding> {
        self.require_check_deployment(deployment)?;
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, deployment)?;
        let (binding, _) = prepare_preview_check_at(&tx, deployment, asset, check)?;
        tx.commit()?;
        Ok(binding)
    }

    /// Durably admit one exact owner-approved check to a supported local graph.
    /// This verifies the owner's complete producer receipt and is idempotent
    /// for the same evaluation commit and contract.
    pub fn admit_preview_local_text_check(
        &mut self,
        producer: &Receipt,
        asset: &str,
        check: &LocalTextCheck,
    ) -> Result<PreviewLocalTextCheckBinding> {
        self.require_check_deployment(&producer.completion.fence.deployment)?;
        self.write(|tx, deployment| {
            let (binding, retained) = prepare_preview_check_at(tx, deployment, asset, check)?;
            if &binding.producer != producer {
                return Err(Rejection::Conflict.into());
            }
            if !retained {
                if binding.capture_subject() {
                    let checks = capture::read_bound_checks(tx, deployment)?;
                    match checks.as_slice() {
                        [] => super::super::preview_recovery::require_settled_capture_source(
                            tx, deployment,
                        )?,
                        [original] => {
                            ordered_consumption::validate_correction_check(
                                tx, deployment, original, &binding,
                            )?;
                            super::super::preview_recovery::require_settled_checked_order(
                                tx, deployment,
                            )?;
                        }
                        _ => return Err(Rejection::Conflict.into()),
                    }
                }
                if lookup(tx, &deployment.namespace, check.evaluation_commit.as_str())?.is_some() {
                    return Err(Rejection::Conflict.into());
                }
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

    /// Run the one retained owner-approved evaluation through the native fence.
    /// A retained receipt is returned before accessing either CAS object.
    pub fn evaluate_preview_local_text_check(
        &mut self,
        producer: &Receipt,
        asset: &str,
        check: &LocalTextCheck,
        artifacts: &LocalArtifacts,
        deadline: Instant,
    ) -> Result<Option<Receipt>> {
        self.evaluate_preview_local_text_check_with_cas(
            producer,
            asset,
            check,
            || Ok(artifacts),
            deadline,
        )
    }

    /// Open the CAS only for a pending evaluation, after exact receipt readback.
    pub fn evaluate_preview_local_text_check_with_cas<A: Borrow<LocalArtifacts>>(
        &mut self,
        producer: &Receipt,
        asset: &str,
        check: &LocalTextCheck,
        open_cas: impl FnOnce() -> Result<A>,
        deadline: Instant,
    ) -> Result<Option<Receipt>> {
        let binding = self.approved_preview_check(producer, asset, check)?;
        match binding.state {
            PreviewTextCheckState::Accepted { receipt, .. } => return Ok(Some(*receipt)),
            PreviewTextCheckState::Pending => (),
            _ => return Ok(None),
        }
        let cas = open_cas()?;
        let artifacts = cas.borrow();
        let prepared = check.prepare()?;
        let verdict = evaluate_text(&binding.subject, prepared.text, artifacts, deadline)?;
        let worker = self.register_worker("local-text-check")?;
        let authority = PreviewCheckAuthority {
            asset,
            binding: &binding,
            verdict: verdict.clone(),
        };
        let Some(admission) = self.claim_inner(
            &binding.evaluation.id,
            &worker,
            60_000,
            None,
            None,
            protected::ClaimRoute::PreviewTextCheck(&authority),
        )?
        else {
            let binding = self.approved_preview_check(producer, asset, check)?;
            return Ok(match binding.state {
                PreviewTextCheckState::Accepted { receipt, .. } => Some(*receipt),
                _ => None,
            });
        };
        let bundle = install_report(
            self.deployment(),
            &check.report_output,
            prepared.slot,
            verdict,
            artifacts,
            deadline,
        )?;
        verify_local_outputs(&bundle, artifacts, MAX_REPORT_BYTES, deadline)?;
        self.complete_with(
            &Completion {
                fence: admission.fence,
                commit: binding.evaluation_commit.as_str().into(),
                status: OutcomeStatus::Succeeded,
                outcome: bundle.outcome_digest(),
            },
            Some(&bundle),
            None,
            None,
            &authority,
            None,
            None,
        )
        .map(Some)
    }

    /// Fence this exact approved evaluation using native cancellation semantics.
    pub fn cancel_preview_local_text_check(
        &mut self,
        producer: &Receipt,
        asset: &str,
        check: &LocalTextCheck,
    ) -> Result<Cancellation> {
        self.require_check_deployment(&producer.completion.fence.deployment)?;
        self.write(|tx, deployment| {
            let binding = approved_preview_check_at(tx, deployment, producer, asset, check)?;
            cancel_in_transaction(tx, deployment, &binding.evaluation.id)
        })
    }

    fn approved_preview_check(
        &self,
        producer: &Receipt,
        asset: &str,
        check: &LocalTextCheck,
    ) -> Result<PreviewLocalTextCheckBinding> {
        let deployment = &producer.completion.fence.deployment;
        self.require_check_deployment(deployment)?;
        let tx = self.conn.unchecked_transaction()?;
        let binding = approved_preview_check_at(&tx, deployment, producer, asset, check)?;
        // Accepted readback survives deactivation; it does not grant authority.
        if !matches!(binding.state, PreviewTextCheckState::Accepted { .. }) {
            require_active(&tx, deployment)?;
        }
        tx.commit()?;
        Ok(binding)
    }

    fn require_check_deployment(&self, expected: &Deployment) -> Result<()> {
        if self.deployment() != expected {
            return Err(Rejection::Conflict.into());
        }
        Ok(())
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
        let verdict = evaluate_text(&subject, text, artifacts, deadline)?;

        self.submit_checked_outputs(&invocation, &contract)?;
        let worker = self.register_worker("local-text-check")?;
        let Some(admission) = self.claim(&invocation.id, &worker, 60_000)? else {
            return Ok(None);
        };
        let bundle = install_report(
            deployment,
            &check.report_output,
            slot,
            verdict,
            artifacts,
            deadline,
        )?;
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

fn approved_preview_check_at(
    tx: &Connection,
    deployment: &Deployment,
    producer: &Receipt,
    asset: &str,
    check: &LocalTextCheck,
) -> Result<PreviewLocalTextCheckBinding> {
    let (binding, retained) = prepare_preview_check_at(tx, deployment, asset, check)?;
    if !retained || &binding.producer != producer {
        return Err(Rejection::Conflict.into());
    }
    Ok(binding)
}

fn evaluate_text(
    subject: &NativeMaterialization,
    text: &str,
    artifacts: &LocalArtifacts,
    deadline: Instant,
) -> Result<Verdict> {
    let bytes = artifacts
        .read_verified(&subject.artifact, MAX_SUBJECT_BYTES, deadline)
        .map_err(CommandError::Artifact)?;
    let actual = std::str::from_utf8(&bytes).map_err(|_| Rejection::Invalid)?;
    Ok(if actual == text {
        Verdict::Pass
    } else {
        Verdict::Fail
    })
}

fn report_bytes(slot: &CheckSlot, verdict: &Verdict) -> Result<Vec<u8>> {
    serde_json::to_vec(&json!({"format": REVISION, "check": slot, "verdict": verdict}))
        .map_err(|_| CommandError::Format)
}

fn install_report(
    deployment: &Deployment,
    output: &EmptyOutputSlot,
    slot: CheckSlot,
    verdict: Verdict,
    artifacts: &LocalArtifacts,
    deadline: Instant,
) -> Result<ResultBundle> {
    let report = report_bytes(&slot, &verdict)?;
    let artifact = artifacts
        .install(report.as_slice(), MAX_REPORT_BYTES, deadline)
        .map_err(CommandError::Artifact)?;
    ResultBundle::new(
        &deployment.namespace,
        ProposedOutcome::Succeeded {
            returned: None,
            outputs: vec![OutputEvidence {
                binding: output.binding.clone(),
                coordinate: output.coordinate.clone(),
                coverage: Coverage::Materialized(artifact),
            }],
            checks: vec![ProposedCheck {
                contract: slot.contract,
                subject: slot.subject,
                verdict,
            }],
        },
    )
    .map_err(|_| Rejection::Invalid.into())
}

fn prepare_preview_check_at(
    tx: &Connection,
    deployment: &Deployment,
    asset: &str,
    check: &LocalTextCheck,
) -> Result<(PreviewLocalTextCheckBinding, bool)> {
    let (producer, subject, retained) = if deployment.namespace == local_preview::NAMESPACE {
        preview_materialization::read_single_materialized_producer(tx, deployment, asset)?
    } else {
        let checks = capture::read_bound_checks(tx, deployment)?;
        if checks.is_empty() && ordered_consumption::present(tx)? {
            return Err(Rejection::Conflict.into());
        }
        let retained = checks
            .into_iter()
            .find(|binding| binding.evaluation_commit == check.evaluation_commit);
        let (producer, subject, declared_asset) =
            capture::read_subject(tx, deployment, check.subject_commit.as_str())?;
        if declared_asset != asset {
            return Err(Rejection::Conflict.into());
        }
        (producer, subject, retained)
    };
    check.require_subject(&subject)?;
    if check.evaluation_commit == check.subject_commit || check.report_output.asset == asset {
        return Err(Rejection::Conflict.into());
    }
    let prepared = check.prepare()?;
    let mut candidate = PreviewLocalTextCheckBinding::new(
        producer,
        subject,
        check.evaluation_commit.clone(),
        prepared.contract,
    )?;
    candidate.retained_asset = Some(asset.into());
    if let Some(binding) = retained {
        if !binding.same_pin(&candidate) {
            return Err(Rejection::Conflict.into());
        }
        return Ok((binding, true));
    }
    Ok((candidate, false))
}

#[cfg(test)]
mod dispatch_tests;
