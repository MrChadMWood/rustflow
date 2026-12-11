//! Exact checked-materialization evidence as a native submission prerequisite.

use super::*;
use flow_model::{check::Verdict, identity::blob_digest, result_bundle::CheckSlot};

impl SqliteTaskStore {
    /// Submit ordinary work only after an explicitly selected, accepted
    /// same-run/revision evaluation passes the exact required check slot.
    /// False means no submission by this call. The caller must retry submission
    /// with applicable evidence; no waiting invocation is created.
    ///
    /// `invocation.inputs` is the ungated input digest. The stored input digest
    /// binds that digest, the required slot and the accepted evaluation commit.
    /// The evaluation itself becomes an ordinary required-success predecessor.
    /// This trusted planner port does not resolve "latest" or verify data bytes.
    pub fn submit_after_exact_check(
        &mut self,
        invocation: &Invocation,
        required: &CheckSlot,
        evaluation_commit: &str,
    ) -> Result<bool> {
        require(
            invocation.is_valid()
                && coverage::standalone_output_id(&invocation.id)
                && valid_key(evaluation_commit)
                && valid_slot(required),
        )?;
        // The selected evaluation, its checked pin and its subject are
        // immutable accepted history. A non-pass snapshot can be retried, while
        // an exact pass remains true at the subsequent active-deployment write.
        let predecessor = {
            let tx = self.conn.unchecked_transaction()?;
            require_active(&tx, &self.deployment)?;
            let result =
                self.exact_check_predecessor(&tx, &invocation.id, required, evaluation_commit)?;
            tx.commit()?;
            result
        };
        let Some(predecessor) = predecessor else {
            return Ok(false);
        };
        let mut bound = invocation.clone();
        let mut input = b"rustflow/native-exact-check-prerequisite/v1\0".to_vec();
        input.extend(
            serde_json::to_vec(&(&invocation.inputs, required, evaluation_commit))
                .map_err(|_| Rejection::Invalid)?,
        );
        bound.inputs = blob_digest(&input);
        self.submit_after(&bound, None, &[predecessor])?;
        Ok(true)
    }

    fn exact_check_predecessor(
        &self,
        tx: &Connection,
        downstream: &InvocationId,
        required: &CheckSlot,
        evaluation_commit: &str,
    ) -> Result<Option<String>> {
        let Some(receipt) = lookup(tx, &self.deployment.namespace, evaluation_commit)? else {
            return Ok(None);
        };
        let evaluator = &receipt.completion.fence.invocation;
        if evaluator.run != downstream.run
            || evaluator.revision != downstream.revision
            || evaluator == downstream
        {
            return Ok(None);
        }
        Ok(passes(tx, &self.deployment.namespace, required, &receipt)?
            .then(|| evaluator.task.clone()))
    }
}

pub(in crate::native_task) fn valid_slot(slot: &CheckSlot) -> bool {
    valid_key(&slot.subject_commit)
        && flow_model::asset::content_ref(&slot.contract, "contract").is_ok()
        && slot.subject.validate().is_ok()
}

#[cfg(all(
    target_os = "linux",
    any(test, feature = "sqlite-sensor-held-reader-fixture")
))]
pub(in crate::native_task) fn require_capture_pass(
    tx: &Connection,
    deployment: &Deployment,
    selection: &flow_model::native_selection::CaptureSelection,
    slot: &CheckSlot,
    evaluation_commit: &str,
) -> Result<()> {
    let [selected] = selection.batches() else {
        return Err(Rejection::Conflict.into());
    };
    if !capture_passes(tx, deployment, &selected.batch, slot, evaluation_commit)? {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

#[cfg(target_os = "linux")]
pub(in crate::native_task) fn capture_passes(
    tx: &Connection,
    deployment: &Deployment,
    batch: &flow_model::native_task::AcceptedCaptureBatch,
    slot: &CheckSlot,
    evaluation_commit: &str,
) -> Result<bool> {
    require(valid_slot(slot) && valid_key(evaluation_commit))?;
    let [materialization] = batch.materializations.as_slice() else {
        return Ok(false);
    };
    if slot.subject_commit != batch.commit || slot.subject != materialization.check_subject() {
        return Ok(false);
    }
    let Some(receipt) = lookup(tx, &deployment.namespace, evaluation_commit)? else {
        return Ok(false);
    };
    Ok(receipt.completion.fence.deployment == *deployment
        && passes(tx, &deployment.namespace, slot, &receipt)?)
}

/// The shared evidence predicate, not a submission or dispatch policy.
/// The caller selects the scope and supplies a native receipt from this snapshot.
pub(in crate::native_task) fn passes(
    tx: &Connection,
    namespace: &str,
    required: &CheckSlot,
    receipt: &Receipt,
) -> Result<bool> {
    if receipt.completion.status != OutcomeStatus::Succeeded {
        return Ok(false);
    }
    // The canonical reader checks the accepted digest, bundle, checked pin
    // and exact accepted subject provenance.
    let Some(bundle) = SqliteTaskStore::read_bundle_at(tx, namespace, &receipt.completion.commit)?
    else {
        return Ok(false);
    };
    let ProposedOutcome::Succeeded { checks, .. } = bundle.proposal() else {
        return Ok(false);
    };
    if !checks.iter().any(|check| {
        check.verdict == Verdict::Pass
            && check.contract == required.contract
            && check.subject == required.subject
    }) {
        return Ok(false);
    }
    // Match the complete declared slot as well, not a caller-supplied pair
    // combined with an unrelated subject commit.
    let evaluator = &receipt.completion.fence.invocation;
    #[cfg(target_os = "linux")]
    if evaluator.run == super::local_text_check::PREVIEW_CHECK_RUN {
        let binding = coverage::retained_preview_check(tx, namespace, evaluator)?;
        return Ok(binding.contract.check_slots().contains(required)
            && matches!(
                binding.state,
                PreviewTextCheckState::Accepted { receipt: retained, verdict: Verdict::Pass, .. }
                    if retained.as_ref() == receipt
            ));
    }
    let pin = coverage::read_contract(tx, evaluator)?.ok_or(CommandError::Format)?;
    let contract = CheckedOutputContract::parse(&pin).map_err(|_| CommandError::Format)?;
    Ok(contract.check_slots().contains(required))
}
