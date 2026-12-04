//! Exact checked-materialization evidence as a native submission prerequisite.

use super::*;
use flow_model::{
    check::Verdict,
    identity::blob_digest,
    result_bundle::{CheckSlot, CheckedOutputContract, ProposedOutcome},
};

impl PostgresTasks {
    /// Submit standalone ordinary work only after a selected accepted evaluation
    /// in the same run and revision passes the exact required check slot.
    /// False means no work was registered by this call.
    ///
    /// The caller supplies the ungated input digest. The stored digest binds
    /// those inputs, the slot and the evaluator commit. The evaluator becomes
    /// an ordinary required-success predecessor. This trusted planner port
    /// does not select "latest" or reread artifact bytes.
    pub fn submit_after_exact_check(
        &mut self,
        invocation: &Invocation,
        required: &CheckSlot,
        evaluation_commit: &str,
    ) -> Result<bool, Error> {
        validate(
            invocation.is_valid()
                && invocation.id.run != flow_store::native_task::local_preview::RUN
                && invocation.id.run != preview_materialization::RUN
                && !invocation
                    .id
                    .run
                    .starts_with(flow_model::native_task::TRIGGER_RUN_PREFIX)
                && valid_key(evaluation_commit)
                && valid_key(&required.subject_commit)
                && flow_model::asset::content_ref(&required.contract, "contract").is_ok()
                && required.subject.validate().is_ok(),
        )?;
        self.command(|tx| {
            let Some(predecessor) = exact_check_predecessor(
                tx,
                &self.deployment,
                &invocation.id,
                required,
                evaluation_commit,
            )?
            else {
                return Ok(false);
            };
            let mut bound = invocation.clone();
            let mut input = b"rustflow/native-exact-check-prerequisite/v1\0".to_vec();
            input.extend(
                serde_json::to_vec(&(&invocation.inputs, required, evaluation_commit))
                    .map_err(|_| Rejection::Invalid)?,
            );
            bound.inputs = blob_digest(&input);
            // Use the ordinary submission path under the same active-deployment
            // lock. The same-run/revision check and self-edge refusal above the
            // insert make this singleton predecessor list canonical.
            placement::submit_bound_in(tx, &bound, None, &[predecessor], None, None, None)?;
            Ok(true)
        })
    }
}

fn exact_check_predecessor(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
    downstream: &InvocationId,
    required: &CheckSlot,
    evaluation_commit: &str,
) -> Result<Option<String>, Error> {
    let Some(receipt) = lookup_receipt(tx, evaluation_commit, &deployment.namespace)? else {
        return Ok(None);
    };
    let evaluator = receipt.completion.fence.invocation;
    if receipt.completion.status != OutcomeStatus::Succeeded
        || evaluator.run != downstream.run
        || evaluator.revision != downstream.revision
        || evaluator == *downstream
    {
        return Ok(None);
    }
    // The native reader verifies the accepted bundle, checked pin, and exact
    // prior subject provenance. The acceptance has one commit per invocation,
    // so the ordinary edge will carry this same commit and outcome on claim.
    let Some(bundle) = bundle::read_bundle(tx, evaluation_commit, deployment)? else {
        return Ok(None);
    };
    if bundle.checked_materialized_outputs().is_none() {
        return Ok(None);
    }
    let ProposedOutcome::Succeeded { checks, .. } = bundle.proposal() else {
        return Ok(None);
    };
    if !checks.iter().any(|check| {
        check.verdict == Verdict::Pass
            && check.contract == required.contract
            && check.subject == required.subject
    }) {
        return Ok(None);
    }
    // The matching verdict alone does not bind the caller's subject commit.
    let raw = coverage::read_contract(tx, &evaluator)?.ok_or(Error::Invariant)?;
    let contract = CheckedOutputContract::parse(&raw).map_err(|_| Error::Invariant)?;
    Ok(contract
        .check_slots()
        .contains(required)
        .then_some(evaluator.task))
}
