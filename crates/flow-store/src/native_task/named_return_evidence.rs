//! Shared metadata predicates for the two native named-return embeddings.

use crate::artifact_verification::named_returns::VerifiedNamedReturns;
use flow_model::{
    native_task::{Completion, Invocation, LossPolicy},
    result_bundle::{NamedReturnBundle, NamedReturnContract},
};

pub fn matches_invocation(contract: &NamedReturnContract, invocation: &Invocation) -> bool {
    invocation.is_valid()
        && invocation.loss_policy == LossPolicy::Hold
        && invocation.id.run != "local-materialization-v1"
        && (invocation.id.run != "local-preview-v1"
            || invocation.definition == invocation.id.revision)
        && contract.task().definition_id().strip_prefix("definition:")
            == Some(invocation.definition.as_str())
        && contract.task().task_path() == invocation.id.task
        && contract.digest() == invocation.output_contract
}

pub fn retained_contract(bytes: &[u8], invocation: &Invocation) -> Option<NamedReturnContract> {
    let contract = NamedReturnContract::parse(bytes).ok()?;
    (contract.canonical_bytes() == bytes && matches_invocation(&contract, invocation))
        .then_some(contract)
}

pub fn matches_completion(
    bundle: &NamedReturnBundle,
    completion: &Completion,
    namespace: &str,
) -> bool {
    bundle.workspace() == namespace
        && bundle.status() == completion.status
        && bundle.outcome_digest() == completion.outcome
}

pub enum Evidence<'a> {
    Replay(&'a NamedReturnBundle),
    Verified(VerifiedNamedReturns<'a>),
}

impl Evidence<'_> {
    pub fn bundle(&self) -> &NamedReturnBundle {
        match self {
            Self::Replay(bundle) => bundle,
            Self::Verified(verified) => verified.bundle(),
        }
    }

    pub fn check_verified(&self, contract: &NamedReturnContract) -> Result<(), flow_model::Error> {
        let Self::Verified(verified) = self else {
            return Err(flow_model::Error("NAMED_RETURN_REPLAY_MISSING"));
        };
        if verified.contract() != contract {
            return Err(flow_model::Error("NAMED_RETURN_MISMATCH"));
        }
        if std::time::Instant::now() >= verified.deadline() {
            return Err(flow_model::Error("ARTIFACT_DEADLINE"));
        }
        Ok(())
    }
}
