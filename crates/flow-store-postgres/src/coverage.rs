//! Required completed-empty output coverage, not materialization.
use super::*;
use flow_model::result_bundle::{EmptyOutputContract, ResultBundle};

impl PostgresTasks {
    /// Pin exact required coverage and its planner-resolved whole-asset scopes.
    pub fn submit_empty_outputs(
        &mut self,
        invocation: &Invocation,
        contract: &EmptyOutputContract,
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

    /// Accept exactly the required completed-empty outputs under the task fence.
    pub fn complete_empty_outputs(
        &mut self,
        completion: &Completion,
        bundle: &ResultBundle,
    ) -> Result<Receipt, Error> {
        validate(
            bundle.empty_outputs().is_some()
                && bundle.workspace() == self.deployment.namespace
                && completion.status == bundle.status()
                && completion.outcome == bundle.outcome_digest(),
        )?;
        self.complete_inner(completion, None, Some(bundle))
    }
}

pub(super) fn read_contract(
    tx: &mut Transaction<'_>,
    id: &InvocationId,
) -> Result<Option<String>, Error> {
    Ok(tx
        .query_one(
            "SELECT empty_output_contract FROM flow_native_v1.invocation
        WHERE (run,revision,task) = ($1,$2,$3)",
            &params(id),
        )?
        .try_get(0)?)
}

pub(super) fn check_pin(
    tx: &mut Transaction<'_>,
    id: &InvocationId,
    digest: &str,
    namespace: &str,
    raw: &str,
) -> Result<EmptyOutputContract, Error> {
    let contract = EmptyOutputContract::parse(raw).map_err(|_| Error::Invariant)?;
    let writes = contract.writes(namespace).map_err(|_| Error::Invariant)?;
    if contract.digest() != digest || !write_scope::matches_declaration(tx, id, Some(&writes))? {
        return Err(Error::Invariant);
    }
    Ok(contract)
}

pub(super) fn validate_pin(
    tx: &mut Transaction<'_>,
    invocation: &Invocation,
    namespace: &str,
) -> Result<(), Error> {
    if let Some(raw) = read_contract(tx, &invocation.id)? {
        check_pin(
            tx,
            &invocation.id,
            &invocation.output_contract,
            namespace,
            &raw,
        )?;
    }
    Ok(())
}

pub(super) fn validate_completion(
    tx: &mut Transaction<'_>,
    invocation: &Invocation,
    completion: &Completion,
    bundle: Option<&ResultBundle>,
    namespace: &str,
) -> Result<(), Error> {
    let Some(raw) = read_contract(tx, &invocation.id)? else {
        return if bundle.and_then(ResultBundle::empty_outputs).is_none() {
            Ok(())
        } else {
            Err(Rejection::Conflict.into())
        };
    };
    let contract = check_pin(
        tx,
        &invocation.id,
        &invocation.output_contract,
        namespace,
        &raw,
    )?;
    // Failure records no coverage and keeps the reservation held.
    if completion.status == OutcomeStatus::Failed && bundle.is_none() {
        return Ok(());
    }
    if !bundle.is_some_and(|b| contract.matches(b)) {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}
