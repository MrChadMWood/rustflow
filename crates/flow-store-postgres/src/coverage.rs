//! Required output pins and exact completion coverage.
use super::*;
use flow_model::result_bundle::{
    AssetOutputContract, CheckedOutputContract, EmptyOutputContract, MaterializedOutputContract,
    MixedOutputContract, ResultBundle,
};
use flow_store::native_task::local_preview::RUN;

pub(super) enum RequiredOutputs {
    /// An ordinary asset task's declared outputs; matching needs the commit.
    Asset(AssetOutputContract),
    Empty(EmptyOutputContract),
    Materialized(MaterializedOutputContract),
    Mixed(MixedOutputContract),
    Checked(CheckedOutputContract),
}

impl RequiredOutputs {
    pub(super) fn standalone_only(&self) -> bool {
        matches!(self, Self::Checked(_))
            || matches!(self, Self::Materialized(pin) if pin.is_sliced())
    }

    /// Exact coverage of one completion. Only an asset pin needs the commit:
    /// its check subjects name this commit's own materializations.
    pub(super) fn matches_completion(
        &self,
        bundle: &ResultBundle,
        local_materialization: bool,
        commit: &str,
    ) -> bool {
        match self {
            Self::Asset(contract) => ordinary_assets::matches_success(contract, bundle, commit),
            _ => self.matches(bundle, local_materialization),
        }
    }

    pub(super) fn matches(&self, bundle: &ResultBundle, local_materialization: bool) -> bool {
        match self {
            // Restored or uncommitted evidence cannot establish the subjects.
            Self::Asset(_) => false,
            // The caller has already checked the preview role. The pinned
            // contract is exact for empty coverage regardless of storage;
            // only materialized outputs need backend-specific artifact checks.
            Self::Empty(contract) => contract.matches(bundle),
            Self::Checked(contract) => {
                !local_materialization
                    && materialization::checked_s3_outputs(bundle).is_some()
                    && contract.matches(bundle)
            }
            Self::Mixed(contract) => {
                local_materialization
                    && preview_materialization::mixed_reference(bundle).is_some()
                    && contract.matches(bundle)
            }
            Self::Materialized(contract) => {
                contract.matches(bundle)
                    && if local_materialization {
                        flow_store::native_task::preview_materialization::preview_outputs(bundle)
                            .is_some()
                    } else {
                        super::materialization::s3_outputs(bundle).is_some()
                    }
            }
        }
    }
}

pub(super) fn has_semantic_outputs(bundle: &ResultBundle) -> bool {
    bundle.empty_outputs().is_some()
        || bundle.materialized_outputs().is_some()
        || bundle.checked_materialized_outputs().is_some()
        || bundle.mixed_outputs().is_some()
        || bundle.late_reported_materializations().is_some()
}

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
            None,
        )
    }

    /// Accept exactly the required completed-empty outputs under the task fence.
    /// Standalone preview coverage uses this same transaction without CAS access.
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
    tx: &mut impl TransactionSql,
    id: &InvocationId,
) -> Result<Option<String>, Error> {
    Ok(tx
        .query_one(
            "SELECT required_outputs FROM flow_native_v1.invocation
        WHERE (run,revision,task) = ($1,$2,$3)",
            &params(id),
        )?
        .try_get(0)?)
}

pub(super) fn check_pin(
    tx: &mut impl TransactionSql,
    id: &InvocationId,
    digest: &str,
    namespace: &str,
    raw: &str,
) -> Result<RequiredOutputs, Error> {
    if AssetOutputContract::is_pin(raw) {
        // Only the ordinary asset route retains this pin; `read` checks the
        // route, the canonical pin, its digest and the declared writes.
        let contract = ordinary_assets::read(tx, id)?.ok_or(Error::Invariant)?;
        if namespace != flow_store::native_task::local_preview::NAMESPACE
            || contract.canonical_json() != raw
            || contract.digest() != digest
        {
            return Err(Error::Invariant);
        }
        return Ok(RequiredOutputs::Asset(contract));
    }
    if let Ok(contract) = CheckedOutputContract::parse(raw) {
        let writes = contract.writes(namespace).map_err(|_| Error::Invariant)?;
        if !standalone(tx, id)?
            || contract.digest() != digest
            || !write_scope::matches_declaration(tx, id, Some(&writes))?
            || !materialization::subjects_exist(tx, id, namespace, &contract)?
        {
            return Err(Error::Invariant);
        }
        return Ok(RequiredOutputs::Checked(contract));
    }
    // The mixed pin is not a generic or restored output contract. The actual
    // preview role and exact plan are also checked by the admission/completion paths.
    if id.run == preview_materialization::RUN
        && let Ok(contract) = MixedOutputContract::parse(raw)
    {
        let writes = contract.writes(namespace).map_err(|_| Error::Invariant)?;
        if contract.digest() != digest || !write_scope::matches_declaration(tx, id, Some(&writes))?
        {
            return Err(Error::Invariant);
        }
        return Ok(RequiredOutputs::Mixed(contract));
    }
    if let Ok(contract) = EmptyOutputContract::parse(raw)
        && contract.digest() == digest
    {
        let writes = contract.writes(namespace).map_err(|_| Error::Invariant)?;
        if !write_scope::matches_declaration(tx, id, Some(&writes))? {
            return Err(Error::Invariant);
        }
        return Ok(RequiredOutputs::Empty(contract));
    }
    let materialized = MaterializedOutputContract::parse(raw).map_err(|_| Error::Invariant)?;
    let writes = materialized
        .writes(namespace)
        .map_err(|_| Error::Invariant)?;
    if materialized.digest() != digest || !write_scope::matches_declaration(tx, id, Some(&writes))?
    {
        return Err(Error::Invariant);
    }
    if materialized.is_sliced() && !standalone(tx, id)? {
        return Err(Error::Invariant);
    }
    Ok(RequiredOutputs::Materialized(materialized))
}

fn standalone(tx: &mut impl TransactionSql, id: &InvocationId) -> Result<bool, Error> {
    Ok(id.run != RUN
        && id.run != preview_materialization::RUN
        && !id
            .run
            .starts_with(flow_model::native_task::TRIGGER_RUN_PREFIX)
        && tx
            .query_one(
                "SELECT NOT retry_safe AND ordinary_retry_delay_ms IS NULL
                    AND cardinality(predecessors) = 0 AND placement IS NULL
                    AND capture_contract IS NULL AND protected_binding IS NULL
                    AND consumption_contract IS NULL AND protected_consumption IS NULL
                    AND NOT once_only AND NOT gated_dispatch
             FROM flow_native_v1.invocation WHERE (run,revision,task) = ($1,$2,$3)",
                &params(id),
            )?
            .try_get(0)?)
}

pub(super) fn validate_pin(
    tx: &mut impl TransactionSql,
    invocation: &Invocation,
    namespace: &str,
) -> Result<(), Error> {
    if materialization::is_late_pin(&invocation.output_contract) {
        return if materialization::late_route(tx, &invocation.id)? {
            Ok(())
        } else {
            Err(Error::Invariant)
        };
    }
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
    tx: &mut impl TransactionSql,
    invocation: &Invocation,
    completion: &Completion,
    bundle: Option<&ResultBundle>,
    namespace: &str,
) -> Result<(), Error> {
    if materialization::is_late_pin(&invocation.output_contract) {
        if !materialization::late_route(tx, &invocation.id)?
            || match completion.status {
                OutcomeStatus::Succeeded => {
                    bundle.and_then(materialization::late_s3_outputs).is_none()
                }
                OutcomeStatus::Failed => bundle.is_some(),
            }
        {
            return Err(Rejection::Conflict.into());
        }
        return Ok(());
    }
    let Some(raw) = read_contract(tx, &invocation.id)? else {
        return if !bundle.is_some_and(has_semantic_outputs) {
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
    if !bundle.is_some_and(|b| {
        contract.matches_completion(
            b,
            invocation.id.run == preview_materialization::RUN,
            &completion.commit,
        )
    }) {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}
