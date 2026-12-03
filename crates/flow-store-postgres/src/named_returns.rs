//! Shared-store embedding of the required named ordinary return contract.

use super::*;
use flow_model::result_bundle::{NamedReturnBundle, NamedReturnContract};
use flow_store::artifact_verification::named_returns::NamedReturnStorage;
pub(super) use flow_store::native_task::named_return_evidence as evidence;
use std::time::Instant;

pub(super) fn read_raw(
    tx: &mut impl TransactionSql,
    id: &InvocationId,
) -> Result<Option<Vec<u8>>, Error> {
    let Some(row) = tx.query_opt(
        "SELECT named_only, named_returns FROM flow_native_v1.invocation WHERE (run,revision,task) = ($1,$2,$3)",
        &params(id),
    )? else { return Ok(None) };
    match (row.try_get(0)?, row.try_get(1)?) {
        (true, Some(bytes)) => Ok(Some(bytes)),
        (false, None) => Ok(None),
        _ => Err(Error::Invariant),
    }
}

pub(super) fn read_contract(
    tx: &mut impl TransactionSql,
    id: &InvocationId,
) -> Result<Option<NamedReturnContract>, Error> {
    let Some(bytes) = read_raw(tx, id)? else {
        return Ok(None);
    };
    let stored = read_invocation(tx, id, false)?.ok_or(Error::Invariant)?;
    evidence::retained_contract(&bytes, &stored.invocation)
        .ok_or(Error::Invariant)
        .map(Some)
}

impl PostgresTasks {
    /// Internal embedding: bind a trusted named-only ordinary invocation.
    #[doc(hidden)]
    pub fn submit_named_returns(
        &mut self,
        invocation: &Invocation,
        contract: &NamedReturnContract,
    ) -> Result<(), Error> {
        self.submit_bound(
            invocation,
            None,
            &[],
            None,
            None,
            Some(placement::CompletionPin::Named(contract)),
        )
    }

    /// Accept exact durable shared object versions; SQL never opens the objects.
    #[doc(hidden)]
    pub fn complete_named_bundle(
        &mut self,
        completion: &Completion,
        bundle: &NamedReturnBundle,
        storage: &NamedReturnStorage<'_>,
        byte_limit: u64,
        deadline: Instant,
    ) -> Result<Receipt, Error> {
        validate(
            valid_fence(&completion.fence)
                && valid_key(&completion.commit)
                && evidence::matches_completion(bundle, completion, &self.deployment.namespace)
                && bundle
                    .artifacts()
                    .all(|artifact| artifact.s3_object().is_some()),
        )?;
        let contract = self.command(|tx| {
            if tx.query_opt(LOOKUP, &[&completion.commit])?.is_some() {
                return Ok(None);
            }
            let fence = &completion.fence;
            if fence.deployment != self.deployment {
                return Err(Rejection::Stale.into());
            }
            let invocation = lock_invocation(tx, &fence.invocation)?;
            active_fence(tx, invocation.as_ref(), fence)?;
            Ok(Some(
                read_contract(tx, &fence.invocation)?.ok_or(Rejection::Conflict)?,
            ))
        })?;
        let named = match &contract {
            Some(contract) => evidence::Evidence::Verified(
                storage
                    .verify(
                        &self.deployment.namespace,
                        contract,
                        bundle,
                        byte_limit,
                        deadline,
                    )
                    .map_err(Error::Artifact)?,
            ),
            None => evidence::Evidence::Replay(bundle),
        };
        self.accept_named(completion, named)
    }

    /// Recover the canonical named proposal and original receipt from metadata,
    /// including on a matching inactive copy.
    #[doc(hidden)]
    pub fn lookup_named_bundle(
        &self,
        commit: &str,
    ) -> Result<Option<(Receipt, NamedReturnBundle)>, Error> {
        validate(valid_key(commit))?;
        self.inspect(|tx| read_accepted(tx, commit, &self.deployment.namespace))
    }
}

pub(super) fn read_accepted(
    tx: &mut impl TransactionSql,
    commit: &str,
    namespace: &str,
) -> Result<Option<(Receipt, NamedReturnBundle)>, Error> {
    let Some(row) = tx.query_opt(LOOKUP, &[&commit])? else {
        return Ok(None);
    };
    validate_accepted(tx, &row, namespace)
}

pub(super) fn validate_accepted(
    tx: &mut impl TransactionSql,
    row: &Row,
    namespace: &str,
) -> Result<Option<(Receipt, NamedReturnBundle)>, Error> {
    if !row.try_get::<_, bool>("cutoff_valid")? {
        return Err(Error::Invariant);
    }
    let accepted = receipt(row.clone(), namespace);
    let named: bool = row.try_get("named_bundle")?;
    let Some(contract) = read_contract(tx, &accepted.completion.fence.invocation)? else {
        return if named {
            Err(Error::Invariant)
        } else {
            Ok(None)
        };
    };
    if named != (accepted.completion.status == OutcomeStatus::Succeeded) {
        return Err(Error::Invariant);
    }
    if !valid_fence(&accepted.completion.fence)
        || !valid_digest(&accepted.completion.outcome)
        || row.try_get::<_, bool>(10)?
        || row.try_get::<_, Option<&str>>(12)?.is_some()
        || row.try_get::<_, bool>("reconciled")?
        || tx
            .query_opt(
                "SELECT 1 FROM flow_native_v1.source_capture WHERE commit_id = $1",
                &[&accepted.completion.commit],
            )?
            .is_some()
    {
        return Err(Error::Invariant);
    }
    let Some(bytes) = row.try_get::<_, Option<&[u8]>>(11)? else {
        return if accepted.completion.status == OutcomeStatus::Failed {
            Ok(None)
        } else {
            Err(Error::Invariant)
        };
    };
    let bundle = NamedReturnBundle::parse_named(bytes, &contract).map_err(|_| Error::Invariant)?;
    if bundle.canonical_bytes() != bytes
        || !evidence::matches_completion(&bundle, &accepted.completion, namespace)
        || !bundle
            .artifacts()
            .all(|artifact| artifact.s3_object().is_some())
    {
        return Err(Error::Invariant);
    }
    Ok(Some((accepted, bundle)))
}
