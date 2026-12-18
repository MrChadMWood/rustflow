//! Shared-store embedding of the required named ordinary return contract.

use super::*;
use flow_model::result_bundle::{NamedReturnBundle, NamedReturnContract};
use flow_store::artifact_verification::named_returns::NamedReturnStorage;
use flow_store::native_task::local_preview::RUN;
pub(super) use flow_store::native_task::named_return_evidence as evidence;
use std::time::Instant;

pub(super) enum Storage {
    VersionedS3,
    LocalPreview,
}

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
        self.complete_verified_named(completion, bundle, storage, byte_limit, deadline, |named| {
            self.accept_named(completion, named)
        })
    }

    fn complete_verified_named(
        &self,
        completion: &Completion,
        bundle: &NamedReturnBundle,
        storage: &NamedReturnStorage<'_>,
        byte_limit: u64,
        deadline: Instant,
        accept: impl FnOnce(evidence::Evidence<'_>) -> Result<Receipt, Error>,
    ) -> Result<Receipt, Error> {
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
        // The verification proof borrows the exact contract, so acceptance
        // runs within this scope (but outside the preflight transaction).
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
        accept(named)
    }

    /// Admit only a stock local producer's staged JSON pair using the trusted
    /// local verifier. The generic named command remains S3-only.
    #[cfg(target_os = "linux")]
    #[doc(hidden)]
    pub fn complete_local_named_staged(
        &mut self,
        attempt: &flow_store::native_task::LocalNamedAttempt,
        cas: &flow_store::native_artifacts::LocalArtifacts,
        deadline: Instant,
    ) -> Result<Receipt, Error> {
        let bundle = attempt.installed_bundle().ok_or(Rejection::Conflict)?;
        let completion = attempt
            .expected_completion(true, None)
            .map_err(|_| Error::Invariant)?;
        validate(
            completion.fence.invocation.run == RUN
                && evidence::matches_completion(bundle, &completion, &self.deployment.namespace)
                && bundle
                    .artifacts()
                    .all(|artifact| artifact.s3_object().is_none()),
        )?;
        self.complete_verified_named(
            &completion,
            bundle,
            &NamedReturnStorage::default().with_local(cas),
            flow_model::ordinary_object::MAX_OBJECT_BYTES,
            deadline,
            |named| self.accept_stock_named(&completion, None, Some(named)),
        )
    }

    #[cfg(target_os = "linux")]
    #[doc(hidden)]
    pub fn fail_local_named_attempt(
        &mut self,
        attempt: &flow_store::native_task::LocalNamedAttempt,
        failure: Option<flow_model::ordinary_object::AttemptFailure>,
    ) -> Result<Receipt, Error> {
        let completion = attempt
            .expected_completion(false, failure)
            .map_err(|_| Error::Invariant)?;
        self.accept_stock_named(&completion, None, None)
    }

    #[cfg(target_os = "linux")]
    #[doc(hidden)]
    pub fn retains_local_named_attempt(
        &self,
        attempt: &flow_store::native_task::LocalNamedAttempt,
        expected: &Completion,
    ) -> Result<bool, Error> {
        self.inspect(|tx| {
            if expected.status == OutcomeStatus::Succeeded {
                Ok(
                    read_local_accepted(tx, &expected.commit, &self.deployment)?.is_some_and(
                        |(receipt, bundle)| {
                            receipt.completion == *expected
                                && attempt.installed_bundle() == Some(&bundle)
                        },
                    ),
                )
            } else {
                Ok(
                    lookup_receipt(tx, &expected.commit, &self.deployment.namespace)?
                        .is_some_and(|receipt| receipt.completion == *expected),
                )
            }
        })
    }

    #[cfg(target_os = "linux")]
    #[doc(hidden)]
    pub fn complete_local_named_consumer(
        &mut self,
        attempt: &flow_store::native_task::LocalNamedConsumer,
        bundle: Option<&flow_model::result_bundle::ResultBundle>,
        failure: Option<flow_model::ordinary_object::AttemptFailure>,
    ) -> Result<Receipt, Error> {
        self.accept_stock_named(&attempt.expected_completion(bundle, failure), bundle, None)
    }

    #[cfg(target_os = "linux")]
    #[doc(hidden)]
    pub fn retains_local_named_consumer(
        &self,
        attempt: &flow_store::native_task::LocalNamedConsumer,
        bundle: Option<&flow_model::result_bundle::ResultBundle>,
        failure: Option<flow_model::ordinary_object::AttemptFailure>,
    ) -> Result<bool, Error> {
        let expected = attempt.expected_completion(bundle, failure);
        self.inspect(|tx| {
            let Some(row) = tx.query_opt(LOOKUP, &[&expected.commit])? else {
                return Ok(false);
            };
            Ok(
                receipt(row.clone(), &self.deployment.namespace).completion == expected
                    && row.try_get::<_, Option<&[u8]>>(11)?
                        == bundle.map(|bundle| bundle.canonical_bytes()),
            )
        })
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
    validate_accepted_storage(tx, row, namespace, Storage::VersionedS3)
}

pub(super) fn read_local_accepted(
    tx: &mut impl TransactionSql,
    commit: &str,
    deployment: &Deployment,
) -> Result<Option<(Receipt, NamedReturnBundle)>, Error> {
    let Some(row) = tx.query_opt(LOOKUP, &[&commit])? else {
        return Ok(None);
    };
    let retained =
        validate_accepted_storage(tx, &row, &deployment.namespace, Storage::LocalPreview)?;
    if let Some((receipt, _)) = &retained {
        let completion = &receipt.completion;
        // The fence names its worker's recorded incarnation. After a
        // deliberate restore activation, an accepted producer keeps the
        // earlier incarnation that admitted it; callers that require one
        // original authority compare the fence themselves.
        if completion.fence.deployment.namespace != deployment.namespace
            || completion.fence.invocation.run != RUN
            || completion.fence.epoch != 1
            || completion.commit != format!("local:{}", completion.fence.attempt)
        {
            return Err(Error::Invariant);
        }
    }
    Ok(retained)
}

pub(super) fn validate_accepted_storage(
    tx: &mut impl TransactionSql,
    row: &Row,
    namespace: &str,
    storage: Storage,
) -> Result<Option<(Receipt, NamedReturnBundle)>, Error> {
    if !row.try_get::<_, bool>("cutoff_valid")? {
        return Err(Error::Invariant);
    }
    let accepted = preview_completion::checked_receipt(row.clone(), namespace)?;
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
        || !bundle.artifacts().all(|artifact| match storage {
            Storage::VersionedS3 => artifact.s3_object().is_some(),
            Storage::LocalPreview => artifact.s3_object().is_none(),
        })
    {
        return Err(Error::Invariant);
    }
    Ok(Some((accepted, bundle)))
}
