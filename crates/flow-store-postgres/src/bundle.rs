//! Canonical ordinary results. Artifact I/O stays outside SQL.

use super::*;
use flow_model::{
    artifact_ref::ArtifactRef,
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};
use flow_store::artifact_verification::{S3VersionReader, verify_configured_s3_version};
use flow_store::native_task::local_preview::{
    NAMESPACE, RUN, artifact_output_contract, preview_artifact,
};
use flow_store::native_task::preview_materialization::preview_outputs;
use std::time::Instant;

pub(super) fn s3_return(bundle: &ResultBundle) -> Option<&ArtifactRef> {
    match bundle.proposal() {
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Artifact(reference)),
            outputs,
            checks,
        } if outputs.is_empty() && checks.is_empty() && reference.s3_object().is_some() => {
            Some(reference)
        }
        _ => None,
    }
}

/// A managed result uses its retained codec's payload ceiling, not the raw
/// control-frame bytes limit. Recognition alone does not authorize acceptance.
pub(super) fn local_return(bundle: &ResultBundle) -> Option<&ArtifactRef> {
    match bundle.proposal() {
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Artifact(reference)),
            outputs,
            checks,
        } if outputs.is_empty()
            && checks.is_empty()
            && bundle.workspace() == NAMESPACE
            && reference.workspace_id() == NAMESPACE
            && reference.local_blob_name().is_some() =>
        {
            Some(reference)
        }
        _ => None,
    }
}

/// A runner-managed return from a configured versioned bucket: the same
/// local-preview workspace as [`local_return`], pinned to an exact version.
#[cfg(feature = "unix-control")]
pub(super) fn runner_s3_return(bundle: &ResultBundle) -> Option<&ArtifactRef> {
    s3_return(bundle).filter(|reference| {
        bundle.workspace() == NAMESPACE && reference.workspace_id() == NAMESPACE
    })
}

/// A local-CAS or configured-S3 managed return of the installed runner.
#[cfg(feature = "unix-control")]
pub(super) fn managed_return(bundle: &ResultBundle) -> Option<&ArtifactRef> {
    local_return(bundle).or_else(|| runner_s3_return(bundle))
}

pub(super) struct S3Return<'a> {
    completion: &'a Completion,
    bundle: &'a ResultBundle,
    reference: &'a ArtifactRef,
}

/// The private constructor ties trusted verification to the exact envelope,
/// including the canonical bundle and its version pin.
pub(super) struct VerifiedS3Return<'a>(S3Return<'a>);

impl<'a> S3Return<'a> {
    pub(super) fn new(
        deployment: &Deployment,
        completion: &'a Completion,
        bundle: &'a ResultBundle,
    ) -> Result<Self, Error> {
        validate(
            valid_fence(&completion.fence)
                && valid_key(&completion.commit)
                && bundle.workspace() == deployment.namespace
                && bundle.status() == completion.status
                && bundle.outcome_digest() == completion.outcome,
        )?;
        let reference = s3_return(bundle).ok_or(Rejection::Invalid)?;
        Ok(Self {
            completion,
            bundle,
            reference,
        })
    }

    pub(super) fn replay(
        &self,
        tx: &mut impl TransactionSql,
        deployment: &Deployment,
    ) -> Result<Receipt, Error> {
        checkpoint::replay_s3_return(tx, deployment, self.completion, self.bundle)
    }

    pub(super) fn byte_limit(
        &self,
        tx: &mut impl TransactionSql,
        deployment: &Deployment,
        byte_limit: u64,
    ) -> Result<u64, Error> {
        let Some(plan) = ordinary_object::read(tx, deployment)? else {
            return Ok(byte_limit);
        };
        plan.return_limit(tx, deployment, self.completion, self.bundle, byte_limit)
    }

    pub(super) fn verify(
        self,
        reader: &impl S3VersionReader,
        byte_limit: u64,
        deadline: Instant,
    ) -> Result<VerifiedS3Return<'a>, Error> {
        verify_configured_s3_version(reader, self.reference, byte_limit, deadline)
            .map_err(Error::Artifact)?;
        Ok(VerifiedS3Return(self))
    }
}

impl<'a> VerifiedS3Return<'a> {
    pub(super) fn exact(&self) -> (&'a Completion, &'a ResultBundle) {
        (self.0.completion, self.0.bundle)
    }
}

impl PostgresTasks {
    /// Accept a successful inline null, Boolean or signed 64-bit integer return.
    pub fn complete_bundle(
        &mut self,
        completion: &Completion,
        bundle: &ResultBundle,
    ) -> Result<Receipt, Error> {
        validate(
            bundle.is_inline_ordinary()
                && bundle.workspace() == self.deployment.namespace
                && bundle.status() == completion.status
                && bundle.outcome_digest() == completion.outcome,
        )?;
        self.complete_inner(completion, None, Some(bundle))
    }

    /// Accept one bounded local JSON object, an unplaced ordinary byte return,
    /// or the exact artifact-capable prerequisite of a materialization preview.
    /// The trusted preview runner supplies its CAS; no artifact I/O runs in SQL.
    #[cfg(target_os = "linux")]
    pub fn complete_local_bundle(
        &mut self,
        completion: &Completion,
        bundle: &ResultBundle,
        artifacts: &flow_store::native_artifacts::LocalArtifacts,
        byte_limit: u64,
        deadline: Instant,
    ) -> Result<Receipt, Error> {
        let id = &completion.fence.invocation;
        validate(
            self.deployment.namespace == NAMESPACE
                && valid_fence(&completion.fence)
                && (id.run == RUN || id.run == preview_materialization::RUN)
                && valid_key(&completion.commit)
                && bundle.status() == completion.status
                && bundle.outcome_digest() == completion.outcome,
        )?;
        let reference = local_return(bundle).ok_or(Rejection::Invalid)?;
        if id.run == preview_materialization::RUN {
            self.inspect(|tx| {
                let head = placement::read_head_state(tx)?;
                if preview_materialization::verify_route(tx, &self.deployment, id, &head)?
                    != preview_materialization::Role::ArtifactPrerequisite
                {
                    return Err(Rejection::Conflict.into());
                }
                Ok(())
            })?;
        }
        // Retained history needs no blob. The replay-only path cannot append
        // a new acceptance even if the observed receipt is no longer present.
        if self.lookup(&completion.commit)?.is_some() {
            return self.replay_local_bundle(completion, bundle);
        }
        let byte_limit = if id.run == RUN {
            self.inspect(|tx| {
                let Some(plan) = ordinary_object::read(tx, &self.deployment)? else {
                    validate(preview_artifact(bundle).is_some())?;
                    return Ok(byte_limit);
                };
                plan.return_limit(tx, &self.deployment, completion, bundle, byte_limit)
            })?
        } else {
            validate(preview_artifact(bundle).is_some())?;
            byte_limit
        };
        artifacts
            .verify_durable(reference, byte_limit, deadline)
            .map_err(Error::Artifact)?;
        self.complete_verified_local_bundle(completion, bundle)
    }

    /// Bind one ordinary shared artifact return. The runtime must supply a
    /// trusted reader and a version returned from a completed durable upload;
    /// neither the bundle nor its producer selects the storage configuration.
    pub fn complete_s3_bundle(
        &mut self,
        completion: &Completion,
        bundle: &ResultBundle,
        reader: &impl S3VersionReader,
        byte_limit: u64,
        deadline: Instant,
    ) -> Result<Receipt, Error> {
        let exact = S3Return::new(&self.deployment, completion, bundle)?;
        // Historic replay needs no object and cannot grant new authority.
        if self.lookup(&completion.commit)?.is_some() {
            return self.command(|tx| exact.replay(tx, &self.deployment));
        }
        let byte_limit = if self.deployment.namespace == NAMESPACE {
            self.inspect(|tx| exact.byte_limit(tx, &self.deployment, byte_limit))?
        } else {
            byte_limit
        };
        let prepared =
            checkpoint::prepare_verified_s3_return(exact.verify(reader, byte_limit, deadline)?)?;
        self.command(|tx| prepared.decide(tx, &self.deployment))
    }

    /// Read and verify canonical metadata, including on an inactive copy.
    pub fn lookup_bundle(&self, commit: &str) -> Result<Option<ResultBundle>, Error> {
        validate(valid_key(commit))?;
        self.inspect(|tx| read_bundle(tx, commit, &self.deployment))
    }
}

pub(super) fn read_bundle(
    tx: &mut Transaction<'_>,
    commit: &str,
    deployment: &Deployment,
) -> Result<Option<ResultBundle>, Error> {
    if named_returns::read_accepted(tx, commit, &deployment.namespace)?.is_some() {
        return Ok(None);
    }
    let Some(row) = tx.query_opt(
                "SELECT a.bundle, coalesce(c.batch_digest, a.outcome), a.run, a.revision, a.task,
                        a.succeeded AND NOT a.captured AND NOT a.reconciled
                          AND a.consumption IS NULL AND c.commit_id IS NULL, i.output_contract
                 FROM flow_native_v1.acceptance a LEFT JOIN flow_native_v1.source_capture c USING (commit_id)
                 JOIN flow_native_v1.invocation i ON (i.run,i.revision,i.task) = (a.run,a.revision,a.task)
                 WHERE a.commit_id = $1 AND a.bundled AND NOT i.named_only AND NOT a.named_bundle",
                &[&commit],
            )? else {
                return Ok(None);
            };
    let run: &str = row.try_get(2)?;
    if deployment.namespace == NAMESPACE {
        let id = InvocationId {
            run: run.into(),
            revision: row.try_get(3)?,
            task: row.try_get(4)?,
        };
        if let Some(contract) = ordinary_assets::read(tx, &id)? {
            // An asset task's verdicts name its own materializations.
            if !row.try_get::<_, bool>(5)? {
                return Err(Error::Invariant);
            }
            return ordinary_assets::decode_accepted(
                row.try_get(0)?,
                row.try_get(1)?,
                &contract,
                commit,
            )
            .map(Some);
        }
    }
    if let Some(plan) = ordinary_object::read(tx, deployment)? {
        let id = InvocationId {
            run: run.into(),
            revision: row.try_get(3)?,
            task: row.try_get(4)?,
        };
        let invocation = read_invocation(tx, &id, false)?.ok_or(Error::Invariant)?;
        if !row.try_get::<_, bool>(5)? {
            return Err(Error::Invariant);
        }
        return plan
            .decode_success(
                row.try_get(0)?,
                row.try_get(1)?,
                plan.codec(tx, &invocation)?,
            )
            .map(Some);
    }
    let bundle = decode_bytes(row.try_get(0)?, row.try_get(1)?, &deployment.namespace)?;
    if materialization::is_late_pin(row.try_get(6)?)
        || materialization::late_s3_outputs(&bundle).is_some()
    {
        let id = InvocationId {
            run: run.into(),
            revision: row.try_get(3)?,
            task: row.try_get(4)?,
        };
        if !row.try_get::<_, bool>(5)?
            || materialization::late_s3_outputs(&bundle).is_none()
            || !materialization::late_route(tx, &id)?
        {
            return Err(Error::Invariant);
        }
    }
    if bundle.checked_materialized_outputs().is_some() {
        let id = InvocationId {
            run: run.into(),
            revision: row.try_get(3)?,
            task: row.try_get(4)?,
        };
        if !row.try_get::<_, bool>(5)? {
            return Err(Error::Invariant);
        }
        let invocation = read_invocation(tx, &id, false)?.ok_or(Error::Invariant)?;
        let raw = coverage::read_contract(tx, &id)?.ok_or(Error::Invariant)?;
        let contract = coverage::check_pin(
            tx,
            &id,
            &invocation.invocation.output_contract,
            &deployment.namespace,
            &raw,
        )?;
        if !contract.matches(&bundle, false) {
            return Err(Error::Invariant);
        }
    }
    let materialization = run == preview_materialization::RUN
        || preview_outputs(&bundle).is_some()
        || bundle.mixed_outputs().is_some();
    if materialization || preview_artifact(&bundle).is_some() {
        let id = InvocationId {
            run: run.into(),
            revision: row.try_get(3)?,
            task: row.try_get(4)?,
        };
        let head = placement::read_head_state(tx)?;
        if !row.try_get::<_, bool>(5)? {
            return Err(Error::Invariant);
        }
        let shape = if materialization {
            preview_materialization::verify_bundle(tx, deployment, &id, &head, commit, &bundle)
        } else if !local_preview::has_marker(tx)?
            || head.revision.is_some()
            || head.installed_preview
        {
            Err(Error::Invariant)
        } else {
            let invocation = read_invocation(tx, &id, false)?.ok_or(Error::Invariant)?;
            validate_artifact_invocation(tx, &invocation)
        };
        shape.map_err(|err| match err {
            Error::Rejected(_) => Error::Invariant,
            other => other,
        })?;
    }
    Ok(Some(bundle))
}

/// The caller checks store identity and the acceptance shape. Definition and
/// revision are separate pins for a linked preview, not interchangeable digests.
pub(super) fn validate_artifact_invocation(
    tx: &mut impl TransactionSql,
    invocation: &LockedInvocation,
) -> Result<(), Error> {
    let pins = &invocation.invocation;
    if !invocation.ordinary
        || invocation.placement.is_some()
        || !pins.is_valid()
        || pins.id.run != RUN
        || !valid_digest(&pins.id.revision)
        || pins.output_contract != artifact_output_contract()
        || !write_scope::matches_declaration(tx, &pins.id, None)?
    {
        return Err(Rejection::Conflict.into());
    }
    // Admission and resume check graph pins. At acceptance, the exact fenced
    // invocation's immutable output contract is the authority for its shape.
    Ok(())
}

pub(super) fn decode_bytes(
    bytes: &[u8],
    digest: &str,
    namespace: &str,
) -> Result<ResultBundle, Error> {
    let bundle = ResultBundle::parse(bytes).map_err(|_| Error::Invariant)?;
    if !(bundle.is_inline_ordinary()
        || s3_return(&bundle).is_some()
        || preview_artifact(&bundle).is_some()
        || preview_outputs(&bundle).is_some()
        || preview_materialization::mixed_reference(&bundle).is_some()
        || bundle.empty_outputs().is_some()
        || materialization::s3_outputs(&bundle).is_some()
        || materialization::checked_s3_outputs(&bundle).is_some()
        || materialization::late_s3_outputs(&bundle).is_some()
        || ordinary_assets::local_outputs(&bundle).is_some())
        || bundle.workspace() != namespace
        || bundle.canonical_bytes() != bytes
        || bundle.outcome_digest() != digest
    {
        return Err(Error::Invariant);
    }
    Ok(bundle)
}

pub(super) fn validate_history(tx: &mut Transaction<'_>, namespace: &str) -> Result<(), Error> {
    tx.execute(
        "DECLARE restored_bundles NO SCROLL CURSOR FOR
         SELECT a.bundle, coalesce(c.batch_digest, a.outcome), i.run, i.revision, i.task, i.output_contract,
                i.required_outputs, a.succeeded, c.batch_digest IS NOT NULL, i.ordinary_retry_delay_ms IS NOT NULL,
                a.captured OR a.reconciled OR a.consumption IS NOT NULL, i.named_only OR i.named_returns IS NOT NULL OR coalesce(a.named_bundle, false), a.commit_id
         FROM flow_native_v1.invocation i LEFT JOIN flow_native_v1.acceptance a USING (run,revision,task)
         LEFT JOIN flow_native_v1.source_capture c ON c.commit_id = a.commit_id
         WHERE i.required_outputs IS NOT NULL OR a.bundled OR i.output_contract = $1 OR i.named_only OR i.named_returns IS NOT NULL OR a.named_bundle",
        &[&flow_model::result_bundle::late_reported_output_contract()],
    )?;
    loop {
        let rows = tx.query("FETCH FORWARD 64 FROM restored_bundles", &[])?;
        if rows.is_empty() {
            break;
        }
        for row in rows {
            if row.try_get::<_, bool>(11)? {
                if let Some(commit) = row.try_get::<_, Option<&str>>(12)? {
                    named_returns::read_accepted(tx, commit, namespace)?;
                } else {
                    let id = InvocationId {
                        run: row.try_get(2)?,
                        revision: row.try_get(3)?,
                        task: row.try_get(4)?,
                    };
                    named_returns::read_contract(tx, &id)?.ok_or(Error::Invariant)?;
                }
                continue;
            }
            let bytes: Option<&[u8]> = row.try_get(0)?;
            let bundle = bytes
                .map(|bytes| decode_bytes(bytes, row.try_get(1)?, namespace))
                .transpose()?;
            // Generic restore has no authority to recover a local CAS.
            if bundle.as_ref().is_some_and(|b| {
                preview_artifact(b).is_some()
                    || preview_outputs(b).is_some()
                    || b.mixed_outputs().is_some()
            }) {
                return Err(Error::Invariant);
            }
            if row.try_get::<_, bool>(9)?
                && !bundle
                    .as_ref()
                    .is_some_and(ResultBundle::is_inline_ordinary)
            {
                return Err(Error::Invariant);
            }
            if row.try_get::<_, bool>(8)?
                && !bundle
                    .as_ref()
                    .is_some_and(|b| materialization::s3_outputs(b).is_some())
            {
                return Err(Error::Invariant);
            }
            let id = InvocationId {
                run: row.try_get(2)?,
                revision: row.try_get(3)?,
                task: row.try_get(4)?,
            };
            let digest = row.try_get(5)?;
            if materialization::is_late_pin(digest) {
                if !materialization::late_route(tx, &id)?
                    || (row.try_get::<_, Option<bool>>(7)? == Some(true)
                        && !bundle
                            .as_ref()
                            .is_some_and(|b| materialization::late_s3_outputs(b).is_some()))
                    || (row.try_get::<_, Option<bool>>(7)? != Some(true) && bundle.is_some())
                    || row.try_get::<_, Option<bool>>(10)? == Some(true)
                {
                    return Err(Error::Invariant);
                }
            } else if let Some(raw) = row.try_get::<_, Option<&str>>(6)? {
                let contract = coverage::check_pin(tx, &id, digest, namespace, raw)?;
                let succeeded: Option<bool> = row.try_get(7)?;
                if (succeeded == Some(true)
                    && !bundle.as_ref().is_some_and(|b| contract.matches(b, false)))
                    || (succeeded != Some(true) && bundle.is_some())
                    || (contract.standalone_only()
                        && row.try_get::<_, Option<bool>>(10)? == Some(true))
                {
                    return Err(Error::Invariant);
                }
            } else if bundle.as_ref().is_some_and(coverage::has_semantic_outputs) {
                return Err(Error::Invariant);
            }
        }
    }
    tx.batch_execute("CLOSE restored_bundles")?;
    Ok(())
}
