//! Canonical ordinary results. Artifact I/O stays outside SQL.

use super::*;
use flow_model::{
    artifact_ref::ArtifactRef,
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};
use flow_store::artifact_verification::{S3VersionReader, verify_configured_s3_version};
use std::time::Instant;

fn s3_return(bundle: &ResultBundle) -> Option<&ArtifactRef> {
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
        validate(
            valid_fence(&completion.fence)
                && valid_key(&completion.commit)
                && bundle.workspace() == self.deployment.namespace
                && bundle.status() == completion.status
                && bundle.outcome_digest() == completion.outcome,
        )?;
        let reference = s3_return(bundle).ok_or(Rejection::Invalid)?;
        // Historic replay needs no object and cannot grant new authority.
        if self.lookup(&completion.commit)?.is_none() {
            verify_configured_s3_version(reader, reference, byte_limit, deadline)
                .map_err(Error::Artifact)?;
        }
        self.complete_inner(completion, None, Some(bundle))
    }

    /// Read and verify canonical metadata, including on an inactive copy.
    pub fn lookup_bundle(&self, commit: &str) -> Result<Option<ResultBundle>, Error> {
        validate(valid_key(commit))?;
        self.inspect(|tx| {
            tx.query_opt(
                "SELECT a.bundle, coalesce(c.batch_digest, a.outcome)
                 FROM flow_native_v1.acceptance a LEFT JOIN flow_native_v1.source_capture c USING (commit_id)
                 WHERE a.commit_id = $1 AND a.bundled",
                &[&commit],
            )?
            .map(|row| decode(&row, &self.deployment.namespace))
            .transpose()
        })
    }
}

fn decode(row: &Row, namespace: &str) -> Result<ResultBundle, Error> {
    let bytes: &[u8] = row.try_get(0)?;
    let digest: &str = row.try_get(1)?;
    decode_bytes(bytes, digest, namespace)
}

pub(super) fn decode_bytes(
    bytes: &[u8],
    digest: &str,
    namespace: &str,
) -> Result<ResultBundle, Error> {
    let bundle = ResultBundle::parse(bytes).map_err(|_| Error::Invariant)?;
    if !(bundle.is_inline_ordinary()
        || s3_return(&bundle).is_some()
        || bundle.empty_outputs().is_some()
        || materialization::s3_outputs(&bundle).is_some())
        || bundle.workspace() != namespace
        || bundle.canonical_bytes() != bytes
        || bundle.outcome_digest() != digest
    {
        return Err(Error::Invariant);
    }
    Ok(bundle)
}

pub(super) fn validate_history(tx: &mut Transaction<'_>, namespace: &str) -> Result<(), Error> {
    tx.batch_execute(
        "DECLARE restored_bundles NO SCROLL CURSOR FOR
         SELECT a.bundle, coalesce(c.batch_digest, a.outcome), i.run, i.revision, i.task, i.output_contract,
                i.required_outputs, a.succeeded, c.batch_digest IS NOT NULL, i.ordinary_retry_delay_ms IS NOT NULL
         FROM flow_native_v1.invocation i LEFT JOIN flow_native_v1.acceptance a USING (run,revision,task)
         LEFT JOIN flow_native_v1.source_capture c ON c.commit_id = a.commit_id
         WHERE i.required_outputs IS NOT NULL OR a.bundled",
    )?;
    loop {
        let rows = tx.query("FETCH FORWARD 64 FROM restored_bundles", &[])?;
        if rows.is_empty() {
            break;
        }
        for row in rows {
            let bytes: Option<&[u8]> = row.try_get(0)?;
            let bundle = bytes
                .map(|bytes| decode_bytes(bytes, row.try_get(1)?, namespace))
                .transpose()?;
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
            if let Some(raw) = row.try_get::<_, Option<&str>>(6)? {
                let id = InvocationId {
                    run: row.try_get(2)?,
                    revision: row.try_get(3)?,
                    task: row.try_get(4)?,
                };
                let contract = coverage::check_pin(tx, &id, row.try_get(5)?, namespace, raw)?;
                let succeeded: Option<bool> = row.try_get(7)?;
                if (succeeded == Some(true)
                    && !bundle.as_ref().is_some_and(|b| contract.matches(b)))
                    || (succeeded != Some(true) && bundle.is_some())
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
