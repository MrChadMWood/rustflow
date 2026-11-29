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
    /// Accept a successful inline null or false return for a prebound invocation.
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
        self.complete_inner(completion, None, Some(bundle.canonical_bytes()))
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
        self.complete_inner(completion, None, Some(bundle.canonical_bytes()))
    }

    /// Read and verify canonical metadata, including on an inactive copy.
    pub fn lookup_bundle(&self, commit: &str) -> Result<Option<ResultBundle>, Error> {
        validate(valid_key(commit))?;
        self.inspect(|tx| {
            tx.query_opt(
                "SELECT bundle, outcome FROM flow_native_v1.acceptance WHERE commit_id = $1 AND bundled",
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
    let bundle = ResultBundle::parse(bytes).map_err(|_| Error::Invariant)?;
    if !(bundle.is_inline_ordinary() || s3_return(&bundle).is_some())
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
         SELECT bundle, outcome FROM flow_native_v1.acceptance WHERE bundled",
    )?;
    loop {
        let rows = tx.query("FETCH FORWARD 64 FROM restored_bundles", &[])?;
        if rows.is_empty() {
            break;
        }
        for row in rows {
            decode(&row, namespace)?;
        }
    }
    tx.batch_execute("CLOSE restored_bundles")?;
    Ok(())
}
