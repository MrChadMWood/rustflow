//! Exact accepted version/evaluation detail in the active catalog snapshot.
use super::{pin, *};
use flow_inspect::catalog::version_check_detail;
use flow_model::result_bundle::{NativeMaterialization, ProposedOutcome, ResultBundle};
use serde_json::Value;

impl PostgresTasks {
    /// Read check attribution for `version` under the exact subject commit and
    /// the explicitly selected evaluation commit. `None` means no such
    /// accepted subject. For an existing subject, the detail distinguishes
    /// absent acceptance (null checks) from acceptance without a matching
    /// verdict (empty checks). No artifact I/O, write, or readiness decision.
    /// The caller owns authentication and connection timeouts.
    pub fn read_catalog_version_check(
        client: &mut Client,
        deployment: &Deployment,
        subject_commit: &str,
        version: &str,
        evaluation_commit: &str,
    ) -> Result<Option<Value>, Error> {
        validate(
            valid_deployment(deployment)
                && valid_key(subject_commit)
                && version
                    .strip_prefix("materialization:")
                    .is_some_and(valid_digest)
                && valid_key(evaluation_commit),
        )?;
        let mut tx = read_transaction(client)?;
        pin(&mut tx, deployment)?;
        let result = read_at(
            &mut tx,
            deployment,
            subject_commit,
            version,
            evaluation_commit,
        )?;
        tx.commit()?;
        Ok(result)
    }
}

fn read_at(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
    subject_commit: &str,
    version: &str,
    evaluation_commit: &str,
) -> Result<Option<Value>, Error> {
    // The existing readers use the acceptance primary key, not a run history
    // scan. A retained bundle is bounded; its canonical output projection
    // derives the version IDs with the selected commit as part of their identity.
    let Some(subject) = bundle::read_bundle(tx, subject_commit, deployment)?.and_then(|bundle| {
        NativeMaterialization::from_accepted_bundle(subject_commit, &bundle)
            .into_iter()
            .find(|candidate| candidate.id == version)
    }) else {
        return Ok(None);
    };
    let evaluation = lookup_receipt(tx, evaluation_commit, &deployment.namespace)?;
    let bundle = if let Some(receipt) = &evaluation {
        let completion = &receipt.completion;
        if !valid_fence(&completion.fence) || !valid_digest(&completion.outcome) {
            return Err(Error::Invariant);
        }
        let bundle = bundle::read_bundle(tx, evaluation_commit, deployment)?;
        if bundle
            .as_ref()
            .is_some_and(|bundle| bundle.status() != completion.status)
        {
            return Err(Error::Invariant);
        }
        bundle
    } else {
        None
    };
    let checks = match bundle.as_ref().map(ResultBundle::proposal) {
        Some(ProposedOutcome::Succeeded { checks, .. }) => checks.as_slice(),
        _ => &[],
    };
    // The bundle reader can check the evaluation's immutable subject pins for
    // integrity. It supplies verdicts only from the selected evaluation bundle.
    version_check_detail(
        &subject,
        evaluation_commit,
        evaluation.as_ref().map(|receipt| (receipt, checks)),
    )
    .map(Some)
    .map_err(|_| Error::Invariant)
}

#[cfg(test)]
mod fixture;
