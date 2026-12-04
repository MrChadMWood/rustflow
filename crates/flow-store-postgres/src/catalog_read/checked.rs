//! Exact accepted version/evaluation detail in the active catalog snapshot.
use super::*;
use flow_model::result_bundle::{
    NativeMaterialization, ProposedCheck, ProposedOutcome, ResultBundle,
};

type VersionCheckEvidence = (NativeMaterialization, Option<(Receipt, Vec<ProposedCheck>)>);

impl PostgresTasks {
    /// Read check attribution for `version` under the exact subject commit and
    /// the explicitly selected evaluation commit. The outer `None` means no
    /// such accepted subject. For an existing subject, the inner `None` means
    /// no accepted evaluation; a receipt with an empty check vector means
    /// acceptance without a verdict for this subject. No artifact I/O,
    /// write, or readiness decision.
    /// The caller owns authentication and connection timeouts.
    pub fn read_catalog_version_check(
        client: &mut Client,
        deployment: &Deployment,
        subject_commit: &str,
        version: &str,
        evaluation_commit: &str,
    ) -> Result<Option<VersionCheckEvidence>, Error> {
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
) -> Result<Option<VersionCheckEvidence>, Error> {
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
    let Some(receipt) = lookup_receipt(tx, evaluation_commit, &deployment.namespace)? else {
        return Ok(Some((subject, None)));
    };
    let completion = &receipt.completion;
    if completion.commit != evaluation_commit
        || !valid_fence(&completion.fence)
        || !valid_digest(&completion.outcome)
    {
        return Err(Error::Invariant);
    }
    let bundle = bundle::read_bundle(tx, evaluation_commit, deployment)?;
    if bundle
        .as_ref()
        .is_some_and(|bundle| bundle.status() != completion.status)
    {
        return Err(Error::Invariant);
    }
    // The bundle reader can check immutable subject pins for integrity. Only
    // the selected evaluation bundle supplies verdicts, and only an exact
    // match of both materialization and result identity applies.
    let checks = match bundle.as_ref().map(ResultBundle::proposal) {
        Some(ProposedOutcome::Succeeded { checks, .. }) => {
            let expected = subject.check_subject();
            checks
                .iter()
                .filter(|check| check.subject == expected)
                .cloned()
                .collect()
        }
        _ => Vec::new(),
    };
    Ok(Some((subject, Some((receipt, checks)))))
}

#[cfg(test)]
mod fixture;
