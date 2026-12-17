//! Durable original-operation evidence for installed local PostgreSQL acceptance.

use super::*;

fn envelope(completion: &Completion, bundle: Option<&[u8]>) -> Result<Vec<u8>, Error> {
    #[derive(serde::Serialize)]
    struct Prepared<'a> {
        format: &'static str,
        completion: &'a Completion,
        canonical_bundle: Option<&'a str>,
    }

    let canonical_bundle = bundle
        .map(str::from_utf8)
        .transpose()
        .map_err(|_| Error::Invariant)?;
    serde_json::to_vec(&Prepared {
        format: "local-preview-completion-v1",
        completion,
        canonical_bundle,
    })
    .map_err(|_| Error::Invariant)
}

pub(super) fn agrees(
    retained: Option<&[u8]>,
    completion: &Completion,
    bundle: Option<&[u8]>,
) -> Result<bool, Error> {
    match retained {
        Some(retained) => Ok(retained == envelope(completion, bundle)?),
        None => Ok(true),
    }
}

pub(super) fn checked_receipt(row: Row, namespace: &str) -> Result<Receipt, Error> {
    let receipt = receipt(row.clone(), namespace);
    if !agrees(
        row.try_get("preview_completion")?,
        &receipt.completion,
        row.try_get(11)?,
    )? {
        return Err(Error::Invariant);
    }
    Ok(receipt)
}

/// The caller must receive this transaction's COMMIT before sending final
/// acceptance. An existing pin is never a fresh send grant.
// Only the owned unix-control preview transport retains preview completions.
#[cfg(all(unix, feature = "unix-control"))]
pub(super) fn retain(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    completion: &Completion,
    bundle: Option<&[u8]>,
) -> Result<(), Error> {
    let fence = &completion.fence;
    validate(
        &fence.deployment == deployment && completion.commit == format!("local:{}", fence.attempt),
    )?;
    let locked = lock_invocation(tx, &fence.invocation)?.ok_or(Rejection::Stale)?;
    let (attempt, _) = active_fence(tx, Some(&locked), fence)?;
    if attempt.preview_completion.is_some() {
        return Err(Rejection::Conflict.into());
    }
    validate(
        tx.query_one("SELECT current_setting('fsync') = 'on'", &[])?
            .try_get(0)?,
    )?;
    if tx.execute(
        "UPDATE flow_native_v1.attempt SET preview_completion = $2
         WHERE id = $1 AND preview_completion IS NULL",
        &[&attempt.id, &envelope(completion, bundle)?],
    )? != 1
    {
        return Err(Error::Invariant);
    }
    Ok(())
}
