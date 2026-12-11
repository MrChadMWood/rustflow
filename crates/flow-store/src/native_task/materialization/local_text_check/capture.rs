//! Scheduled-capture producer proof for the reserved local text evaluator.
use super::*;

pub(in crate::native_task) fn enabled(tx: &Connection) -> Result<bool> {
    let version: i32 = tx.pragma_query_value(None, "user_version", |row| row.get(0))?;
    Ok(version == ORDINARY_FORMAT_VERSION)
}

pub(in crate::native_task) fn present(tx: &Connection, namespace: &str) -> Result<bool> {
    if namespace == local_preview::NAMESPACE {
        return Ok(false);
    }
    Ok(tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM invocation WHERE run = ?1)",
        [PREVIEW_CHECK_RUN],
        |row| row.get(0),
    )?)
}

pub(super) fn read_subject(
    tx: &Connection,
    deployment: &Deployment,
    commit: &str,
) -> Result<(Receipt, NativeMaterialization, String)> {
    require(valid_key(commit) && deployment.namespace != local_preview::NAMESPACE)?;
    let receipt = lookup(tx, &deployment.namespace, commit)?.ok_or(Rejection::Conflict)?;
    let fence = &receipt.completion.fence;
    if fence.deployment != *deployment {
        return Err(Rejection::Stale.into());
    }
    let producer = read_invocation(tx, &fence.invocation)?.ok_or(CommandError::Format)?;
    let asset = trigger::read_stock_batch_asset(tx, &receipt, &producer.invocation)?;
    let bundle = SqliteTaskStore::read_bundle_at(tx, &deployment.namespace, commit)?
        .ok_or(CommandError::Format)?;
    let [subject] = NativeMaterialization::from_accepted_bundle(commit, &bundle)
        .try_into()
        .map_err(|_| CommandError::Format)?;
    Ok((receipt, subject, asset))
}

pub(in crate::native_task) fn read_bound_check(
    tx: &Connection,
    deployment: &Deployment,
) -> Result<Option<PreviewLocalTextCheckBinding>> {
    if !enabled(tx)? {
        return Ok(None);
    }
    let check = read_check(tx, deployment)?;
    ordered_consumption::validate_capture_check_pin(tx, check.as_ref())?;
    Ok(check)
}

fn read_check(
    tx: &Connection,
    deployment: &Deployment,
) -> Result<Option<PreviewLocalTextCheckBinding>> {
    let mut query = tx.prepare(
        "SELECT run, revision, task, required_outputs FROM invocation WHERE run = ?1 LIMIT 2",
    )?;
    let mut rows = query.query([PREVIEW_CHECK_RUN])?;
    let Some(row) = rows.next()? else {
        return Ok(None);
    };
    let id = read_id(row)?;
    let raw: String = row.get(3)?;
    if rows.next()?.is_some() {
        return Err(CommandError::Format);
    }
    let retained: RetainedPreviewCheck =
        serde_json::from_str(&raw).map_err(|_| CommandError::Format)?;
    if retained.format != CAPTURE_CHECK_PIN {
        return Err(CommandError::Format);
    }
    let (producer, subject, asset) =
        read_subject(tx, deployment, &retained.producer.completion.commit)?;
    let stored = read_invocation(tx, &id)?.ok_or(CommandError::Format)?;
    let epoch = stored.epoch;
    let state = stored.state.clone();
    let mut binding = read_preview_check(tx, producer, subject, &asset, stored)?;
    binding.state = preview_materialization::inspect_check_attempt(
        tx, deployment, &binding, epoch, &state, None,
    )?;
    Ok(Some(binding))
}

/// The scope retains this commitment independently of the evaluator row.
/// The evaluation receipt's outcome binds the exact accepted report bytes.
pub(in crate::native_task) fn accepted_pin(
    check: &PreviewLocalTextCheckBinding,
) -> Result<(&str, String)> {
    let PreviewTextCheckState::Accepted { receipt, .. } = &check.state else {
        return Err(Rejection::Conflict.into());
    };
    let bytes = serde_json::to_vec(&(
        "rustflow/ordered-scope-capture-check/v1",
        check.retained_pin()?,
        receipt,
    ))
    .map_err(|_| CommandError::Format)?;
    Ok((check.evaluation_commit.as_str(), blob_digest(&bytes)))
}

impl SqliteTaskStore {
    /// Read the one retained scheduled-capture approval and evaluation state,
    /// including a passive copy's unresolved hold or original report.
    pub fn read_scheduled_capture_local_text_check(
        &self,
    ) -> Result<Option<PreviewLocalTextCheckBinding>> {
        require(self.deployment.namespace != local_preview::NAMESPACE)?;
        let tx = self.conn.unchecked_transaction()?;
        let retained = read_bound_check(&tx, &self.deployment)?;
        tx.commit()?;
        Ok(retained)
    }
}
