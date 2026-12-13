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

pub(in crate::native_task) fn read_bound_checks(
    tx: &Connection,
    deployment: &Deployment,
) -> Result<Vec<PreviewLocalTextCheckBinding>> {
    if !enabled(tx)? {
        return Ok(Vec::new());
    }
    let mut query = tx.prepare(
        "SELECT run, revision, task, required_outputs FROM invocation WHERE run = ?1 LIMIT 3",
    )?;
    let mut rows = query.query([PREVIEW_CHECK_RUN])?;
    let mut checks = Vec::new();
    while let Some(row) = rows.next()? {
        if checks.len() == 2 {
            return Err(CommandError::Format);
        }
        checks.push(read_check(tx, deployment, read_id(row)?, row.get(3)?)?);
    }
    if let [first, second] = checks.as_slice() {
        let revision = |check: &PreviewLocalTextCheckBinding| -> Result<i64> {
            checkpoint::lookup_capture(tx, &check.subject.commit)?
                .and_then(|capture| capture.revision())
                .ok_or(CommandError::Format)
        };
        if revision(first)? > revision(second)? {
            checks.swap(0, 1);
        }
    }
    ordered_consumption::validate_capture_check_pin(tx, checks.first())?;
    if let [first, second] = checks.as_slice() {
        ordered_consumption::validate_correction_check(tx, deployment, first, second)?;
    }
    Ok(checks)
}

fn read_check(
    tx: &Connection,
    deployment: &Deployment,
    id: InvocationId,
    raw: String,
) -> Result<PreviewLocalTextCheckBinding> {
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
    Ok(binding)
}

pub(in crate::native_task) fn read_bound_check(
    tx: &Connection,
    deployment: &Deployment,
) -> Result<Option<PreviewLocalTextCheckBinding>> {
    Ok(read_bound_checks(tx, deployment)?.into_iter().next())
}

pub(in crate::native_task) fn read_exact_check(
    tx: &Connection,
    deployment: &Deployment,
    evaluation_commit: &str,
) -> Result<Option<PreviewLocalTextCheckBinding>> {
    Ok(read_bound_checks(tx, deployment)?
        .into_iter()
        .find(|check| check.evaluation_commit.as_str() == evaluation_commit))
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
    /// Read the original retained scheduled-capture approval and evaluation state,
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

    /// Read a specific approval, including pending evaluations and inactive history.
    pub fn read_scheduled_capture_local_text_check_at(
        &self,
        evaluation_commit: &str,
    ) -> Result<Option<PreviewLocalTextCheckBinding>> {
        require(
            valid_key(evaluation_commit) && self.deployment.namespace != local_preview::NAMESPACE,
        )?;
        let tx = self.conn.unchecked_transaction()?;
        let retained = read_exact_check(&tx, &self.deployment, evaluation_commit)?;
        tx.commit()?;
        Ok(retained)
    }
}
