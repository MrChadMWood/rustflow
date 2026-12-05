//! Original producer attribution, not acceptance or effect finality.
use super::*;
use flow_model::{
    identity::blob_digest,
    native_dispatch_gate::DispatchGate,
    native_hold::{HoldDetails, HoldReason},
    protected_admission::WriteScope,
};

impl SqliteTaskStore {
    /// Pin a prepared successful digest-only completion under its live,
    /// authorized initial write-once fence. `false` is exact live replay.
    /// Never call this from operator recovery or after losing the fence.
    pub fn record_once_completion_provenance(&mut self, completion: &Completion) -> Result<bool> {
        require(
            valid_fence(&completion.fence)
                && completion.fence.epoch == 1
                && completion.status == OutcomeStatus::Succeeded
                && valid_key(&completion.commit)
                && valid_digest(&completion.outcome),
        )?;
        self.write(|tx, deployment| {
            let fence = &completion.fence;
            active_deadline(tx, deployment, fence, now(tx)?)?;
            if !eligible(tx, fence)? {
                return Err(Rejection::Conflict.into());
            }
            if let Some(prior) = read(tx, fence)? {
                return if prior == *completion {
                    Ok(false)
                } else {
                    Err(Rejection::Conflict.into())
                };
            }
            tx.execute(
                "INSERT INTO once_completion_provenance VALUES (?1,?2,?3,?4)",
                params![
                    fence.attempt,
                    completion.commit,
                    completion.outcome,
                    binding(tx, completion)?
                ],
            )?;
            Ok(true)
        })
    }

    /// Read exact original attribution for an unresolved hold. A different
    /// hold or absent record is a miss; corrupt evidence is an error. The
    /// result does not prove artifact availability or finality of effects.
    pub fn lookup_once_completion_provenance(
        &self,
        hold: &HoldDetails,
    ) -> Result<Option<Completion>> {
        let summary = &hold.summary;
        require(
            summary.invocation.is_valid() && valid_key(&summary.attempt) && summary.generation > 0,
        )?;
        let tx = self.conn.unchecked_transaction()?;
        consumption::require_consumption_snapshot(&tx, &self.deployment)?;
        if matches!(summary.reason, HoldReason::AcceptedFailure { .. })
            || super::hold::read_details(
                &tx,
                &summary.invocation,
                &self.deployment.namespace,
                false,
            )?
            .as_ref()
                != Some(hold)
        {
            return Ok(None);
        }
        let (fence, state) = read_attempt(&tx, &self.deployment.namespace, &summary.attempt)?;
        if fence.invocation != summary.invocation || fence.epoch != summary.epoch || state != "held"
        {
            return Err(CommandError::Format);
        }
        let result = read(&tx, &fence)?;
        tx.commit()?;
        Ok(result)
    }
}

fn eligible(conn: &Connection, fence: &Fence) -> Result<bool> {
    let id = &fence.invocation;
    Ok(fence.epoch == 1
        && valid_fence(fence)
        && dispatch_gate::gate(conn, &fence.attempt)? == Some(DispatchGate::Authorized)
        && conn.query_row(
            "SELECT once_only AND gated_dispatch AND NOT retry_safe
            AND required_outputs IS NULL AND capture_contract IS NULL AND combined_plan IS NULL
            AND protected_consumption IS NULL
            AND NOT EXISTS (SELECT 1 FROM once_recovery_use WHERE replacement_attempt = ?4)
            FROM invocation WHERE (run,revision,task) = (?1,?2,?3)",
            params![id.run, id.revision, id.task, fence.attempt],
            |r| r.get::<_, bool>(0),
        )?)
}

fn binding(conn: &Connection, completion: &Completion) -> Result<String> {
    let fence = &completion.fence;
    let id = &fence.invocation;
    let pins = read_invocation(conn, id)?.ok_or(CommandError::Format)?;
    let count = conn.query_row(
        "SELECT scope_count FROM invocation WHERE (run,revision,task) = (?1,?2,?3)",
        params![id.run, id.revision, id.task],
        |r| r.get(0),
    )?;
    let writes = hold::read_writes(conn, id, &fence.deployment.namespace, count)?;
    let scopes: Vec<_> = writes
        .scopes()
        .iter()
        .map(|scope| match scope {
            WriteScope::Asset { asset, partition } => (
                "asset",
                asset.as_str(),
                partition.as_ref().map(|key| key.as_str()),
            ),
            WriteScope::Resource(key) => ("resource", key.as_str(), None),
        })
        .collect();
    let bytes = serde_json::to_vec(&(
        "rustflow/once-completion-provenance/v1",
        completion,
        pins.invocation,
        pins.predecessors,
        scopes,
    ))
    .map_err(|_| CommandError::Format)?;
    Ok(blob_digest(&bytes))
}

fn read(conn: &Connection, fence: &Fence) -> Result<Option<Completion>> {
    let row = conn.query_row("SELECT commit_id,outcome,binding_digest FROM once_completion_provenance WHERE attempt = ?1",
        [&fence.attempt], |r| Ok((r.get::<_, String>(0)?,r.get::<_, String>(1)?,r.get::<_, String>(2)?))).optional()?;
    let Some((commit, outcome, digest)) = row else {
        return Ok(None);
    };
    let completion = Completion {
        fence: fence.clone(),
        commit,
        outcome,
        status: OutcomeStatus::Succeeded,
    };
    if !valid_key(&completion.commit)
        || !valid_digest(&completion.outcome)
        || !eligible(conn, fence)?
        || digest != binding(conn, &completion)?
    {
        return Err(CommandError::Format);
    }
    Ok(Some(completion))
}

pub(super) fn read_attempt(
    conn: &Connection,
    namespace: &str,
    attempt: &str,
) -> Result<(Fence, String)> {
    conn.query_row("SELECT a.run,a.revision,a.task,a.epoch,a.deployment,a.worker,a.state
        FROM attempt a JOIN worker w ON w.incarnation = a.worker AND w.deployment = a.deployment WHERE a.id = ?1",
        [attempt], |r| Ok((Fence { deployment: Deployment { namespace: namespace.into(), incarnation: r.get(4)? },
            invocation: read_id(r)?, epoch: r.get(3)?, worker_incarnation: r.get(5)?, attempt: attempt.into() }, r.get(6)?)))
        .optional()?.ok_or(CommandError::Format)
}

pub(super) fn matches_if_recorded(
    conn: &Connection,
    proposed: &Completion,
    digest_only: bool,
) -> Result<bool> {
    Ok(read(conn, &proposed.fence)?.is_none_or(|prior| digest_only && prior == *proposed))
}

#[cfg(target_os = "linux")]
pub(super) fn validate_history(conn: &Connection, namespace: &str) -> Result<()> {
    let mut stmt = conn.prepare("SELECT attempt FROM once_completion_provenance")?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        let (fence, state) = read_attempt(conn, namespace, &row.get::<_, String>(0)?)?;
        let original = read(conn, &fence)?.ok_or(CommandError::Format)?;
        if !matches!(state.as_str(), "dispatch" | "held" | "accepted") {
            return Err(CommandError::Format);
        }
        if state == "accepted" && (lookup(conn, namespace, &original.commit)?.map(|r| r.completion) != Some(original.clone())
            || conn.query_row("SELECT bundled OR captured OR consumption IS NOT NULL FROM accepted WHERE commit_id = ?1", [&original.commit], |r| r.get::<_, bool>(0))?) {
            return Err(CommandError::Format);
        }
    }
    Ok(())
}
