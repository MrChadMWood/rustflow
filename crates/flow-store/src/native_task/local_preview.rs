//! Passive ordinary-preview projection over native invocations and acceptance.

use super::*;
use flow_model::result_bundle::ResultBundle;

// Reserved per-file namespace; each fresh database has its own incarnation.
pub const NAMESPACE: &str = "workspace:r128:71d70f8ac2ce4b4fb6d5943e26407912";
pub const RUN: &str = "local-preview-v1";
pub const MAX_TASKS: u32 = 64;

pub fn output_contract() -> String {
    flow_model::identity::blob_digest(b"rustflow/local-preview/v1/inline-scalar")
}

pub struct TaskSnapshot {
    pub name: String,
    pub predecessors: Vec<String>,
    pub state: TaskState,
}

pub enum TaskState {
    Queued,
    RetryWaiting {
        eligible_at_ms: i64,
    },
    InFlight,
    Held,
    Failed {
        worker: String,
    },
    Succeeded {
        worker: String,
        bundle: ResultBundle,
    },
}

impl SqliteTaskStore {
    /// Ready work, a scheduled retry (even if not yet due), or an unexpired
    /// claim that may make more work ready, in one read snapshot.
    pub fn local_preview_has_work(&self) -> Result<bool> {
        require(self.deployment.namespace == NAMESPACE)?;
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        let page = ready_page(&tx, include_str!("ready.sql"), None, MAX_TASKS)?;
        let active = !page.ready.is_empty()
            || tx.query_row(
                "SELECT EXISTS (SELECT 1 FROM attempt WHERE state = 'dispatch' AND deadline > ?1)
                     OR EXISTS (SELECT 1 FROM invocation JOIN attempt USING (run, revision, task, epoch)
                         JOIN preview_retry_failure USING (run, revision, task, epoch)
                         WHERE invocation.state = 'ready' AND attempt.state = 'retry_failed')",
                [now(&tx)?],
                |r| r.get::<_, bool>(0),
            )?;
        tx.commit()?;
        Ok(active)
    }

    /// Does not transition expired claims: those already cannot accept a result
    /// and have Hold policy, so display them as held even after a runner crash.
    pub fn local_preview_snapshot(&self) -> Result<Vec<TaskSnapshot>> {
        require(self.deployment.namespace == NAMESPACE)?;
        let tx = self.conn.unchecked_transaction()?;
        let at = now(&tx)?;
        let contract = output_contract();
        let mut revision = None;
        let mut tasks = Vec::new();
        {
            let mut stmt = tx.prepare(
                "SELECT i.run, i.revision, i.task, i.predecessors, i.state, t.state,
                        t.deadline, a.commit_id,
                        CASE WHEN length(a.bundle) <= 512 THEN a.bundle END,
                        i.definition = i.revision AND i.output_contract = ?2 AND
                        i.scope_count = 0 AND i.retry_safe = 0 AND
                        i.epoch <= CASE WHEN i.retry_delay_ms IS NULL THEN 1 ELSE 2 END AND
                        i.placement IS NULL AND i.gated_dispatch = 0,
                        i.epoch, i.retry_delay_ms, f.failed_at_ms, f.eligible_at_ms
                 FROM invocation i LEFT JOIN attempt t USING (run, revision, task, epoch)
                 LEFT JOIN accepted a USING (run, revision, task, epoch)
                 LEFT JOIN preview_retry_failure f USING (run, revision, task)
                 ORDER BY i.run, i.revision, i.task LIMIT ?1",
            )?;
            let mut rows = stmt.query(params![MAX_TASKS + 1, contract])?;
            while let Some(row) = rows.next()? {
                let id = read_id(row)?;
                if tasks.len() >= MAX_TASKS as usize
                    || !id.is_valid()
                    || id.run != RUN
                    || !valid_digest(&id.revision)
                    || *revision.get_or_insert_with(|| id.revision.clone()) != id.revision
                    || !row.get::<_, bool>(9)?
                {
                    return Err(CommandError::Format);
                }
                let keys: String = row.get(3)?;
                let predecessors: Vec<String> =
                    serde_json::from_str(&keys).map_err(|_| CommandError::Format)?;
                if canonical_predecessors(&id, &predecessors).as_deref() != Some(&predecessors) {
                    return Err(CommandError::Format);
                }
                let state: String = row.get(4)?;
                let attempt: Option<String> = row.get(5)?;
                let commit: Option<String> = row.get(7)?;
                let bytes: Option<Vec<u8>> = row.get(8)?;
                let epoch: i64 = row.get(10)?;
                let retry = row
                    .get::<_, Option<u32>>(11)?
                    .map(|delay_ms| RetryPolicy { delay_ms });
                let failed_at: Option<i64> = row.get(12)?;
                let eligible_at: Option<i64> = row.get(13)?;
                if retry.is_some_and(|policy| !policy.is_valid())
                    || (epoch == 2 && eligible_at.is_none())
                    || failed_at.is_some_and(|failed_at| {
                        eligible_at.is_none()
                            || retry.and_then(|policy| policy.eligible_after(failed_at))
                                != eligible_at
                    })
                {
                    return Err(CommandError::Format);
                }
                let state = match (state.as_str(), attempt.as_deref(), commit, bytes) {
                    ("ready", None, None, None) if epoch == 0 => TaskState::Queued,
                    ("ready", Some("retry_failed"), None, None) => TaskState::RetryWaiting {
                        eligible_at_ms: eligible_at.ok_or(CommandError::Format)?,
                    },
                    ("claimed", Some("dispatch"), None, None) if row.get::<_, i64>(6)? > at => {
                        TaskState::InFlight
                    }
                    ("claimed", Some("dispatch"), None, None)
                    | ("held" | "cancel_held", Some("held"), None, None)
                    | ("cancel_held", Some("retry_failed"), None, None) => TaskState::Held,
                    ("accepted", Some("accepted"), Some(commit), bytes) if valid_key(&commit) => {
                        let receipt = lookup(&tx, NAMESPACE, &commit)?
                            .ok_or(CommandError::Format)?
                            .completion;
                        if receipt.fence.invocation != id {
                            return Err(CommandError::Format);
                        }
                        let worker = receipt.fence.worker_incarnation;
                        match (receipt.status, bytes) {
                            (OutcomeStatus::Failed, None)
                                if receipt.outcome == failed_outcome() =>
                            {
                                TaskState::Failed { worker }
                            }
                            (OutcomeStatus::Succeeded, Some(bytes)) => {
                                let bundle = bundle::decode_retained_bundle(
                                    &bytes,
                                    true,
                                    &receipt.outcome,
                                    NAMESPACE,
                                )?;
                                if !bundle.is_inline_ordinary() {
                                    return Err(CommandError::Format);
                                }
                                TaskState::Succeeded { worker, bundle }
                            }
                            _ => return Err(CommandError::Format),
                        }
                    }
                    _ => return Err(CommandError::Format),
                };
                tasks.push(TaskSnapshot {
                    name: id.task,
                    predecessors,
                    state,
                });
            }
        }
        if tasks.is_empty() {
            return Err(CommandError::Format);
        }
        tx.commit()?;
        Ok(tasks)
    }
}

pub fn failed_outcome() -> String {
    flow_model::identity::blob_digest(b"rustflow/local-preview/v1/redacted-failure")
}
