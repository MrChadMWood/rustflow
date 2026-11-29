//! Same-revision required-success gates over immutable acceptance records.

use super::*;

impl SqliteTaskStore {
    /// Submit after already registered tasks in the same run and revision.
    /// The complete edge set is immutable, including on a submit replay.
    pub fn submit_after(
        &mut self,
        invocation: &Invocation,
        placement: Option<&TaskPlacement>,
        tasks: &[String],
    ) -> Result<()> {
        let bytes = placement
            .map(TaskPlacement::encode_for_submit)
            .transpose()?;
        self.submit_bound(invocation, bytes.as_deref(), tasks, None, None, None)
    }
}

pub(super) fn successful(
    tx: &Connection,
    id: &InvocationId,
    keys: &str,
) -> Result<Option<Vec<PredecessorEvidence>>> {
    if keys == "[]" {
        return Ok(Some(vec![]));
    }
    let tasks: Vec<String> = serde_json::from_str(keys).map_err(|_| CommandError::Format)?;
    if canonical_predecessors(id, &tasks).as_deref() != Some(&tasks) {
        return Err(CommandError::Format);
    }
    let mut query = tx.prepare(
        "SELECT task, commit_id, digest FROM accepted
        WHERE run = ?1 AND revision = ?2 AND task IN (SELECT value FROM json_each(?3))
        AND succeeded = 1 ORDER BY task",
    )?;
    let rows = query
        .query_map(params![id.run, id.revision, keys], |row| {
            Ok(PredecessorEvidence {
                task: row.get(0)?,
                commit: row.get(1)?,
                outcome: row.get(2)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if rows.len() != tasks.len() {
        return Ok(None);
    }
    if rows.iter().zip(tasks).any(|(evidence, task)| {
        evidence.task != task || !valid_key(&evidence.commit) || !valid_digest(&evidence.outcome)
    }) {
        return Err(CommandError::Format);
    }
    Ok(Some(rows))
}
