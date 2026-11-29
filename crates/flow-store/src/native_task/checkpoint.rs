//! Atomic capture progress for an explicitly completed-empty window.

use super::*;
use flow_model::native_task::{Checkpoint, EmptyCapture};

impl SqliteTaskStore {
    pub fn checkpoint(&self, source: &str) -> Result<Checkpoint> {
        require(valid_key(source))?;
        read_checkpoint(&self.conn, source)
    }

    pub fn complete_empty_capture(
        &mut self,
        completion: &Completion,
        capture: &EmptyCapture,
    ) -> Result<Receipt> {
        require(
            completion.status == OutcomeStatus::Succeeded
                && capture.outcome_digest().as_deref() == Some(completion.outcome.as_str()),
        )?;
        self.complete_prepared(completion, None, Some(capture))
    }
}

fn read_checkpoint(tx: &Connection, source: &str) -> Result<Checkpoint> {
    let row: Option<(i64, String)> = tx
        .query_row(
            "SELECT revision, cursor FROM empty_capture
        WHERE source = ?1 ORDER BY revision DESC LIMIT 1",
            [source],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    match row {
        None => Ok(Checkpoint::default()),
        Some((revision, cursor)) if revision > 0 && valid_digest(&cursor) => Ok(Checkpoint {
            revision,
            cursor: Some(cursor),
        }),
        _ => Err(CommandError::Format),
    }
}

pub(super) fn lookup_capture(tx: &Connection, commit: &str) -> Result<Option<EmptyCapture>> {
    let capture = tx.query_row("SELECT source, revision - 1, cursor, window, schema FROM empty_capture WHERE commit_id = ?1", [commit], |r| {
        Ok(EmptyCapture { source: r.get(0)?, expected_revision: r.get(1)?, next_cursor: r.get(2)?, window: r.get(3)?, schema: r.get(4)? })
    }).optional()?;
    if capture
        .as_ref()
        .is_some_and(|value| value.revision().is_none())
    {
        return Err(CommandError::Format);
    }
    Ok(capture)
}

pub(super) fn validate_advance(
    tx: &Connection,
    id: &InvocationId,
    capture: &EmptyCapture,
) -> Result<()> {
    let current = read_invocation(tx, id)?.ok_or(CommandError::Format)?;
    if capture.contract_digest().as_deref() != Some(current.invocation.output_contract.as_str()) {
        return Err(Rejection::Conflict.into());
    }
    if read_checkpoint(tx, &capture.source)?.revision != capture.expected_revision {
        return Err(Rejection::Stale.into());
    }
    Ok(())
}

pub(super) fn record_advance(tx: &Connection, commit: &str, capture: &EmptyCapture) -> Result<()> {
    let revision = capture.revision().ok_or(Rejection::Invalid)?;
    tx.execute(
        "INSERT INTO empty_capture (source, revision, commit_id, cursor, window, schema)
        VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        params![
            capture.source,
            revision,
            commit,
            capture.next_cursor,
            capture.window,
            capture.schema
        ],
    )?;
    Ok(())
}

#[cfg(all(test, target_os = "linux"))]
mod tests;
