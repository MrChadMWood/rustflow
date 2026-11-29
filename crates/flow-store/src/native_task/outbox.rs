//! Durable completion events for one logical sink. Scheduling remains separate.

use super::{CommandError, MAX_DISCOVERY_PAGE, Result, SqliteTaskStore, require, valid_key};
use rusqlite::{OptionalExtension, params};

impl SqliteTaskStore {
    /// Return a bounded page of pending commit IDs, which identify immutable
    /// receipts. A discovery result may be delivered again until acknowledged.
    pub fn pending_outcomes(&self, limit: u32) -> Result<Vec<String>> {
        require((1..=MAX_DISCOVERY_PAGE).contains(&limit))?;
        let mut statement = self.conn.prepare(
            "SELECT commit_id FROM outcome_outbox WHERE pending = 1 ORDER BY commit_id LIMIT ?1",
        )?;
        statement
            .query_map(params![limit], |row| row.get::<_, String>(0))?
            .map(|row| {
                let commit = row?;
                if valid_key(&commit) {
                    Ok(commit)
                } else {
                    Err(CommandError::Format)
                }
            })
            .collect()
    }

    /// A trusted sink calls this only after durable handling. True means the
    /// event exists and is now acknowledged (possibly by a previous call).
    pub fn acknowledge_outcome(&mut self, commit: &str) -> Result<bool> {
        require(valid_key(commit))?;
        self.write(|tx, _| {
            let updated = tx.query_row(
                "UPDATE outcome_outbox SET pending = 0 WHERE commit_id = ?1 AND pending = 1 RETURNING 1",
                [commit], |row| row.get::<_, i32>(0),
            ).optional()?;
            if updated.is_some() { return Ok(true); }
            Ok(tx.query_row(
                "SELECT EXISTS (SELECT 1 FROM outcome_outbox WHERE commit_id = ?1)",
                [commit], |row| row.get(0),
            )?)
        })
    }
}
