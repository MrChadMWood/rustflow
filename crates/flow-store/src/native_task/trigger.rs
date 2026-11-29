//! SQLite trigger progress and append-only request discovery. Neither accepts
//! catalog changes nor authorizes run creation.

use super::{
    CommandError, MAX_DISCOVERY_PAGE, Rejection, Result, SqliteTaskStore, require, valid_key,
};
use rusqlite::{Connection, OptionalExtension, Row, params};
use std::collections::HashSet;

#[cfg(test)]
mod tests;

pub const MAX_TRIGGER_CURSOR_BYTES: usize = 4096;
pub const MAX_TRIGGER_REQUEST_BYTES: usize = 4096;
pub const MAX_TRIGGER_REQUESTS: usize = 64;

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TriggerCursor {
    pub revision: i64,
    /// Opaque, secret-free bytes. The initial cursor is empty at revision zero.
    pub value: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TriggerRequest {
    pub key: String,
    /// Exact, secret-free intent bytes (not an inline credential or signed URL).
    pub payload: Vec<u8>,
}

impl TriggerRequest {
    fn is_valid(&self) -> bool {
        valid_key(&self.key) && (1..=MAX_TRIGGER_REQUEST_BYTES).contains(&self.payload.len())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TriggerEvaluation {
    /// Stable namespace for this trigger within the deployment's database.
    pub trigger: String,
    /// Stable evaluation ID within the trigger namespace.
    pub id: String,
    pub expected_revision: i64,
    pub next_cursor: Vec<u8>,
    /// Ordered proposal. Each request key may appear at most once per evaluation.
    pub requests: Vec<TriggerRequest>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiscoveredTriggerRequest {
    /// Database-local pagination token. The stable identity is `(trigger, request.key)`.
    pub position: i64,
    pub trigger: String,
    pub request: TriggerRequest,
}

impl SqliteTaskStore {
    /// Read a cursor before preparing an evaluation outside the transaction.
    pub fn trigger_cursor(&self, trigger: &str) -> Result<TriggerCursor> {
        require(valid_key(trigger))?;
        read_cursor(&self.conn, trigger)
    }

    /// Accept one bounded evaluation or return its already-accepted cursor on
    /// exact replay, even if the trigger has since progressed. An existing
    /// evaluation ID with different content conflicts before the revision check;
    /// a new evaluation at the wrong revision is stale. A request key reused
    /// with different payload bytes rejects the entire evaluation.
    pub fn accept_trigger_evaluation(
        &mut self,
        evaluation: &TriggerEvaluation,
    ) -> Result<TriggerCursor> {
        let revision = evaluation
            .expected_revision
            .checked_add(1)
            .ok_or(Rejection::Invalid)?;
        require(
            valid_key(&evaluation.trigger)
                && valid_key(&evaluation.id)
                && revision > 0
                && evaluation.next_cursor.len() <= MAX_TRIGGER_CURSOR_BYTES
                && evaluation.requests.len() <= MAX_TRIGGER_REQUESTS,
        )?;
        let mut keys = HashSet::new();
        require(
            evaluation
                .requests
                .iter()
                .all(|request| request.is_valid() && keys.insert(&request.key)),
        )?;

        let trigger = &evaluation.trigger;
        let id = &evaluation.id;
        self.write(|tx, _| {
            // BEGIN IMMEDIATE serializes the read/compare/write across connections.
            if let Some(accepted) = read_evaluation(tx, trigger, id)? {
                if &accepted != evaluation {
                    return Err(Rejection::Conflict.into());
                }
            } else {
                if read_cursor(tx, trigger)?.revision != evaluation.expected_revision {
                    return Err(Rejection::Stale.into());
                }
                tx.execute(
                    "INSERT INTO trigger_evaluation (trigger_key, evaluation_id, revision, cursor)
                     VALUES (?1, ?2, ?3, ?4)",
                    params![trigger, id, revision, evaluation.next_cursor],
                )?;
                record_requests(tx, evaluation)?;
            }
            Ok(TriggerCursor {
                revision,
                value: evaluation.next_cursor.clone(),
            })
        })
    }

    /// Recover the exact accepted evaluation by trigger and evaluation ID.
    pub fn lookup_trigger_evaluation(
        &self,
        trigger: &str,
        id: &str,
    ) -> Result<Option<TriggerEvaluation>> {
        require(valid_key(trigger) && valid_key(id))?;
        // Two indexed reads against immutable, atomically committed records.
        read_evaluation(&self.conn, trigger, id)
    }

    /// Discover a bounded page in insertion order, starting after the supplied
    /// position (zero starts a full scan). Reusing a request key does not append
    /// a new record. This does not claim or acknowledge delivery.
    pub fn discover_trigger_requests(
        &self,
        after: i64,
        limit: u32,
    ) -> Result<Vec<DiscoveredTriggerRequest>> {
        require(after >= 0 && (1..=MAX_DISCOVERY_PAGE).contains(&limit))?;
        let mut query = self.conn.prepare(
            "SELECT position, trigger_key, request_key, payload FROM trigger_request_intent
             WHERE position > ?1 ORDER BY position LIMIT ?2",
        )?;
        query
            .query_map(params![after, limit], |row| {
                Ok(DiscoveredTriggerRequest {
                    position: row.get(0)?,
                    trigger: row.get(1)?,
                    request: request_from_row(row, 2)?,
                })
            })?
            .map(|request| {
                let request = request?;
                if !valid_key(&request.trigger) || !request.request.is_valid() {
                    return Err(CommandError::Format);
                }
                Ok(request)
            })
            .collect()
    }
}

fn cursor_from_row(row: &Row<'_>) -> rusqlite::Result<TriggerCursor> {
    Ok(TriggerCursor {
        revision: row.get(0)?,
        value: row.get(1)?,
    })
}

fn read_cursor(conn: &Connection, trigger: &str) -> Result<TriggerCursor> {
    Ok(conn
        .query_row(
            "SELECT revision, cursor FROM trigger_evaluation WHERE trigger_key = ?1
         ORDER BY revision DESC LIMIT 1",
            [trigger],
            cursor_from_row,
        )
        .optional()?
        .unwrap_or_default())
}

fn request_from_row(row: &Row<'_>, key_column: usize) -> rusqlite::Result<TriggerRequest> {
    Ok(TriggerRequest {
        key: row.get(key_column)?,
        payload: row.get(key_column + 1)?,
    })
}

fn read_evaluation(
    conn: &Connection,
    trigger: &str,
    id: &str,
) -> Result<Option<TriggerEvaluation>> {
    let Some(cursor) = conn.query_row(
        "SELECT revision, cursor FROM trigger_evaluation WHERE (trigger_key, evaluation_id) = (?1, ?2)",
        params![trigger, id], cursor_from_row,
    ).optional()? else { return Ok(None) };

    let mut query = conn.prepare(
        "SELECT r.request_key, r.payload FROM trigger_evaluation_request e
         JOIN trigger_request_intent r USING (trigger_key, request_key)
         WHERE (e.trigger_key, e.evaluation_id) = (?1, ?2) ORDER BY e.ordinal",
    )?;
    let requests = query
        .query_map(params![trigger, id], |row| request_from_row(row, 0))?
        .collect::<rusqlite::Result<_>>()?;
    Ok(Some(TriggerEvaluation {
        trigger: trigger.to_owned(),
        id: id.to_owned(),
        expected_revision: cursor.revision - 1,
        next_cursor: cursor.value,
        requests,
    }))
}

fn record_requests(tx: &Connection, evaluation: &TriggerEvaluation) -> Result<()> {
    let mut compare = tx.prepare(
        "SELECT payload = ?3 FROM trigger_request_intent WHERE (trigger_key, request_key) = (?1, ?2)",
    )?;
    let mut insert = tx.prepare(
        "INSERT INTO trigger_request_intent (trigger_key, request_key, payload) VALUES (?1, ?2, ?3)",
    )?;
    let mut link = tx.prepare(
        "INSERT INTO trigger_evaluation_request (trigger_key, evaluation_id, ordinal, request_key)
         VALUES (?1, ?2, ?3, ?4)",
    )?;
    for (ordinal, request) in (0_i64..).zip(&evaluation.requests) {
        let intent = params![evaluation.trigger, request.key, request.payload];
        match compare
            .query_row(intent, |row| row.get::<_, bool>(0))
            .optional()?
        {
            Some(true) => (),
            Some(false) => return Err(Rejection::Conflict.into()),
            None => {
                insert.execute(intent)?;
            }
        }
        link.execute(params![
            evaluation.trigger,
            evaluation.id,
            ordinal,
            request.key
        ])?;
    }
    Ok(())
}
