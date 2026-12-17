//! Durable completion events for one logical sink. Scheduling remains separate.

use super::{CommandError, MAX_DISCOVERY_PAGE, Result, SqliteTaskStore, require, valid_key};
use crate::native_history::{DurableBatch, HistoryOutbox, check_ack};
use flow_model::{
    native_history::{ObjectPin, OutcomeBatch, OutcomeEvent},
    native_task::{Deployment, InvocationId, Rejection, valid_digest},
};
use rusqlite::Connection;
use rusqlite::{OptionalExtension, params};

const MAX_HISTORY_RUN_ACCEPTANCES: u32 = 64;

pub(super) enum HistoryReservation {
    Batch(OutcomeBatch),
    NoWork,
    RecoverFirst,
    RunTooLarge,
}

impl SqliteTaskStore {
    /// Read the original ACK and exact outcome rows from an inactive SQLite
    /// snapshot that still has the batch's reservation incarnation.
    pub fn read_inactive_history_ack(&self, id: &str) -> Result<OutcomeBatch> {
        require(valid_digest(id) && self.conn.is_readonly(rusqlite::MAIN_DB)?)?;
        let tx = self.conn.unchecked_transaction()?;
        let inactive = tx.query_row(
            "SELECT NOT active FROM deployment
             WHERE singleton = 1 AND namespace = ?1 AND incarnation = ?2",
            params![self.deployment.namespace, self.deployment.incarnation],
            |row| row.get::<_, bool>(0),
        )?;
        require(inactive)?;
        let batch = load_batch(&tx, &self.deployment.namespace, id)?.ok_or(CommandError::Format)?;
        require(batch.source == self.deployment && batch.manifest.is_some())?;
        tx.commit()?;
        Ok(batch)
    }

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

    pub(super) fn reserve_history_selected(
        &mut self,
        limit: u32,
        run: Option<&str>,
    ) -> Result<HistoryReservation> {
        require((1..=MAX_DISCOVERY_PAGE).contains(&limit) && run.is_none_or(valid_key))?;
        self.write(|tx, source| {
            if let Some(id) = tx.query_row::<String, _, _>(
                "SELECT id FROM history_batch WHERE manifest_hash IS NULL", [], |r| r.get(0)
            ).optional()? {
                let batch = load_batch(tx, &source.namespace, &id)?.ok_or(CommandError::Format)?;
                if run.is_some_and(|run| batch.events.iter().any(|e| e.invocation.run != run)) {
                    return Ok(HistoryReservation::RecoverFirst);
                }
                return Ok(HistoryReservation::Batch(batch));
            }
            let events = if let Some(run) = run {
                let Some(events) = run_events(tx, run, limit)? else {
                    return Ok(HistoryReservation::RunTooLarge);
                };
                events
            } else {
                events(tx, None, limit)?
            };
            if events.is_empty() { return Ok(HistoryReservation::NoWork); }
            let id = OutcomeBatch::identity(source, &events).ok_or(CommandError::Format)?;
            tx.execute("INSERT INTO history_batch (id, incarnation) VALUES (?1, ?2)", params![id, source.incarnation])?;
            let mut assign = tx.prepare("UPDATE outcome_outbox SET history_batch = ?1 WHERE commit_id = ?2 AND history_batch IS NULL")?;
            for event in &events {
                if assign.execute(params![id, event.event_id])? != 1 { return Err(CommandError::Format); }
            }
            Ok(HistoryReservation::Batch(OutcomeBatch {
                batch_id: id, source: source.clone(), events, manifest: None,
            }))
        })
    }
}

impl HistoryOutbox for SqliteTaskStore {
    type Error = CommandError;

    fn reserve_history(&mut self, limit: u32) -> Result<Option<OutcomeBatch>> {
        match self.reserve_history_selected(limit, None)? {
            HistoryReservation::Batch(batch) => Ok(Some(batch)),
            HistoryReservation::NoWork => Ok(None),
            HistoryReservation::RecoverFirst | HistoryReservation::RunTooLarge => {
                Err(CommandError::Format)
            }
        }
    }

    fn history_batch(&self, id: &str) -> Result<Option<OutcomeBatch>> {
        require(valid_digest(id))?;
        let tx = self.conn.unchecked_transaction()?;
        if tx.query_row(
            "SELECT 1 FROM deployment WHERE singleton = 1 AND incarnation = ?1 AND namespace = ?2",
            params![self.deployment.incarnation, self.deployment.namespace],
            |r| r.get::<_, i32>(0),
        ).optional()?.is_none() {
            return Err(Rejection::Inactive.into());
        }
        let batch = load_batch(&tx, &self.deployment.namespace, id)?;
        tx.commit()?;
        Ok(batch)
    }

    fn acknowledge_history(&mut self, durable: &DurableBatch) -> Result<()> {
        let published = durable.batch();
        self.write(|tx, source| {
            let stored = load_batch(tx, &source.namespace, &published.batch_id)?.ok_or(CommandError::Format)?;
            let pin = check_ack(&stored, published).ok_or(CommandError::Format)?;
            let size = i64::try_from(pin.size).map_err(|_| CommandError::Format)?;
            if stored.manifest.is_none() && tx.execute(
                "UPDATE history_batch SET manifest_hash = ?2, manifest_size = ?3 WHERE id = ?1 AND manifest_hash IS NULL",
                params![published.batch_id, pin.sha256, size],
            )? != 1 { return Err(CommandError::Format); }
            Ok(())
        })
    }
}

pub(super) fn load_batch(
    conn: &Connection,
    namespace: &str,
    id: &str,
) -> Result<Option<OutcomeBatch>> {
    let Some((incarnation, hash, size)) = conn
        .query_row(
            "SELECT incarnation, manifest_hash, manifest_size FROM history_batch WHERE id = ?1",
            [id],
            |r| {
                Ok((
                    r.get(0)?,
                    r.get::<_, Option<String>>(1)?,
                    r.get::<_, Option<i64>>(2)?,
                ))
            },
        )
        .optional()?
    else {
        return Ok(None);
    };
    let manifest = match (hash, size) {
        (Some(sha256), Some(size)) => Some(ObjectPin {
            path: OutcomeBatch::manifest_path(id).ok_or(CommandError::Format)?,
            sha256,
            size: u64::try_from(size).map_err(|_| CommandError::Format)?,
        }),
        (None, None) => None,
        _ => return Err(CommandError::Format),
    };
    let batch = OutcomeBatch {
        batch_id: id.into(),
        source: Deployment {
            namespace: namespace.into(),
            incarnation,
        },
        events: events(conn, Some(id), MAX_DISCOVERY_PAGE + 1)?,
        manifest,
    };
    if !batch.is_valid() {
        return Err(CommandError::Format);
    }
    Ok(Some(batch))
}

fn events(conn: &Connection, batch: Option<&str>, limit: u32) -> Result<Vec<OutcomeEvent>> {
    // Two statements so each query can use its own partial index.
    let filter = if batch.is_some() {
        "o.history_batch = ?1"
    } else {
        "o.history_batch IS NULL"
    };
    let mut statement = conn.prepare(&format!(
        "SELECT o.commit_id, a.run, a.revision, a.task, a.epoch, a.succeeded, a.digest
         FROM outcome_outbox o JOIN accepted a ON a.commit_id = o.commit_id
         WHERE {filter} ORDER BY o.commit_id LIMIT ?2"
    ))?;
    Ok(statement
        .query_map(params![batch, limit], event_row)?
        .collect::<rusqlite::Result<Vec<_>>>()?)
}

fn run_events(conn: &Connection, run: &str, limit: u32) -> Result<Option<Vec<OutcomeEvent>>> {
    // Seek on accepted(run, revision, task), and cap candidates before
    // probing the outbox by commit ID or sorting by durable member order.
    let mut statement = conn.prepare(
        "WITH selected AS MATERIALIZED (
            SELECT commit_id, run, revision, task, epoch, succeeded, digest
            FROM accepted WHERE run = ?1 ORDER BY revision, task LIMIT ?2
         )
         SELECT s.commit_id, s.run, s.revision, s.task, s.epoch, s.succeeded, s.digest,
                o.commit_id IS NOT NULL, o.history_batch IS NULL
         FROM selected s LEFT JOIN outcome_outbox o ON o.commit_id = s.commit_id
         ORDER BY s.commit_id COLLATE BINARY",
    )?;
    let candidates = statement
        .query_map(params![run, MAX_HISTORY_RUN_ACCEPTANCES + 1], |row| {
            Ok((
                event_row(row)?,
                row.get::<_, bool>(7)?,
                row.get::<_, bool>(8)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if candidates.len() > MAX_HISTORY_RUN_ACCEPTANCES as usize {
        return Ok(None);
    }
    if candidates.iter().any(|(_, present, _)| !present) {
        return Err(CommandError::Format);
    }
    Ok(Some(
        candidates
            .into_iter()
            .filter_map(|(event, _, unassigned)| unassigned.then_some(event))
            .take(limit as usize)
            .collect(),
    ))
}

fn event_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<OutcomeEvent> {
    Ok(OutcomeEvent {
        event_id: row.get(0)?,
        invocation: InvocationId {
            run: row.get(1)?,
            revision: row.get(2)?,
            task: row.get(3)?,
        },
        epoch: row.get(4)?,
        succeeded: row.get(5)?,
        outcome_digest: row.get(6)?,
    })
}
