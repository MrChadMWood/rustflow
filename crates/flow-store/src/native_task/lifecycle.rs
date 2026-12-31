//! Recorded attempt lifecycle instants, worker host identity and the optional
//! worker report on SQLite.
//!
//! Schema triggers (`native_task.sql`) write the coordinator instants inside
//! the transaction of the transition they record, from the database clock:
//! submission, claim (with the derived ready instant), each lease extension
//! and the first end of live dispatch. A worker report is staged on the store
//! and applied by the write transaction that ends its attempt, or later by the
//! first write after that end while it stays staged. It is never applied to a
//! live attempt and never replaces an earlier report.

use super::{
    CommandError, Connection, OptionalExtension, Result, SqliteTaskStore, now, params,
    register_worker_in_transaction, require,
};
use flow_model::native_lifecycle::{
    AttemptLifecycle, AttemptReport, AttemptStatus, LifecycleSnapshot, RunLifecycle, WorkerHost,
    WorkerRecord, WorkerSlot, valid_failure_message,
};
use flow_model::native_task::{InvocationId, valid_key};

pub(super) struct StagedReport {
    attempt: String,
    report: AttemptReport,
}

impl SqliteTaskStore {
    /// Register a worker incarnation for one slot of a local process group,
    /// recording the detected node name, slot and registration instant.
    pub fn register_worker_slot(
        &mut self,
        worker: &str,
        index: usize,
        count: usize,
    ) -> Result<String> {
        let host = WorkerHost::detect_slot(index, count);
        require(host.slot.is_some())?;
        self.write(|tx, deployment| register_worker_in_transaction(tx, deployment, worker, &host))
    }

    /// Stage the worker's report for `attempt`. The next write transaction
    /// that finds the attempt ended (normally its own completion, retry or
    /// deferral) records it in the same transaction. Replaces a staged report.
    pub fn stage_attempt_report(&mut self, attempt: &str, report: AttemptReport) -> Result<()> {
        require(valid_key(attempt) && report.is_valid())?;
        self.report = (!report.is_empty()).then(|| {
            Box::new(StagedReport {
                attempt: attempt.to_owned(),
                report,
            })
        });
        Ok(())
    }

    /// Drop a staged report that no transition recorded.
    pub fn clear_attempt_report(&mut self) {
        self.report = None;
    }

    /// Every run, worker and attempt with its recorded instants, from one
    /// read transaction. Memory is proportional to the retained history.
    pub fn lifecycle_snapshot(&self) -> Result<LifecycleSnapshot> {
        let tx = self.conn.unchecked_transaction()?;
        let snapshot = read_snapshot(&tx)?;
        tx.commit()?;
        Ok(snapshot)
    }

    /// One attempt's recorded lifecycle by its native attempt ID.
    pub fn attempt_lifecycle(&self, attempt: &str) -> Result<Option<AttemptLifecycle>> {
        require(valid_key(attempt))?;
        let tx = self.conn.unchecked_transaction()?;
        let mut stmt = tx.prepare(&format!("{ATTEMPTS} WHERE t.id = ?1"))?;
        let record = stmt.query_row([attempt], read_attempt).optional()?;
        drop(stmt);
        tx.commit()?;
        record.map(check_attempt).transpose()
    }

    /// Test and mutation helper: a write transaction on the raw connection.
    #[cfg(test)]
    pub(crate) fn raw_write<T>(&mut self, f: impl FnOnce(&Connection) -> rusqlite::Result<T>) -> T {
        let tx = self
            .conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .unwrap();
        let value = f(&tx).unwrap();
        tx.commit().unwrap();
        value
    }
}

/// Record a staged report if its attempt has ended and has no report yet.
pub(super) fn apply_report(tx: &Connection, staged: &StagedReport) -> Result<bool> {
    let report = &staged.report;
    Ok(tx.execute(
        "UPDATE attempt_lifecycle SET reported = 1, worker_started_at_ms = ?2,
             worker_finished_at_ms = ?3, cpu_ms = ?4, peak_rss_bytes = ?5, failure_message = ?6
         WHERE attempt = ?1 AND ended_at_ms IS NOT NULL AND reported = 0
           AND (?6 IS NULL OR NOT EXISTS (
               SELECT 1 FROM attempt t JOIN accepted a USING (run, revision, task, epoch)
               WHERE t.id = ?1 AND a.succeeded = 1))",
        params![
            staged.attempt,
            report.started_at_ms,
            report.finished_at_ms,
            report.cpu_ms,
            report.peak_rss_bytes,
            report.failure_message,
        ],
    )? == 1)
}

const ATTEMPTS: &str = "SELECT t.id, t.run, t.revision, t.task, t.epoch, t.deployment, t.worker,
        t.state, ac.succeeded, l.ready_at_ms, l.claimed_at_ms, l.ended_at_ms, l.ended_as,
        l.renewals, l.last_renewed_at_ms, t.deadline, l.reported, l.worker_started_at_ms,
        l.worker_finished_at_ms, l.cpu_ms, l.peak_rss_bytes, l.failure_message
    FROM attempt t JOIN attempt_lifecycle l ON l.attempt = t.id
    LEFT JOIN accepted ac ON (ac.run, ac.revision, ac.task, ac.epoch) = (t.run, t.revision, t.task, t.epoch)";

struct RawAttempt {
    record: AttemptLifecycle,
    state: String,
    ended_as: Option<String>,
    succeeded: Option<bool>,
}

fn read_attempt(row: &rusqlite::Row<'_>) -> rusqlite::Result<RawAttempt> {
    let reported: bool = row.get(16)?;
    Ok(RawAttempt {
        state: row.get(7)?,
        ended_as: row.get(12)?,
        succeeded: row.get(8)?,
        record: AttemptLifecycle {
            attempt: row.get(0)?,
            invocation: InvocationId {
                run: row.get(1)?,
                revision: row.get(2)?,
                task: row.get(3)?,
            },
            epoch: row.get(4)?,
            deployment: row.get(5)?,
            worker: row.get(6)?,
            // Placeholders until the native states are checked.
            status: AttemptStatus::Running,
            ended_as: None,
            ready_at_ms: row.get(9)?,
            claimed_at_ms: row.get(10)?,
            ended_at_ms: row.get(11)?,
            renewals: row.get(13)?,
            last_renewed_at_ms: row.get(14)?,
            lease_deadline_ms: row.get(15)?,
            report: reported
                .then(|| -> rusqlite::Result<_> {
                    Ok(AttemptReport {
                        started_at_ms: row.get(17)?,
                        finished_at_ms: row.get(18)?,
                        cpu_ms: row.get(19)?,
                        peak_rss_bytes: row.get(20)?,
                        failure_message: row.get(21)?,
                        limits: Vec::new(),
                        consumption: None,
                    })
                })
                .transpose()?,
        },
    })
}

fn check_attempt(raw: RawAttempt) -> Result<AttemptLifecycle> {
    let RawAttempt {
        mut record,
        state,
        ended_as,
        succeeded,
    } = raw;
    let ended_succeeded = |ended: &str| match ended {
        "accepted" => succeeded,
        _ => None,
    };
    record.status = AttemptStatus::from_native(&state, succeeded).ok_or(CommandError::Format)?;
    record.ended_as = ended_as
        .as_deref()
        .map(|ended| AttemptStatus::from_native(ended, ended_succeeded(ended)))
        .map(|status| status.ok_or(CommandError::Format))
        .transpose()?;
    if !record.is_valid() {
        return Err(CommandError::Format);
    }
    Ok(record)
}

fn read_snapshot(tx: &Connection) -> Result<LifecycleSnapshot> {
    let read_at_ms = now(tx)?;
    let mut stmt = tx.prepare(&format!("{ATTEMPTS} ORDER BY l.claimed_at_ms, t.id"))?;
    let attempts = stmt
        .query_map([], read_attempt)?
        .map(|raw| check_attempt(raw?))
        .collect::<Result<Vec<_>>>()?;
    let total: i64 = tx.query_row("SELECT count(*) FROM attempt", [], |r| r.get(0))?;
    if usize::try_from(total).ok() != Some(attempts.len()) {
        return Err(CommandError::Format);
    }
    let mut stmt = tx.prepare(
        "SELECT incarnation, deployment, logical_id, host, slot, slots, registered_at_ms
         FROM worker ORDER BY incarnation",
    )?;
    let workers = stmt
        .query_map([], |row| {
            Ok((
                WorkerRecord {
                    incarnation: row.get(0)?,
                    deployment: row.get(1)?,
                    logical_id: row.get(2)?,
                    host: WorkerHost {
                        node: row.get(3)?,
                        slot: None,
                    },
                    registered_at_ms: row.get(6)?,
                },
                row.get::<_, Option<u32>>(4)?,
                row.get::<_, Option<u32>>(5)?,
            ))
        })?
        .map(|row| {
            let (mut worker, slot, slots) = row?;
            worker.host.slot = match (slot, slots) {
                (None, None) => None,
                (Some(index), Some(count)) => {
                    Some(WorkerSlot::new(index, count).ok_or(CommandError::Format)?)
                }
                _ => return Err(CommandError::Format),
            };
            if !valid_key(&worker.incarnation)
                || !valid_key(&worker.logical_id)
                || !worker.host.is_valid()
            {
                return Err(CommandError::Format);
            }
            Ok(worker)
        })
        .collect::<Result<Vec<_>>>()?;
    let mut stmt = tx.prepare(
        "SELECT i.run, i.revision, count(*), min(s.submitted_at_ms),
            (SELECT count(*) FROM attempt a WHERE (a.run, a.revision) = (i.run, i.revision)),
            (SELECT min(l.claimed_at_ms) FROM attempt a JOIN attempt_lifecycle l ON l.attempt = a.id
                WHERE (a.run, a.revision) = (i.run, i.revision)),
            (SELECT max(l.ended_at_ms) FROM attempt a JOIN attempt_lifecycle l ON l.attempt = a.id
                WHERE (a.run, a.revision) = (i.run, i.revision)),
            (SELECT count(*) FROM attempt a WHERE (a.run, a.revision) = (i.run, i.revision)
                AND a.state = 'dispatch'),
            count(s.submitted_at_ms)
         FROM invocation i LEFT JOIN invocation_lifecycle s USING (run, revision, task)
         GROUP BY i.run, i.revision ORDER BY i.run, i.revision",
    )?;
    let runs = stmt
        .query_map([], |row| {
            Ok((
                RunLifecycle {
                    run: row.get(0)?,
                    revision: row.get(1)?,
                    invocations: row.get(2)?,
                    created_at_ms: row.get::<_, Option<i64>>(3)?.unwrap_or(0),
                    attempts: row.get(4)?,
                    started_at_ms: row.get(5)?,
                    last_ended_at_ms: row.get(6)?,
                    running_attempts: row.get(7)?,
                },
                row.get::<_, i64>(8)?,
            ))
        })?
        .map(|row| {
            let (run, recorded) = row?;
            if recorded != run.invocations || run.created_at_ms <= 0 {
                return Err(CommandError::Format);
            }
            Ok(run)
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(LifecycleSnapshot {
        read_at_ms,
        runs,
        workers,
        attempts,
    })
}

/// Offline history check for restore: one lifecycle row per attempt and per
/// invocation, end state consistent with the attempt, and a bounded report.
pub(super) fn validate_history(conn: &Connection) -> Result<()> {
    let bad: bool = conn.query_row(
        "SELECT EXISTS (
            SELECT 1 FROM attempt t LEFT JOIN attempt_lifecycle l ON l.attempt = t.id
            WHERE l.attempt IS NULL OR (l.ended_at_ms IS NULL) != (t.state = 'dispatch')
               OR (l.ended_as IS NOT NULL AND l.ended_as != t.state AND l.ended_as != 'held')
            UNION ALL SELECT 1 FROM attempt_lifecycle l
            WHERE NOT EXISTS (SELECT 1 FROM attempt t WHERE t.id = l.attempt)
            UNION ALL SELECT 1 FROM invocation i
            WHERE NOT EXISTS (SELECT 1 FROM invocation_lifecycle s
                WHERE (s.run, s.revision, s.task) = (i.run, i.revision, i.task))
            UNION ALL SELECT 1 FROM invocation_lifecycle s
            WHERE NOT EXISTS (SELECT 1 FROM invocation i
                WHERE (s.run, s.revision, s.task) = (i.run, i.revision, i.task))
            UNION ALL SELECT 1 FROM attempt_lifecycle l
            JOIN attempt t ON t.id = l.attempt JOIN accepted a USING (run, revision, task, epoch)
            WHERE l.failure_message IS NOT NULL AND a.succeeded = 1
        )",
        [],
        |row| row.get(0),
    )?;
    if bad {
        return Err(CommandError::Format);
    }
    let mut stmt = conn.prepare(
        "SELECT failure_message FROM attempt_lifecycle WHERE failure_message IS NOT NULL",
    )?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        if !valid_failure_message(&row.get::<_, String>(0)?) {
            return Err(CommandError::Format);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
