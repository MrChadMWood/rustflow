//! Recorded attempt lifecycle instants, worker host identity and the optional
//! worker report on PostgreSQL.
//!
//! Triggers in `attempt_lifecycle.sql` write the coordinator instants inside
//! the transaction of the transition they record, from `clock_timestamp()`
//! (the same clock as lease decisions): submission, claim (with the derived
//! ready instant), each lease extension and the first end of live dispatch.
//! A staged worker report is applied by the command transaction that finds its
//! attempt ended, normally the completion, retry or deferral that ended it.

use super::*;
use flow_model::native_lifecycle::{
    AttemptLifecycle, AttemptReport, AttemptStatus, LifecycleSnapshot, RunLifecycle, WorkerHost,
    WorkerRecord, WorkerSlot, valid_failure_message,
};

#[derive(Clone)]
pub(super) struct StagedReport {
    attempt: String,
    report: AttemptReport,
}

pub(super) fn stage(attempt: &str, report: AttemptReport) -> Result<Option<StagedReport>, Error> {
    validate(valid_key(attempt) && report.is_valid())?;
    Ok((!report.is_empty()).then(|| StagedReport {
        attempt: attempt.to_owned(),
        report,
    }))
}

/// Record a staged report if its attempt has ended and has no report yet.
pub(super) fn apply_report(
    tx: &mut impl TransactionSql,
    staged: &StagedReport,
) -> Result<bool, Error> {
    let report = &staged.report;
    Ok(tx.execute(
        "UPDATE flow_native_v1.attempt_lifecycle SET reported = true, worker_started_at_ms = $2,
             worker_finished_at_ms = $3, cpu_ms = $4, peak_rss_bytes = $5, failure_message = $6
         WHERE attempt = $1 AND ended_at_ms IS NOT NULL AND NOT reported
           AND ($6::text IS NULL OR NOT EXISTS (
               SELECT 1 FROM flow_native_v1.acceptance a WHERE a.attempt = $1 AND a.succeeded))",
        &[
            &staged.attempt,
            &report.started_at_ms,
            &report.finished_at_ms,
            &report.cpu_ms,
            &report.peak_rss_bytes,
            &report.failure_message,
        ],
    )? == 1)
}

/// Insert a fresh worker incarnation with its host identity.
pub(super) fn register(
    tx: &mut impl TransactionSql,
    deployment: &Deployment,
    worker: &str,
    runtime: Option<String>,
    host: &WorkerHost,
) -> Result<String, Error> {
    validate(valid_key(worker) && host.is_valid())?;
    let slot = host.slot.map(|slot| i32::try_from(slot.index)).transpose();
    let slots = host.slot.map(|slot| i32::try_from(slot.count)).transpose();
    let (Ok(slot), Ok(slots)) = (slot, slots) else {
        return Err(Rejection::Invalid.into());
    };
    Ok(tx
        .query_one(
            "INSERT INTO flow_native_v1.worker
                 (deployment, logical_id, runtime, host, slot, slots, registered_at_ms)
             VALUES ($1, $2, $3, $4, $5, $6, floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint)
             RETURNING incarnation",
            &[
                &deployment.incarnation,
                &worker,
                &runtime,
                &host.node,
                &slot,
                &slots,
            ],
        )?
        .try_get(0)?)
}

const ATTEMPTS: &str = "SELECT t.id, t.run, t.revision, t.task, t.epoch, w.deployment, t.worker,
        t.state, ac.succeeded, l.ready_at_ms, l.claimed_at_ms, l.ended_at_ms, l.ended_as,
        l.renewals, l.last_renewed_at_ms, t.deadline_ms, l.reported, l.worker_started_at_ms,
        l.worker_finished_at_ms, l.cpu_ms, l.peak_rss_bytes, l.failure_message
    FROM flow_native_v1.attempt t
    JOIN flow_native_v1.worker w ON w.incarnation = t.worker
    JOIN flow_native_v1.attempt_lifecycle l ON l.attempt = t.id
    LEFT JOIN flow_native_v1.acceptance ac ON ac.attempt = t.id";

fn read_attempt(row: &Row) -> Result<AttemptLifecycle, Error> {
    let state: String = row.try_get(7)?;
    let succeeded: Option<bool> = row.try_get(8)?;
    let ended_as: Option<String> = row.try_get(12)?;
    let record = AttemptLifecycle {
        attempt: row.try_get(0)?,
        invocation: InvocationId {
            run: row.try_get(1)?,
            revision: row.try_get(2)?,
            task: row.try_get(3)?,
        },
        epoch: row.try_get(4)?,
        deployment: row.try_get(5)?,
        worker: row.try_get(6)?,
        status: AttemptStatus::from_native(&state, succeeded).ok_or(Error::Invariant)?,
        ended_as: ended_as
            .as_deref()
            .map(|ended| {
                let succeeded = (ended == "complete").then_some(succeeded).flatten();
                AttemptStatus::from_native(ended, succeeded).ok_or(Error::Invariant)
            })
            .transpose()?,
        ready_at_ms: row.try_get(9)?,
        claimed_at_ms: row.try_get(10)?,
        ended_at_ms: row.try_get(11)?,
        renewals: row.try_get(13)?,
        last_renewed_at_ms: row.try_get(14)?,
        lease_deadline_ms: row.try_get(15)?,
        report: if row.try_get(16)? {
            Some(AttemptReport {
                started_at_ms: row.try_get(17)?,
                finished_at_ms: row.try_get(18)?,
                cpu_ms: row.try_get(19)?,
                peak_rss_bytes: row.try_get(20)?,
                failure_message: row.try_get(21)?,
            })
        } else {
            None
        },
    };
    if !record.is_valid() {
        return Err(Error::Invariant);
    }
    Ok(record)
}

pub(super) fn attempt(
    tx: &mut impl TransactionSql,
    attempt: &str,
) -> Result<Option<AttemptLifecycle>, Error> {
    tx.query_opt(&format!("{ATTEMPTS} WHERE t.id = $1"), &[&attempt])?
        .as_ref()
        .map(read_attempt)
        .transpose()
}

pub(super) fn snapshot(tx: &mut impl TransactionSql) -> Result<LifecycleSnapshot, Error> {
    check_format(tx)?;
    let read_at_ms = clock_ms(tx)?;
    let attempts = tx
        .query(&format!("{ATTEMPTS} ORDER BY l.claimed_at_ms, t.id"), &[])?
        .iter()
        .map(read_attempt)
        .collect::<Result<Vec<_>, _>>()?;
    let total: i64 = tx
        .query_one("SELECT count(*) FROM flow_native_v1.attempt", &[])?
        .try_get(0)?;
    if usize::try_from(total).ok() != Some(attempts.len()) {
        return Err(Error::Invariant);
    }
    let workers = tx
        .query(
            "SELECT incarnation, deployment, logical_id, host, slot, slots, registered_at_ms
             FROM flow_native_v1.worker ORDER BY incarnation",
            &[],
        )?
        .iter()
        .map(|row| {
            let slot = match (
                row.try_get::<_, Option<i32>>(4)?,
                row.try_get::<_, Option<i32>>(5)?,
            ) {
                (None, None) => None,
                (Some(index), Some(count)) => Some(
                    u32::try_from(index)
                        .ok()
                        .zip(u32::try_from(count).ok())
                        .and_then(|(index, count)| WorkerSlot::new(index, count))
                        .ok_or(Error::Invariant)?,
                ),
                _ => return Err(Error::Invariant),
            };
            let worker = WorkerRecord {
                incarnation: row.try_get(0)?,
                deployment: row.try_get(1)?,
                logical_id: row.try_get(2)?,
                host: WorkerHost {
                    node: row.try_get(3)?,
                    slot,
                },
                registered_at_ms: row.try_get(6)?,
            };
            if !valid_key(&worker.incarnation)
                || !valid_key(&worker.logical_id)
                || !worker.host.is_valid()
            {
                return Err(Error::Invariant);
            }
            Ok(worker)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let runs = tx
        .query(
            "SELECT i.run, i.revision, count(*), min(s.submitted_at_ms), count(s.submitted_at_ms),
                (SELECT count(*) FROM flow_native_v1.attempt a WHERE (a.run, a.revision) = (i.run, i.revision)),
                (SELECT min(l.claimed_at_ms) FROM flow_native_v1.attempt a
                    JOIN flow_native_v1.attempt_lifecycle l ON l.attempt = a.id
                    WHERE (a.run, a.revision) = (i.run, i.revision)),
                (SELECT max(l.ended_at_ms) FROM flow_native_v1.attempt a
                    JOIN flow_native_v1.attempt_lifecycle l ON l.attempt = a.id
                    WHERE (a.run, a.revision) = (i.run, i.revision)),
                (SELECT count(*) FROM flow_native_v1.attempt a
                    WHERE (a.run, a.revision) = (i.run, i.revision) AND a.state = 'active')
             FROM flow_native_v1.invocation i
             LEFT JOIN flow_native_v1.invocation_lifecycle s USING (run, revision, task)
             GROUP BY i.run, i.revision ORDER BY i.run, i.revision",
            &[],
        )?
        .iter()
        .map(|row| {
            let run = RunLifecycle {
                run: row.try_get(0)?,
                revision: row.try_get(1)?,
                invocations: row.try_get(2)?,
                created_at_ms: row.try_get::<_, Option<i64>>(3)?.unwrap_or(0),
                attempts: row.try_get(5)?,
                started_at_ms: row.try_get(6)?,
                last_ended_at_ms: row.try_get(7)?,
                running_attempts: row.try_get(8)?,
            };
            if row.try_get::<_, i64>(4)? != run.invocations || run.created_at_ms <= 0 {
                return Err(Error::Invariant);
            }
            Ok(run)
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(LifecycleSnapshot {
        read_at_ms,
        runs,
        workers,
        attempts,
    })
}

/// Offline history check for restore: one lifecycle row per attempt and per
/// invocation, end state consistent with the attempt, and a bounded report.
pub(super) fn validate_history(tx: &mut impl TransactionSql) -> Result<(), Error> {
    let bad: bool = tx
        .query_one(
            "SELECT EXISTS (
                SELECT 1 FROM flow_native_v1.attempt t
                LEFT JOIN flow_native_v1.attempt_lifecycle l ON l.attempt = t.id
                WHERE l.attempt IS NULL OR (l.ended_at_ms IS NULL) <> (t.state = 'active')
                   OR (l.ended_as IS NOT NULL AND l.ended_as <> t.state AND l.ended_as <> 'held')
                UNION ALL SELECT 1 FROM flow_native_v1.invocation i
                WHERE NOT EXISTS (SELECT 1 FROM flow_native_v1.invocation_lifecycle s
                    WHERE (s.run, s.revision, s.task) = (i.run, i.revision, i.task))
                UNION ALL SELECT 1 FROM flow_native_v1.attempt_lifecycle l
                JOIN flow_native_v1.acceptance a ON a.attempt = l.attempt
                WHERE l.failure_message IS NOT NULL AND a.succeeded
            )",
            &[],
        )?
        .try_get(0)?;
    if bad {
        return Err(Error::Invariant);
    }
    for row in tx.query(
        "SELECT failure_message FROM flow_native_v1.attempt_lifecycle
         WHERE failure_message IS NOT NULL",
        &[],
    )? {
        if !valid_failure_message(row.try_get(0)?) {
            return Err(Error::Invariant);
        }
    }
    Ok(())
}

impl PostgresTasks {
    /// Register a worker incarnation for one slot of a local process group,
    /// recording the detected node name, slot and registration instant.
    pub fn register_worker_slot(
        &mut self,
        worker: &str,
        index: usize,
        count: usize,
    ) -> Result<String, Error> {
        let host = WorkerHost::detect_slot(index, count);
        validate(host.slot.is_some())?;
        self.command(|tx| register(tx, &self.deployment, worker, None, &host))
    }

    /// Stage the worker's report for `attempt`; the next command transaction
    /// that finds the attempt ended records it. Replaces a staged report.
    pub fn stage_attempt_report(
        &mut self,
        attempt: &str,
        report: AttemptReport,
    ) -> Result<(), Error> {
        *self.report.get_mut() = stage(attempt, report)?;
        Ok(())
    }

    /// Drop a staged report that no transition recorded.
    pub fn clear_attempt_report(&mut self) {
        *self.report.get_mut() = None;
    }

    /// Every run, worker and attempt with its recorded instants, from one
    /// repeatable-read snapshot. Memory is proportional to retained history.
    pub fn lifecycle_snapshot(&self) -> Result<LifecycleSnapshot, Error> {
        self.inspect(|tx| snapshot(tx))
    }

    /// One read-only snapshot without binding to a deployment, like the
    /// passive preview inspection; a restored inactive copy is readable.
    pub fn inspect_lifecycle(client: &mut Client) -> Result<LifecycleSnapshot, Error> {
        let mut tx = read_transaction(client)?;
        let snapshot = snapshot(&mut tx)?;
        tx.commit()?;
        Ok(snapshot)
    }

    /// One attempt's recorded lifecycle by its native attempt ID.
    pub fn attempt_lifecycle(&self, id: &str) -> Result<Option<AttemptLifecycle>, Error> {
        validate(valid_key(id))?;
        self.inspect(|tx| attempt(tx, id))
    }
}
