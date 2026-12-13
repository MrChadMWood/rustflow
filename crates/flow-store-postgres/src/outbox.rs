//! Durable completion events for one logical sink. Scheduling remains separate.

use super::{
    Error, MAX_DISCOVERY_PAGE, PostgresTasks, local_preview, require_active_snapshot, valid_key,
    validate,
};
use flow_model::{
    native_history::{ObjectPin, OutcomeBatch, OutcomeEvent},
    native_task::{Deployment, InvocationId, valid_digest},
};
use flow_store::native_history::{DurableBatch, HistoryOutbox, check_ack};
use postgres::Transaction;

#[cfg(target_os = "linux")]
mod local_archive;
#[cfg(target_os = "linux")]
pub(super) use local_archive::require_archive_binding;

impl PostgresTasks {
    /// Return a bounded page of pending commit IDs, which identify immutable
    /// receipts. A discovery result may be delivered again until acknowledged.
    pub fn pending_outcomes(&self, limit: u32) -> Result<Vec<String>, Error> {
        validate((1..=MAX_DISCOVERY_PAGE).contains(&limit))?;
        self.inspect(|tx| {
            // A passive named copy retains the original outbox as history.
            if local_preview::stock_named::present(tx)? {
                require_active_snapshot(tx)?;
            }
            tx.query(
                "SELECT commit_id FROM flow_native_v1.outcome_outbox WHERE pending
                 ORDER BY commit_id LIMIT $1",
                &[&i64::from(limit)],
            )?
            .into_iter()
            .map(|row| {
                let commit: String = row.try_get(0)?;
                if valid_key(&commit) {
                    Ok(commit)
                } else {
                    Err(Error::Invariant)
                }
            })
            .collect()
        })
    }

    /// A trusted sink calls this only after durable handling. True means the
    /// event exists and is now acknowledged (possibly by a previous call).
    /// An unknown commit returns false and does not create acknowledgement state.
    pub fn acknowledge_outcome(&mut self, commit: &str) -> Result<bool, Error> {
        validate(valid_key(commit))?;
        self.command(|tx| {
            if tx.execute(
                "UPDATE flow_native_v1.outcome_outbox SET pending = false WHERE commit_id = $1 AND pending",
                &[&commit],
            )? != 0 {
                return Ok(true);
            }
            // A separate READ COMMITTED snapshot here could observe a new
            // insertion that the UPDATE missed. Return true only for a row
            // that is already acknowledged, not merely one that now exists.
            Ok(tx.query_one(
                "SELECT EXISTS (SELECT 1 FROM flow_native_v1.outcome_outbox
                 WHERE commit_id = $1 AND NOT pending)",
                &[&commit],
            )?.try_get(0)?)
        })
    }
}

impl HistoryOutbox for PostgresTasks {
    type Error = Error;

    fn reserve_history(&mut self, limit: u32) -> Result<Option<OutcomeBatch>, Error> {
        validate((1..=MAX_DISCOVERY_PAGE).contains(&limit))?;
        self.command(|tx| {
            lock_history(tx)?;
            require_unbound(tx)?;
            reserve_at(tx, &self.deployment, limit)
        })
    }

    fn history_batch(&self, id: &str) -> Result<Option<OutcomeBatch>, Error> {
        validate(valid_digest(id))?;
        self.inspect(|tx| load_batch(tx, &self.deployment.namespace, id))
    }

    fn acknowledge_history(&mut self, durable: &DurableBatch) -> Result<(), Error> {
        self.command(|tx| {
            lock_history(tx)?;
            require_unbound(tx)?;
            acknowledge_at(tx, &self.deployment, durable)
        })
    }
}

fn require_unbound(tx: &mut Transaction<'_>) -> Result<(), Error> {
    validate(!local_history_bound(tx)?)
}

pub(super) fn local_history_bound(tx: &mut Transaction<'_>) -> Result<bool, Error> {
    Ok(tx
        .query_one(
            "SELECT to_regclass('flow_native_v1.history_local_archive') IS NOT NULL",
            &[],
        )?
        .try_get(0)?)
}

fn reserve_at(
    tx: &mut Transaction<'_>,
    source: &Deployment,
    limit: u32,
) -> Result<Option<OutcomeBatch>, Error> {
    if let Some(row) = tx.query_opt(
        "SELECT id FROM flow_native_v1.history_batch WHERE manifest_hash IS NULL",
        &[],
    )? {
        let id: String = row.try_get(0)?;
        return load_batch(tx, &source.namespace, &id);
    }
    let events = events(tx, None, limit)?;
    if events.is_empty() {
        return Ok(None);
    }
    let id = OutcomeBatch::identity(source, &events).ok_or(Error::Invariant)?;
    tx.execute(
        "INSERT INTO flow_native_v1.history_batch (id, incarnation) VALUES ($1, $2)",
        &[&id, &source.incarnation],
    )?;
    let members: Vec<_> = events.iter().map(|event| &event.event_id).collect();
    if tx.execute(
        "UPDATE flow_native_v1.outcome_outbox SET history_batch = $1 WHERE history_batch IS NULL AND commit_id = ANY($2)",
        &[&id, &members],
    )? != events.len() as u64 {
        return Err(Error::Invariant);
    }
    Ok(Some(OutcomeBatch {
        batch_id: id,
        source: source.clone(),
        events,
        manifest: None,
    }))
}

fn acknowledge_at(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
    durable: &DurableBatch,
) -> Result<(), Error> {
    let published = durable.batch();
    let stored =
        load_batch(tx, &deployment.namespace, &published.batch_id)?.ok_or(Error::Invariant)?;
    let pin = check_ack(&stored, published).ok_or(Error::Invariant)?;
    let size = i64::try_from(pin.size).map_err(|_| Error::Invariant)?;
    if stored.manifest.is_none() && tx.execute(
        "UPDATE flow_native_v1.history_batch SET manifest_hash = $2, manifest_size = $3 WHERE id = $1 AND manifest_hash IS NULL",
        &[&published.batch_id, &pin.sha256, &size],
    )? != 1 {
        return Err(Error::Invariant);
    }
    Ok(())
}

fn lock_history(tx: &mut Transaction<'_>) -> Result<(), Error> {
    // Only exporter commands contend here; acceptance inserts into the outbox
    // with no batch FK check, and need not wait for the exporter.
    tx.batch_execute("LOCK TABLE flow_native_v1.history_batch IN SHARE ROW EXCLUSIVE MODE")?;
    Ok(())
}

pub(super) fn load_batch(
    tx: &mut Transaction<'_>,
    namespace: &str,
    id: &str,
) -> Result<Option<OutcomeBatch>, Error> {
    let Some(row) = tx.query_opt("SELECT incarnation, manifest_hash, manifest_size FROM flow_native_v1.history_batch WHERE id = $1", &[&id])? else { return Ok(None); };
    let manifest = match (
        row.try_get::<_, Option<String>>(1)?,
        row.try_get::<_, Option<i64>>(2)?,
    ) {
        (Some(sha256), Some(size)) => Some(ObjectPin {
            path: OutcomeBatch::manifest_path(id).ok_or(Error::Invariant)?,
            sha256,
            size: u64::try_from(size).map_err(|_| Error::Invariant)?,
        }),
        (None, None) => None,
        _ => return Err(Error::Invariant),
    };
    let batch = OutcomeBatch {
        batch_id: id.into(),
        source: Deployment {
            namespace: namespace.into(),
            incarnation: row.try_get(0)?,
        },
        events: events(tx, Some(id), MAX_DISCOVERY_PAGE + 1)?,
        manifest,
    };
    if !batch.is_valid() {
        return Err(Error::Invariant);
    }
    Ok(Some(batch))
}

fn events(
    tx: &mut Transaction<'_>,
    batch: Option<&str>,
    limit: u32,
) -> Result<Vec<OutcomeEvent>, Error> {
    let limit = i64::from(limit);
    let (filter, args): (&str, &[&(dyn postgres::types::ToSql + Sync)]) = match batch.as_ref() {
        Some(id) => ("o.history_batch = $2", &[&limit, id]),
        None => ("o.history_batch IS NULL", &[&limit]),
    };
    tx.query(
        &format!(
            "SELECT o.commit_id, a.run, a.revision, a.task, t.epoch, a.succeeded, a.outcome
         FROM flow_native_v1.outcome_outbox o JOIN flow_native_v1.acceptance a USING (commit_id)
         JOIN flow_native_v1.attempt t ON t.id = a.attempt
         WHERE {filter} ORDER BY o.commit_id LIMIT $1"
        ),
        args,
    )?
    .into_iter()
    .map(|r| {
        Ok(OutcomeEvent {
            event_id: r.try_get(0)?,
            invocation: InvocationId {
                run: r.try_get(1)?,
                revision: r.try_get(2)?,
                task: r.try_get(3)?,
            },
            epoch: r.try_get(4)?,
            succeeded: r.try_get(5)?,
            outcome_digest: r.try_get(6)?,
        })
    })
    .collect()
}
