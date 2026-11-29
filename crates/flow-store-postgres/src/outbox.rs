//! Durable completion events for one logical sink. Scheduling remains separate.

use super::{Error, MAX_DISCOVERY_PAGE, PostgresTasks, valid_key, validate};

impl PostgresTasks {
    /// Return a bounded page of pending commit IDs, which identify immutable
    /// receipts. A discovery result may be delivered again until acknowledged.
    pub fn pending_outcomes(&self, limit: u32) -> Result<Vec<String>, Error> {
        validate((1..=MAX_DISCOVERY_PAGE).contains(&limit))?;
        self.inspect(|tx| {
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
