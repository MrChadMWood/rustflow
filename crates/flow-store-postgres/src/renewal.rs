//! Shared native renewal decision; the store still owns the transaction boundary.

use super::*;

/// Only the statements needed by attachment and the native renewal decision.
/// The test-only owned transport drives each exchange on the caller's lane.
pub(super) trait RenewalSql {
    fn query(&mut self, sql: &str, params: &[&(dyn ToSql + Sync)]) -> Result<Vec<Row>, Error>;
    fn query_opt(
        &mut self,
        sql: &str,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<Option<Row>, Error>;
    fn query_one(&mut self, sql: &str, params: &[&(dyn ToSql + Sync)]) -> Result<Row, Error>;
    fn execute(&mut self, sql: &str, params: &[&(dyn ToSql + Sync)]) -> Result<u64, Error>;
}

impl RenewalSql for Transaction<'_> {
    fn query(&mut self, sql: &str, params: &[&(dyn ToSql + Sync)]) -> Result<Vec<Row>, Error> {
        Ok(Transaction::query(self, sql, params)?)
    }

    fn query_opt(
        &mut self,
        sql: &str,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<Option<Row>, Error> {
        Ok(Transaction::query_opt(self, sql, params)?)
    }

    fn query_one(&mut self, sql: &str, params: &[&(dyn ToSql + Sync)]) -> Result<Row, Error> {
        Ok(Transaction::query_one(self, sql, params)?)
    }

    fn execute(&mut self, sql: &str, params: &[&(dyn ToSql + Sync)]) -> Result<u64, Error> {
        Ok(Transaction::execute(self, sql, params)?)
    }
}

pub(super) fn validate_request(fence: &Fence, lease_ms: u32) -> Result<(), Error> {
    validate(valid_fence(fence) && (1..=MAX_LEASE_MS).contains(&lease_ms))
}

// Use only after requesting the active deployment row lock in this transaction.
pub(super) fn decide(
    tx: &mut impl RenewalSql,
    deployment: &Deployment,
    fence: &Fence,
    lease_ms: u32,
) -> Result<i64, Error> {
    if &fence.deployment != deployment {
        return Err(Rejection::Stale.into());
    }
    let invocation = lock_invocation(tx, &fence.invocation)?;
    let invocation = invocation.as_ref().ok_or(Rejection::Stale)?;
    ordinary_object::check_cutoff_route(tx, deployment, invocation)?;
    let (attempt, now) = active_fence(tx, Some(invocation), fence)?;
    let deadline = cap_lease(
        attempt.deadline.max(now + i64::from(lease_ms)),
        invocation.deadline_at_ms,
    );
    tx.execute(
        "UPDATE flow_native_v1.attempt SET deadline_ms = $2 WHERE id = $1",
        &[&attempt.id, &deadline],
    )?;
    Ok(deadline)
}
