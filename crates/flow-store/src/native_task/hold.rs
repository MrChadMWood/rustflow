//! Read-only discovery of unresolved write exclusions; no recovery authority.
use super::*;
use flow_model::{
    native_hold::{HoldDetails, HoldPage, HoldReason, HoldSummary},
    protected_admission::{MAX_WRITE_SCOPES, StableKey, WriteScope, WriteSet},
};

// Both reads use the exact attempt referenced by the reservation. Scope
// inspection runs in the same snapshot as the matching hold summary.
const JOINS: &str = "
    JOIN invocation i USING (run, revision, task)
    JOIN attempt a ON (a.run,a.revision,a.task,a.epoch) = (r.run,r.revision,r.task,r.epoch)
    LEFT JOIN accepted c ON (c.run,c.revision,c.task,c.epoch) = (r.run,r.revision,r.task,r.epoch)";

fn summary(row: &Row<'_>) -> Result<Option<HoldSummary>> {
    let reason = match row.get_ref(6)?.as_str().map_err(|_| CommandError::Format)? {
        "held" => HoldReason::PriorDispatchUnresolved,
        "cancel_held" => HoldReason::CancelledAfterAdmission,
        "accepted" if row.get::<_, Option<bool>>(8)? == Some(false) => {
            let commit: String = row.get(7)?;
            if !valid_key(&commit) {
                return Err(CommandError::Format);
            }
            HoldReason::AcceptedFailure { commit }
        }
        "claimed" => return Ok(None),
        _ => return Err(CommandError::Format),
    };
    let invocation = read_id(row)?;
    let attempt: String = row.get(3)?;
    let epoch = row.get(4)?;
    let generation = row.get(5)?;
    if !invocation.is_valid() || !valid_key(&attempt) || epoch != 1 || generation <= 0 {
        return Err(CommandError::Format);
    }
    Ok(Some(HoldSummary {
        invocation,
        attempt,
        epoch,
        generation,
        reason,
    }))
}

impl SqliteTaskStore {
    /// Scan a bounded page of unreleased reservations in generation order.
    /// An active reservation counts toward the scan but is not a hold.
    pub fn list_holds(&self, after: Option<i64>, limit: u32) -> Result<HoldPage> {
        require((1..=MAX_DISCOVERY_PAGE).contains(&limit) && after.is_none_or(|n| n > 0))?;
        let mut stmt = self.conn.prepare(&format!(
            "WITH candidates AS MATERIALIZED (
                SELECT generation, run, revision, task, epoch FROM write_reservation
                INDEXED BY write_reservation_unreleased WHERE released = 0 AND generation > ?1
                ORDER BY generation LIMIT ?2
            ) SELECT r.run, r.revision, r.task, a.id, r.epoch, r.generation, i.state, c.commit_id, c.succeeded
              FROM candidates r {JOINS} ORDER BY r.generation"
        ))?;
        let mut rows = stmt.query(params![after.unwrap_or(0), limit])?;
        let mut page = HoldPage::default();
        while let Some(row) = rows.next()? {
            page.scanned += 1;
            if page.scanned == limit {
                page.next = Some(row.get(5)?);
            }
            if let Some(hold) = summary(row)? {
                page.holds.push(hold);
            }
        }
        Ok(page)
    }

    /// Return the unresolved attempt and its complete, immutable write set.
    pub fn inspect_hold(&self, id: &InvocationId) -> Result<Option<HoldDetails>> {
        require(id.is_valid())?;
        let tx = self.conn.unchecked_transaction()?;
        let result = {
            let mut stmt = tx.prepare(&format!(
                "SELECT r.run, r.revision, r.task, a.id, r.epoch, r.generation, i.state, c.commit_id, c.succeeded, i.scope_count
                 FROM write_reservation r {JOINS}
                 WHERE (r.run,r.revision,r.task) = (?1,?2,?3) AND r.released = 0"
            ))?;
            let mut rows = stmt.query(params![id.run, id.revision, id.task])?;
            match rows.next()? {
                Some(row) => match summary(row)? {
                    Some(summary) => Some(HoldDetails {
                        writes: read_writes(&tx, id, &self.deployment.namespace, row.get(9)?)?,
                        summary,
                    }),
                    None => None,
                },
                None => None,
            }
        };
        tx.commit()?;
        Ok(result)
    }
}

fn read_writes(
    conn: &Connection,
    id: &InvocationId,
    namespace: &str,
    count: i64,
) -> Result<WriteSet> {
    if !(1..=MAX_WRITE_SCOPES as i64).contains(&count) {
        return Err(CommandError::Format);
    }
    let mut stmt = conn.prepare(
        "SELECT kind,name,slice FROM declared_write WHERE (run,revision,task) = (?1,?2,?3) LIMIT ?4",
    )?;
    let mut rows = stmt.query(params![id.run, id.revision, id.task, count + 1])?;
    let mut scopes = Vec::with_capacity(count as usize);
    let key = |raw: &str| StableKey::new(raw).map_err(|_| CommandError::Format);
    while let Some(row) = rows.next()? {
        let kind: String = row.get(0)?;
        let name: String = row.get(1)?;
        let slice: String = row.get(2)?;
        scopes.push(match (kind.as_str(), slice.as_str()) {
            ("resource", "") => WriteScope::Resource(key(&name)?),
            ("asset", slice) => WriteScope::Asset {
                asset: key(&name)?,
                partition: (!slice.is_empty()).then(|| key(slice)).transpose()?,
            },
            _ => return Err(CommandError::Format),
        });
    }
    if scopes.len() != count as usize {
        return Err(CommandError::Format);
    }
    WriteSet::new(key(namespace)?, &scopes).map_err(|_| CommandError::Format)
}

#[cfg(all(test, target_os = "linux"))]
mod tests;
