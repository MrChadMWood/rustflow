//! Passive views of unresolved declared write reservations.
use super::*;
use flow_model::{
    native_hold::{HoldDetails, HoldPage, HoldReason, HoldSummary},
    protected_admission::{MAX_WRITE_SCOPES, StableKey, WriteScope, WriteSet},
};

impl PostgresTasks {
    /// Scan at most `limit` unreleased reservations after the generation cursor.
    /// Continue on `next` even if no holds matched; restart with `None` for a fresh sweep.
    pub fn list_holds(&self, after: Option<i64>, limit: u32) -> Result<HoldPage, Error> {
        validate((1..=MAX_DISCOVERY_PAGE).contains(&limit) && after.is_none_or(|n| n > 0))?;
        self.inspect(|tx| {
            let rows = tx.query(
                include_str!("list_holds.sql"),
                &[&after.unwrap_or(0), &i64::from(limit)],
            )?;
            let scanned = u32::try_from(rows.len()).map_err(|_| Error::Invariant)?;
            let next = if scanned == limit {
                Some(rows.last().ok_or(Error::Invariant)?.try_get("generation")?)
            } else {
                None
            };
            let mut holds = Vec::new();
            for row in &rows {
                if let Some(summary) = summary(row)? {
                    holds.push(summary);
                }
            }
            Ok(HoldPage {
                holds,
                scanned,
                next,
            })
        })
    }

    /// Read one hold and its complete canonical write set without resolving it.
    pub fn inspect_hold(&self, id: &InvocationId) -> Result<Option<HoldDetails>, Error> {
        validate(id.is_valid())?;
        self.inspect(|tx| {
            let [run, revision, task] = params(id);
            // Read the hold and scopes together, with room to detect an excessive declaration.
            let rows = tx.query(
                include_str!("inspect_hold.sql"),
                &[run, revision, task, &((MAX_WRITE_SCOPES + 1) as i64)],
            )?;
            let Some(first) = rows.first() else {
                return Ok(None);
            };
            let summary = summary(first)?.ok_or(Error::Invariant)?;
            let count: i32 = first.try_get("scope_count")?;
            if !(1..=MAX_WRITE_SCOPES).contains(&rows.len()) || rows.len() as i32 != count {
                return Err(Error::Invariant);
            }
            let namespace = scope_key(&self.deployment.namespace)?;
            let scopes = rows.iter().map(scope).collect::<Result<Vec<_>, _>>()?;
            let writes = WriteSet::new(namespace, &scopes).map_err(|_| Error::Invariant)?;
            Ok(Some(HoldDetails { summary, writes }))
        })
    }
}

fn summary(row: &Row) -> Result<Option<HoldSummary>, Error> {
    let reason = match row.try_get::<_, Option<&str>>("state")? {
        Some("held") => HoldReason::PriorDispatchUnresolved,
        Some("cancel_held") => HoldReason::CancelledAfterAdmission,
        Some("complete") => match row.try_get::<_, Option<String>>("failed_commit")? {
            Some(commit) if valid_key(&commit) => HoldReason::AcceptedFailure { commit },
            Some(_) => return Err(Error::Invariant),
            None => return Err(Error::Invariant),
        },
        Some("active") => return Ok(None),
        _ => return Err(Error::Invariant),
    };
    let invocation = invocation_id(row);
    let attempt: String = row.try_get("attempt")?;
    let epoch = row.try_get("epoch")?;
    let generation = row.try_get("generation")?;
    if !invocation.is_valid() || !valid_key(&attempt) || epoch != 1 || generation <= 0 {
        return Err(Error::Invariant);
    }
    Ok(Some(HoldSummary {
        invocation,
        attempt,
        epoch,
        generation,
        reason,
    }))
}

fn scope_key(value: &str) -> Result<StableKey, Error> {
    StableKey::new(value).map_err(|_| Error::Invariant)
}

fn scope(row: &Row) -> Result<WriteScope, Error> {
    let kind: Option<&str> = row.try_get("kind")?;
    let name: Option<&str> = row.try_get("name")?;
    let slice: Option<&str> = row.try_get("slice")?;
    match (kind, name, slice) {
        (Some("asset"), Some(name), Some(slice)) => Ok(WriteScope::Asset {
            asset: scope_key(name)?,
            partition: (!slice.is_empty()).then(|| scope_key(slice)).transpose()?,
        }),
        (Some("resource"), Some(name), Some("")) => Ok(WriteScope::Resource(scope_key(name)?)),
        _ => Err(Error::Invariant),
    }
}
