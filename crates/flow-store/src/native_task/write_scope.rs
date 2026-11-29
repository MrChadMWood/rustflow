//! Predeclared native write exclusions. No external stop or repeat authority.
use super::*;
use flow_model::protected_admission::{WriteScope, WriteSet};

impl SqliteTaskStore {
    /// Pin a nonempty write set before dispatch. Scoped invocations must hold
    /// on loss; aliases must be resolved by the trusted submitter.
    pub fn submit_scoped(&mut self, invocation: &Invocation, writes: &WriteSet) -> Result<()> {
        self.submit_bound(invocation, None, &[], Some(writes), None, None)
    }
}

fn keys(writes: &WriteSet) -> Vec<(&str, &str, &str)> {
    let mut keys: Vec<_> = writes
        .scopes()
        .iter()
        .map(|scope| match scope {
            WriteScope::Asset { asset, partition } => (
                "asset",
                asset.as_str(),
                partition.as_ref().map_or("", |p| p.as_str()),
            ),
            WriteScope::Resource(resource) => ("resource", resource.as_str(), ""),
        })
        .collect();
    keys.sort_unstable();
    keys
}

pub(super) fn matches_declaration(
    conn: &Connection,
    id: &InvocationId,
    writes: Option<&WriteSet>,
) -> Result<bool> {
    let mut stmt = conn.prepare(
        "SELECT kind, name, slice FROM declared_write
        WHERE (run, revision, task) = (?1, ?2, ?3) ORDER BY kind, name, slice",
    )?;
    let expected = writes.map_or_else(Vec::new, keys);
    let mut rows = stmt.query(params![id.run, id.revision, id.task])?;
    for (kind, name, slice) in expected {
        let Some(row) = rows.next()? else {
            return Ok(false);
        };
        if (
            row.get::<_, String>(0)?.as_str(),
            row.get::<_, String>(1)?.as_str(),
            row.get::<_, String>(2)?.as_str(),
        ) != (kind, name, slice)
        {
            return Ok(false);
        }
    }
    Ok(rows.next()?.is_none())
}

pub(super) fn declare(conn: &Connection, id: &InvocationId, writes: &WriteSet) -> Result<()> {
    let mut stmt = conn.prepare("INSERT INTO declared_write VALUES (?1, ?2, ?3, ?4, ?5, ?6)")?;
    for (kind, name, slice) in keys(writes) {
        stmt.execute(params![id.run, id.revision, id.task, kind, name, slice])?;
    }
    Ok(())
}

const COUNT: &str = "SELECT scope_count, (SELECT count(*) FROM declared_write d
    WHERE (d.run,d.revision,d.task) = (i.run,i.revision,i.task)) FROM invocation i
    WHERE (i.run,i.revision,i.task) = (?1,?2,?3)";

fn scoped(conn: &Connection, id: &InvocationId) -> Result<bool> {
    let (expected, actual): (i64, i64) =
        conn.query_row(COUNT, params![id.run, id.revision, id.task], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })?;
    if expected != actual {
        return Err(CommandError::Format);
    }
    Ok(expected != 0)
}

pub(super) fn check_claim(conn: &Connection, id: &InvocationId) -> Result<Option<bool>> {
    if !scoped(conn, id)? {
        return Ok(Some(false));
    }
    let blocked: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM declared_write d
        JOIN declared_write p ON p.kind = d.kind AND p.name = d.name
            AND (p.slice = d.slice OR p.slice = '' OR d.slice = '')
        JOIN write_reservation r ON (r.run,r.revision,r.task) = (p.run,p.revision,p.task) AND r.released = 0
        WHERE (d.run,d.revision,d.task) = (?1,?2,?3))",
        params![id.run,id.revision,id.task], |r| r.get(0))?;
    Ok((!blocked).then_some(true))
}

pub(super) fn reserve(conn: &Connection, id: &InvocationId, epoch: i64) -> Result<()> {
    conn.execute(
        "INSERT INTO write_reservation (run,revision,task,epoch) VALUES (?1,?2,?3,?4)",
        params![id.run, id.revision, id.task, epoch],
    )?;
    Ok(())
}

pub(super) fn finish(conn: &Connection, completion: &Completion) -> Result<()> {
    let fence = &completion.fence;
    let id = &fence.invocation;
    if !scoped(conn, id)? {
        return Ok(());
    }
    let generation: i64 = conn
        .query_row(
            "SELECT generation FROM write_reservation
        WHERE (run,revision,task,epoch) = (?1,?2,?3,?4) AND released = 0",
            params![id.run, id.revision, id.task, fence.epoch],
            |r| r.get(0),
        )
        .optional()?
        .ok_or(CommandError::Format)?;
    // Success is the native release signal for this prebound writer. Failure
    // says nothing about outstanding effects and leaves the exclusion intact.
    if completion.status == OutcomeStatus::Succeeded {
        conn.execute(
            "UPDATE write_reservation SET released = 1 WHERE generation = ?1",
            [generation],
        )?;
    }
    Ok(())
}

#[cfg(target_os = "linux")]
pub(super) fn validate_history(conn: &Connection) -> Result<()> {
    let invalid: bool = conn.query_row(
        "SELECT EXISTS (
        SELECT 1 FROM invocation i
        LEFT JOIN write_reservation r USING (run, revision, task)
        LEFT JOIN accepted a USING (run, revision, task)
        WHERE i.scope_count != (SELECT count(*) FROM declared_write d
            WHERE (d.run,d.revision,d.task) = (i.run,i.revision,i.task))
           OR (r.generation IS NOT NULL) != (i.scope_count > 0 AND i.epoch > 0)
           OR (r.generation IS NOT NULL AND (i.epoch != r.epoch OR i.state IN ('ready','cancelled')
               OR r.generation <= 0 OR r.released != coalesce(a.succeeded, 0)))
        UNION ALL SELECT 1 FROM declared_write
        WHERE name GLOB '*[^a-zA-Z0-9_.:-]*' OR slice GLOB '*[^a-zA-Z0-9_.:-]*'
        UNION ALL SELECT 1 FROM write_reservation r
        JOIN declared_write d USING (run, revision, task)
        JOIN declared_write p ON p.kind = d.kind AND p.name = d.name
            AND (p.slice = d.slice OR p.slice = '' OR d.slice = '')
        JOIN write_reservation s ON (s.run,s.revision,s.task) = (p.run,p.revision,p.task)
        WHERE r.released = 0 AND s.released = 0 AND r.generation < s.generation
    )",
        [],
        |r| r.get(0),
    )?;
    if invalid {
        return Err(CommandError::Format);
    }
    Ok(())
}

#[cfg(all(test, target_os = "linux"))]
mod tests;
