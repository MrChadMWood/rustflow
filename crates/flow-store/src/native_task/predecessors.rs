//! Same-revision control gates over immutable acceptance records.

use super::*;

pub(super) fn control_graph(conn: &Connection) -> Result<bool> {
    Ok(
        conn.query_row("SELECT EXISTS (SELECT 1 FROM preview_all_done)", [], |r| {
            r.get(0)
        })?,
    )
}

pub(super) fn deadline_graph(conn: &Connection) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM invocation WHERE deadline_at_ms IS NOT NULL)",
        [],
        |r| r.get(0),
    )?)
}

pub(super) fn closed_preview_graph(conn: &Connection) -> Result<bool> {
    #[cfg(target_os = "linux")]
    if local_preview::loss_recovery_graph(conn)? || super::mapped_window_sink::present(conn)? {
        return Ok(true);
    }
    Ok(control_graph(conn)?
        || deadline_graph(conn)?
        || object_graph(conn)?
        || super::named_returns::local_graph(conn)?)
}

pub(super) fn object_graph(conn: &Connection) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM preview_object_plan)
             OR EXISTS (SELECT 1 FROM preview_rerun_link
                 WHERE json_type(CAST(plan AS TEXT), '$.objects') = 'object')",
        [],
        |r| r.get(0),
    )?)
}

impl SqliteTaskStore {
    /// Submit after already registered tasks in the same run and revision.
    /// The complete edge set is immutable, including on a submit replay.
    pub fn submit_after(
        &mut self,
        invocation: &Invocation,
        placement: Option<&TaskPlacement>,
        tasks: &[String],
    ) -> Result<()> {
        let bytes = placement
            .map(TaskPlacement::encode_for_submit)
            .transpose()?;
        self.submit_bound(invocation, bytes.as_deref(), tasks, None, None, None)
    }
}

pub(super) fn successful(
    tx: &Connection,
    id: &InvocationId,
    keys: &str,
) -> Result<Option<Vec<PredecessorEvidence>>> {
    if keys == "[]" {
        return Ok(Some(vec![]));
    }
    let tasks: Vec<String> = serde_json::from_str(keys).map_err(|_| CommandError::Format)?;
    if canonical_predecessors(id, &tasks).as_deref() != Some(&tasks) {
        return Err(CommandError::Format);
    }
    let mut query = tx.prepare(
        "SELECT task, commit_id, digest FROM accepted
        WHERE run = ?1 AND revision = ?2 AND task IN (SELECT value FROM json_each(?3))
        AND succeeded = 1 ORDER BY task",
    )?;
    let rows = query
        .query_map(params![id.run, id.revision, keys], |row| {
            Ok(PredecessorEvidence {
                task: row.get(0)?,
                commit: row.get(1)?,
                outcome: row.get(2)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if rows.len() != tasks.len() {
        return Ok(None);
    }
    if rows.iter().zip(tasks).any(|(evidence, task)| {
        evidence.task != task || !valid_key(&evidence.commit) || !valid_digest(&evidence.outcome)
    }) {
        return Err(CommandError::Format);
    }
    Ok(Some(rows))
}

/// Only a current, accepted ordinary scalar receipt can count as a completed
/// parent here. Negative terminal-looking states do not substitute for it.
#[cfg(target_os = "linux")]
pub(super) fn terminal(
    tx: &Connection,
    id: &InvocationId,
    keys: &str,
) -> Result<Option<Vec<PredecessorEvidence>>> {
    use flow_model::preview_submission::TerminalRule;

    let rule = tx.query_row(
        "SELECT rule FROM preview_all_done WHERE (run, revision, task) = (?1, ?2, ?3)",
        params![id.run, id.revision, id.task],
        |row| row.get(0),
    )?;
    let rule = TerminalRule::from_code(rule).ok_or(CommandError::Format)?;
    let tasks: Vec<String> = serde_json::from_str(keys).map_err(|_| CommandError::Format)?;
    if tasks.is_empty() || canonical_predecessors(id, &tasks).as_deref() != Some(&tasks) {
        return Err(CommandError::Format);
    }
    // In a fresh object graph every invocation pins the retained descriptor
    // digest. A parent settles on its exact accepted object or scalar return,
    // or on a definitive scalar or object stage failure.
    let objects = super::ordinary_object::read(tx)?;
    if objects
        .as_ref()
        .is_some_and(|plan| !plan.supports_placement() || plan.revision != id.revision)
    {
        return Err(CommandError::Format);
    }
    let contract = objects
        .as_ref()
        .map_or_else(local_preview::output_contract, |plan| plan.digest.clone());
    let mut query = tx.prepare(
        "SELECT a.task, a.commit_id, a.digest, a.succeeded,
                CASE WHEN length(a.bundle) <= 512 THEN a.bundle END,
                a.bundle IS NOT NULL, t.id, t.worker, t.deployment, a.epoch, i.retry_max
         FROM accepted a JOIN invocation i USING (run, revision, task, epoch)
         JOIN attempt t USING (run, revision, task, epoch)
         WHERE a.run = ?1 AND a.revision = ?2 AND a.task IN (SELECT value FROM json_each(?3))
           AND i.state = 'accepted' AND t.state = 'accepted' AND i.definition = i.revision
           AND i.output_contract = ?4 AND i.placement IS NULL AND i.retry_safe = 0
           AND i.scope_count = 0 AND i.gated_dispatch = 0
           AND t.placement_revision IS NULL AND t.dispatch_gate IS NULL
           AND a.reconciled = 0 AND a.captured = 0 AND a.consumption IS NULL
         ORDER BY a.task",
    )?;
    let mut rows = query.query(params![id.run, id.revision, keys, contract])?;
    let mut evidence = Vec::with_capacity(tasks.len());
    let mut successes = 0;
    let mut parents = tasks.iter().peekable();
    while let Some(row) = rows.next()? {
        let task: String = row.get(0)?;
        while parents
            .next_if(|key| key.as_str() < task.as_str())
            .is_some()
        {}
        if parents.next() != Some(&task) {
            return Err(CommandError::Format);
        }
        let commit: String = row.get(1)?;
        let outcome: String = row.get(2)?;
        let max_retries = row.get::<_, Option<u8>>(10)?.unwrap_or(0);
        if !valid_key(&commit)
            || !valid_key(row.get_ref(6)?.as_str().map_err(|_| CommandError::Format)?)
            || !valid_key(row.get_ref(7)?.as_str().map_err(|_| CommandError::Format)?)
            || !valid_key(row.get_ref(8)?.as_str().map_err(|_| CommandError::Format)?)
            || max_retries > 3
            || !(1..=i64::from(max_retries) + 1).contains(&row.get(9)?)
        {
            return Err(CommandError::Format);
        }
        let succeeded = match (row.get::<_, bool>(3)?, row.get::<_, bool>(5)?) {
            (true, true) => {
                let bundle = bundle::decode_retained_bundle(
                    row.get_ref(4)?
                        .as_blob()
                        .map_err(|_| CommandError::Format)?,
                    true,
                    &outcome,
                    local_preview::NAMESPACE,
                )?;
                let valid = match &objects {
                    Some(plan) => super::ordinary_object::matches_success(
                        &bundle,
                        plan.objects.outputs.get(&task),
                    ),
                    None => bundle.is_inline_ordinary(),
                };
                if !valid {
                    return Err(CommandError::Format);
                }
                true
            }
            (false, false)
                if if objects.is_some() {
                    super::ordinary_object::matches_failure(&outcome)
                } else {
                    local_preview::matches_scalar_failure(&outcome)
                } =>
            {
                false
            }
            _ => return Err(CommandError::Format),
        };
        successes += usize::from(succeeded);
        evidence.push(PredecessorEvidence {
            task,
            commit,
            outcome,
        });
    }
    Ok((evidence.len() == tasks.len() && rule.applies(successes, tasks.len())).then_some(evidence))
}

#[cfg(not(target_os = "linux"))]
pub(super) fn terminal(
    _: &Connection,
    _: &InvocationId,
    _: &str,
) -> Result<Option<Vec<PredecessorEvidence>>> {
    Err(CommandError::Format)
}
