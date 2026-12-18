//! Restore of one scalar checkpoint graph, settled or with its continuation
//! still waiting, including a retry-safe root that re-entered its checkpoint
//! after lost continuations. A cut without an absolute cutoff can be activated.

use super::*;
use crate::native_task::local_preview::{TaskSnapshot, output_contract};

pub(in crate::native_task) fn read(
    conn: &Connection,
    deployment: &Deployment,
) -> Result<Vec<TaskSnapshot>> {
    read_cut(conn, deployment).map(|(tasks, _)| tasks)
}

/// Read one settled or waiting checkpoint cut. A waiting cut has ended its
/// first segment with one retained checkpoint and has no live continuation:
/// none was dispatched, or each one dispatched was lost and expired before a
/// retry-safe re-entry; it reports `true`. History may span earlier restore
/// activations: every attempt and worker stays attributed to the recorded
/// incarnation that admitted it, and the current identity is the latest one.
pub(in crate::native_task) fn read_cut(
    conn: &Connection,
    deployment: &Deployment,
) -> Result<(Vec<TaskSnapshot>, bool)> {
    let at = now(conn)?;
    require(valid_key(&deployment.incarnation))?;
    let (settled, waiting): (bool, bool) = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM deployment d JOIN deployment_history h
                       ON h.incarnation = d.incarnation
                       WHERE d.incarnation = ?1
                         AND h.sequence = (SELECT max(sequence) FROM deployment_history))
            AND NOT EXISTS (SELECT 1 FROM invocation
                         WHERE NOT (state = 'accepted' OR (state IN ('cancelled', 'ready') AND epoch = 0)
                                    OR (state = 'ready' AND epoch BETWEEN 1 AND ?4 - 1))
                            OR output_contract <> ?2)
            AND NOT EXISTS (SELECT 1 FROM attempt a
                         WHERE NOT EXISTS (SELECT 1 FROM deployment_history h
                                           WHERE h.incarnation = a.deployment)
                            OR deadline <= 0
                            OR state NOT IN ('deferred', 'expired', 'accepted')
                            OR named_input IS NOT NULL)
            AND NOT EXISTS (SELECT 1 FROM accepted a JOIN attempt t USING (run, revision, task, epoch)
                         WHERE a.commit_id <> 'local:' || t.id)
            AND NOT EXISTS (SELECT 1 FROM preview_retry_failure)
            AND NOT EXISTS (SELECT 1 FROM worker_checkpoint)
            AND NOT EXISTS (SELECT 1 FROM accepted WHERE cutoff_accepted_at_ms > ?3),
            EXISTS (SELECT 1 FROM ordinary_deferral d JOIN attempt a USING (run, revision, task)
                         JOIN accepted c ON (c.run, c.revision, c.task, c.epoch)
                                           = (a.run, a.revision, a.task, a.epoch)
                         WHERE a.epoch BETWEEN 2 AND ?4 AND d.eligible_at_ms <= ?3
                           AND a.deadline > d.eligible_at_ms
                           AND coalesce(c.cutoff_accepted_at_ms >= d.eligible_at_ms, true)),
            EXISTS (SELECT 1 FROM ordinary_deferral d JOIN invocation i USING (run, revision, task)
                         JOIN attempt a ON (a.run, a.revision, a.task, a.epoch)
                                         = (i.run, i.revision, i.task, 1)
                         WHERE i.state = 'ready' AND i.epoch BETWEEN 1 AND ?4 - 1
                           AND a.state = 'deferred'
                           AND NOT EXISTS (SELECT 1 FROM attempt x
                                WHERE (x.run, x.revision, x.task) = (i.run, i.revision, i.task)
                                  AND (x.epoch > i.epoch
                                       OR (x.epoch > 1 AND x.state <> 'expired'))))",
        params![
            deployment.incarnation,
            output_contract(),
            at,
            ordinary_deferral::MAX_REENTRY_EPOCH
        ],
        |row| {
            let valid = row.get::<_, bool>(0)?;
            Ok((valid && row.get::<_, bool>(1)?, valid && row.get::<_, bool>(2)?))
        },
    )?;
    // Exactly one root: settled after its accepted continuation, or waiting
    // with no live continuation. Every other ready task has epoch 0. Expired
    // continuations are only valid on a retry-safe root; the deferral reader
    // checks that and its closed prefix.
    require(settled != waiting)?;
    let placement = super::super::preview_placement::mode(conn)?;
    check_ordinary_graph(conn, placement.is_some(), true, false)?;
    // The writer fence is read under its own admitting incarnation, never
    // reinterpreted under the current one.
    let (revision, tasks, continued) =
        SqliteTaskStore::read_preview(conn, Some((deployment, None)), at)?;
    // `read_preview` verifies the single checkpoint and its closed prefix.
    require(continued)?;
    local_preview::environment::read_with_graph(
        conn,
        &deployment.namespace,
        Some((
            revision.as_deref().ok_or(CommandError::Format)?,
            tasks.len(),
        )),
    )?;
    if let Some((installed, head)) = placement {
        let names = tasks.iter().map(|task| task.name.clone()).collect();
        placed_objects::validate_admissions(conn, &names, &installed.graph_revision, head)?;
    }
    restore::validate_checkpoint_preview_history(conn)?;
    Ok((tasks, waiting))
}

/// An absolute cutoff is never renewed by restore, so a cut with one stays
/// passive: activation must not make it runnable on another clock.
pub(super) fn activatable(conn: &Connection) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT NOT EXISTS (SELECT 1 FROM invocation WHERE deadline_at_ms IS NOT NULL)
            AND NOT EXISTS (SELECT 1 FROM accepted WHERE cutoff_accepted_at_ms IS NOT NULL)",
        [],
        |row| row.get(0),
    )?)
}

pub(super) fn stage(conn: &Connection, source: &Deployment) -> Result<Deployment> {
    let recorded: i64 = conn.query_row("SELECT count(*) FROM deployment_history", [], |row| {
        row.get(0)
    })?;
    if recorded > 1 {
        // A copy of an activated or staged copy keeps its current inactive
        // identity, like every other restored cut; activation adds a new one.
        read(conn, source)?;
        return Ok(source.clone());
    }
    let tx = conn.unchecked_transaction()?;
    let copy = restore::stage_inactive_incarnation(&tx, source)?;
    read(&tx, &copy)?;
    tx.commit()?;
    Ok(copy)
}
