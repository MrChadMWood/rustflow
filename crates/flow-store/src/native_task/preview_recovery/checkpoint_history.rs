//! Passive-only restore of one closed scalar checkpoint graph.

use super::*;
use crate::native_task::local_preview::{TaskSnapshot, output_contract};

pub(in crate::native_task) fn read(
    conn: &Connection,
    deployment: &Deployment,
) -> Result<Vec<TaskSnapshot>> {
    let at = now(conn)?;
    let original: String = conn.query_row(
        "SELECT incarnation FROM deployment_history WHERE sequence = 1",
        [],
        |row| row.get(0),
    )?;
    // Exactly one original deployment, or a fresh inactive identity with no
    // admissions of its own. Never reinterpret the original checkpoint fence.
    require(valid_key(&deployment.incarnation) && valid_key(&original))?;
    require(conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM deployment d JOIN deployment_history h
                       ON h.incarnation = d.incarnation
                       WHERE d.incarnation = ?1 AND h.sequence = ?4
                         AND (h.sequence = 1 OR NOT d.active))
            AND (SELECT count(*) FROM deployment_history) = ?4
            AND NOT EXISTS (SELECT 1 FROM worker WHERE deployment <> ?2)
            AND NOT EXISTS (SELECT 1 FROM invocation
                         WHERE NOT (state = 'accepted' OR (state = 'cancelled' AND epoch = 0))
                            OR output_contract <> ?3)
            AND NOT EXISTS (SELECT 1 FROM attempt WHERE deployment <> ?2 OR deadline <= 0
                         OR state NOT IN ('deferred', 'accepted') OR named_input IS NOT NULL)
            AND NOT EXISTS (SELECT 1 FROM accepted a JOIN attempt t USING (run, revision, task, epoch)
                         WHERE a.commit_id <> 'local:' || t.id)
            AND NOT EXISTS (SELECT 1 FROM preview_retry_failure)
            AND NOT EXISTS (SELECT 1 FROM worker_checkpoint)
            AND NOT EXISTS (SELECT 1 FROM accepted WHERE cutoff_accepted_at_ms > ?5)
            AND EXISTS (SELECT 1 FROM ordinary_deferral d JOIN attempt a USING (run, revision, task)
                         JOIN accepted c ON (c.run, c.revision, c.task, c.epoch)
                                           = (a.run, a.revision, a.task, a.epoch)
                         WHERE a.epoch = 2 AND d.eligible_at_ms <= ?5
                           AND a.deadline > d.eligible_at_ms
                           AND coalesce(c.cutoff_accepted_at_ms >= d.eligible_at_ms, true))",
        params![
            deployment.incarnation,
            original,
            output_contract(),
            if original == deployment.incarnation { 1 } else { 2 },
            at,
        ],
        |row| row.get::<_, bool>(0),
    )?)?;
    let history = Deployment {
        namespace: deployment.namespace.clone(),
        incarnation: original,
    };
    let placement = super::super::preview_placement::mode(conn)?;
    check_ordinary_graph(conn, placement.is_some(), true, false)?;
    let (revision, tasks, continued) =
        SqliteTaskStore::read_preview(conn, Some((&history, None)), at)?;
    // `read_preview` verifies the single checkpoint and its closed prefix.
    // The restrictions above leave only one deferred and one accepted epoch.
    require(continued)?;
    local_preview::environment::read_with_graph(
        conn,
        &history.namespace,
        Some((
            revision.as_deref().ok_or(CommandError::Format)?,
            tasks.len(),
        )),
    )?;
    if let Some((installed, head)) = placement {
        let names = tasks.iter().map(|task| task.name.clone()).collect();
        placed_objects::validate_admissions(
            conn,
            &history,
            &names,
            &installed.graph_revision,
            head,
        )?;
    }
    restore::validate_checkpoint_preview_history(conn)?;
    Ok(tasks)
}

pub(super) fn stage(conn: &Connection, source: &Deployment) -> Result<Deployment> {
    let tx = conn.unchecked_transaction()?;
    let incarnation = restore::fresh_incarnation(&tx)?;
    restore::require_unrecorded(&tx, &incarnation)?;
    require(
        tx.execute(
            "INSERT INTO deployment_history (incarnation,generation_floor)
         SELECT ?1,highwater FROM write_generation
         WHERE (SELECT count(*) FROM deployment_history) = 1",
            [&incarnation],
        )? == 1,
    )?;
    require(
        tx.execute(
            "UPDATE deployment SET incarnation = ?1 WHERE NOT active AND incarnation = ?2",
            params![incarnation, source.incarnation],
        )? == 1,
    )?;
    let copy = Deployment {
        namespace: source.namespace.clone(),
        incarnation,
    };
    read(&tx, &copy)?;
    tx.commit()?;
    Ok(copy)
}
