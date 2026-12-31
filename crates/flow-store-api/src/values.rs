//! Value retention's, the orphan sweep's and plan retention's loads and
//! writes, written once for both SQL backends, like [`crate::retention`].
//!
//! Nothing here decides. An output's value is let go by setting
//! `expired_at_ms` (and emptying inline bytes); the schema's checks keep an
//! expired output without bytes and an unexpired inline output with all of
//! them. A plan revision is deleted through its guard
//! ([`crate::schema::Deletion::Unreferenced`]): never while a run or a flow
//! names it.

use crate::read::{Cell, Cells, Param, Session, Statement, render, select};
use crate::rows::*;
use crate::schema::Type;
use crate::{StoreError, StoreResult};

fn statement(session: &dyn Session, sql: &str, columns: Vec<Type>) -> Statement {
    Statement {
        sql: render(&session.dialect(), sql),
        columns,
    }
}

/// `Tx::load_run_values`.
pub fn run_values(session: &mut dyn Session, run: &str) -> StoreResult<Vec<RunValue>> {
    let terminal = crate::partitions::terminal_states();
    let unconsumed = crate::consumers::UNCONSUMED;
    let query = statement(
        session,
        &format!(
            "SELECT a.\"task\", a.\"epoch\", a.\"accepted_at_ms\", i.\"writes\",
                o.\"commit_id\", o.\"slot\", o.\"codec_contract\", o.\"representation\",
                o.\"store\", o.\"size\", o.\"digest\", o.\"expired_at_ms\",
                CAST(CASE WHEN m.\"commit_id\" IS NULL THEN NULL
                     WHEN EXISTS (SELECT 1 FROM @materialization n
                                  WHERE n.\"asset\" = m.\"asset\"
                                    AND n.\"partition_key\" = m.\"partition_key\"
                                    AND (n.\"accepted_at_ms\" > m.\"accepted_at_ms\"
                                         OR (n.\"accepted_at_ms\" = m.\"accepted_at_ms\"
                                             AND n.\"commit_id\" > m.\"commit_id\")))
                     THEN 0 ELSE 1 END AS BIGINT),
                CAST(CASE WHEN m.\"commit_id\" IS NOT NULL AND EXISTS (
                         SELECT 1 FROM @asset_input c
                         WHERE c.\"asset\" = m.\"asset\"
                           AND c.\"partition_key\" = m.\"partition_key\"
                           AND c.\"commit_id\" = m.\"commit_id\"
                           AND c.\"slot\" = o.\"slot\" AND c.\"state\" = 'bound'
                           AND NOT EXISTS (SELECT 1 FROM @run_tombstone t
                                           WHERE t.\"run\" = c.\"run\")
                           AND (EXISTS (SELECT 1 FROM @run r
                                        WHERE r.\"run\" = c.\"run\" AND NOT r.\"sealed\")
                                OR EXISTS (SELECT 1 FROM @invocation u
                                           WHERE u.\"run\" = c.\"run\"
                                             AND u.\"state\" NOT IN ({terminal}))))
                     THEN 1 ELSE 0 END AS BIGINT),
                CAST(CASE WHEN m.\"commit_id\" IS NOT NULL AND EXISTS (
                         SELECT 1 FROM @consumer k WHERE {unconsumed})
                     THEN 1 ELSE 0 END AS BIGINT)
         FROM @acceptance a
         JOIN @output o ON o.\"commit_id\" = a.\"commit_id\"
         JOIN @invocation i ON i.\"run\" = a.\"run\" AND i.\"task\" = a.\"task\"
         LEFT JOIN @materialization m
           ON m.\"commit_id\" = o.\"commit_id\" AND m.\"slot\" = o.\"slot\"
         WHERE a.\"run\" = ?1
         ORDER BY a.\"task\", o.\"slot\""
        ),
        vec![
            Type::Text,
            Type::Int,
            Type::Int,
            Type::Text,
            Type::Text,
            Type::Text,
            Type::Text,
            Type::Text,
            Type::Text,
            Type::Int,
            Type::Text,
            Type::Int,
            Type::Int,
            Type::Int,
            Type::Int,
        ],
    );
    session
        .query(&query, &[Param::Text(run)])?
        .into_iter()
        .map(|row| {
            let mut c = Cells::new(row);
            Ok(RunValue {
                task: c.text()?,
                epoch: c.int()?,
                accepted_at_ms: c.int()?,
                writes: c.text()?,
                output: OutputHead {
                    commit: c.text()?,
                    slot: c.text()?,
                    codec_contract: c.text()?,
                    representation: c.word(Representation::parse)?,
                    store: c.opt_text()?,
                    size: c.int()?,
                    digest: c.text()?,
                    expired_at_ms: c.opt_int()?,
                },
                materialization: c.opt_int()?.map(|current| current != 0),
                consumed: c.int()? != 0,
                unconsumed: c.int()? != 0,
            })
        })
        .collect()
}

fn condemned_row(row: Vec<Cell>) -> StoreResult<CondemnedRow> {
    let mut c = Cells::new(row);
    Ok(CondemnedRow {
        store: c.text()?,
        digest: c.text()?,
        size: c.int()?,
        state: c.word(CondemnedState::parse)?,
        condemned_at_ms: c.int()?,
        changed_at_ms: c.int()?,
    })
}

/// `Tx::load_condemned`.
pub fn condemned(
    session: &mut dyn Session,
    store: &str,
    after: Option<&str>,
    limit: u32,
) -> StoreResult<Vec<CondemnedRow>> {
    let mut params = vec![Param::Text(store), Param::Int(i64::from(limit))];
    let filter = match after {
        Some(after) => {
            params.push(Param::Text(after));
            "AND \"digest\" > ?3"
        }
        None => "",
    };
    let query = select(
        &session.dialect(),
        "artifact_condemned",
        &format!("WHERE \"store\" = ?1 {filter} ORDER BY \"digest\" LIMIT ?2"),
    );
    session
        .query(&query, &params)?
        .into_iter()
        .map(condemned_row)
        .collect()
}

/// `Tx::load_condemned_object`.
pub fn condemned_object(
    session: &mut dyn Session,
    store: &str,
    digest: &str,
) -> StoreResult<Option<CondemnedRow>> {
    let query = select(
        &session.dialect(),
        "artifact_condemned",
        "WHERE \"store\" = ?1 AND \"digest\" = ?2",
    );
    session
        .query(&query, &[Param::Text(store), Param::Text(digest)])?
        .pop()
        .map(condemned_row)
        .transpose()
}

/// `Tx::load_referenced`.
pub fn referenced(
    session: &mut dyn Session,
    store: &str,
    digests: &[String],
) -> StoreResult<Vec<String>> {
    if digests.is_empty() {
        return Ok(Vec::new());
    }
    let mut params = vec![Param::Text(store)];
    params.extend(digests.iter().map(|digest| Param::Text(digest)));
    let list = (2..=params.len())
        .map(|n| format!("?{n}"))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!(
        "SELECT \"digest\" FROM @output
           WHERE \"store\" = ?1 AND \"digest\" IN ({list}) AND \"expired_at_ms\" IS NULL
         UNION
         SELECT \"digest\" FROM @checkpoint WHERE \"store\" = ?1 AND \"digest\" IN ({list})
         ORDER BY 1"
    );
    let query = statement(session, &sql, vec![Type::Text]);
    session
        .query(&query, &params)?
        .into_iter()
        .map(|row| Cells::new(row).text())
        .collect()
}

/// `Tx::load_plan_candidates`.
pub fn plan_candidates(
    session: &mut dyn Session,
    after: Option<&str>,
    limit: u32,
) -> StoreResult<Vec<PlanCandidate>> {
    let mut params = vec![Param::Int(i64::from(limit))];
    let filter = match after {
        Some(after) => {
            params.push(Param::Text(after));
            "AND p.\"revision\" > ?2"
        }
        None => "",
    };
    let sql = format!(
        "SELECT p.\"revision\",
            (SELECT t.\"flow\" FROM @run_tombstone t WHERE t.\"revision\" = p.\"revision\"
             ORDER BY t.\"finished_at_ms\" DESC, t.\"run\" DESC LIMIT 1),
            (SELECT max(t.\"finished_at_ms\") FROM @run_tombstone t
             WHERE t.\"revision\" = p.\"revision\")
         FROM @plan p
         WHERE EXISTS (SELECT 1 FROM @run_tombstone t WHERE t.\"revision\" = p.\"revision\")
           AND NOT EXISTS (SELECT 1 FROM @run r WHERE r.\"revision\" = p.\"revision\")
           AND NOT EXISTS (SELECT 1 FROM @flow f WHERE f.\"revision\" = p.\"revision\")
           AND NOT EXISTS (SELECT 1 FROM @automation u
                           WHERE u.\"pinned_revision\" = p.\"revision\")
           {filter}
         ORDER BY p.\"revision\" LIMIT ?1"
    );
    let query = statement(session, &sql, vec![Type::Text, Type::Text, Type::Int]);
    session
        .query(&query, &params)?
        .into_iter()
        .map(|row| {
            let mut c = Cells::new(row);
            Ok(PlanCandidate {
                revision: c.text()?,
                flow: c.opt_text()?,
                last_finished_at_ms: c.int()?,
            })
        })
        .collect()
}

/// `Tx::load_flow_revisions`.
pub fn flow_revisions(
    session: &mut dyn Session,
    flow: &str,
    limit: u32,
) -> StoreResult<Vec<String>> {
    let query = statement(
        session,
        "SELECT u.\"revision\" FROM (
            SELECT \"revision\", \"created_at_ms\" FROM @run WHERE \"flow\" = ?1
            UNION ALL
            SELECT \"revision\", \"created_at_ms\" FROM @run_tombstone WHERE \"flow\" = ?1
         ) u GROUP BY u.\"revision\"
         ORDER BY max(u.\"created_at_ms\") DESC, u.\"revision\" DESC LIMIT ?2",
        vec![Type::Text],
    );
    session
        .query(&query, &[Param::Text(flow), Param::Int(i64::from(limit))])?
        .into_iter()
        .map(|row| Cells::new(row).text())
        .collect()
}

fn one(changed: u64, what: &str) -> StoreResult<()> {
    match changed {
        1 => Ok(()),
        _ => Err(StoreError::Conflict(what.into())),
    }
}

/// `Mutation::ExpireOutput`.
pub fn expire_output(
    session: &mut dyn Session,
    commit: &str,
    slot: &str,
    at_ms: i64,
) -> StoreResult<()> {
    let sql = render(
        &session.dialect(),
        "UPDATE @output SET \"expired_at_ms\" = ?3, \"bytes\" = ?4
         WHERE \"commit_id\" = ?1 AND \"slot\" = ?2 AND \"expired_at_ms\" IS NULL",
    );
    let changed = session.execute(
        &sql,
        &[
            Param::Text(commit),
            Param::Text(slot),
            Param::Int(at_ms),
            Param::Bytes(&[]),
        ],
    )?;
    one(changed, "output missing or already expired")
}

/// `Mutation::RestoreOutput`.
pub fn restore_output(
    session: &mut dyn Session,
    commit: &str,
    slot: &str,
    bytes: &[u8],
) -> StoreResult<()> {
    let sql = render(
        &session.dialect(),
        "UPDATE @output SET \"expired_at_ms\" = NULL, \"bytes\" = ?3
         WHERE \"commit_id\" = ?1 AND \"slot\" = ?2 AND \"expired_at_ms\" IS NOT NULL",
    );
    let changed = session.execute(
        &sql,
        &[Param::Text(commit), Param::Text(slot), Param::Bytes(bytes)],
    )?;
    one(changed, "output missing or not expired")
}

/// `Mutation::PutCondemned`.
pub fn put_condemned(session: &mut dyn Session, row: &CondemnedRow) -> StoreResult<()> {
    let sql = render(
        &session.dialect(),
        "INSERT INTO @artifact_condemned
           (\"store\", \"digest\", \"size\", \"state\", \"condemned_at_ms\", \"changed_at_ms\")
         VALUES (?1, ?2, ?3, ?4, ?5, ?6) ON CONFLICT (\"store\", \"digest\") DO UPDATE
         SET \"state\" = excluded.\"state\", \"changed_at_ms\" = excluded.\"changed_at_ms\"",
    );
    session.execute(
        &sql,
        &[
            Param::Text(&row.store),
            Param::Text(&row.digest),
            Param::Int(row.size),
            Param::Text(row.state.as_str()),
            Param::Int(row.condemned_at_ms),
            Param::Int(row.changed_at_ms),
        ],
    )?;
    Ok(())
}

/// `Mutation::DeleteCondemned`.
pub fn delete_condemned(session: &mut dyn Session, store: &str, digest: &str) -> StoreResult<()> {
    let sql = render(
        &session.dialect(),
        "DELETE FROM @artifact_condemned WHERE \"store\" = ?1 AND \"digest\" = ?2",
    );
    session.execute(&sql, &[Param::Text(store), Param::Text(digest)])?;
    Ok(())
}

/// `Mutation::DeletePlan`.
pub fn delete_plan(session: &mut dyn Session, revision: &str) -> StoreResult<()> {
    let sql = render(
        &session.dialect(),
        "DELETE FROM @plan WHERE \"revision\" = ?1",
    );
    let changed = session.execute(&sql, &[Param::Text(revision)])?;
    one(changed, "plan missing")
}
