//! Run retention's loads and writes, written once for both SQL backends.
//!
//! `flow_store::v2::SqliteStore` and `flow_store_postgres::v2::PostgresStore`
//! implement the retention methods of [`crate::Tx`] by running these
//! statements in their open transaction through a [`Session`]: the
//! statements are rendered per dialect from one text, like the reader's in
//! [`crate::read`]. The memory store implements the same contract directly.
//!
//! Nothing here decides. The deletes go through the schema's guards
//! ([`crate::schema::Deletion::OfExpiringRun`]): a run's rows can only be
//! deleted while its tombstone is `expiring`.

use crate::read::{Cell, Cells, Param, Session, Statement, columns, render, run_row, select};
use crate::rows::*;
use crate::schema::Type;
use crate::{StoreError, StoreResult};

fn statement(session: &dyn Session, sql: &str, columns: Vec<Type>) -> Statement {
    Statement {
        sql: render(&session.dialect(), sql),
        columns,
    }
}

pub(crate) fn tombstone_row(row: Vec<Cell>) -> StoreResult<RunTombstoneRow> {
    let mut c = Cells::new(row);
    Ok(RunTombstoneRow {
        run: c.text()?,
        flow: c.opt_text()?,
        revision: c.text()?,
        outcome: c.word(RunOutcome::parse)?,
        tasks: c.int()?,
        created_at_ms: c.int()?,
        finished_at_ms: c.int()?,
        rule: c.text()?,
        policy_generation: c.int()?,
        decided_at_ms: c.int()?,
        state: c.word(TombstoneState::parse)?,
        removed_at_ms: c.opt_int()?,
        archive_batch: c.opt_text()?,
    })
}

/// `Tx::load_tombstone`.
pub fn tombstone(session: &mut dyn Session, run: &str) -> StoreResult<Option<RunTombstoneRow>> {
    let query = select(&session.dialect(), "run_tombstone", "WHERE \"run\" = ?1");
    session
        .query(&query, &[Param::Text(run)])?
        .pop()
        .map(tombstone_row)
        .transpose()
}

/// `Tx::load_tombstones`.
pub fn tombstones(
    session: &mut dyn Session,
    after: Option<&str>,
    state: Option<TombstoneState>,
    limit: u32,
) -> StoreResult<Vec<RunTombstoneRow>> {
    // Fixed statements per filter: PostgreSQL cannot type a nullable
    // parameter.
    let mut filters = Vec::new();
    let mut params = vec![Param::Int(i64::from(limit))];
    if let Some(after) = after {
        params.push(Param::Text(after));
        filters.push(format!("\"run\" > ?{}", params.len()));
    }
    if let Some(state) = state {
        params.push(Param::Text(state.as_str()));
        filters.push(format!("\"state\" = ?{}", params.len()));
    }
    let filter = if filters.is_empty() {
        String::new()
    } else {
        format!("WHERE {}", filters.join(" AND "))
    };
    let query = select(
        &session.dialect(),
        "run_tombstone",
        &format!("{filter} ORDER BY \"run\" LIMIT ?1"),
    );
    session
        .query(&query, &params)?
        .into_iter()
        .map(tombstone_row)
        .collect()
}

const NO_TOMBSTONE: &str =
    "NOT EXISTS (SELECT 1 FROM @run_tombstone t WHERE t.\"run\" = r.\"run\")";

/// `Tx::load_retention_facts`.
pub fn facts(
    session: &mut dyn Session,
    after: Option<&str>,
    only: Option<&str>,
    limit: u32,
) -> StoreResult<Vec<RetentionFacts>> {
    let (names, mut types) = columns("run");
    let run_columns = names
        .split(", ")
        .map(|name| format!("r.{name}"))
        .collect::<Vec<_>>()
        .join(", ");
    let mut params = vec![Param::Int(i64::from(limit))];
    let page = match (only, after) {
        (Some(only), _) => {
            params.push(Param::Text(only));
            "AND r.\"run\" = ?2"
        }
        (None, Some(after)) => {
            params.push(Param::Text(after));
            "AND r.\"run\" > ?2"
        }
        (None, None) => "",
    };
    let terminal = InvocationState::ALL
        .iter()
        .filter(|state| state.is_terminal())
        .map(|state| format!("'{}'", state.as_str()))
        .collect::<Vec<_>>()
        .join(", ");
    let unconsumed = crate::consumers::UNCONSUMED;
    let sql = format!(
        "SELECT {run_columns},
            COALESCE((SELECT max(e.\"at_ms\") FROM @event_outbox e WHERE e.\"run\" = r.\"run\"),
                r.\"created_at_ms\"),
            (SELECT count(*) FROM @hold h WHERE h.\"run\" = r.\"run\" AND h.\"state\" = 'open'),
            (SELECT count(*) FROM @reservation v
                WHERE v.\"run\" = r.\"run\" AND v.\"state\" IN ('reserved', 'held')),
            (SELECT count(*) FROM @run_link l WHERE l.\"parent\" = r.\"run\"
                AND NOT EXISTS (SELECT 1 FROM @run_tombstone t WHERE t.\"run\" = l.\"run\"))
            + (SELECT count(*) FROM @binding b WHERE b.\"source_run\" = r.\"run\"
                AND b.\"run\" <> r.\"run\"
                AND NOT EXISTS (SELECT 1 FROM @run_tombstone t WHERE t.\"run\" = b.\"run\")),
            (SELECT h.\"batch\" FROM @history_run h JOIN @history_run_batch b
                ON b.\"batch\" = h.\"batch\"
                WHERE h.\"run\" = r.\"run\" AND b.\"manifest_sha256\" IS NOT NULL),
            (SELECT count(*) FROM @lineage_event l JOIN @lineage_batch b ON b.\"batch\" = l.\"batch\"
                WHERE l.\"run\" = r.\"run\" AND l.\"last\" AND b.\"manifest_sha256\" IS NOT NULL),
            (SELECT count(*) FROM @automation u WHERE u.\"evaluation_run\" = r.\"run\"),
            (SELECT count(*) FROM @materialization m WHERE m.\"run\" = r.\"run\"
                AND NOT EXISTS (SELECT 1 FROM @materialization n
                    WHERE n.\"asset\" = m.\"asset\" AND n.\"partition_key\" = m.\"partition_key\"
                      AND (n.\"accepted_at_ms\" > m.\"accepted_at_ms\"
                           OR (n.\"accepted_at_ms\" = m.\"accepted_at_ms\"
                               AND n.\"commit_id\" > m.\"commit_id\")))),
            (SELECT count(*) FROM @asset_input a WHERE a.\"source_run\" = r.\"run\"
                AND a.\"run\" <> r.\"run\" AND a.\"state\" = 'bound'
                AND NOT EXISTS (SELECT 1 FROM @run_tombstone t WHERE t.\"run\" = a.\"run\")
                AND (EXISTS (SELECT 1 FROM @run c WHERE c.\"run\" = a.\"run\" AND NOT c.\"sealed\")
                     OR EXISTS (SELECT 1 FROM @invocation i WHERE i.\"run\" = a.\"run\"
                                AND i.\"state\" NOT IN ({terminal})))),
            (SELECT count(*) FROM @materialization m WHERE m.\"run\" = r.\"run\"
                AND EXISTS (SELECT 1 FROM @consumer k WHERE {unconsumed})),
            p.\"reason\", p.\"pinned_at_ms\"
         FROM @run r LEFT JOIN @retention_pin p ON p.\"kind\" = 'run' AND p.\"name\" = r.\"run\"
         WHERE {NO_TOMBSTONE} {page}
         ORDER BY r.\"run\" LIMIT ?1"
    );
    types.extend([
        Type::Int,
        Type::Int,
        Type::Int,
        Type::Int,
        Type::Text,
        Type::Int,
        Type::Int,
        Type::Int,
        Type::Int,
        Type::Int,
        Type::Text,
        Type::Int,
    ]);
    let query = statement(session, &sql, types);
    let rows = session.query(&query, &params)?;
    let width = columns("run").1.len();
    let mut out = Vec::with_capacity(rows.len());
    for mut row in rows {
        if row.len() != width + 12 {
            return Err(StoreError::Corrupt("short retention row".into()));
        }
        let rest = row.split_off(width);
        let run = run_row(row)?;
        let mut c = Cells::new(rest);
        let finished_at_ms = c.int()?;
        let open_holds = c.int()?;
        let active_reservations = c.int()?;
        let linked_runs = c.int()?;
        let archive_batch = c.opt_text()?;
        let lineage_emitted = c.int()? > 0;
        let automation_evaluator = c.int()? > 0;
        let current_records = c.int()?;
        let pending_consumers = c.int()?;
        let unconsumed = c.int()?;
        let reason = c.opt_text()?;
        let pin = c.opt_int()?.map(|pinned_at_ms| RetentionPinRow {
            kind: PinKind::Run,
            name: run.run.clone(),
            reason,
            pinned_at_ms,
        });
        let states = states(session, &run.run)?;
        out.push(RetentionFacts {
            run,
            states,
            finished_at_ms,
            open_holds,
            active_reservations,
            pin,
            linked_runs,
            archive_batch,
            lineage_emitted,
            automation_evaluator,
            current_records,
            pending_consumers,
            unconsumed,
        });
    }
    Ok(out)
}

fn states(session: &mut dyn Session, run: &str) -> StoreResult<Vec<(InvocationState, i64)>> {
    let query = statement(
        session,
        // A failed hook is not its run's failure: it never decides the
        // outcome, and it is terminal.
        &format!(
            "SELECT i.\"state\", count(*) FROM @invocation i WHERE i.\"run\" = ?1 AND NOT {}
             GROUP BY i.\"state\"",
            TriggerRule::FAILED_HOOK_SQL
        ),
        vec![Type::Text, Type::Int],
    );
    let mut states = session
        .query(&query, &[Param::Text(run)])?
        .into_iter()
        .map(|row| {
            let mut c = Cells::new(row);
            Ok((c.word(InvocationState::parse)?, c.int()?))
        })
        .collect::<StoreResult<Vec<_>>>()?;
    states.sort_unstable();
    Ok(states)
}

/// `Tx::load_newest_terminal`.
pub fn newest_terminal(
    session: &mut dyn Session,
    flow: Option<&str>,
    revision: &str,
    limit: u32,
) -> StoreResult<Vec<String>> {
    let terminal = InvocationState::ALL
        .iter()
        .filter(|state| state.is_terminal())
        .map(|state| format!("'{}'", state.as_str()))
        .collect::<Vec<_>>()
        .join(", ");
    let (group, key) = match flow {
        Some(flow) => ("r.\"flow\" = ?2", flow),
        None => ("r.\"flow\" IS NULL AND r.\"revision\" = ?2", revision),
    };
    let sql = format!(
        "SELECT r.\"run\" FROM @run r
         WHERE {group} AND r.\"sealed\" AND {NO_TOMBSTONE}
           AND NOT EXISTS (SELECT 1 FROM @invocation i
                           WHERE i.\"run\" = r.\"run\" AND i.\"state\" NOT IN ({terminal}))
         ORDER BY r.\"created_at_ms\" DESC, r.\"run\" DESC LIMIT ?1"
    );
    let query = statement(session, &sql, vec![Type::Text]);
    session
        .query(&query, &[Param::Int(i64::from(limit)), Param::Text(key)])?
        .into_iter()
        .map(|row| Cells::new(row).text())
        .collect()
}

/// The key columns of a run table, and the predicate that selects the
/// rows of run `?1`.
fn shape(table: RunTable) -> (&'static [&'static str], &'static str) {
    const RUN: &str = "\"run\" = ?1";
    const COMMIT: &str =
        "\"commit_id\" IN (SELECT a.\"commit_id\" FROM @attempt a WHERE a.\"run\" = ?1)";
    match table {
        RunTable::Output => (&["commit_id", "slot"], COMMIT),
        RunTable::InputUnavailable => (&["commit_id", "slot"], COMMIT),
        RunTable::Acceptance => (&["commit_id"], RUN),
        RunTable::Checkpoint => (&["run", "task", "epoch"], RUN),
        RunTable::Binding => (&["run", "task"], RUN),
        RunTable::RunLink => (&["run"], RUN),
        RunTable::Expansion => (&["run", "producer"], RUN),
        RunTable::OutputSchema => (&["commit_id", "slot"], RUN),
        RunTable::CheckResult => (&["commit_id", "check_name", "partition_key"], RUN),
        RunTable::Materialization => (&["commit_id", "asset", "partition_key"], RUN),
        RunTable::LineageEvent => (&["event"], RUN),
        RunTable::HistoryRun => (&["run"], RUN),
        RunTable::RunPartition => (&["run", "domain"], RUN),
        RunTable::AssetInput => (&["run", "task", "parameter", "partition_key"], RUN),
        RunTable::OrderMember => (&["run", "task", "stream", "position"], RUN),
        RunTable::OrderDecision => (&["run", "task", "epoch", "kind"], RUN),
        RunTable::LimitWaiter => (&["limit_name", "run", "task"], RUN),
        RunTable::LimitReservation => (&["limit_name", "run", "task", "epoch"], RUN),
        RunTable::LimitThrottle => (&["run", "task", "epoch"], RUN),
        RunTable::EventOutbox => (&["seq"], RUN),
        RunTable::Edge => (&["run", "task", "predecessor", "binding"], RUN),
        RunTable::Reservation => (&["run", "task", "epoch", "kind", "name", "slice"], RUN),
        RunTable::Hold => (&["run", "task", "epoch"], RUN),
        RunTable::Propagation => (&["run", "task"], RUN),
        RunTable::Attempt => (&["id"], RUN),
        RunTable::Invocation => (&["run", "task"], RUN),
        RunTable::Run => (&["run"], RUN),
    }
}

fn key_list(keys: &[&str]) -> String {
    keys.iter()
        .map(|key| format!("\"{key}\""))
        .collect::<Vec<_>>()
        .join(", ")
}

/// `Tx::load_run_extent`.
pub fn extent(session: &mut dyn Session, run: &str) -> StoreResult<Vec<(RunTable, i64)>> {
    let sql = RunTable::ALL
        .iter()
        .map(|table| {
            let (_, filter) = shape(*table);
            format!(
                "SELECT '{0}', count(*) FROM @{0} WHERE {filter}",
                table.as_str()
            )
        })
        .collect::<Vec<_>>()
        .join(" UNION ALL ");
    let query = statement(session, &sql, vec![Type::Text, Type::Int]);
    let mut found = session
        .query(&query, &[Param::Text(run)])?
        .into_iter()
        .map(|row| {
            let mut c = Cells::new(row);
            Ok((c.word(RunTable::parse)?, c.int()?))
        })
        .collect::<StoreResult<Vec<_>>>()?;
    found.retain(|(_, count)| *count > 0);
    found.sort_unstable();
    Ok(found)
}

/// `Tx::load_pin`.
pub fn pin(
    session: &mut dyn Session,
    kind: PinKind,
    name: &str,
) -> StoreResult<Option<RetentionPinRow>> {
    let query = select(
        &session.dialect(),
        "retention_pin",
        "WHERE \"kind\" = ?1 AND \"name\" = ?2",
    );
    session
        .query(&query, &[Param::Text(kind.as_str()), Param::Text(name)])?
        .pop()
        .map(|row| {
            let mut c = Cells::new(row);
            Ok(RetentionPinRow {
                kind: c.word(PinKind::parse)?,
                name: c.text()?,
                reason: c.opt_text()?,
                pinned_at_ms: c.int()?,
            })
        })
        .transpose()
}

fn text<'a>(value: &'a Option<String>) -> Param<'a> {
    value.as_deref().map_or(Param::Null, Param::Text)
}

fn int(value: Option<i64>) -> Param<'static> {
    value.map_or(Param::Null, Param::Int)
}

/// `Mutation::InsertTombstone`.
pub fn insert_tombstone(session: &mut dyn Session, row: &RunTombstoneRow) -> StoreResult<()> {
    let (names, _) = columns("run_tombstone");
    let sql = render(
        &session.dialect(),
        &format!(
            "INSERT INTO @run_tombstone ({names}) VALUES
             (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)"
        ),
    );
    session.execute(
        &sql,
        &[
            Param::Text(&row.run),
            text(&row.flow),
            Param::Text(&row.revision),
            Param::Text(row.outcome.as_str()),
            Param::Int(row.tasks),
            Param::Int(row.created_at_ms),
            Param::Int(row.finished_at_ms),
            Param::Text(&row.rule),
            Param::Int(row.policy_generation),
            Param::Int(row.decided_at_ms),
            Param::Text(row.state.as_str()),
            int(row.removed_at_ms),
            text(&row.archive_batch),
        ],
    )?;
    Ok(())
}

/// `Mutation::SetTombstoneRemoved`.
pub fn set_removed(session: &mut dyn Session, run: &str, at_ms: i64) -> StoreResult<()> {
    let sql = render(
        &session.dialect(),
        "UPDATE @run_tombstone SET \"state\" = 'removed', \"removed_at_ms\" = ?2
         WHERE \"run\" = ?1 AND \"state\" = 'expiring'",
    );
    match session.execute(&sql, &[Param::Text(run), Param::Int(at_ms)])? {
        1 => Ok(()),
        _ => Err(StoreError::Conflict("tombstone missing or removed".into())),
    }
}

/// `Mutation::DeleteRunRows`.
pub fn delete_rows(
    session: &mut dyn Session,
    run: &str,
    table: RunTable,
    limit: u32,
) -> StoreResult<()> {
    let (keys, filter) = shape(table);
    let keys = key_list(keys);
    let name = table.as_str();
    let sql = render(
        &session.dialect(),
        &format!(
            "DELETE FROM @{name} WHERE ({keys}) IN
             (SELECT {keys} FROM @{name} WHERE {filter} ORDER BY {keys} LIMIT ?2)"
        ),
    );
    session.execute(&sql, &[Param::Text(run), Param::Int(i64::from(limit))])?;
    Ok(())
}

/// `Mutation::PutPin`.
pub fn put_pin(session: &mut dyn Session, row: &RetentionPinRow) -> StoreResult<()> {
    let sql = render(
        &session.dialect(),
        "INSERT INTO @retention_pin (\"kind\", \"name\", \"reason\", \"pinned_at_ms\")
         VALUES (?1, ?2, ?3, ?4) ON CONFLICT (\"kind\", \"name\") DO UPDATE
         SET \"reason\" = excluded.\"reason\", \"pinned_at_ms\" = excluded.\"pinned_at_ms\"",
    );
    session.execute(
        &sql,
        &[
            Param::Text(row.kind.as_str()),
            Param::Text(&row.name),
            text(&row.reason),
            Param::Int(row.pinned_at_ms),
        ],
    )?;
    Ok(())
}

/// `Mutation::DeletePin`.
pub fn delete_pin(session: &mut dyn Session, kind: PinKind, name: &str) -> StoreResult<()> {
    let sql = render(
        &session.dialect(),
        "DELETE FROM @retention_pin WHERE \"kind\" = ?1 AND \"name\" = ?2",
    );
    session.execute(&sql, &[Param::Text(kind.as_str()), Param::Text(name)])?;
    Ok(())
}
