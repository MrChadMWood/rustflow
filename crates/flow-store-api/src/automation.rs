//! Automation's loads and writes, written once for both SQL
//! backends.
//!
//! `flow_store::v2::SqliteStore` and `flow_store_postgres::v2::PostgresStore`
//! implement the automation methods of [`crate::Tx`] by running these
//! statements in their open transaction through a [`Session`], as they do
//! [`crate::retention`]. The memory store implements the same contract
//! directly.
//!
//! Nothing here decides and no statement reads the clock. `lock` is the
//! caller's write intent: on PostgreSQL it adds the row lock the load's
//! documentation names (SQLite's writer lock already covers it). Deletes go
//! through the schema's guards ([`crate::schema::Deletion::Unreferenced`]).

use crate::read::{
    Cell, Cells, Dialect, Param, Session, Statement, columns, materialization_row, render, run_row,
    select,
};
use crate::rows::*;
use crate::schema::Type;
use crate::{StoreError, StoreResult};

fn text<'a>(value: &'a Option<String>) -> Param<'a> {
    value.as_deref().map_or(Param::Null, Param::Text)
}

fn int(value: Option<i64>) -> Param<'static> {
    value.map_or(Param::Null, Param::Int)
}

fn word<T>(value: Option<T>, name: fn(T) -> &'static str) -> Param<'static> {
    value.map_or(Param::Null, |value| Param::Text(name(value)))
}

fn opt_word<T>(c: &mut Cells, parse: fn(&str) -> Option<T>) -> StoreResult<Option<T>> {
    match c.opt_text()? {
        None => Ok(None),
        Some(text) => parse(&text)
            .map(Some)
            .ok_or_else(|| StoreError::Corrupt(format!("unknown stored word {text:?}"))),
    }
}

/// The row lock suffix of a load under a write intent, on PostgreSQL only.
fn suffix(session: &dyn Session, lock: bool, skip_locked: bool) -> &'static str {
    match (session.dialect(), lock, skip_locked) {
        (Dialect::Postgres(_), true, false) => " FOR UPDATE",
        (Dialect::Postgres(_), true, true) => " FOR UPDATE SKIP LOCKED",
        _ => "",
    }
}

fn placeholders(n: usize) -> String {
    (1..=n)
        .map(|at| format!("?{at}"))
        .collect::<Vec<_>>()
        .join(", ")
}

fn insert(session: &mut dyn Session, table: &str, params: &[Param<'_>]) -> StoreResult<()> {
    let (names, types) = columns(table);
    debug_assert_eq!(types.len(), params.len());
    let sql = render(
        &session.dialect(),
        &format!(
            "INSERT INTO @{table} ({names}) VALUES ({})",
            placeholders(params.len())
        ),
    );
    session.execute(&sql, params)?;
    Ok(())
}

pub(crate) fn automation_row(row: Vec<Cell>) -> StoreResult<AutomationRow> {
    let mut c = Cells::new(row);
    Ok(AutomationRow {
        name: c.text()?,
        kind: c.word(AutomationKind::parse)?,
        flow: c.opt_text()?,
        state: c.word(AutomationState::parse)?,
        digest: c.text()?,
        document: c.text()?,
        managed_by: c.text()?,
        changed_generation: c.int()?,
        pinned_revision: c.opt_text()?,
        cursor: c.opt_text()?,
        revision: c.int()?,
        evaluation: c.int()?,
        evaluation_run: c.opt_text()?,
        due_at_ms: c.opt_int()?,
        paused_at_ms: c.opt_int()?,
        last_evaluated_at_ms: c.opt_int()?,
        last_result: opt_word(&mut c, EvaluationResult::parse)?,
        changed_at_ms: c.int()?,
    })
}

pub(crate) fn request_row(row: Vec<Cell>) -> StoreResult<AutomationRequestRow> {
    let mut c = Cells::new(row);
    Ok(AutomationRequestRow {
        automation: c.text()?,
        key: c.text()?,
        flow: c.text()?,
        context: c.text()?,
        payload_digest: c.text()?,
        evaluation: c.int()?,
        member: c.opt_int()?,
        created_at_ms: c.int()?,
        state: c.word(RequestState::parse)?,
        reason: opt_word(&mut c, RequestReason::parse)?,
        not_before_ms: c.int()?,
        run: c.opt_text()?,
        revision: c.opt_text()?,
        dispatched_at_ms: c.opt_int()?,
        outcome: opt_word(&mut c, RunOutcome::parse)?,
        finished_at_ms: c.opt_int()?,
    })
}

pub(crate) fn evaluation_row(row: Vec<Cell>) -> StoreResult<AutomationEvaluationRow> {
    let mut c = Cells::new(row);
    Ok(AutomationEvaluationRow {
        automation: c.text()?,
        evaluation: c.int()?,
        at_ms: c.int()?,
        result: c.word(EvaluationResult::parse)?,
        revision_before: c.int()?,
        revision_after: c.int()?,
        requests: c.int()?,
        cut: c.opt_text()?,
        explanation: c.text()?,
        run: c.opt_text()?,
    })
}

pub(crate) fn member_row(row: Vec<Cell>) -> StoreResult<AutomationMemberRow> {
    let mut c = Cells::new(row);
    Ok(AutomationMemberRow {
        automation: c.text()?,
        ordinal: c.int()?,
        key: c.text()?,
    })
}

fn rows<T>(
    session: &mut dyn Session,
    query: &Statement,
    params: &[Param<'_>],
    map: fn(Vec<Cell>) -> StoreResult<T>,
) -> StoreResult<Vec<T>> {
    session.query(query, params)?.into_iter().map(map).collect()
}

/// `Tx::load_automation`.
pub fn automation(
    session: &mut dyn Session,
    name: &str,
    lock: bool,
) -> StoreResult<Option<AutomationRow>> {
    let tail = format!("WHERE \"name\" = ?1{}", suffix(session, lock, false));
    let query = select(&session.dialect(), "automation", &tail);
    Ok(rows(session, &query, &[Param::Text(name)], automation_row)?.pop())
}

/// `Tx::load_due_automations`.
pub fn due(
    session: &mut dyn Session,
    kinds: &[AutomationKind],
    limit: u32,
    lock: bool,
) -> StoreResult<Vec<AutomationRow>> {
    if kinds.is_empty() {
        return Ok(Vec::new());
    }
    // The kinds are checked vocabulary words, never user text.
    let kinds = kinds
        .iter()
        .map(|kind| format!("'{}'", kind.as_str()))
        .collect::<Vec<_>>()
        .join(", ");
    let tail = format!(
        "WHERE \"due_at_ms\" IS NOT NULL AND \"state\" = 'active' AND \"kind\" IN ({kinds})
         ORDER BY \"due_at_ms\", \"name\" LIMIT ?1{}",
        suffix(session, lock, true)
    );
    let query = select(&session.dialect(), "automation", &tail);
    rows(
        session,
        &query,
        &[Param::Int(i64::from(limit))],
        automation_row,
    )
}

/// `Tx::load_automations`.
pub fn automations(
    session: &mut dyn Session,
    after: Option<&str>,
    limit: u32,
) -> StoreResult<Vec<AutomationRow>> {
    let (filter, params) = match after {
        Some(after) => (
            "WHERE \"name\" > ?2",
            vec![Param::Int(i64::from(limit)), Param::Text(after)],
        ),
        None => ("", vec![Param::Int(i64::from(limit))]),
    };
    let query = select(
        &session.dialect(),
        "automation",
        &format!("{filter} ORDER BY \"name\" LIMIT ?1"),
    );
    rows(session, &query, &params, automation_row)
}

/// `Tx::load_pending_requests`.
pub fn pending(session: &mut dyn Session, limit: u32) -> StoreResult<Vec<AutomationRequestRow>> {
    let query = select(
        &session.dialect(),
        "automation_request",
        "WHERE \"state\" IN ('pending')
         ORDER BY \"not_before_ms\", \"created_at_ms\", \"automation\", \"key\" LIMIT ?1",
    );
    rows(
        session,
        &query,
        &[Param::Int(i64::from(limit))],
        request_row,
    )
}

/// `Tx::load_request`.
pub fn request(
    session: &mut dyn Session,
    automation: &str,
    key: &str,
    lock: bool,
) -> StoreResult<Option<AutomationRequestRow>> {
    let tail = format!(
        "WHERE \"automation\" = ?1 AND \"key\" = ?2{}",
        suffix(session, lock, false)
    );
    let query = select(&session.dialect(), "automation_request", &tail);
    Ok(rows(
        session,
        &query,
        &[Param::Text(automation), Param::Text(key)],
        request_row,
    )?
    .pop())
}

/// `Tx::load_open_requests`.
pub fn open(
    session: &mut dyn Session,
    automation: &str,
    limit: u32,
    lock: bool,
) -> StoreResult<Vec<AutomationRequestRow>> {
    let tail = format!(
        "WHERE \"automation\" = ?1 AND \"outcome\" IS NULL
           AND \"state\" IN ('pending', 'dispatched')
         ORDER BY \"key\" LIMIT ?2{}",
        suffix(session, lock, false)
    );
    let query = select(&session.dialect(), "automation_request", &tail);
    rows(
        session,
        &query,
        &[Param::Text(automation), Param::Int(i64::from(limit))],
        request_row,
    )
}

/// `Tx::load_requests`.
pub fn requests(
    session: &mut dyn Session,
    automation: &str,
    after: Option<&str>,
    limit: u32,
) -> StoreResult<Vec<AutomationRequestRow>> {
    let mut params = vec![Param::Text(automation), Param::Int(i64::from(limit))];
    let filter = match after {
        Some(after) => {
            params.push(Param::Text(after));
            "AND \"key\" > ?3"
        }
        None => "",
    };
    let query = select(
        &session.dialect(),
        "automation_request",
        &format!("WHERE \"automation\" = ?1 {filter} ORDER BY \"key\" LIMIT ?2"),
    );
    rows(session, &query, &params, request_row)
}

/// `Tx::load_evaluations`.
pub fn evaluations(
    session: &mut dyn Session,
    automation: &str,
    after: Option<i64>,
    limit: u32,
) -> StoreResult<Vec<AutomationEvaluationRow>> {
    let query = select(
        &session.dialect(),
        "automation_evaluation",
        "WHERE \"automation\" = ?1 AND \"evaluation\" > ?3 ORDER BY \"evaluation\" LIMIT ?2",
    );
    rows(
        session,
        &query,
        &[
            Param::Text(automation),
            Param::Int(i64::from(limit)),
            Param::Int(after.unwrap_or(i64::MIN)),
        ],
        evaluation_row,
    )
}

/// `Tx::load_members`.
pub fn members(
    session: &mut dyn Session,
    automation: &str,
    after: Option<i64>,
    limit: u32,
) -> StoreResult<Vec<AutomationMemberRow>> {
    let query = select(
        &session.dialect(),
        "automation_member",
        "WHERE \"automation\" = ?1 AND \"ordinal\" > ?3 ORDER BY \"ordinal\" LIMIT ?2",
    );
    rows(
        session,
        &query,
        &[
            Param::Text(automation),
            Param::Int(i64::from(limit)),
            Param::Int(after.unwrap_or(i64::MIN)),
        ],
        member_row,
    )
}

fn terminal_states() -> String {
    InvocationState::ALL
        .iter()
        .filter(|state| state.is_terminal())
        .map(|state| format!("'{}'", state.as_str()))
        .collect::<Vec<_>>()
        .join(", ")
}

/// The longest request key (`automation_request.key`).
pub const MAX_REQUEST_KEY: usize = 64;

/// The SQLite function [`run_key`] needs: `rflow_sha256_hex(text)`, the
/// lowercase hex SHA-256 of the text's UTF-8 bytes. The SQLite backend
/// registers it on every connection; PostgreSQL has `sha256` built in.
pub const SQLITE_SHA256_HEX: &str = "rflow_sha256_hex";

/// The request key a run condition gives the upstream run `run`: the run
/// id itself when it fits a key (at most [`MAX_REQUEST_KEY`] bytes), else
/// the lowercase hex SHA-256 of it (64 bytes). Run ids are at most 128
/// bytes, so every run has a key, and the anti-join of
/// `Tx::load_finished_runs` computes the same key in SQL.
pub fn run_key(run: &str) -> String {
    if run.len() <= MAX_REQUEST_KEY {
        run.to_owned()
    } else {
        sha256_hex(run.as_bytes())
    }
}

/// Lowercase hex SHA-256.
pub fn sha256_hex(bytes: &[u8]) -> String {
    flow_model::identity::sha256_bytes(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// [`run_key`] of the column `column` in SQL.
fn run_key_sql(dialect: &Dialect, column: &str) -> String {
    let digest = match dialect {
        Dialect::Sqlite => format!("{SQLITE_SHA256_HEX}({column})"),
        Dialect::Postgres(_) => format!("encode(sha256(convert_to({column}, 'UTF8')), 'hex')"),
    };
    format!("CASE WHEN length({column}) <= {MAX_REQUEST_KEY} THEN {column} ELSE {digest} END")
}

/// `Tx::load_finished_runs`: the anti-join of `history::archivable` over
/// `run_flow`, without a request of `automation` keyed by the run's
/// [`run_key`], and with one of `outcomes`.
pub fn finished_runs(
    session: &mut dyn Session,
    flow: &str,
    automation: &str,
    created_from_ms: i64,
    outcomes: &[RunOutcome],
    after: Option<&str>,
    limit: u32,
) -> StoreResult<Vec<FinishedRun>> {
    if outcomes.is_empty() {
        return Ok(Vec::new());
    }
    let (names, mut types) = columns("run");
    let run_columns = names
        .split(", ")
        .map(|name| format!("r.{name}"))
        .collect::<Vec<_>>()
        .join(", ");
    let mut params = vec![
        Param::Text(flow),
        Param::Text(automation),
        Param::Int(created_from_ms),
        Param::Int(i64::from(limit)),
    ];
    let page = match after {
        Some(after) => {
            params.push(Param::Text(after));
            "AND r.\"run\" > ?5"
        }
        None => "",
    };
    // The outcome of `RunOutcome::of` over the counts the select computes.
    let cancelled = "(x.\"cancel_requested_at_ms\" IS NOT NULL AND x.\"cancelled_n\" > 0)";
    let wanted = outcomes
        .iter()
        .map(|outcome| match outcome {
            RunOutcome::Cancelled => cancelled.to_owned(),
            RunOutcome::Failed => format!("(NOT {cancelled} AND x.\"failed_n\" > 0)"),
            RunOutcome::Succeeded => format!("(NOT {cancelled} AND x.\"failed_n\" = 0)"),
        })
        .collect::<Vec<_>>()
        .join(" OR ");
    let outer = names
        .split(", ")
        .map(|name| format!("x.{name}"))
        .collect::<Vec<_>>()
        .join(", ");
    let key = run_key_sql(&session.dialect(), "r.\"run\"");
    let sql = format!(
        "SELECT {outer}, x.\"finished_at\", x.\"failed_n\", x.\"cancelled_n\" FROM (
         SELECT {run_columns},
            COALESCE((SELECT max(e.\"at_ms\") FROM @event_outbox e WHERE e.\"run\" = r.\"run\"),
                r.\"created_at_ms\") AS \"finished_at\",
            (SELECT count(*) FROM @invocation i WHERE i.\"run\" = r.\"run\"
                AND i.\"state\" IN ('failed', 'upstream_failed')
                AND NOT {failed_hook}) AS \"failed_n\",
            (SELECT count(*) FROM @invocation i WHERE i.\"run\" = r.\"run\"
                AND i.\"state\" = 'cancelled') AS \"cancelled_n\"
         FROM @run r
         WHERE r.\"flow\" = ?1 AND r.\"sealed\" AND r.\"created_at_ms\" >= ?3 {page}
           AND NOT EXISTS (SELECT 1 FROM @run_tombstone t WHERE t.\"run\" = r.\"run\")
           AND NOT EXISTS (SELECT 1 FROM @automation_request q
                           WHERE q.\"automation\" = ?2 AND q.\"key\" = {key})
           AND NOT EXISTS (SELECT 1 FROM @invocation i
                           WHERE i.\"run\" = r.\"run\" AND i.\"state\" NOT IN ({}))
         ) x WHERE {wanted}
         ORDER BY x.\"run\" LIMIT ?4",
        terminal_states(),
        failed_hook = TriggerRule::FAILED_HOOK_SQL,
    );
    types.extend([Type::Int, Type::Int, Type::Int]);
    let query = Statement {
        sql: render(&session.dialect(), &sql),
        columns: types,
    };
    let width = columns("run").1.len();
    let mut out = Vec::new();
    for mut row in session.query(&query, &params)? {
        if row.len() != width + 3 {
            return Err(StoreError::Corrupt("short finished run row".into()));
        }
        let rest = row.split_off(width);
        let run = run_row(row)?;
        let mut c = Cells::new(rest);
        let finished_at_ms = c.int()?;
        let failed = c.int()?;
        let cancelled = c.int()?;
        let states = [
            (InvocationState::Failed, failed),
            (InvocationState::Cancelled, cancelled),
        ];
        let outcome = RunOutcome::of(true, run.cancel_requested_at_ms.is_some(), &states)
            .ok_or_else(|| StoreError::Corrupt("finished run without an outcome".into()))?;
        out.push(FinishedRun {
            run,
            outcome,
            finished_at_ms,
        });
    }
    Ok(out)
}

/// `Tx::load_latest_materialization`.
pub fn latest_materialization(
    session: &mut dyn Session,
    asset: &str,
) -> StoreResult<Option<MaterializationRow>> {
    let query = select(
        &session.dialect(),
        "materialization",
        "WHERE \"asset\" = ?1
         ORDER BY \"accepted_at_ms\" DESC, \"commit_id\" DESC, \"partition_key\" DESC LIMIT 1",
    );
    Ok(rows(session, &query, &[Param::Text(asset)], materialization_row)?.pop())
}

/// `Mutation::InsertAutomation`.
pub fn insert_automation(session: &mut dyn Session, row: &AutomationRow) -> StoreResult<()> {
    insert(
        session,
        "automation",
        &[
            Param::Text(&row.name),
            Param::Text(row.kind.as_str()),
            text(&row.flow),
            Param::Text(row.state.as_str()),
            Param::Text(&row.digest),
            Param::Text(&row.document),
            Param::Text(&row.managed_by),
            Param::Int(row.changed_generation),
            text(&row.pinned_revision),
            text(&row.cursor),
            Param::Int(row.revision),
            Param::Int(row.evaluation),
            text(&row.evaluation_run),
            int(row.due_at_ms),
            int(row.paused_at_ms),
            int(row.last_evaluated_at_ms),
            word(row.last_result, EvaluationResult::as_str),
            Param::Int(row.changed_at_ms),
            // `exported_evaluation`: nothing is exported yet.
            Param::Int(0),
        ],
    )
}

/// `Mutation::UpdateAutomation`: every mutable column, expecting the
/// stored revision and evaluation. The immutable columns must match (the
/// schema's trigger refuses a change).
pub fn update_automation(
    session: &mut dyn Session,
    expect_revision: i64,
    expect_evaluation: i64,
    row: &AutomationRow,
) -> StoreResult<()> {
    let sql = render(
        &session.dialect(),
        "UPDATE @automation SET \"state\" = ?2, \"digest\" = ?3, \"document\" = ?4,
            \"managed_by\" = ?5, \"changed_generation\" = ?6, \"cursor\" = ?7,
            \"revision\" = ?8, \"evaluation\" = ?9, \"evaluation_run\" = ?10,
            \"due_at_ms\" = ?11, \"paused_at_ms\" = ?12, \"last_evaluated_at_ms\" = ?13,
            \"last_result\" = ?14, \"changed_at_ms\" = ?15
         WHERE \"name\" = ?1 AND \"revision\" = ?16 AND \"evaluation\" = ?17
           AND \"kind\" = ?18",
    );
    let changed = session.execute(
        &sql,
        &[
            Param::Text(&row.name),
            Param::Text(row.state.as_str()),
            Param::Text(&row.digest),
            Param::Text(&row.document),
            Param::Text(&row.managed_by),
            Param::Int(row.changed_generation),
            text(&row.cursor),
            Param::Int(row.revision),
            Param::Int(row.evaluation),
            text(&row.evaluation_run),
            int(row.due_at_ms),
            int(row.paused_at_ms),
            int(row.last_evaluated_at_ms),
            word(row.last_result, EvaluationResult::as_str),
            Param::Int(row.changed_at_ms),
            Param::Int(expect_revision),
            Param::Int(expect_evaluation),
            Param::Text(row.kind.as_str()),
        ],
    )?;
    match changed {
        1 => Ok(()),
        _ => Err(StoreError::Conflict(format!(
            "automation {} missing or not at revision {expect_revision}, evaluation \
             {expect_evaluation}",
            row.name
        ))),
    }
}

/// `Mutation::DeleteAutomation`.
pub fn delete_automation(session: &mut dyn Session, name: &str) -> StoreResult<()> {
    let sql = render(
        &session.dialect(),
        "DELETE FROM @automation WHERE \"name\" = ?1",
    );
    session.execute(&sql, &[Param::Text(name)])?;
    Ok(())
}

/// `Mutation::InsertRequest`.
pub fn insert_request(session: &mut dyn Session, row: &AutomationRequestRow) -> StoreResult<()> {
    insert(
        session,
        "automation_request",
        &[
            Param::Text(&row.automation),
            Param::Text(&row.key),
            Param::Text(&row.flow),
            Param::Text(&row.context),
            Param::Text(&row.payload_digest),
            Param::Int(row.evaluation),
            int(row.member),
            Param::Int(row.created_at_ms),
            Param::Text(row.state.as_str()),
            word(row.reason, RequestReason::as_str),
            Param::Int(row.not_before_ms),
            text(&row.run),
            text(&row.revision),
            int(row.dispatched_at_ms),
            word(row.outcome, RunOutcome::as_str),
            int(row.finished_at_ms),
        ],
    )
}

/// `Mutation::UpdateRequest`.
pub fn update_request(
    session: &mut dyn Session,
    automation: &str,
    key: &str,
    expect_state: RequestState,
    set: &RequestUpdate,
) -> StoreResult<()> {
    let sql = render(
        &session.dialect(),
        "UPDATE @automation_request SET \"state\" = ?3, \"reason\" = ?4,
            \"not_before_ms\" = ?5, \"run\" = ?6, \"revision\" = ?7,
            \"dispatched_at_ms\" = ?8, \"outcome\" = ?9, \"finished_at_ms\" = ?10
         WHERE \"automation\" = ?1 AND \"key\" = ?2 AND \"state\" = ?11",
    );
    let changed = session.execute(
        &sql,
        &[
            Param::Text(automation),
            Param::Text(key),
            Param::Text(set.state.as_str()),
            word(set.reason, RequestReason::as_str),
            Param::Int(set.not_before_ms),
            text(&set.run),
            text(&set.revision),
            int(set.dispatched_at_ms),
            word(set.outcome, RunOutcome::as_str),
            int(set.finished_at_ms),
            Param::Text(expect_state.as_str()),
        ],
    )?;
    match changed {
        1 => Ok(()),
        _ => Err(StoreError::Conflict(format!(
            "request {automation}/{key} missing or not {}",
            expect_state.as_str()
        ))),
    }
}

/// `Mutation::DeleteRequest`.
pub fn delete_request(session: &mut dyn Session, automation: &str, key: &str) -> StoreResult<()> {
    let sql = render(
        &session.dialect(),
        "DELETE FROM @automation_request WHERE \"automation\" = ?1 AND \"key\" = ?2",
    );
    session.execute(&sql, &[Param::Text(automation), Param::Text(key)])?;
    Ok(())
}

/// `Mutation::InsertEvaluation`.
pub fn insert_evaluation(
    session: &mut dyn Session,
    row: &AutomationEvaluationRow,
) -> StoreResult<()> {
    insert(
        session,
        "automation_evaluation",
        &[
            Param::Text(&row.automation),
            Param::Int(row.evaluation),
            Param::Int(row.at_ms),
            Param::Text(row.result.as_str()),
            Param::Int(row.revision_before),
            Param::Int(row.revision_after),
            Param::Int(row.requests),
            text(&row.cut),
            Param::Text(&row.explanation),
            text(&row.run),
        ],
    )
}

/// `Mutation::DeleteEvaluation`.
pub fn delete_evaluation(
    session: &mut dyn Session,
    automation: &str,
    evaluation: i64,
) -> StoreResult<()> {
    let sql = render(
        &session.dialect(),
        "DELETE FROM @automation_evaluation WHERE \"automation\" = ?1 AND \"evaluation\" = ?2",
    );
    session.execute(&sql, &[Param::Text(automation), Param::Int(evaluation)])?;
    Ok(())
}

/// `Mutation::InsertMember`.
pub fn insert_member(session: &mut dyn Session, row: &AutomationMemberRow) -> StoreResult<()> {
    insert(
        session,
        "automation_member",
        &[
            Param::Text(&row.automation),
            Param::Int(row.ordinal),
            Param::Text(&row.key),
        ],
    )
}

/// `Mutation::DeleteMembers`: at most `limit`, in ordinal order.
pub fn delete_members(session: &mut dyn Session, automation: &str, limit: u32) -> StoreResult<()> {
    let sql = render(
        &session.dialect(),
        "DELETE FROM @automation_member WHERE \"automation\" = ?1 AND \"ordinal\" IN
         (SELECT \"ordinal\" FROM @automation_member WHERE \"automation\" = ?1
          ORDER BY \"ordinal\" LIMIT ?2)",
    );
    session.execute(
        &sql,
        &[Param::Text(automation), Param::Int(i64::from(limit))],
    )?;
    Ok(())
}
