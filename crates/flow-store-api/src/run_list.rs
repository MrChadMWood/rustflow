//! `Tx::list_runs` for both SQL backends: one page of a deployment's runs,
//! each with its [`RunState`], in key order or newest first, optionally of
//! one registered flow and in one state.
//!
//! The state is derived in the statement from the run's invocations, by the
//! rule [`RunState::of`] states, so a state filter pages like any other: the
//! page's rows are the first `limit` matching rows in the order, and the
//! next page starts after the last of them.

use crate::StoreResult;
use crate::read::{Cell, Dialect, Param, Session, Statement, columns, deployment, render, run_row};
use crate::rows::*;
use crate::schema::Type;

/// Whether run `r` has a task in one of `states`.
fn has(states: &[InvocationState]) -> String {
    let names = states
        .iter()
        .map(|state| format!("'{}'", state.as_str()))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "EXISTS (SELECT 1 FROM @invocation i WHERE i.\"run\" = r.\"run\" AND i.\"state\" IN ({names}))"
    )
}

/// The `CASE` expression of run `r`'s [`RunState`]: [`RunState::of`] over
/// its invocations, `expiring` when it has a tombstone.
fn state_sql() -> String {
    use InvocationState as I;
    // A ready task that does not wait for an input's bytes.
    let movable_ready = "EXISTS (SELECT 1 FROM @invocation i
        WHERE i.\"run\" = r.\"run\" AND i.\"state\" = 'ready'
          AND NOT EXISTS (SELECT 1 FROM @input_unavailable u WHERE u.\"state\" = 'open'
                          AND u.\"run\" = i.\"run\" AND u.\"task\" = i.\"task\"))";
    let ready_blocked = format!("({} AND NOT {movable_ready})", has(&[I::Ready]));
    let held = format!("({} OR {ready_blocked})", has(&[I::Held]));
    let active = format!(
        "({movable_ready} OR {} OR ({} AND NOT {held}))",
        has(&[I::Running, I::Deferred, I::RetryWait]),
        has(&[I::Waiting])
    );
    let cancel = "r.\"cancel_requested_at_ms\" IS NOT NULL";
    // A failed hook is not its run's failure.
    let failed = format!(
        "EXISTS (SELECT 1 FROM @invocation i WHERE i.\"run\" = r.\"run\"
            AND i.\"state\" IN ('{}', '{}') AND NOT {})",
        I::Failed.as_str(),
        I::UpstreamFailed.as_str(),
        TriggerRule::FAILED_HOOK_SQL
    );
    format!(
        "CASE WHEN EXISTS (SELECT 1 FROM @run_tombstone t WHERE t.\"run\" = r.\"run\") THEN '{expiring}'
              WHEN {active} AND {cancel} THEN '{cancelling}'
              WHEN {active} THEN '{active_name}'
              WHEN {held} THEN '{blocked}'
              WHEN {cancel} AND {cancelled} THEN '{cancelled_name}'
              WHEN {failed} THEN '{failed_name}'
              ELSE '{succeeded}' END",
        expiring = RunState::Expiring.as_str(),
        cancelling = RunState::Cancelling.as_str(),
        active_name = RunState::Active.as_str(),
        blocked = RunState::Blocked.as_str(),
        cancelled = has(&[I::Cancelled]),
        cancelled_name = RunState::Cancelled.as_str(),
        failed_name = RunState::Failed.as_str(),
        succeeded = RunState::Succeeded.as_str(),
    )
}

/// `Tx::list_runs`.
pub fn list(session: &mut dyn Session, query: &RunQuery<'_>) -> StoreResult<Vec<ListedRun>> {
    deployment(session)?;
    let (statement, params) = statement(&session.dialect(), query);
    session
        .query(&statement, &params)?
        .into_iter()
        .map(|mut row| {
            let state = match row.pop() {
                Some(Cell::Text(state)) => RunState::parse(&state),
                _ => None,
            }
            .ok_or_else(|| crate::StoreError::Corrupt("unknown run state".into()))?;
            Ok(ListedRun {
                run: run_row(row)?,
                state,
            })
        })
        .collect()
}

/// The statement [`list`] runs for `query` in `dialect`, and its
/// parameters: `?1` is the limit. Public so that the backends' tests can
/// check which index serves it.
pub fn statement<'a>(dialect: &Dialect, query: &RunQuery<'a>) -> (Statement, Vec<Param<'a>>) {
    let (names, mut types) = columns("run");
    let run_columns = names
        .split(", ")
        .map(|name| format!("r.{name}"))
        .collect::<Vec<_>>()
        .join(", ");
    let mut params = vec![Param::Int(i64::from(query.limit))];
    let mut filters = Vec::new();
    if let Some(flow) = query.flow {
        params.push(Param::Text(flow));
        filters.push(format!("r.\"flow\" = ?{}", params.len()));
    }
    let order = match query.order {
        RunOrder::Key { after } => {
            if let Some(after) = after {
                params.push(Param::Text(after));
                filters.push(format!("r.\"run\" > ?{}", params.len()));
            }
            "s.\"run\""
        }
        RunOrder::Newest { before } => {
            if let Some((created_at_ms, run)) = before {
                params.push(Param::Int(created_at_ms));
                params.push(Param::Text(run));
                filters.push(format!(
                    "(r.\"created_at_ms\", r.\"run\") < (?{}, ?{})",
                    params.len() - 1,
                    params.len()
                ));
            }
            "s.\"created_at_ms\" DESC, s.\"run\" DESC"
        }
    };
    let state = match query.state {
        Some(state) => {
            params.push(Param::Text(state.as_str()));
            format!("WHERE s.\"state\" = ?{}", params.len())
        }
        None => String::new(),
    };
    let filters = if filters.is_empty() {
        String::new()
    } else {
        format!("WHERE {}", filters.join(" AND "))
    };
    let sql = format!(
        "SELECT s.* FROM (SELECT {run_columns}, {} AS \"state\" FROM @run r {filters}) s
         {state} ORDER BY {order} LIMIT ?1",
        state_sql()
    );
    types.push(Type::Text);
    let statement = Statement {
        sql: render(dialect, &sql),
        columns: types,
    };
    (statement, params)
}

#[cfg(test)]
mod tests {
    #[test]
    fn the_state_expression_holds_no_reader_placeholder() {
        // `render` reads `?` and `@` as placeholders and table prefixes.
        let sql = super::state_sql();
        assert!(!sql.contains('?'));
        assert_eq!(sql.matches('@').count(), sql.matches("FROM @").count());
    }
}
