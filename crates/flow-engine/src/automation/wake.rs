//! The run-end wake (W6): a transaction that ends a run a backfill
//! requested makes that backfill due now, in the same commit.
//!
//! A backfill waits for its members' outcomes (`order: sequential`, a full
//! `max-active`) with a due time [`super::backfill::RETRY_MS`] on. That
//! time is only the fallback: every transaction that moves an invocation of
//! a member run to a terminal state calls [`follow`], which locks the
//! backfill's row (after the transaction's invocation, attempt, dependant,
//! propagation, scope and order-unit locks, before any partition-domain or
//! limit lock), reads the run's states again (a statement after the lock,
//! so it sees every commit that preceded it), overlays what this
//! transaction writes, and, when the run is sealed with every invocation
//! terminal, sets the backfill's `due_at_ms` to the transaction's time.
//! The next automation pass evaluates it: the evaluation records the
//! outcome and admits what follows.
//!
//! Two transactions that end the last two invocations of one run serialise
//! on the backfill row, and the second reads the first's outcome after the
//! lock, so exactly one of them, or both, sees the run ended: the wake is
//! never lost. An evaluation running meanwhile holds the same row: it either
//! commits before the wake (whose re-read then sees its due time and makes
//! it due now) or sees the ended run itself. Evaluation still happens once
//! per due point: the evaluator re-checks the row under its lock.
//!
//! The dispatch's `mark` (the request's second transaction) does the same
//! for a member run that ended before its request was marked `dispatched`.

use crate::automation::started::StartedBy;
use flow_store_api::*;
use std::collections::BTreeMap;

/// The states each run of `mutations` moves invocations from and to:
/// `(stored, written)` per invocation, the first stored state and the last
/// written one.
type Moves = BTreeMap<String, BTreeMap<String, (InvocationState, InvocationState)>>;

fn moves(mutations: &[Mutation]) -> Moves {
    let mut out: Moves = BTreeMap::new();
    for mutation in mutations {
        let Mutation::UpdateInvocation {
            id,
            expect_state,
            set,
            ..
        } = mutation
        else {
            continue;
        };
        out.entry(id.run.clone())
            .or_default()
            .entry(id.task.clone())
            .and_modify(|(_, written)| *written = set.state)
            .or_insert((*expect_state, set.state));
    }
    out
}

/// Whether `summary`, with `moved` overlaid, is a sealed run whose every
/// invocation is terminal.
fn ended(
    summary: &RunSummary,
    moved: Option<&BTreeMap<String, (InvocationState, InvocationState)>>,
) -> bool {
    if !summary.run.sealed {
        return false;
    }
    let mut counts: BTreeMap<InvocationState, i64> = summary.states.iter().copied().collect();
    for (stored, written) in moved.into_iter().flat_map(|moved| moved.values()) {
        *counts.entry(*stored).or_default() -= 1;
        *counts.entry(*written).or_default() += 1;
    }
    counts
        .iter()
        .all(|(state, count)| *count <= 0 || state.is_terminal())
}

/// The backfill that requested `run`, from its stored context.
fn backfill_of(run: &RunRow) -> Option<String> {
    StartedBy::of(run.context.as_deref())
        .filter(|started| started.kind == "backfill")
        .map(|started| started.automation)
}

/// The wake of `row` at `now_ms`, when it is an active, sealed backfill
/// that is due later (or never).
fn wake(row: AutomationRow, now_ms: i64) -> Option<Mutation> {
    let later = row.due_at_ms.is_none_or(|due| due > now_ms);
    if !(row.kind == AutomationKind::Backfill
        && row.state == AutomationState::Active
        && row.cursor.is_some()
        && later)
    {
        return None;
    }
    Some(Mutation::UpdateAutomation {
        expect_revision: row.revision,
        expect_evaluation: row.evaluation,
        row: AutomationRow {
            due_at_ms: Some(now_ms),
            ..row
        },
    })
}

/// The wakes of the backfills whose member runs `mutations` end. Call it
/// after every other lock of the transaction is taken except partition
/// domains (lock 10) and named limits (lock 11), with `mutations` not yet
/// applied. `known` is the run the transaction loaded, when it has one: its
/// context is read from it. Locks each such backfill's row, ascending by
/// name; reads nothing for a transaction that ends no invocation, and only
/// the run row of one that ends an invocation of a run no backfill
/// requested.
pub(crate) fn follow<T: Tx + ?Sized>(
    tx: &mut T,
    mutations: &[Mutation],
    known: Option<&RunRow>,
    now_ms: i64,
) -> Result<Vec<Mutation>, StoreError> {
    let moves = moves(mutations);
    let mut runs: BTreeMap<String, Vec<&str>> = BTreeMap::new();
    for (run, moved) in &moves {
        if !moved.values().any(|(_, written)| written.is_terminal()) {
            continue;
        }
        let name = match known.filter(|known| known.run == *run) {
            Some(known) => backfill_of(known),
            None => match tx.load_run_summary(run)? {
                Some(summary) => backfill_of(&summary.run),
                None => None,
            },
        };
        if let Some(name) = name {
            runs.entry(name).or_default().push(run);
        }
    }
    let mut out = Vec::new();
    for (name, members) in runs {
        // Lock the row, then read the runs again.
        let Some(row) = tx.load_automation(&name)? else {
            continue;
        };
        let mut any = false;
        for run in members {
            if let Some(summary) = tx.load_run_summary(run)?
                && ended(&summary, moves.get(run))
            {
                any = true;
                break;
            }
        }
        if any && let Some(wake) = wake(row, now_ms) {
            out.push(wake);
        }
    }
    Ok(out)
}

/// The wake of the backfill `row` whose request was just marked
/// `dispatched` with `run`, when that run already ended. The caller holds
/// the row's lock.
pub(crate) fn dispatched<T: Tx + ?Sized>(
    tx: &mut T,
    row: Option<AutomationRow>,
    run: &str,
    now_ms: i64,
) -> Result<Option<Mutation>, StoreError> {
    let Some(row) = row.filter(|row| row.kind == AutomationKind::Backfill) else {
        return Ok(None);
    };
    match tx.load_run_summary(run)? {
        Some(summary) if ended(&summary, None) => Ok(wake(row, now_ms)),
        _ => Ok(None),
    }
}
