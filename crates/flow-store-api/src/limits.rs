//! Named limits: their rows, loads and writes, written once for both SQL
//! backends as [`crate::orders`] is.
//!
//! A limit bounds how many dispatches hold it at once (`slots`). Guard 7
//! reads it in the claim transaction: a dispatch of a member task takes one
//! `limit_reservation`, with the write-scope states (`reserved`, `held`,
//! `released`); a candidate that finds no free slot is parked with a
//! `limit_waiter` row, and the transaction that frees a slot wakes the
//! oldest waiters ([`LimitMutation::Wake`]).
//!
//! Nothing here decides which task belongs to a limit and no statement
//! reads the clock. Lock 11 is the `named_limit` row: a claim tries it and
//! never waits ([`slots`] with `wait` false); a wake waits for it, after
//! every other lock of its transaction, in ascending name order.

use crate::partitions::{insert, int, one, rows};
use crate::read::{Cell, Cells, Dialect, Param, Session, Statement, render, select};
use crate::rows::{InvocationState, ReservationState, vocabulary};
use crate::schema::Type;
use crate::{StoreError, StoreResult};

vocabulary! {
    /// `Retired`: the project that applied the limit no longer declares
    /// it. A retired limit bounds nothing; its row and history stay.
    LimitState {
        Active => "active",
        Retired => "retired",
    }
}

/// One named limit: its applied definition and, beside it, the state a
/// claim reads. Written by a project apply under the exclusive deployment
/// lock. Never deleted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LimitRow {
    pub name: String,
    pub state: LimitState,
    /// Most dispatches that hold the limit at once. `None` bounds none.
    pub slots: Option<i64>,
    /// Canonical JSON `{"groups": [...], "tasks": [...]}`, names ascending:
    /// task groups as placement defines them, and `FLOW.TASK` names.
    pub members: String,
    /// Raised by every change of the definition.
    pub revision: i64,
    pub changed_at_ms: i64,
}

/// One slot of a limit taken by one dispatch of one invocation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LimitReservationRow {
    pub limit: String,
    pub run: String,
    pub task: String,
    pub epoch: i64,
    pub state: ReservationState,
    pub reserved_at_ms: i64,
}

/// A claimable invocation parked because `limit` had no free slot.
/// `parked_at_ms` is its place in the wake order and survives a wake that
/// did not end in an admission; `woken_at_ms` is set by the wake and
/// cleared when the invocation is parked again. Deleted at its admission
/// and with its run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LimitWaiterRow {
    pub limit: String,
    pub run: String,
    pub task: String,
    pub parked_at_ms: i64,
    pub woken_at_ms: Option<i64>,
}

/// A waiter with what an operator reads of its invocation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LimitWaiter {
    pub waiter: LimitWaiterRow,
    pub state: InvocationState,
    pub not_before_ms: i64,
}

/// What [`crate::Tx::load_limit_usage`] counts for one limit.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LimitUsage {
    /// Reservations in state `reserved`.
    pub reserved: i64,
    /// Reservations in state `held`.
    pub held: i64,
    /// Waiters whose invocation is still claimable.
    pub waiting: i64,
}

/// One limit as one claim reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LimitUse {
    pub limit: String,
    /// Active (`reserved` or `held`) reservations of other invocations.
    pub others: i64,
}

/// The answer of [`crate::Tx::load_limit_slots`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LimitSlots {
    /// Another transaction is deciding one of the limits right now; nothing
    /// else was loaded.
    pub contended: bool,
    /// One entry per limit asked about, in the order asked.
    pub uses: Vec<LimitUse>,
    /// Every active reservation of the invocation asked about, in any
    /// limit, ordered by `(limit, epoch)`.
    pub own: Vec<LimitReservationRow>,
}

/// One bounded limit the invocation of a claim is a member of.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LimitStanding {
    pub limit: String,
    pub slots: i64,
    /// Active reservations of other invocations.
    pub others: i64,
    /// Some of them, oldest first, when the limit is full: filled for a
    /// report only, never by a claim.
    pub holders: Vec<LimitReservationRow>,
}

/// What guard 7 reads of named limits. A backend returns it empty; the
/// engine fills it from [`crate::Tx::load_limits`] and
/// [`crate::Tx::load_limit_slots`] for a member of a limit, once every
/// other guard admits.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LimitEvidence {
    /// The deployment has limit rows at all.
    pub present: bool,
    /// Another transaction is deciding one of the limits right now.
    pub contended: bool,
    /// The active bounded limits the invocation is a member of, ascending.
    pub standings: Vec<LimitStanding>,
    /// The invocation's own active reservations, in any limit.
    pub own: Vec<LimitReservationRow>,
}

/// The writes of named limits, one variant of [`crate::Mutation`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LimitMutation {
    /// `expect_revision` `None`: insert the limit. Else replace `state`,
    /// `slots`, `members`, `revision` and `changed_at_ms` expecting the
    /// stored revision.
    PutLimit {
        expect_revision: Option<i64>,
        row: LimitRow,
    },
    InsertReservation(LimitReservationRow),
    /// Blind, like `SetReservations`: every reservation of the invocation
    /// that is not `released` takes `state`. No effect when there is none.
    SetReservations {
        run: String,
        task: String,
        state: ReservationState,
    },
    /// Insert the waiter, or, when the invocation already waits for the
    /// limit, clear its `woken_at_ms` and keep its `parked_at_ms`.
    PutWaiter(LimitWaiterRow),
    /// No effect when the invocation waits for nothing.
    DeleteWaiters {
        run: String,
        task: String,
    },
    /// Take lock 11 of `limit`, waiting, then wake the oldest waiters that
    /// no wake has woken yet and whose invocation is `ready` or
    /// `retry_wait`: as many as the limit has free slots (every one for a
    /// retired or unbounded limit), at most `most`, in `(parked_at_ms, run,
    /// task)` order. A woken waiter takes `woken_at_ms = now_ms` and its
    /// invocation `not_before_ms = now_ms` when that is earlier. Skips
    /// invocation rows another transaction holds. No effect on a limit
    /// that does not exist. With `all` (the definition changed, so any
    /// waiter may no longer be a member) the free slots do not bound it.
    Wake {
        limit: String,
        most: u32,
        all: bool,
        now_ms: i64,
    },
}

fn limit_row(row: Vec<Cell>) -> StoreResult<LimitRow> {
    let mut c = Cells::new(row);
    Ok(LimitRow {
        name: c.text()?,
        state: c.word(LimitState::parse)?,
        slots: c.opt_int()?,
        members: c.text()?,
        revision: c.int()?,
        changed_at_ms: c.int()?,
    })
}

fn reservation_row(row: Vec<Cell>) -> StoreResult<LimitReservationRow> {
    let mut c = Cells::new(row);
    Ok(LimitReservationRow {
        limit: c.text()?,
        run: c.text()?,
        task: c.text()?,
        epoch: c.int()?,
        state: c.word(ReservationState::parse)?,
        reserved_at_ms: c.int()?,
    })
}

fn count(session: &mut dyn Session, sql: &str, params: &[Param<'_>]) -> StoreResult<i64> {
    let query = Statement {
        sql: render(&session.dialect(), sql),
        columns: vec![Type::Int],
    };
    let row = session.query(&query, params)?.pop().unwrap_or_default();
    Ok(Cells::new(row).opt_int()?.unwrap_or(0))
}

/// The checks of `named_limit` (the memory store applies them as the
/// schema does).
pub fn check_limit(row: &LimitRow) -> Result<(), &'static str> {
    if row.name.is_empty()
        || row.revision < 1
        || row.slots.is_some_and(|slots| slots < 1)
        || row.members.len() < 2
    {
        return Err("named limit");
    }
    Ok(())
}

/// The checks of `limit_reservation`.
pub fn check_reservation(row: &LimitReservationRow) -> Result<(), &'static str> {
    if row.epoch < 1 {
        return Err("limit reservation");
    }
    Ok(())
}

/// `Tx::load_limits`.
pub fn limits(session: &mut dyn Session) -> StoreResult<Vec<LimitRow>> {
    let query = select(&session.dialect(), "named_limit", "ORDER BY \"name\"");
    rows(session, &query, &[], limit_row)
}

/// One limit row, locked when `lock` names a mode (PostgreSQL only).
fn locked(session: &mut dyn Session, name: &str, lock: &str) -> StoreResult<Option<LimitRow>> {
    let lock = match session.dialect() {
        Dialect::Postgres(_) => lock,
        Dialect::Sqlite => "",
    };
    let query = select(
        &session.dialect(),
        "named_limit",
        &format!("WHERE \"name\" = ?1{lock}"),
    );
    Ok(rows(session, &query, &[Param::Text(name)], limit_row)?.pop())
}

const ACTIVE: &str = "\"state\" IN ('reserved', 'held')";

/// `Tx::load_limit_slots`. `lock` is whether the transaction writes.
pub fn slots(
    session: &mut dyn Session,
    names: &[String],
    run: &str,
    task: &str,
    wait: bool,
    lock: bool,
) -> StoreResult<LimitSlots> {
    let mode = match (lock, wait) {
        (false, _) => "",
        (true, true) => " FOR UPDATE",
        (true, false) => " FOR UPDATE SKIP LOCKED",
    };
    let mut out = LimitSlots::default();
    for name in names {
        if locked(session, name, mode)?.is_none() {
            // The engine names only limits it read in this transaction, so
            // a row that does not come back is held by another transaction.
            return Ok(LimitSlots {
                contended: true,
                ..LimitSlots::default()
            });
        }
        let others = count(
            session,
            &format!(
                "SELECT count(*) FROM @limit_reservation
                 WHERE \"limit_name\" = ?1 AND {ACTIVE}
                   AND NOT (\"run\" = ?2 AND \"task\" = ?3)"
            ),
            &[Param::Text(name), Param::Text(run), Param::Text(task)],
        )?;
        out.uses.push(LimitUse {
            limit: name.clone(),
            others,
        });
    }
    out.own = reservations_of(session, run, task)?;
    Ok(out)
}

/// `Tx::load_limit_reservations`.
pub fn reservations_of(
    session: &mut dyn Session,
    run: &str,
    task: &str,
) -> StoreResult<Vec<LimitReservationRow>> {
    let query = select(
        &session.dialect(),
        "limit_reservation",
        &format!(
            "WHERE \"run\" = ?1 AND \"task\" = ?2 AND {ACTIVE}
             ORDER BY \"limit_name\", \"epoch\""
        ),
    );
    rows(
        session,
        &query,
        &[Param::Text(run), Param::Text(task)],
        reservation_row,
    )
}

/// `Tx::load_limit_holders`.
pub fn holders(
    session: &mut dyn Session,
    limit: &str,
    most: u32,
) -> StoreResult<Vec<LimitReservationRow>> {
    let query = select(
        &session.dialect(),
        "limit_reservation",
        &format!(
            "WHERE \"limit_name\" = ?1 AND {ACTIVE}
             ORDER BY \"reserved_at_ms\", \"run\", \"task\", \"epoch\" LIMIT ?2"
        ),
    );
    rows(
        session,
        &query,
        &[Param::Text(limit), Param::Int(i64::from(most))],
        reservation_row,
    )
}

const CLAIMABLE: &str = "i.\"state\" IN ('ready', 'retry_wait')";

/// `Tx::load_limit_waiters`.
pub fn waiters(session: &mut dyn Session, limit: &str, most: u32) -> StoreResult<Vec<LimitWaiter>> {
    let sql = render(
        &session.dialect(),
        &format!(
            "SELECT w.\"limit_name\", w.\"run\", w.\"task\", w.\"parked_at_ms\",
                w.\"woken_at_ms\", i.\"state\", i.\"not_before_ms\"
             FROM @limit_waiter w JOIN @invocation i
               ON i.\"run\" = w.\"run\" AND i.\"task\" = w.\"task\"
             WHERE w.\"limit_name\" = ?1 AND {CLAIMABLE}
             ORDER BY w.\"parked_at_ms\", w.\"run\", w.\"task\" LIMIT ?2"
        ),
    );
    let query = Statement {
        sql,
        columns: vec![
            Type::Text,
            Type::Text,
            Type::Text,
            Type::Int,
            Type::Int,
            Type::Text,
            Type::Int,
        ],
    };
    rows(
        session,
        &query,
        &[Param::Text(limit), Param::Int(i64::from(most))],
        |row| {
            let mut c = Cells::new(row);
            Ok(LimitWaiter {
                waiter: LimitWaiterRow {
                    limit: c.text()?,
                    run: c.text()?,
                    task: c.text()?,
                    parked_at_ms: c.int()?,
                    woken_at_ms: c.opt_int()?,
                },
                state: c.word(InvocationState::parse)?,
                not_before_ms: c.int()?,
            })
        },
    )
}

/// `Tx::load_limit_usage`.
pub fn usage(session: &mut dyn Session, limit: &str) -> StoreResult<LimitUsage> {
    let of = |state: &str| {
        format!(
            "SELECT count(*) FROM @limit_reservation
             WHERE \"limit_name\" = ?1 AND \"state\" = '{state}'"
        )
    };
    let params = [Param::Text(limit)];
    Ok(LimitUsage {
        reserved: count(session, &of("reserved"), &params)?,
        held: count(session, &of("held"), &params)?,
        waiting: count(
            session,
            &format!(
                "SELECT count(*) FROM @limit_waiter w JOIN @invocation i
                   ON i.\"run\" = w.\"run\" AND i.\"task\" = w.\"task\"
                 WHERE w.\"limit_name\" = ?1 AND {CLAIMABLE}"
            ),
            &params,
        )?,
    })
}

/// `Tx::load_limit_waits`: the limits an invocation waits for, ascending.
pub fn waits(session: &mut dyn Session, run: &str, task: &str) -> StoreResult<Vec<LimitWaiterRow>> {
    let query = select(
        &session.dialect(),
        "limit_waiter",
        "WHERE \"run\" = ?1 AND \"task\" = ?2 ORDER BY \"limit_name\"",
    );
    rows(
        session,
        &query,
        &[Param::Text(run), Param::Text(task)],
        |row| {
            let mut c = Cells::new(row);
            Ok(LimitWaiterRow {
                limit: c.text()?,
                run: c.text()?,
                task: c.text()?,
                parked_at_ms: c.int()?,
                woken_at_ms: c.opt_int()?,
            })
        },
    )
}

fn wake(
    session: &mut dyn Session,
    limit: &str,
    most: u32,
    all: bool,
    now_ms: i64,
) -> StoreResult<()> {
    let Some(row) = locked(session, limit, " FOR UPDATE")? else {
        return Ok(());
    };
    let most = i64::from(most);
    let free = match (row.state, row.slots) {
        (LimitState::Active, Some(slots)) if !all => {
            let active = count(
                session,
                &format!(
                    "SELECT count(*) FROM @limit_reservation
                     WHERE \"limit_name\" = ?1 AND {ACTIVE}"
                ),
                &[Param::Text(limit)],
            )?;
            (slots - active).min(most)
        }
        _ => most,
    };
    if free <= 0 {
        return Ok(());
    }
    let lock = match session.dialect() {
        Dialect::Postgres(_) => " FOR UPDATE OF i SKIP LOCKED",
        Dialect::Sqlite => "",
    };
    let query = Statement {
        sql: render(
            &session.dialect(),
            &format!(
                "SELECT w.\"run\", w.\"task\" FROM @limit_waiter w JOIN @invocation i
                   ON i.\"run\" = w.\"run\" AND i.\"task\" = w.\"task\"
                 WHERE w.\"limit_name\" = ?1 AND w.\"woken_at_ms\" IS NULL AND {CLAIMABLE}
                 ORDER BY w.\"parked_at_ms\", w.\"run\", w.\"task\" LIMIT ?2{lock}"
            ),
        ),
        columns: vec![Type::Text, Type::Text],
    };
    let woken = rows(
        session,
        &query,
        &[Param::Text(limit), Param::Int(free)],
        |row| {
            let mut c = Cells::new(row);
            Ok((c.text()?, c.text()?))
        },
    )?;
    let mark = render(
        &session.dialect(),
        "UPDATE @limit_waiter SET \"woken_at_ms\" = ?4
         WHERE \"limit_name\" = ?1 AND \"run\" = ?2 AND \"task\" = ?3",
    );
    let due = render(
        &session.dialect(),
        "UPDATE @invocation SET \"not_before_ms\" = ?3
         WHERE \"run\" = ?1 AND \"task\" = ?2 AND \"not_before_ms\" > ?3",
    );
    for (run, task) in &woken {
        session.execute(
            &mark,
            &[
                Param::Text(limit),
                Param::Text(run),
                Param::Text(task),
                Param::Int(now_ms),
            ],
        )?;
        session.execute(
            &due,
            &[Param::Text(run), Param::Text(task), Param::Int(now_ms)],
        )?;
    }
    Ok(())
}

/// Apply one limit write in the open transaction.
pub fn apply(session: &mut dyn Session, mutation: &LimitMutation) -> StoreResult<()> {
    let conflict = |what: &str| StoreError::Conflict(what.to_owned());
    match mutation {
        LimitMutation::PutLimit {
            expect_revision,
            row,
        } => {
            check_limit(row).map_err(conflict)?;
            let Some(expect) = expect_revision else {
                return insert(
                    session,
                    "named_limit",
                    &[
                        Param::Text(&row.name),
                        Param::Text(row.state.as_str()),
                        int(row.slots),
                        Param::Text(&row.members),
                        Param::Int(row.revision),
                        Param::Int(row.changed_at_ms),
                    ],
                    false,
                )
                .map(drop);
            };
            let sql = render(
                &session.dialect(),
                "UPDATE @named_limit SET \"state\" = ?2, \"slots\" = ?3, \"members\" = ?4,
                    \"revision\" = ?5, \"changed_at_ms\" = ?6
                 WHERE \"name\" = ?1 AND \"revision\" = ?7",
            );
            let changed = session.execute(
                &sql,
                &[
                    Param::Text(&row.name),
                    Param::Text(row.state.as_str()),
                    int(row.slots),
                    Param::Text(&row.members),
                    Param::Int(row.revision),
                    Param::Int(row.changed_at_ms),
                    Param::Int(*expect),
                ],
            )?;
            one(changed, || {
                format!("limit {} missing or not at revision {expect}", row.name)
            })
        }
        LimitMutation::InsertReservation(row) => {
            check_reservation(row).map_err(conflict)?;
            insert(
                session,
                "limit_reservation",
                &[
                    Param::Text(&row.limit),
                    Param::Text(&row.run),
                    Param::Text(&row.task),
                    Param::Int(row.epoch),
                    Param::Text(row.state.as_str()),
                    Param::Int(row.reserved_at_ms),
                ],
                false,
            )
            .map(drop)
        }
        LimitMutation::SetReservations { run, task, state } => {
            let sql = render(
                &session.dialect(),
                "UPDATE @limit_reservation SET \"state\" = ?3
                 WHERE \"run\" = ?1 AND \"task\" = ?2 AND \"state\" <> 'released'",
            );
            session.execute(
                &sql,
                &[
                    Param::Text(run),
                    Param::Text(task),
                    Param::Text(state.as_str()),
                ],
            )?;
            Ok(())
        }
        LimitMutation::PutWaiter(row) => {
            let sql = render(
                &session.dialect(),
                "INSERT INTO @limit_waiter
                    (\"limit_name\", \"run\", \"task\", \"parked_at_ms\", \"woken_at_ms\")
                 VALUES (?1, ?2, ?3, ?4, NULL)
                 ON CONFLICT (\"limit_name\", \"run\", \"task\") DO UPDATE
                 SET \"woken_at_ms\" = NULL",
            );
            session.execute(
                &sql,
                &[
                    Param::Text(&row.limit),
                    Param::Text(&row.run),
                    Param::Text(&row.task),
                    Param::Int(row.parked_at_ms),
                ],
            )?;
            Ok(())
        }
        LimitMutation::DeleteWaiters { run, task } => {
            let sql = render(
                &session.dialect(),
                "DELETE FROM @limit_waiter WHERE \"run\" = ?1 AND \"task\" = ?2",
            );
            session.execute(&sql, &[Param::Text(run), Param::Text(task)])?;
            Ok(())
        }
        LimitMutation::Wake {
            limit,
            most,
            all,
            now_ms,
        } => wake(session, limit, *most, *all, *now_ms),
    }
}
