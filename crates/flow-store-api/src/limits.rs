//! Named limits: their rows, loads and writes, written once for both SQL
//! backends as [`crate::orders`] is.
//!
//! A limit bounds how many dispatches hold it at once (`slots`) and how
//! fast dispatches start (`rate`). Guard 7 reads it in the claim
//! transaction: a dispatch of a member task takes one `limit_reservation`,
//! with the write-scope states (`reserved`, `held`, `released`), and
//! moves the rate's one stored time ([`LimitMutation::Spend`]); a
//! candidate that finds no free slot is parked with a `limit_waiter` row,
//! and the transaction that frees a slot wakes the oldest waiters
//! ([`LimitMutation::Wake`]). A candidate the rate does not admit yet is
//! parked at the time it will ([`LimitMutation::Queue`]); a pause
//! ([`LimitMutation::Pause`]) admits nothing until it ends. A holder that
//! reports `throttled` pauses the limit ([`LimitMutation::Throttle`]) and
//! its wait is one `limit_throttle` row. The one holder of a limit with
//! `slots` 1 may spend further units of its rate while it runs; the
//! transaction that ends its dispatch moves the stored time once for all
//! of them ([`LimitMutation::Pace`]).
//!
//! Nothing here decides which task belongs to a limit and no statement
//! reads the clock. Lock 11 is the `named_limit` row: a claim tries it and
//! never waits ([`slots`] with `wait` false); a wake waits for it, after
//! every other lock of its transaction, in ascending name order.

use crate::partitions::{insert, int, one, rows, text};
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

/// The rate of a limit: `count` units each `period_ms`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Rate {
    pub count: i64,
    pub period_ms: i64,
}

impl Rate {
    /// The time between two units, rounded up to a whole millisecond, so
    /// a limit is never faster than declared.
    pub fn interval_ms(&self) -> i64 {
        ((self.period_ms + self.count - 1) / self.count.max(1)).max(1)
    }
}

/// One named limit: its applied definition and, beside it, the state a
/// claim reads. The definition is written by a project apply under the
/// exclusive deployment lock. Never deleted.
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
    /// How fast units are spent. `None` bounds no rate.
    pub rate: Option<Rate>,
    /// Most units an idle limit admits at once; at least 1.
    pub burst: i64,
    /// Each interval is lengthened by up to this many percent of itself.
    pub jitter_pct: i64,
    /// The rate's stored time: the next unit of a limit with `burst` 1 is
    /// admitted at this time. Not part of the definition: an admission
    /// writes it ([`LimitMutation::Spend`]), a definition change keeps it.
    pub next_unit_ms: Option<i64>,
    /// Nothing is admitted before this time ([`PAUSE_OPEN`]: until it is
    /// resumed). Not part of the definition.
    pub paused_until_ms: Option<i64>,
    /// The record of the pause, canonical JSON; set exactly with
    /// `paused_until_ms`.
    pub pause: Option<String>,
    /// The `on-throttle` policy, canonical JSON of the engine's retry
    /// policy: how a member that reports `throttled` while it holds the
    /// limit waits, and how often. Part of the definition.
    pub on_throttle: String,
}

/// `paused_until_ms` of a pause with no end: only a resume ends it.
pub const PAUSE_OPEN: i64 = i64::MAX;

impl LimitRow {
    /// Whether a pause holds at `now_ms`.
    pub fn paused(&self, now_ms: i64) -> bool {
        self.paused_until_ms.is_some_and(|until| now_ms < until)
    }

    /// The earliest time the rate admits one more unit: `None` without a
    /// rate. An idle limit has saved up `burst` units and no more.
    pub fn due_ms(&self) -> Option<i64> {
        let interval = self.rate?.interval_ms();
        let saved = interval.saturating_mul(self.burst.max(1) - 1);
        Some(
            self.next_unit_ms
                .map_or(i64::MIN, |next| next.saturating_sub(saved)),
        )
    }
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

/// A claimable invocation parked because `limit` had no free slot, did
/// not admit one more unit yet or was paused.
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

/// One accepted `throttled` failure of a dispatch that held a limit and
/// waits to run again: the wait is counted here, not in the invocation's
/// `retries_used`, and `wake_at_ms` is the wake a replay of the commit
/// returns. Removed with its run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LimitThrottleRow {
    pub run: String,
    pub task: String,
    pub epoch: i64,
    /// The commit id of the completion that reported the throttle.
    pub commit: String,
    /// What the task body gave as `retry_after`, if anything.
    pub retry_after_ms: Option<i64>,
    /// The stored `not_before_ms` of the wait.
    pub wake_at_ms: i64,
    pub at_ms: i64,
}

/// What [`crate::Tx::load_limit_throttles`] reads of one invocation.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LimitThrottles {
    /// Its throttle waits so far: `throttles_used`.
    pub used: i64,
    /// The wait its dispatch at the epoch asked about ended in, if any.
    pub at: Option<LimitThrottleRow>,
}

/// The throttle waits of one task of a run: how many, and the latest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskThrottles {
    pub used: i64,
    pub last: LimitThrottleRow,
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
    /// The limit row's `next_unit_ms`, `paused_until_ms` and `pause`,
    /// read under lock 11 when the transaction writes.
    pub next_unit_ms: Option<i64>,
    pub paused_until_ms: Option<i64>,
    pub pause: Option<String>,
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

/// One active limit the invocation of a claim is a member of.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LimitStanding {
    /// The limit as this transaction read it, under lock 11 in a claim.
    pub row: LimitRow,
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
    /// The deployment has limit rows at all (`deployment.limits`).
    pub present: bool,
    /// Another transaction is deciding one of the limits right now.
    pub contended: bool,
    /// The active limits the invocation is a member of, ascending.
    pub standings: Vec<LimitStanding>,
    /// The invocation's own active reservations, in any limit.
    pub own: Vec<LimitReservationRow>,
}

/// The writes of named limits, one variant of [`crate::Mutation`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LimitMutation {
    /// `expect_revision` `None`: insert the limit, and set
    /// `deployment.limits`. Else replace the definition (`state`, `slots`,
    /// `members`, `revision`, `changed_at_ms`, `rate`, `burst`,
    /// `jitter_pct`) expecting the stored revision; `next_unit_ms` and the
    /// pause are kept.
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
    /// The rate admitted one unit: set `next_unit_ms`. The transaction
    /// holds lock 11 of the limit. A conflict when the limit is missing.
    Spend {
        limit: String,
        next_unit_ms: i64,
    },
    /// The one holder of an exclusive limit (`slots` 1, with a rate) spent
    /// further units while it ran, the last at `last_unit_ms`, or was lost
    /// at `last_unit_ms` with its units unknown: `next_unit_ms` becomes
    /// [`paced_ms`]. Blind: reads nothing back, never moves the time back,
    /// and has no effect on a limit that does not exist, has another
    /// `slots` or has no rate. Waits for lock 11.
    Pace {
        limit: String,
        last_unit_ms: i64,
        /// The share of the jitter span added, in millionths.
        jitter_ppm: i64,
    },
    /// Set (`until_ms` and `record` both given) or clear (both `None`) the
    /// pause. Waits for lock 11. A conflict when the limit is missing.
    Pause {
        limit: String,
        until_ms: Option<i64>,
        record: Option<String>,
    },
    /// A member that held the limit was throttled: pause the limit until
    /// `until_ms` with `record`, unless a pause that ends later (or never)
    /// is stored already. Waits for lock 11. No effect on a limit that
    /// does not exist.
    Throttle {
        limit: String,
        until_ms: i64,
        record: String,
    },
    /// One throttle wait of an invocation. A conflict when its dispatch
    /// already has one.
    InsertThrottle(LimitThrottleRow),
    /// `PutWaiter(row)`, then park the invocation behind the waiters
    /// ahead of it: its `not_before_ms` becomes `due_ms + interval_ms × n`,
    /// where `n` counts the waiters of the limit before it in wake order
    /// whose invocation is `ready` or `retry_wait` with a `not_before_ms`
    /// after `now_ms` (one that is due already and was not admitted is
    /// not waited for).
    Queue {
        row: LimitWaiterRow,
        due_ms: i64,
        interval_ms: i64,
        now_ms: i64,
    },
    /// Take lock 11 of `limit`, waiting, then wake the oldest waiters that
    /// no wake has woken yet and whose invocation is `ready` or
    /// `retry_wait`: as many as the limit has free slots (every one for a
    /// retired limit, none for an active limit without `slots`), at most
    /// `most`, in `(parked_at_ms, run, task)` order. A woken waiter takes `woken_at_ms = now_ms` and its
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
        rate: match (c.opt_int()?, c.opt_int()?) {
            (Some(count), Some(period_ms)) => Some(Rate { count, period_ms }),
            _ => None,
        },
        burst: c.int()?,
        jitter_pct: c.int()?,
        next_unit_ms: c.opt_int()?,
        paused_until_ms: c.opt_int()?,
        pause: c.opt_text()?,
        on_throttle: c.text()?,
    })
}

fn throttle_row(row: Vec<Cell>) -> StoreResult<LimitThrottleRow> {
    let mut c = Cells::new(row);
    Ok(LimitThrottleRow {
        run: c.text()?,
        task: c.text()?,
        epoch: c.int()?,
        commit: c.text()?,
        retry_after_ms: c.opt_int()?,
        wake_at_ms: c.int()?,
        at_ms: c.int()?,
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
        || row
            .rate
            .is_some_and(|rate| rate.count < 1 || rate.period_ms < rate.count)
        || row.burst < 1
        || !(0..=100).contains(&row.jitter_pct)
        || row.paused_until_ms.is_some() != row.pause.is_some()
        || row.on_throttle.len() < 2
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

/// The checks of `limit_throttle`.
pub fn check_throttle(row: &LimitThrottleRow) -> Result<(), &'static str> {
    if row.epoch < 1 || row.commit.is_empty() || row.retry_after_ms.is_some_and(|ms| ms < 0) {
        return Err("limit throttle");
    }
    Ok(())
}

/// `Tx::load_limit_throttles`.
pub fn throttles(
    session: &mut dyn Session,
    run: &str,
    task: &str,
    epoch: i64,
) -> StoreResult<LimitThrottles> {
    let used = count(
        session,
        "SELECT count(*) FROM @limit_throttle WHERE \"run\" = ?1 AND \"task\" = ?2",
        &[Param::Text(run), Param::Text(task)],
    )?;
    if used == 0 {
        return Ok(LimitThrottles::default());
    }
    let query = select(
        &session.dialect(),
        "limit_throttle",
        "WHERE \"run\" = ?1 AND \"task\" = ?2 AND \"epoch\" = ?3",
    );
    let at = rows(
        session,
        &query,
        &[Param::Text(run), Param::Text(task), Param::Int(epoch)],
        throttle_row,
    )?
    .pop();
    Ok(LimitThrottles { used, at })
}

/// `Tx::load_run_throttles`.
pub fn run_throttles(session: &mut dyn Session, run: &str) -> StoreResult<Vec<TaskThrottles>> {
    let query = Statement {
        sql: render(
            &session.dialect(),
            "SELECT t.\"run\", t.\"task\", t.\"epoch\", t.\"commit_id\", t.\"retry_after_ms\",
                t.\"wake_at_ms\", t.\"at_ms\",
                (SELECT count(*) FROM @limit_throttle c
                 WHERE c.\"run\" = t.\"run\" AND c.\"task\" = t.\"task\")
             FROM @limit_throttle t
             WHERE t.\"run\" = ?1 AND t.\"epoch\" = (SELECT max(x.\"epoch\")
                 FROM @limit_throttle x
                 WHERE x.\"run\" = t.\"run\" AND x.\"task\" = t.\"task\")
             ORDER BY t.\"task\"",
        ),
        columns: vec![
            Type::Text,
            Type::Text,
            Type::Int,
            Type::Text,
            Type::Int,
            Type::Int,
            Type::Int,
            Type::Int,
        ],
    };
    rows(session, &query, &[Param::Text(run)], |mut row| {
        let used = Cells::new(row.split_off(7)).int()?;
        Ok(TaskThrottles {
            used,
            last: throttle_row(row)?,
        })
    })
}

/// `Tx::load_limits`.
pub fn limits(session: &mut dyn Session) -> StoreResult<Vec<LimitRow>> {
    let query = select(&session.dialect(), "named_limit", "ORDER BY \"name\"");
    rows(session, &query, &[], limit_row)
}

/// `Tx::load_limit`: the row of limit `name`, without a lock.
pub fn limit(session: &mut dyn Session, name: &str) -> StoreResult<Option<LimitRow>> {
    locked(session, name, "")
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
        let Some(row) = locked(session, name, mode)? else {
            // The engine names only limits it read in this transaction, so
            // a row that does not come back is held by another transaction.
            return Ok(LimitSlots {
                contended: true,
                ..LimitSlots::default()
            });
        };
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
            next_unit_ms: row.next_unit_ms,
            paused_until_ms: row.paused_until_ms,
            pause: row.pause,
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
        // No slot was freed: its waiters wait for a time.
        (LimitState::Active, None) if !all => 0,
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

fn put_waiter(session: &mut dyn Session, row: &LimitWaiterRow) -> StoreResult<()> {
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

/// The latest `last_unit_ms` of a [`LimitMutation::Pace`]: 2^53 - 1.
pub const MAX_PACE_MS: i64 = 9_007_199_254_740_991;

/// `next_unit_ms` after [`LimitMutation::Pace`]: `None` when the limit is
/// not exclusive (`slots` 1) or has no rate, and the mutation changes
/// nothing. Else the later of the stored time and `last_unit_ms` plus
/// `2 * burst - 1` intervals and the jitter, so the next unit is due
/// `burst` intervals after the last one: one interval for `burst` 1,
/// which is exact, and for a larger `burst` the latest the stored time
/// can be after a holder that spent its units no faster than the rate
/// with that burst, whatever the limit had saved up when it was claimed.
pub fn paced_ms(row: &LimitRow, last_unit_ms: i64, jitter_ppm: i64) -> Option<i64> {
    if row.slots != Some(1) {
        return None;
    }
    let interval = row.rate?.interval_ms();
    let extra = interval * row.jitter_pct * jitter_ppm / 100_000_000;
    let after = last_unit_ms + (2 * row.burst - 1) * interval + extra;
    Some(row.next_unit_ms.map_or(after, |next| next.max(after)))
}

/// The checks of [`LimitMutation::Pace`].
pub fn check_pace(last_unit_ms: i64, jitter_ppm: i64) -> Result<(), &'static str> {
    if !(0..=MAX_PACE_MS).contains(&last_unit_ms) || !(0..1_000_000).contains(&jitter_ppm) {
        return Err("limit pace");
    }
    Ok(())
}

/// The time [`LimitMutation::Queue`] parks a waiter at, `ahead` waiters
/// before it.
pub fn queued_ms(due_ms: i64, interval_ms: i64, ahead: i64) -> i64 {
    due_ms.saturating_add(interval_ms.saturating_mul(ahead))
}

fn queue(
    session: &mut dyn Session,
    row: &LimitWaiterRow,
    due_ms: i64,
    interval_ms: i64,
    now_ms: i64,
) -> StoreResult<()> {
    put_waiter(session, row)?;
    // The place it keeps: an earlier park's, when it was parked before.
    let parked_at_ms = count(
        session,
        "SELECT \"parked_at_ms\" FROM @limit_waiter
         WHERE \"limit_name\" = ?1 AND \"run\" = ?2 AND \"task\" = ?3",
        &[
            Param::Text(&row.limit),
            Param::Text(&row.run),
            Param::Text(&row.task),
        ],
    )?;
    let ahead = count(
        session,
        &format!(
            "SELECT count(*) FROM @limit_waiter w JOIN @invocation i
               ON i.\"run\" = w.\"run\" AND i.\"task\" = w.\"task\"
             WHERE w.\"limit_name\" = ?1 AND {CLAIMABLE} AND i.\"not_before_ms\" > ?5
               AND (w.\"parked_at_ms\" < ?4 OR (w.\"parked_at_ms\" = ?4
                 AND (w.\"run\" < ?2 OR (w.\"run\" = ?2 AND w.\"task\" < ?3))))"
        ),
        &[
            Param::Text(&row.limit),
            Param::Text(&row.run),
            Param::Text(&row.task),
            Param::Int(parked_at_ms),
            Param::Int(now_ms),
        ],
    )?;
    let sql = render(
        &session.dialect(),
        "UPDATE @invocation SET \"not_before_ms\" = ?3 WHERE \"run\" = ?1 AND \"task\" = ?2",
    );
    session.execute(
        &sql,
        &[
            Param::Text(&row.run),
            Param::Text(&row.task),
            Param::Int(queued_ms(due_ms, interval_ms, ahead)),
        ],
    )?;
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
            let (count, period_ms) = (
                row.rate.map(|rate| rate.count),
                row.rate.map(|rate| rate.period_ms),
            );
            let Some(expect) = expect_revision else {
                insert(
                    session,
                    "named_limit",
                    &[
                        Param::Text(&row.name),
                        Param::Text(row.state.as_str()),
                        int(row.slots),
                        Param::Text(&row.members),
                        Param::Int(row.revision),
                        Param::Int(row.changed_at_ms),
                        int(count),
                        int(period_ms),
                        Param::Int(row.burst),
                        Param::Int(row.jitter_pct),
                        int(row.next_unit_ms),
                        int(row.paused_until_ms),
                        text(&row.pause),
                        Param::Text(&row.on_throttle),
                    ],
                    false,
                )?;
                // From now on a claim looks at the limits.
                let sql = render(
                    &session.dialect(),
                    "UPDATE @deployment SET \"limits\" = ?1
                     WHERE \"singleton\" = 1 AND NOT \"limits\"",
                );
                return session.execute(&sql, &[Param::Bool(true)]).map(drop);
            };
            let sql = render(
                &session.dialect(),
                "UPDATE @named_limit SET \"state\" = ?2, \"slots\" = ?3, \"members\" = ?4,
                    \"revision\" = ?5, \"changed_at_ms\" = ?6, \"rate_count\" = ?8,
                    \"rate_period_ms\" = ?9, \"burst\" = ?10, \"jitter_pct\" = ?11,
                    \"on_throttle\" = ?12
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
                    int(count),
                    int(period_ms),
                    Param::Int(row.burst),
                    Param::Int(row.jitter_pct),
                    Param::Text(&row.on_throttle),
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
        LimitMutation::PutWaiter(row) => put_waiter(session, row),
        LimitMutation::Spend {
            limit,
            next_unit_ms,
        } => {
            let sql = render(
                &session.dialect(),
                "UPDATE @named_limit SET \"next_unit_ms\" = ?2 WHERE \"name\" = ?1",
            );
            let changed =
                session.execute(&sql, &[Param::Text(limit), Param::Int(*next_unit_ms)])?;
            one(changed, || format!("limit {limit} missing"))
        }
        LimitMutation::Pace {
            limit,
            last_unit_ms,
            jitter_ppm,
        } => {
            check_pace(*last_unit_ms, *jitter_ppm).map_err(conflict)?;
            // [`paced_ms`], in the store.
            const INTERVAL: &str = "((\"rate_period_ms\" + \"rate_count\" - 1) / \"rate_count\")";
            let after = format!(
                "(CAST(?2 AS BIGINT) + (2 * \"burst\" - 1) * {INTERVAL}
                    + {INTERVAL} * \"jitter_pct\" * CAST(?3 AS BIGINT) / 100000000)"
            );
            let sql = render(
                &session.dialect(),
                &format!(
                    "UPDATE @named_limit SET \"next_unit_ms\" = CASE
                        WHEN \"next_unit_ms\" IS NOT NULL AND \"next_unit_ms\" > {after}
                        THEN \"next_unit_ms\" ELSE {after} END
                     WHERE \"name\" = ?1 AND \"slots\" = 1 AND \"rate_count\" IS NOT NULL"
                ),
            );
            session.execute(
                &sql,
                &[
                    Param::Text(limit),
                    Param::Int(*last_unit_ms),
                    Param::Int(*jitter_ppm),
                ],
            )?;
            Ok(())
        }
        LimitMutation::Pause {
            limit,
            until_ms,
            record,
        } => {
            if until_ms.is_some() != record.is_some() {
                return Err(conflict("named limit"));
            }
            let sql = render(
                &session.dialect(),
                "UPDATE @named_limit SET \"paused_until_ms\" = ?2, \"pause\" = ?3
                 WHERE \"name\" = ?1",
            );
            let changed =
                session.execute(&sql, &[Param::Text(limit), int(*until_ms), text(record)])?;
            one(changed, || format!("limit {limit} missing"))
        }
        LimitMutation::Throttle {
            limit,
            until_ms,
            record,
        } => {
            let sql = render(
                &session.dialect(),
                "UPDATE @named_limit SET \"paused_until_ms\" = ?2, \"pause\" = ?3
                 WHERE \"name\" = ?1
                   AND (\"paused_until_ms\" IS NULL OR \"paused_until_ms\" < ?2)",
            );
            session.execute(
                &sql,
                &[
                    Param::Text(limit),
                    Param::Int(*until_ms),
                    Param::Text(record),
                ],
            )?;
            Ok(())
        }
        LimitMutation::InsertThrottle(row) => {
            check_throttle(row).map_err(conflict)?;
            insert(
                session,
                "limit_throttle",
                &[
                    Param::Text(&row.run),
                    Param::Text(&row.task),
                    Param::Int(row.epoch),
                    Param::Text(&row.commit),
                    int(row.retry_after_ms),
                    Param::Int(row.wake_at_ms),
                    Param::Int(row.at_ms),
                ],
                false,
            )
            .map(drop)
        }
        LimitMutation::Queue {
            row,
            due_ms,
            interval_ms,
            now_ms,
        } => queue(session, row, *due_ms, *interval_ms, *now_ms),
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
