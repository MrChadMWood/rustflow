//! Named limits: `limits:` of an applied project.
//!
//! A limit has `slots`, a `rate` or both, and members: task groups as
//! placement defines them (a policy group's own and inherited tasks, and
//! the groups a plan declares for its task) and tasks named `FLOW.TASK`. Its definition is a
//! project resource of kind `limit`; an apply also writes its
//! `named_limit` row, which is what a claim reads. Attaching a limit to a
//! task changes no plan and no plan revision.
//!
//! Guard 7 ([`crate::decide::guard_limits`]) admits a member only while
//! every limit it belongs to is not paused, has a free slot and admits
//! one more unit of its rate; the admission takes one reservation and
//! spends one unit in each. The claim reads the limits once every other
//! guard admits, and only in a deployment that has limit rows
//! (`deployment.limits`), so a candidate that waits for anything else
//! takes no slot, spends no unit and takes no limit lock, and a
//! deployment without limits reads nothing. A `ready` or `retry_wait` candidate with no free slot is
//! parked: it gets a waiter row and its `not_before_ms` moves
//! [`Limits::limit_recheck_ms`](crate::Limits) ahead, so waiters never fill
//! a claim scan. The transaction that frees a slot wakes the oldest
//! waiters ([`LimitMutation::Wake`]); the recheck only bounds how long a
//! woken waiter nobody could claim leaves the others parked.
//!
//! The rate is one stored time per limit, `next_unit_ms`: an admission
//! at `now` moves it to `max(next_unit_ms, now)` plus the interval
//! (`PERIOD / COUNT`, rounded up to a millisecond) and the admission's
//! jitter, and a unit is admitted once `now` reaches `next_unit_ms` less
//! `burst - 1` intervals. So an idle limit admits `burst` units at once
//! and no more, however long it idled; in every window the admitted
//! units are at most `burst + window / interval`; and a clock that steps
//! back only lengthens a wait, because the stored time never moves back.
//! Jitter lengthens an interval by a fraction fixed by the limit and the
//! dispatch, never shortens it. A candidate that is not yet due is
//! parked at the time it will be, one interval later for each waiter
//! ahead of it ([`LimitMutation::Queue`]): nothing polls.
//!
//! A pause (`rflow limits pause`) admits nothing until its time or a
//! resume; it is stored on the limit, and a resume wakes every waiter.
//!
//! A reservation follows its dispatch as a write-scope reservation does:
//!
//! | The dispatch | Its slots |
//! | --- | --- |
//! | succeeds, fails for good, waits to retry, is returned | released |
//! | defers | kept for the re-entry |
//! | is lost, `retry_safe` | released |
//! | is lost or cancelled after admission, otherwise | `held` with the hold |
//! | hold resolved (any action but `abandon`) | released |
//!
//! The limits a dispatch took are named in its attempt's admission record
//! (`limits`), so the transaction that ends it knows them without a read.
//! A lowered `slots` admits nothing until fewer are held and stops
//! nothing. A limit its project no longer declares is retired: it bounds
//! nothing and its waiters are woken.

use crate::project::{Value, refusal};
use crate::*;
use flow_store_api::limits::{
    LimitEvidence, LimitMutation, LimitReservationRow, LimitRow, LimitStanding, LimitState,
    LimitUsage, LimitWaiter, LimitWaiterRow, PAUSE_OPEN, Rate,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

/// The plan action kind of a limit, and its resource kind.
pub const ACTION_KIND: &str = "limit";
/// A limit definition the engine refuses.
pub const LIMIT_INVALID: &str = "LIMIT_INVALID";
/// A limit name the deployment has no row for.
pub const LIMIT_UNKNOWN: &str = "LIMIT_UNKNOWN";
/// Most `slots` of one limit, and most `burst`.
pub const MAX_SLOTS: i64 = 1_000_000;
/// The longest period of a rate, and the longest `--for` of a pause: 30
/// days.
pub const MAX_PERIOD_MS: i64 = 30 * 24 * 3_600_000;
/// The longest reason a pause records, in UTF-8 bytes.
pub const MAX_REASON_BYTES: usize = 512;
/// Holders and waiters one report lists.
pub const REPORT_PAGE: u32 = 256;
/// Holders an explanation names.
const EXPLAIN_HOLDERS: u32 = 8;

/// The members of a limit, as its row stores them.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Members {
    /// Task groups; a group's descendants are members too.
    pub groups: BTreeSet<String>,
    /// `FLOW.TASK` names.
    pub tasks: BTreeSet<String>,
}

impl Members {
    pub fn parse(text: &str) -> Option<Self> {
        serde_json::from_str(text).ok()
    }

    pub fn text(&self) -> String {
        serde_json::to_string(self).expect("members serialise")
    }

    fn has(&self, flow: Option<&str>, task: &str, groups: &BTreeSet<String>) -> bool {
        flow.is_some_and(|flow| self.tasks.contains(&format!("{flow}.{task}")))
            || self.groups.iter().any(|group| groups.contains(group))
    }
}

/// One limit as a project declares it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Definition {
    pub slots: Option<i64>,
    pub rate: Option<Rate>,
    pub burst: i64,
    pub jitter_pct: i64,
    pub members: Members,
}

/// `NUMBER UNIT` with a unit of `ms`, `s`, `m`, `h` or `d`, in
/// milliseconds; a bare unit is one of it.
fn period_ms(text: &str) -> Option<i64> {
    let digits = text.bytes().take_while(u8::is_ascii_digit).count();
    let (number, unit) = text.split_at(digits);
    let number: i64 = match number {
        "" => 1,
        number if number.len() <= 9 && !number.starts_with('0') => number.parse().ok()?,
        _ => return None,
    };
    let unit = match unit {
        "ms" => 1,
        "s" => 1_000,
        "m" => 60_000,
        "h" => 3_600_000,
        "d" => 86_400_000,
        _ => return None,
    };
    Some(number * unit)
}

/// A rate as a project writes it: `COUNT/PERIOD`, such as `1/2s` (one
/// each two seconds), `10/s` or `600/1h`. At most one unit a millisecond
/// and at least one each [`MAX_PERIOD_MS`].
pub fn parse_rate(text: &str) -> Option<Rate> {
    let (count, period) = text.split_once('/')?;
    if count.is_empty() || count.len() > 9 || count.starts_with('0') {
        return None;
    }
    let count: i64 = count
        .bytes()
        .all(|b| b.is_ascii_digit())
        .then(|| count.parse().ok())??;
    let period_ms = period_ms(period)?;
    (period_ms <= MAX_PERIOD_MS && period_ms >= count).then_some(Rate { count, period_ms })
}

/// A duration an operator gives (`--for`): [`parse_rate`]'s period with
/// a number, at most [`MAX_PERIOD_MS`].
pub fn parse_duration_ms(text: &str) -> Option<i64> {
    text.starts_with(|c: char| c.is_ascii_digit())
        .then(|| period_ms(text))?
        .filter(|ms| *ms <= MAX_PERIOD_MS)
}

/// A rate as it is shown: the smallest whole unit of its period.
pub fn rate_text(rate: &Rate) -> String {
    let (ms, unit) = [
        (86_400_000, "d"),
        (3_600_000, "h"),
        (60_000, "m"),
        (1_000, "s"),
    ]
    .into_iter()
    .find(|(ms, _)| rate.period_ms % ms == 0)
    .unwrap_or((1, "ms"));
    format!("{}/{}{unit}", rate.count, rate.period_ms / ms)
}

fn invalid(name: &str, why: impl fmt::Display) -> Error {
    refusal(LIMIT_INVALID, format!("limit {name}: {why}"))
}

/// The definition a limit's effective values carry: `slots`, `rate`,
/// `burst`, `jitter`, `groups` and `tasks`. Any other path is refused. A
/// `null` value is a setting left unset.
pub fn definition(name: &str, values: &[Value]) -> Result<Definition> {
    let mut slots = None;
    let mut rate = None;
    let mut burst = None;
    let mut jitter_pct = None;
    let mut members = Members::default();
    for value in values {
        let names = |what: &str| -> Result<BTreeSet<String>> {
            value
                .value
                .as_array()
                .and_then(|items| {
                    items
                        .iter()
                        .map(|item| item.as_str().map(str::to_owned))
                        .collect::<Option<BTreeSet<_>>>()
                })
                .ok_or_else(|| invalid(name, format!("{what} is a list of names")))
        };
        if value.value.is_null() && matches!(value.path.as_str(), "slots" | "rate") {
            continue;
        }
        match value.path.as_str() {
            "rate" => {
                rate = Some(value.value.as_str().and_then(parse_rate).ok_or_else(|| {
                    invalid(
                        name,
                        "rate is COUNT/PERIOD such as 1/2s or 600/1h (units ms, s, m, h, \
                                 d), at most one each millisecond and at least one each 30 days",
                    )
                })?);
            }
            "burst" => {
                burst = Some(
                    value
                        .value
                        .as_i64()
                        .filter(|burst| (1..=MAX_SLOTS).contains(burst))
                        .ok_or_else(|| {
                            invalid(name, format!("burst is an integer from 1 to {MAX_SLOTS}"))
                        })?,
                );
            }
            "jitter" => {
                jitter_pct = Some(
                    value
                        .value
                        .as_str()
                        .and_then(|text| text.strip_suffix('%'))
                        .filter(|digits| {
                            !digits.is_empty()
                                && digits.len() <= 3
                                && digits.bytes().all(|b| b.is_ascii_digit())
                        })
                        .and_then(|digits| digits.parse::<i64>().ok())
                        .filter(|pct| (0..=100).contains(pct))
                        .ok_or_else(|| invalid(name, "jitter is a percentage from 0% to 100%"))?,
                );
            }
            "slots" => {
                slots = Some(
                    value
                        .value
                        .as_i64()
                        .filter(|slots| (1..=MAX_SLOTS).contains(slots))
                        .ok_or_else(|| {
                            invalid(name, format!("slots is an integer from 1 to {MAX_SLOTS}"))
                        })?,
                );
            }
            "groups" => {
                members.groups = names("groups")?;
                if let Some(group) = members.groups.iter().find(|group| !valid_key(group)) {
                    return Err(invalid(name, format!("{group} is not a group name")));
                }
            }
            "tasks" => {
                members.tasks = names("tasks")?;
                let named = |task: &String| {
                    task.split_once('.')
                        .is_some_and(|(flow, task)| valid_key(flow) && valid_key(task))
                };
                if let Some(task) = members.tasks.iter().find(|task| !named(task)) {
                    return Err(invalid(name, format!("{task} is not FLOW.TASK")));
                }
            }
            other => return Err(invalid(name, format!("{other} is not a limit setting"))),
        }
    }
    if slots.is_none() && rate.is_none() {
        return Err(invalid(name, "one of slots and rate is required"));
    }
    if rate.is_none() && (burst.is_some_and(|burst| burst != 1) || jitter_pct.unwrap_or(0) != 0) {
        return Err(invalid(name, "burst and jitter apply only with rate"));
    }
    Ok(Definition {
        slots,
        rate,
        burst: burst.unwrap_or(1),
        jitter_pct: jitter_pct.unwrap_or(0),
        members,
    })
}

/// A fraction of 2^64 fixed by the seed.
fn jitter_unit(seed: &str) -> u64 {
    let digest =
        flow_model::identity::blob_digest(format!("rustflow/limit-jitter/v1\0{seed}").as_bytes());
    let hex = digest.trim_start_matches("sha256:");
    u64::from_str_radix(&hex[..16], 16).unwrap_or(0)
}

/// `next_unit_ms` of `row` once the dispatch `(id, epoch)` spends one unit
/// at `now_ms`: `None` without a rate. The jitter is fixed by the limit
/// and the dispatch.
pub(crate) fn spent(row: &LimitRow, id: &InvocationId, epoch: i64, now_ms: i64) -> Option<i64> {
    let interval = row.rate?.interval_ms();
    let span = interval as u128 * row.jitter_pct.clamp(0, 100) as u128 / 100;
    let seed = format!("{}\0{}\0{}\0{epoch}", row.name, id.run, id.task);
    let extra = ((span * u128::from(jitter_unit(&seed))) >> 64) as i64;
    Some(
        row.next_unit_ms
            .map_or(now_ms, |next| next.max(now_ms))
            .saturating_add(interval)
            .saturating_add(extra),
    )
}

/// The limit names an attempt's admission record carries.
pub(crate) fn recorded(placement: &str) -> Vec<String> {
    // Most attempts name none: do not parse the record to learn that.
    if !placement.contains("\"limits\"") {
        return Vec::new();
    }
    serde_json::from_str::<serde_json::Value>(placement)
        .ok()
        .and_then(|record| {
            record.get("limits")?.as_array().map(|names| {
                names
                    .iter()
                    .filter_map(|name| name.as_str().map(str::to_owned))
                    .collect()
            })
        })
        .unwrap_or_default()
}

fn set(id: &InvocationId, state: ReservationState) -> Mutation {
    Mutation::Limits(LimitMutation::SetReservations {
        run: id.run.clone(),
        task: id.task.clone(),
        state,
    })
}

fn wakes<'a>(names: impl IntoIterator<Item = &'a String>, most: u32, now_ms: i64) -> Vec<Mutation> {
    let names: BTreeSet<&String> = names.into_iter().collect();
    names
        .into_iter()
        .map(|limit| {
            Mutation::Limits(LimitMutation::Wake {
                limit: limit.clone(),
                most,
                all: false,
                now_ms,
            })
        })
        .collect()
}

fn free<'a>(
    id: &InvocationId,
    names: impl IntoIterator<Item = &'a String>,
    now_ms: i64,
) -> Vec<Mutation> {
    let mut mutations = wakes(names, crate::order::WAKE_LIMIT, now_ms);
    if !mutations.is_empty() {
        mutations.insert(0, set(id, ReservationState::Released));
    }
    mutations
}

/// The dispatch of `attempt` ended and gives its slots back: the
/// reservations are released and each limit's oldest waiters woken.
pub(crate) fn release(id: &InvocationId, attempt: &AttemptRow, now_ms: i64) -> Vec<Mutation> {
    free(id, &recorded(&attempt.placement), now_ms)
}

/// The dispatch of `attempt` is held for recovery: so are its slots.
pub(crate) fn retain(id: &InvocationId, attempt: &AttemptRow) -> Vec<Mutation> {
    if recorded(&attempt.placement).is_empty() {
        Vec::new()
    } else {
        vec![set(id, ReservationState::Held)]
    }
}

/// A resolution ends the retained slots `held` of a hold.
pub(crate) fn resolve(
    id: &InvocationId,
    held: &[LimitReservationRow],
    now_ms: i64,
) -> Vec<Mutation> {
    free(id, held.iter().map(|row| &row.limit), now_ms)
}

/// Guard 7's writes of an admission at `epoch`: one reservation in every
/// limit of the standings, replacing the ones a deferral kept, and no
/// waiter row.
pub(crate) fn admit(ctx: &ClaimContext, epoch: i64) -> Vec<Mutation> {
    let limits = &ctx.limits;
    if !limits.present {
        return Vec::new();
    }
    let id = &ctx.invocation.id;
    let mut mutations = Vec::new();
    if !limits.own.is_empty() {
        mutations.push(set(id, ReservationState::Released));
    }
    for standing in &limits.standings {
        mutations.push(Mutation::Limits(LimitMutation::InsertReservation(
            LimitReservationRow {
                limit: standing.row.name.clone(),
                run: id.run.clone(),
                task: id.task.clone(),
                epoch,
                state: ReservationState::Reserved,
                reserved_at_ms: ctx.now_ms,
            },
        )));
        // The dispatch is one unit of the rate.
        if let Some(next_unit_ms) = spent(&standing.row, id, epoch, ctx.now_ms) {
            mutations.push(Mutation::Limits(LimitMutation::Spend {
                limit: standing.row.name.clone(),
                next_unit_ms,
            }));
        }
    }
    mutations.push(Mutation::Limits(LimitMutation::DeleteWaiters {
        run: id.run.clone(),
        task: id.task.clone(),
    }));
    // A slot kept in a limit the task has left since is free now.
    mutations.extend(wakes(
        limits
            .own
            .iter()
            .map(|row| &row.limit)
            .filter(|name| limits.standings.iter().all(|s| s.row.name != **name)),
        crate::order::WAKE_LIMIT,
        ctx.now_ms,
    ));
    mutations
}

/// The limit names an admission of `ctx` records in its attempt.
pub(crate) fn admitted(ctx: &ClaimContext) -> Vec<String> {
    ctx.limits
        .standings
        .iter()
        .map(|standing| standing.row.name.clone())
        .collect()
}

fn waiter(ctx: &ClaimContext, limit: &str) -> LimitWaiterRow {
    LimitWaiterRow {
        limit: limit.to_owned(),
        run: ctx.invocation.id.run.clone(),
        task: ctx.invocation.id.task.clone(),
        parked_at_ms: ctx.now_ms,
        woken_at_ms: None,
    }
}

/// The writes that park `ctx`'s invocation for `limit`.
pub(crate) fn park(ctx: &ClaimContext, limit: &str) -> Mutation {
    Mutation::Limits(LimitMutation::PutWaiter(waiter(ctx, limit)))
}

/// The write that parks `ctx`'s invocation until the rate of `limit`
/// admits it: at `due_ms`, and one interval later for each waiter ahead.
pub(crate) fn queue(ctx: &ClaimContext, limit: &str, due_ms: i64) -> Mutation {
    let interval_ms = ctx
        .limits
        .standings
        .iter()
        .find(|standing| standing.row.name == limit)
        .and_then(|standing| standing.row.rate)
        .map_or(0, |rate| rate.interval_ms());
    Mutation::Limits(LimitMutation::Queue {
        row: waiter(ctx, limit),
        due_ms,
        interval_ms,
        now_ms: ctx.now_ms,
    })
}

/// Move every wake to the end, in limit order: lock 11 is taken after
/// every other lock of a transaction, ascending.
pub(crate) fn last(mutations: &mut Vec<Mutation>) {
    let wake =
        |mutation: &Mutation| matches!(mutation, Mutation::Limits(LimitMutation::Wake { .. }));
    if !mutations.iter().any(wake) {
        return;
    }
    let (mut wakes, rest): (Vec<_>, Vec<_>) = std::mem::take(mutations).into_iter().partition(wake);
    wakes.sort_by(|a, b| match (a, b) {
        (
            Mutation::Limits(LimitMutation::Wake { limit: a, .. }),
            Mutation::Limits(LimitMutation::Wake { limit: b, .. }),
        ) => a.cmp(b),
        _ => std::cmp::Ordering::Equal,
    });
    wakes.dedup();
    *mutations = rest;
    mutations.extend(wakes);
}

/// The limit rows as one transaction reads them, once.
#[derive(Default)]
pub(crate) struct ClaimNamed {
    rows: Option<Vec<(LimitRow, Members)>>,
}

impl ClaimNamed {
    fn rows<T: Tx>(&mut self, tx: &mut T) -> Result<&[(LimitRow, Members)]> {
        if self.rows.is_none() {
            let mut rows = Vec::new();
            for row in tx.load_limits()? {
                let members = Members::parse(&row.members)
                    .ok_or_else(|| StoreError::Corrupt(format!("members of limit {}", row.name)))?;
                rows.push((row, members));
            }
            self.rows = Some(rows);
        }
        Ok(self.rows.as_deref().unwrap_or_default())
    }

    /// Whether the deployment has limit rows at all.
    pub(crate) fn any<T: Tx>(&mut self, tx: &mut T) -> Result<bool> {
        Ok(!self.rows(tx)?.is_empty())
    }

    /// Fill `ctx.limits`. With `wait` false (a claim) a limit another
    /// transaction is deciding is reported as contended instead of waited
    /// for. Returns whether the transaction may now hold a limit lock.
    /// `report` adds the holders of each full limit.
    pub(crate) fn fill<T: Tx>(
        &mut self,
        tx: &mut T,
        ctx: &mut ClaimContext,
        wait: bool,
        report: bool,
    ) -> Result<bool> {
        // A deployment without limits reads nothing here.
        if !ctx.deployment.limits {
            return Ok(false);
        }
        let rows = self.rows(tx)?;
        if rows.is_empty() {
            return Ok(false);
        }
        let id = &ctx.invocation.id;
        let groups = crate::eligibility::memberships(&ctx.invocation, &ctx.placement);
        let bounded: Vec<LimitRow> = rows
            .iter()
            .filter(|(row, members)| {
                row.state == LimitState::Active
                    && members.has(ctx.run.flow.as_deref(), &id.task, &groups)
            })
            .map(|(row, _)| row.clone())
            .collect();
        let mut evidence = LimitEvidence {
            present: true,
            ..LimitEvidence::default()
        };
        if bounded.is_empty() {
            // Only a deferral keeps slots while it is claimable.
            if ctx.invocation.state == InvocationState::Deferred {
                evidence.own = tx.load_limit_reservations(&id.run, &id.task)?;
            }
            ctx.limits = evidence;
            return Ok(false);
        }
        let names: Vec<String> = bounded.iter().map(|row| row.name.clone()).collect();
        let slots = tx.load_limit_slots(&names, &id.run, &id.task, wait)?;
        evidence.contended = slots.contended;
        evidence.own = slots.own;
        for (used, mut row) in slots.uses.into_iter().zip(bounded) {
            // The limit rows were read before lock 11 was taken: the
            // rate's time and the pause are the ones read under it.
            row.next_unit_ms = used.next_unit_ms;
            row.paused_until_ms = used.paused_until_ms;
            row.pause = used.pause;
            let limit = row.name.clone();
            let holders = if report && row.slots.is_some_and(|slots| used.others >= slots) {
                tx.load_limit_holders(&limit, EXPLAIN_HOLDERS)?
                    .into_iter()
                    .filter(|row| row.run != id.run || row.task != id.task)
                    .collect()
            } else {
                Vec::new()
            };
            evidence.standings.push(LimitStanding {
                row,
                others: used.others,
                holders,
            });
        }
        ctx.limits = evidence;
        Ok(true)
    }

    /// The slots a claim-time settlement of a deferred invocation gives
    /// back: the re-entry they were kept for never runs.
    pub(crate) fn settle<T: Tx>(
        &mut self,
        tx: &mut T,
        ctx: &ClaimContext,
    ) -> Result<Vec<Mutation>> {
        if !ctx.deployment.limits {
            return Ok(Vec::new());
        }
        let id = &ctx.invocation.id;
        let own = tx.load_limit_reservations(&id.run, &id.task)?;
        Ok(resolve(id, &own, ctx.now_ms))
    }
}

/// One limit with what it bounds now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LimitView {
    pub row: LimitRow,
    pub members: Members,
    pub usage: LimitUsage,
    /// Store time of the read: what `paused` and `next_unit_ms` compare.
    pub now_ms: i64,
}

impl LimitView {
    /// Whether a pause holds now.
    pub fn paused(&self) -> bool {
        self.row.paused(self.now_ms)
    }

    /// The pause's end: `None` when it has none, or the limit is not
    /// paused.
    pub fn paused_until_ms(&self) -> Option<i64> {
        self.row
            .paused_until_ms
            .filter(|until| self.paused() && *until != PAUSE_OPEN)
    }

    /// The pause's record, while it holds.
    pub fn pause(&self) -> Option<PauseRecord> {
        self.row
            .pause
            .as_deref()
            .filter(|_| self.paused())
            .and_then(PauseRecord::parse)
    }

    /// The time the rate admits its next unit: `None` without a rate. A
    /// time equal to `now_ms` is a unit the limit admits now.
    pub fn next_unit_ms(&self) -> Option<i64> {
        self.row.due_ms().map(|due| due.max(self.now_ms))
    }
}

/// One limit with its holders (oldest first; a `held` one is retained by a
/// recovery hold) and its waiters in wake order, each up to
/// [`REPORT_PAGE`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LimitDetail {
    pub view: LimitView,
    pub holders: Vec<LimitReservationRow>,
    pub waiters: Vec<LimitWaiter>,
}

fn view<T: Tx>(tx: &mut T, row: LimitRow, now_ms: i64) -> Result<LimitView> {
    let members = Members::parse(&row.members)
        .ok_or_else(|| StoreError::Corrupt(format!("members of limit {}", row.name)))?;
    let usage = tx.load_limit_usage(&row.name)?;
    Ok(LimitView {
        row,
        members,
        usage,
        now_ms,
    })
}

impl<S: Store> Engine<S> {
    /// Every limit, by name, retired ones included.
    pub fn named_limits(&mut self) -> Result<Vec<LimitView>> {
        let mut tx = self.store.begin(Intent::Read)?;
        let (_, now_ms) = tx.load_deployment()?;
        let rows = tx.load_limits()?;
        rows.into_iter()
            .map(|row| view(&mut tx, row, now_ms))
            .collect()
    }

    /// One limit with its holders and waiters.
    pub fn named_limit(&mut self, name: &str) -> Result<Option<LimitDetail>> {
        require(valid_key(name))?;
        let mut tx = self.store.begin(Intent::Read)?;
        let (_, now_ms) = tx.load_deployment()?;
        let Some(row) = tx.load_limits()?.into_iter().find(|row| row.name == name) else {
            return Ok(None);
        };
        Ok(Some(LimitDetail {
            view: view(&mut tx, row, now_ms)?,
            holders: tx.load_limit_holders(name, REPORT_PAGE)?,
            waiters: tx.load_limit_waiters(name, REPORT_PAGE)?,
        }))
    }
}

/// The record of a pause, as the limit row stores it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PauseRecord {
    /// Store time the pause was set.
    pub at_ms: i64,
    /// What the operator gave as the reason, if anything.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

impl PauseRecord {
    pub fn parse(text: &str) -> Option<Self> {
        serde_json::from_str(text).ok()
    }
}

/// A reason a pause may record: one line of text.
pub fn valid_reason(reason: &str) -> bool {
    !reason.is_empty() && reason.len() <= MAX_REASON_BYTES && !reason.chars().any(char::is_control)
}

impl<S: Store> Engine<S> {
    /// Pause limit `name`: no member is admitted until `for_ms` from now
    /// (`None`: until [`Self::resume_limit`]). A pause replaces an
    /// earlier one. Dispatches that hold the limit go on. `None` when the
    /// deployment has no such limit.
    pub fn pause_limit(
        &mut self,
        name: &str,
        for_ms: Option<i64>,
        reason: Option<&str>,
    ) -> Result<Option<LimitView>> {
        require(
            valid_key(name)
                && for_ms.is_none_or(|ms| (1..=MAX_PERIOD_MS).contains(&ms))
                && reason.is_none_or(valid_reason),
        )?;
        self.set_pause(name, |now_ms| {
            let record = PauseRecord {
                at_ms: now_ms,
                reason: reason.map(str::to_owned),
            };
            Some((
                for_ms.map_or(PAUSE_OPEN, |ms| now_ms.saturating_add(ms)),
                serde_json::to_string(&record).expect("pause record serialises"),
            ))
        })
    }

    /// End the pause of limit `name` and wake every waiter. A limit that
    /// is not paused is returned unchanged.
    pub fn resume_limit(&mut self, name: &str) -> Result<Option<LimitView>> {
        require(valid_key(name))?;
        self.set_pause(name, |_| None)
    }

    fn set_pause(
        &mut self,
        name: &str,
        pause: impl FnOnce(i64) -> Option<(i64, String)>,
    ) -> Result<Option<LimitView>> {
        let mut tx = self.store.begin(Intent::Write)?;
        let (deployment, now_ms) = tx.load_deployment()?;
        Self::active(&self.deployment, &deployment)?;
        let Some(row) = tx.load_limits()?.into_iter().find(|row| row.name == name) else {
            return Ok(None);
        };
        let pause = pause(now_ms);
        if pause.is_none() && row.paused_until_ms.is_none() {
            return view(&mut tx, row, now_ms).map(Some);
        }
        let (until_ms, record) = pause.unzip();
        let mut mutations = vec![Mutation::Limits(LimitMutation::Pause {
            limit: name.to_owned(),
            until_ms,
            record,
        })];
        if until_ms.is_none() {
            // Every waiter looks again; lock 11 is this transaction's last.
            mutations.push(Mutation::Limits(LimitMutation::Wake {
                limit: name.to_owned(),
                most: u32::MAX,
                all: true,
                now_ms,
            }));
        }
        tx.apply(mutations)?;
        let row = tx
            .load_limits()?
            .into_iter()
            .find(|row| row.name == name)
            .ok_or_else(|| StoreError::Corrupt(format!("limit {name} vanished")))?;
        let view = view(&mut tx, row, now_ms)?;
        committed(tx)?;
        Ok(Some(view))
    }
}

/// The rows of an applied limit action.
pub(crate) fn applied(
    stored: Option<&LimitRow>,
    name: &str,
    definition: Option<&Definition>,
    now_ms: i64,
) -> Vec<Mutation> {
    let row = LimitRow {
        name: name.to_owned(),
        state: match definition {
            Some(_) => LimitState::Active,
            None => LimitState::Retired,
        },
        slots: match (definition, stored) {
            (Some(definition), _) => definition.slots,
            (None, stored) => stored.and_then(|row| row.slots),
        },
        rate: match (definition, stored) {
            (Some(definition), _) => definition.rate,
            (None, stored) => stored.and_then(|row| row.rate),
        },
        burst: definition
            .map(|definition| definition.burst)
            .or(stored.map(|row| row.burst))
            .unwrap_or(1),
        jitter_pct: definition
            .map(|definition| definition.jitter_pct)
            .or(stored.map(|row| row.jitter_pct))
            .unwrap_or(0),
        // Kept by the store on a change; none on a new limit.
        next_unit_ms: stored.and_then(|row| row.next_unit_ms),
        paused_until_ms: stored.and_then(|row| row.paused_until_ms),
        pause: stored.and_then(|row| row.pause.clone()),
        members: match (definition, stored) {
            (Some(definition), _) => definition.members.text(),
            (None, Some(stored)) => stored.members.clone(),
            (None, None) => Members::default().text(),
        },
        revision: stored.map_or(1, |row| row.revision + 1),
        changed_at_ms: now_ms,
    };
    vec![
        Mutation::Limits(LimitMutation::PutLimit {
            expect_revision: stored.map(|row| row.revision),
            row,
        }),
        // More slots, another rate, other members or no bound at all:
        // every waiter looks again, and one that still has to wait is
        // parked again in its place.
        Mutation::Limits(LimitMutation::Wake {
            limit: name.to_owned(),
            most: u32::MAX,
            all: true,
            now_ms,
        }),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_rate_is_a_count_each_period_and_its_interval_rounds_up() {
        for (text, count, period_ms, interval_ms, shown) in [
            ("1/2s", 1, 2_000, 2_000, "1/2s"),
            ("10/s", 10, 1_000, 100, "10/1s"),
            ("3/1s", 3, 1_000, 334, "3/1s"),
            ("600/1h", 600, 3_600_000, 6_000, "600/1h"),
            ("1/500ms", 1, 500, 500, "1/500ms"),
            ("1/1ms", 1, 1, 1, "1/1ms"),
            ("2/90s", 2, 90_000, 45_000, "2/90s"),
            ("1/30d", 1, MAX_PERIOD_MS, MAX_PERIOD_MS, "1/30d"),
        ] {
            let rate = parse_rate(text).unwrap_or_else(|| panic!("{text} is a rate"));
            assert_eq!((rate.count, rate.period_ms), (count, period_ms), "{text}");
            assert_eq!(rate.interval_ms(), interval_ms, "{text}");
            assert_eq!(rate_text(&rate), shown, "{text}");
            assert_eq!(parse_rate(shown), Some(rate), "{text}");
        }
        for text in [
            "",
            "5",
            "/s",
            "0/s",
            "01/s",
            "1/0s",
            "1/",
            "1/2",
            "1/2w",
            "-1/s",
            "1/-2s",
            "1 / 2s",
            "2/1ms",
            "1/31d",
            "1.5/s",
            "1/1.5s",
            "1000000000/30d",
            "1/s/s",
        ] {
            assert_eq!(parse_rate(text), None, "{text}");
        }
        assert_eq!(parse_duration_ms("90s"), Some(90_000));
        assert_eq!(parse_duration_ms("30d"), Some(MAX_PERIOD_MS));
        for text in ["s", "31d", "0s", "soon", "1.5h", ""] {
            assert_eq!(parse_duration_ms(text), None, "{text}");
        }
    }

    #[test]
    fn jitter_only_lengthens_by_at_most_its_share_and_is_fixed_by_the_dispatch() {
        let id = |task: &str| InvocationId {
            run: "r1".into(),
            revision: "rev".into(),
            task: task.into(),
        };
        let mut row = LimitRow {
            name: "api".into(),
            state: LimitState::Active,
            slots: None,
            rate: parse_rate("1/2s"),
            burst: 1,
            jitter_pct: 0,
            next_unit_ms: None,
            paused_until_ms: None,
            pause: None,
            members: "{}".into(),
            revision: 1,
            changed_at_ms: 0,
        };
        assert_eq!(spent(&row, &id("a"), 1, 5_000), Some(7_000));
        // The stored time is never pulled back, and idle time is not saved.
        row.next_unit_ms = Some(9_000);
        assert_eq!(spent(&row, &id("a"), 1, 5_000), Some(11_000));
        assert_eq!(spent(&row, &id("a"), 1, 60_000), Some(62_000));
        row.jitter_pct = 25;
        let mut seen = BTreeSet::new();
        for at in 0..200 {
            let task = format!("t{at}");
            let next = spent(&row, &id(&task), 1, 60_000).unwrap();
            assert!((62_000..=62_500).contains(&next), "{next}");
            assert_eq!(spent(&row, &id(&task), 1, 60_000), Some(next));
            seen.insert(next);
        }
        assert!(seen.len() > 100, "{} distinct waits of 200", seen.len());
        assert_ne!(
            spent(&row, &id("t0"), 1, 60_000),
            spent(&row, &id("t0"), 2, 60_000)
        );
        row.rate = None;
        assert_eq!(spent(&row, &id("a"), 1, 5_000), None);
    }
}
