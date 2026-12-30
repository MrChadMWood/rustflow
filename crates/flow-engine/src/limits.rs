//! Named limits: `limits:` of an applied project.
//!
//! A limit has `slots` and members: task groups as placement defines them
//! (a policy group's own and inherited tasks, and the groups a plan
//! declares for its task) and tasks named `FLOW.TASK`. Its definition is a
//! project resource of kind `limit`; an apply also writes its
//! `named_limit` row, which is what a claim reads. Attaching a limit to a
//! task changes no plan and no plan revision.
//!
//! Guard 7 ([`crate::decide::guard_limits`]) admits a member only while
//! every limit it belongs to has a free slot, and the admission takes one
//! reservation in each. The claim reads the limits once every other guard
//! admits, so a candidate that waits for anything else takes no slot and
//! no limit lock. A `ready` or `retry_wait` candidate with no free slot is
//! parked: it gets a waiter row and its `not_before_ms` moves
//! [`Limits::limit_recheck_ms`](crate::Limits) ahead, so waiters never fill
//! a claim scan. The transaction that frees a slot wakes the oldest
//! waiters ([`LimitMutation::Wake`]); the recheck only bounds how long a
//! woken waiter nobody could claim leaves the others parked.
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
    LimitUsage, LimitWaiter, LimitWaiterRow,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

/// The plan action kind of a limit, and its resource kind.
pub const ACTION_KIND: &str = "limit";
/// A limit definition the engine refuses.
pub const LIMIT_INVALID: &str = "LIMIT_INVALID";
/// A limit name the deployment has no row for.
pub const LIMIT_UNKNOWN: &str = "LIMIT_UNKNOWN";
/// Most `slots` of one limit.
pub const MAX_SLOTS: i64 = 1_000_000;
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
    pub slots: i64,
    pub members: Members,
}

fn invalid(name: &str, why: impl fmt::Display) -> Error {
    refusal(LIMIT_INVALID, format!("limit {name}: {why}"))
}

/// The definition a limit's effective values carry: `slots`, `groups` and
/// `tasks`. Any other path is refused.
pub fn definition(name: &str, values: &[Value]) -> Result<Definition> {
    let mut slots = None;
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
        match value.path.as_str() {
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
    let slots = slots.ok_or_else(|| invalid(name, "slots is required"))?;
    Ok(Definition { slots, members })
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
    mutations.extend(limits.standings.iter().map(|standing| {
        Mutation::Limits(LimitMutation::InsertReservation(LimitReservationRow {
            limit: standing.limit.clone(),
            run: id.run.clone(),
            task: id.task.clone(),
            epoch,
            state: ReservationState::Reserved,
            reserved_at_ms: ctx.now_ms,
        }))
    }));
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
            .filter(|name| limits.standings.iter().all(|s| s.limit != **name)),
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
        .map(|standing| standing.limit.clone())
        .collect()
}

/// The writes that park `ctx`'s invocation for `limit`.
pub(crate) fn park(ctx: &ClaimContext, limit: &str) -> Mutation {
    Mutation::Limits(LimitMutation::PutWaiter(LimitWaiterRow {
        limit: limit.to_owned(),
        run: ctx.invocation.id.run.clone(),
        task: ctx.invocation.id.task.clone(),
        parked_at_ms: ctx.now_ms,
        woken_at_ms: None,
    }))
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
        let rows = self.rows(tx)?;
        if rows.is_empty() {
            return Ok(false);
        }
        let id = &ctx.invocation.id;
        let groups = crate::eligibility::memberships(&ctx.invocation, &ctx.placement);
        let bounded: Vec<(String, i64)> = rows
            .iter()
            .filter(|(row, members)| {
                row.state == LimitState::Active
                    && members.has(ctx.run.flow.as_deref(), &id.task, &groups)
            })
            .filter_map(|(row, _)| Some((row.name.clone(), row.slots?)))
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
        let names: Vec<String> = bounded.iter().map(|(name, _)| name.clone()).collect();
        let slots = tx.load_limit_slots(&names, &id.run, &id.task, wait)?;
        evidence.contended = slots.contended;
        evidence.own = slots.own;
        for (used, (limit, slots)) in slots.uses.into_iter().zip(bounded) {
            let holders = if report && used.others >= slots {
                tx.load_limit_holders(&limit, EXPLAIN_HOLDERS)?
                    .into_iter()
                    .filter(|row| row.run != id.run || row.task != id.task)
                    .collect()
            } else {
                Vec::new()
            };
            evidence.standings.push(LimitStanding {
                limit,
                slots,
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
        if self.rows(tx)?.is_empty() {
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

fn view<T: Tx>(tx: &mut T, row: LimitRow) -> Result<LimitView> {
    let members = Members::parse(&row.members)
        .ok_or_else(|| StoreError::Corrupt(format!("members of limit {}", row.name)))?;
    let usage = tx.load_limit_usage(&row.name)?;
    Ok(LimitView {
        row,
        members,
        usage,
    })
}

impl<S: Store> Engine<S> {
    /// Every limit, by name, retired ones included.
    pub fn named_limits(&mut self) -> Result<Vec<LimitView>> {
        let mut tx = self.store.begin(Intent::Read)?;
        let (deployment, _) = tx.load_deployment()?;
        Self::active(&self.deployment, &deployment)?;
        let rows = tx.load_limits()?;
        rows.into_iter().map(|row| view(&mut tx, row)).collect()
    }

    /// One limit with its holders and waiters.
    pub fn named_limit(&mut self, name: &str) -> Result<Option<LimitDetail>> {
        require(valid_key(name))?;
        let mut tx = self.store.begin(Intent::Read)?;
        let (deployment, _) = tx.load_deployment()?;
        Self::active(&self.deployment, &deployment)?;
        let Some(row) = tx.load_limits()?.into_iter().find(|row| row.name == name) else {
            return Ok(None);
        };
        Ok(Some(LimitDetail {
            view: view(&mut tx, row)?,
            holders: tx.load_limit_holders(name, REPORT_PAGE)?,
            waiters: tx.load_limit_waiters(name, REPORT_PAGE)?,
        }))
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
            (Some(definition), _) => Some(definition.slots),
            (None, stored) => stored.and_then(|row| row.slots),
        },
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
        // More slots, other members or no bound at all: every waiter
        // looks again, and one that is still a member of a full limit is
        // parked again in its place.
        Mutation::Limits(LimitMutation::Wake {
            limit: name.to_owned(),
            most: u32::MAX,
            all: true,
            now_ms,
        }),
    ]
}
