//! The memory store's named limits: the same contract as `crate::limits`
//! implements in SQL, with the schema's checks and keys applied directly.
//! One mutex serialises every transaction, so lock 11 is never contended.

use super::{State, conflict};
use crate::StoreResult;
use crate::limits::*;
use crate::rows::{InvocationState, ReservationState};
use std::collections::BTreeMap;

/// The limit tables of the memory store.
#[derive(Clone, Default)]
pub(super) struct Limits {
    pub(super) rows: BTreeMap<String, LimitRow>,
    /// `(limit, run, task, epoch)`.
    pub(super) reservations: BTreeMap<(String, String, String, i64), LimitReservationRow>,
    /// `(limit, run, task)`.
    pub(super) waiters: BTreeMap<(String, String, String), LimitWaiterRow>,
    /// `(run, task, epoch)`.
    pub(super) throttles: BTreeMap<(String, String, i64), LimitThrottleRow>,
}

fn checked(result: Result<(), &'static str>) -> StoreResult<()> {
    result.or_else(|what| conflict(format!("{what}: check rejected")))
}

fn active(row: &LimitReservationRow) -> bool {
    row.state != ReservationState::Released
}

impl State {
    /// `PutWaiter`; returns the place in the wake order the waiter keeps.
    fn put_waiter(&mut self, row: LimitWaiterRow) -> i64 {
        let position = (row.limit.clone(), row.run.clone(), row.task.clone());
        let stored = self.limits.waiters.entry(position).or_insert(row);
        stored.woken_at_ms = None;
        stored.parked_at_ms
    }

    fn claimable(&self, run: &str, task: &str) -> Option<(InvocationState, i64)> {
        self.invocations
            .get(&(run.to_owned(), task.to_owned()))
            .filter(|row| {
                matches!(
                    row.state,
                    InvocationState::Ready | InvocationState::RetryWait
                )
            })
            .map(|row| (row.state, row.not_before_ms))
    }

    pub(super) fn limit_slots(&self, names: &[String], run: &str, task: &str) -> LimitSlots {
        LimitSlots {
            contended: false,
            uses: names
                .iter()
                .map(|name| LimitUse {
                    next_unit_ms: self.limits.rows.get(name).and_then(|row| row.next_unit_ms),
                    paused_until_ms: self
                        .limits
                        .rows
                        .get(name)
                        .and_then(|row| row.paused_until_ms),
                    pause: self.limits.rows.get(name).and_then(|row| row.pause.clone()),
                    limit: name.clone(),
                    others: self
                        .limits
                        .reservations
                        .values()
                        .filter(|row| {
                            row.limit == *name
                                && active(row)
                                && (row.run != run || row.task != task)
                        })
                        .count() as i64,
                })
                .collect(),
            own: self.limit_reservations(run, task),
        }
    }

    pub(super) fn limit_reservations(&self, run: &str, task: &str) -> Vec<LimitReservationRow> {
        self.limits
            .reservations
            .values()
            .filter(|row| row.run == run && row.task == task && active(row))
            .cloned()
            .collect()
    }

    pub(super) fn limit_holders(&self, limit: &str, most: u32) -> Vec<LimitReservationRow> {
        let mut rows: Vec<_> = self
            .limits
            .reservations
            .values()
            .filter(|row| row.limit == limit && active(row))
            .cloned()
            .collect();
        rows.sort_by(|a, b| {
            (a.reserved_at_ms, &a.run, &a.task, a.epoch).cmp(&(
                b.reserved_at_ms,
                &b.run,
                &b.task,
                b.epoch,
            ))
        });
        rows.truncate(most as usize);
        rows
    }

    /// The live waiters of `limit`, in wake order.
    pub(super) fn limit_waiters(&self, limit: &str) -> Vec<LimitWaiter> {
        let mut rows: Vec<_> = self
            .limits
            .waiters
            .values()
            .filter(|row| row.limit == limit)
            .filter_map(|row| {
                let (state, not_before_ms) = self.claimable(&row.run, &row.task)?;
                Some(LimitWaiter {
                    waiter: row.clone(),
                    state,
                    not_before_ms,
                })
            })
            .collect();
        rows.sort_by(|a, b| {
            (a.waiter.parked_at_ms, &a.waiter.run, &a.waiter.task).cmp(&(
                b.waiter.parked_at_ms,
                &b.waiter.run,
                &b.waiter.task,
            ))
        });
        rows
    }

    pub(super) fn limit_throttles(&self, run: &str, task: &str, epoch: i64) -> LimitThrottles {
        LimitThrottles {
            used: self
                .limits
                .throttles
                .keys()
                .filter(|(r, t, _)| r == run && t == task)
                .count() as i64,
            at: self
                .limits
                .throttles
                .get(&(run.to_owned(), task.to_owned(), epoch))
                .cloned(),
        }
    }

    pub(super) fn limit_usage(&self, limit: &str) -> LimitUsage {
        let of = |state| {
            self.limits
                .reservations
                .values()
                .filter(|row| row.limit == limit && row.state == state)
                .count() as i64
        };
        LimitUsage {
            reserved: of(ReservationState::Reserved),
            held: of(ReservationState::Held),
            waiting: self.limit_waiters(limit).len() as i64,
        }
    }

    pub(super) fn apply_limit(&mut self, mutation: LimitMutation) -> StoreResult<()> {
        match mutation {
            LimitMutation::PutLimit {
                expect_revision,
                row,
            } => {
                checked(check_limit(&row))?;
                match (expect_revision, self.limits.rows.get_mut(&row.name)) {
                    (None, None) => {
                        self.limits.rows.insert(row.name.clone(), row);
                        if let Some(deployment) = &mut self.deployment {
                            deployment.limits = true;
                        }
                    }
                    (None, Some(_)) => return conflict("limit exists"),
                    (Some(expect), Some(stored)) if stored.revision == expect => {
                        // The definition only: the rate's time and the
                        // pause are kept.
                        *stored = LimitRow {
                            next_unit_ms: stored.next_unit_ms,
                            paused_until_ms: stored.paused_until_ms,
                            pause: stored.pause.take(),
                            ..row
                        };
                    }
                    (Some(expect), _) => {
                        return conflict(format!(
                            "limit {} missing or not at revision {expect}",
                            row.name
                        ));
                    }
                }
            }
            LimitMutation::InsertReservation(row) => {
                checked(check_reservation(&row))?;
                let position = (
                    row.limit.clone(),
                    row.run.clone(),
                    row.task.clone(),
                    row.epoch,
                );
                if self.limits.reservations.contains_key(&position) {
                    return conflict("limit reservation exists");
                }
                self.limits.reservations.insert(position, row);
            }
            LimitMutation::SetReservations { run, task, state } => {
                for row in self
                    .limits
                    .reservations
                    .values_mut()
                    .filter(|row| row.run == run && row.task == task && active(row))
                {
                    row.state = state;
                }
            }
            LimitMutation::PutWaiter(row) => {
                self.put_waiter(row);
            }
            LimitMutation::Spend {
                limit,
                next_unit_ms,
            } => match self.limits.rows.get_mut(&limit) {
                Some(row) => row.next_unit_ms = Some(next_unit_ms),
                None => return conflict(format!("limit {limit} missing")),
            },
            LimitMutation::Pace {
                limit,
                last_unit_ms,
                jitter_ppm,
            } => {
                checked(check_pace(last_unit_ms, jitter_ppm))?;
                if let Some(row) = self.limits.rows.get_mut(&limit)
                    && let Some(next) = paced_ms(row, last_unit_ms, jitter_ppm)
                {
                    row.next_unit_ms = Some(next);
                }
            }
            LimitMutation::Pause {
                limit,
                until_ms,
                record,
            } => {
                if until_ms.is_some() != record.is_some() {
                    return conflict("named limit: check rejected");
                }
                match self.limits.rows.get_mut(&limit) {
                    Some(row) => {
                        row.paused_until_ms = until_ms;
                        row.pause = record;
                    }
                    None => return conflict(format!("limit {limit} missing")),
                }
            }
            LimitMutation::Throttle {
                limit,
                until_ms,
                record,
            } => {
                if let Some(row) = self.limits.rows.get_mut(&limit)
                    && row.paused_until_ms.is_none_or(|stored| stored < until_ms)
                {
                    row.paused_until_ms = Some(until_ms);
                    row.pause = Some(record);
                }
            }
            LimitMutation::InsertThrottle(row) => {
                checked(check_throttle(&row))?;
                let position = (row.run.clone(), row.task.clone(), row.epoch);
                if self.limits.throttles.contains_key(&position) {
                    return conflict("limit throttle exists");
                }
                self.limits.throttles.insert(position, row);
            }
            LimitMutation::Queue {
                row,
                due_ms,
                interval_ms,
                now_ms,
            } => {
                let (limit, run, task) = (row.limit.clone(), row.run.clone(), row.task.clone());
                let parked_at_ms = self.put_waiter(row);
                let ahead = self
                    .limit_waiters(&limit)
                    .iter()
                    .filter(|other| {
                        other.not_before_ms > now_ms
                            && (
                                other.waiter.parked_at_ms,
                                &other.waiter.run,
                                &other.waiter.task,
                            ) < (parked_at_ms, &run, &task)
                    })
                    .count() as i64;
                if let Some(row) = self.invocations.get_mut(&(run, task)) {
                    row.not_before_ms = queued_ms(due_ms, interval_ms, ahead);
                }
            }
            LimitMutation::DeleteWaiters { run, task } => {
                self.limits
                    .waiters
                    .retain(|_, row| row.run != run || row.task != task);
            }
            LimitMutation::Wake {
                limit,
                most,
                all,
                now_ms,
            } => {
                let Some(row) = self.limits.rows.get(&limit) else {
                    return Ok(());
                };
                let most = i64::from(most);
                let free = match (row.state, row.slots) {
                    (LimitState::Active, Some(slots)) if !all => {
                        let held = self
                            .limits
                            .reservations
                            .values()
                            .filter(|row| row.limit == limit && active(row))
                            .count() as i64;
                        (slots - held).min(most)
                    }
                    (LimitState::Active, None) if !all => 0,
                    _ => most,
                };
                let woken: Vec<_> = self
                    .limit_waiters(&limit)
                    .into_iter()
                    .filter(|row| row.waiter.woken_at_ms.is_none())
                    .take(free.max(0) as usize)
                    .map(|row| (row.waiter.run, row.waiter.task))
                    .collect();
                for (run, task) in woken {
                    if let Some(waiter) =
                        self.limits
                            .waiters
                            .get_mut(&(limit.clone(), run.clone(), task.clone()))
                    {
                        waiter.woken_at_ms = Some(now_ms);
                    }
                    if let Some(row) = self.invocations.get_mut(&(run, task))
                        && row.not_before_ms > now_ms
                    {
                        row.not_before_ms = now_ms;
                    }
                }
            }
        }
        Ok(())
    }
}
