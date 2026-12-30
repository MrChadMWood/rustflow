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
}

fn checked(result: Result<(), &'static str>) -> StoreResult<()> {
    result.or_else(|what| conflict(format!("{what}: check rejected")))
}

fn active(row: &LimitReservationRow) -> bool {
    row.state != ReservationState::Released
}

impl State {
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
                    }
                    (None, Some(_)) => return conflict("limit exists"),
                    (Some(expect), Some(stored)) if stored.revision == expect => *stored = row,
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
                let position = (row.limit.clone(), row.run.clone(), row.task.clone());
                match self.limits.waiters.get_mut(&position) {
                    Some(stored) => stored.woken_at_ms = None,
                    None => {
                        self.limits.waiters.insert(
                            position,
                            LimitWaiterRow {
                                woken_at_ms: None,
                                ..row
                            },
                        );
                    }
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
