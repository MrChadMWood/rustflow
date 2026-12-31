//! The memory store's consumers: the same contract as `crate::consumers`
//! implements in SQL. One mutex serialises every transaction, so the
//! consumer lock is never contended.

use super::{State, conflict};
use crate::StoreResult;
use crate::consumers::*;
use crate::partitions::Coverage;
use crate::rows::MaterializationRow;
use std::collections::BTreeMap;

/// `(consumer, generation, asset, partition_key, commit)`.
type Key = (String, i64, String, String, String);

#[derive(Clone, Default)]
pub(super) struct Consumers {
    pub(super) rows: BTreeMap<String, ConsumerRow>,
    pub(super) applications: BTreeMap<Key, ApplicationRow>,
}

fn key(row: &ApplicationRow) -> Key {
    (
        row.consumer.clone(),
        row.generation,
        row.asset.clone(),
        row.partition.clone().unwrap_or_default(),
        row.commit.clone(),
    )
}

fn checked(result: Result<(), &'static str>) -> StoreResult<()> {
    result.or_else(|what| conflict(format!("{what}: check rejected")))
}

fn newer(a: &MaterializationRow, b: &MaterializationRow) -> bool {
    (a.accepted_at_ms, &a.commit) > (b.accepted_at_ms, &b.commit)
}

impl State {
    /// Whether `m` is a version of `k`'s asset that `k` has not consumed:
    /// with `admitted_counts`, an `admitted` version is still unconsumed
    /// (retention); without, it is taken (selection).
    fn unconsumed_by(
        &self,
        k: &ConsumerRow,
        m: &MaterializationRow,
        admitted_counts: bool,
    ) -> bool {
        if m.asset != k.asset
            || m.coverage != Coverage::Value
            || k.start_ms.is_some_and(|start| m.accepted_at_ms < start)
        {
            return false;
        }
        if k.versions == ConsumerVersions::Latest
            && self.materializations.values().any(|n| {
                n.asset == m.asset
                    && n.partition == m.partition
                    && n.coverage == Coverage::Value
                    && newer(n, m)
            })
        {
            return false;
        }
        let position = (
            k.name.clone(),
            k.generation,
            m.asset.clone(),
            m.partition.clone().unwrap_or_default(),
            m.commit.clone(),
        );
        match self
            .consumers
            .applications
            .get(&position)
            .map(|row| row.state)
        {
            None | Some(ApplicationState::Void) => true,
            Some(ApplicationState::Admitted) => admitted_counts,
            Some(_) => false,
        }
    }

    /// Whether any consumer has not consumed the record `m`.
    pub(super) fn unconsumed(&self, m: &MaterializationRow) -> bool {
        self.consumers
            .rows
            .values()
            .any(|k| self.unconsumed_by(k, m, true))
    }

    /// `RetentionFacts::unconsumed` of `run`.
    pub(super) fn unconsumed_records(&self, run: &str) -> i64 {
        self.materializations
            .values()
            .filter(|m| m.run == run && self.unconsumed(m))
            .count() as i64
    }

    pub(super) fn pending_of(&self, consumer: &str, limit: u32) -> Vec<Pending> {
        let Some(k) = self.consumers.rows.get(consumer) else {
            return Vec::new();
        };
        let mut out: Vec<Pending> = self
            .materializations
            .values()
            .filter(|m| self.unconsumed_by(k, m, false))
            .cloned()
            .collect();
        out.sort_by(|a, b| {
            (a.accepted_at_ms, &a.commit, &a.partition).cmp(&(
                b.accepted_at_ms,
                &b.commit,
                &b.partition,
            ))
        });
        out.truncate(limit as usize);
        out
    }

    pub(super) fn applications_of(
        &self,
        consumer: &str,
        generation: i64,
        owner: Option<(&str, &str)>,
    ) -> Vec<ApplicationRow> {
        let mut out: Vec<ApplicationRow> = self
            .consumers
            .applications
            .values()
            .filter(|row| row.consumer == consumer && row.generation == generation)
            .filter(|row| {
                owner.is_none_or(|(run, task)| {
                    row.state == ApplicationState::Admitted
                        && row.run.as_deref() == Some(run)
                        && row.task.as_deref() == Some(task)
                })
            })
            .cloned()
            .collect();
        out.sort_by(|a, b| {
            (b.admitted_at_ms, b.sequence)
                .cmp(&(a.admitted_at_ms, a.sequence))
                .then_with(|| a.version().cmp(&b.version()))
        });
        out
    }

    pub(super) fn owned_applications(&self, run: &str, task: Option<&str>) -> Vec<ApplicationRow> {
        let mut out: Vec<ApplicationRow> = self
            .consumers
            .applications
            .values()
            .filter(|row| {
                row.state == ApplicationState::Admitted
                    && row.run.as_deref() == Some(run)
                    && task.is_none_or(|task| row.task.as_deref() == Some(task))
            })
            .cloned()
            .collect();
        out.sort_by(|a, b| {
            (&a.task, &a.consumer, a.version()).cmp(&(&b.task, &b.consumer, b.version()))
        });
        out
    }

    pub(super) fn consumer_holders(
        &self,
        consumer: &str,
        generation: i64,
        run: &str,
        task: &str,
    ) -> Vec<ApplicationRow> {
        let mut out: Vec<ApplicationRow> = self
            .consumers
            .applications
            .values()
            .filter(|row| {
                row.consumer == consumer
                    && row.generation == generation
                    && row.state == ApplicationState::Admitted
                    && !(row.run.as_deref() == Some(run) && row.task.as_deref() == Some(task))
            })
            .cloned()
            .collect();
        out.sort_by(|a, b| {
            (a.admitted_at_ms, &a.run, &a.task).cmp(&(b.admitted_at_ms, &b.run, &b.task))
        });
        out
    }

    pub(super) fn consumer_counts(&self, consumer: &str) -> ConsumerCounts {
        let Some(k) = self.consumers.rows.get(consumer) else {
            return ConsumerCounts::default();
        };
        let of = |state| {
            self.consumers
                .applications
                .values()
                .filter(|row| {
                    row.consumer == k.name && row.generation == k.generation && row.state == state
                })
                .count() as i64
        };
        ConsumerCounts {
            pending: self
                .materializations
                .values()
                .filter(|m| self.unconsumed_by(k, m, false))
                .count() as i64,
            admitted: of(ApplicationState::Admitted),
            confirmed: of(ApplicationState::Confirmed),
            skipped: of(ApplicationState::Skipped),
        }
    }

    pub(super) fn apply_consumer(&mut self, mutation: ConsumerMutation) -> StoreResult<()> {
        match mutation {
            ConsumerMutation::PutConsumer {
                expect_revision,
                row,
            } => {
                checked(check_consumer(&row))?;
                match (expect_revision, self.consumers.rows.get_mut(&row.name)) {
                    (None, None) => {
                        self.consumers.rows.insert(row.name.clone(), row);
                    }
                    (None, Some(_)) => return conflict(format!("consumer {} exists", row.name)),
                    (Some(expect), Some(stored))
                        if stored.revision == expect
                            && stored.asset == row.asset
                            && stored.task == row.task
                            && stored.parameter == row.parameter =>
                    {
                        *stored = ConsumerRow {
                            created_at_ms: stored.created_at_ms,
                            ..row
                        };
                    }
                    (Some(expect), _) => {
                        return conflict(format!(
                            "consumer {} missing or not at revision {expect}",
                            row.name
                        ));
                    }
                }
            }
            ConsumerMutation::PutApplication { expect_state, row } => {
                checked(check_application(&row))?;
                let position = key(&row);
                match (expect_state, self.consumers.applications.get_mut(&position)) {
                    (None, None) => {
                        self.consumers.applications.insert(position, row);
                    }
                    (None, Some(stored)) if stored.state == ApplicationState::Void => {
                        *stored = row;
                    }
                    (None, Some(_)) => {
                        return conflict(format!(
                            "{} is already given to {}",
                            row.commit, row.consumer
                        ));
                    }
                    (Some(expect), Some(stored)) if stored.state == expect => *stored = row,
                    (Some(expect), _) => {
                        return conflict(format!(
                            "application of {} to {} missing or not {}",
                            row.commit,
                            row.consumer,
                            expect.as_str()
                        ));
                    }
                }
            }
        }
        Ok(())
    }
}
