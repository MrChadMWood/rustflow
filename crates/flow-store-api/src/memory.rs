//! In-memory [`Store`]: the reference implementation of the contract.
//!
//! One mutex stands in for SQLite's single writer, so every transaction is
//! serial. The clock is a counter that only moves when a test moves it, and
//! identifiers are sequential, so every decision test is deterministic.

use crate::rows::*;
use crate::schema::FORMAT;
use crate::tx::*;
use flow_model::native_task::{Fence, InvocationId};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, MutexGuard};

/// [`TriggerRule::FAILED_HOOK_SQL`] over one invocation.
fn failed_hook(invocation: &InvocationRow) -> bool {
    invocation.state == InvocationState::Failed && invocation.trigger_rule.is_hook()
}

mod consumers;
mod journal;
mod limits;
mod partitions_orders;
mod sources;

use journal::{Log, Table};

type Key2 = (String, String);

#[derive(Clone, Default)]
struct State {
    now_ms: i64,
    next_id: u64,
    deployment: Option<DeploymentRow>,
    incarnations: Vec<(String, i64)>,
    plans: BTreeMap<String, Vec<u8>>,
    runs: BTreeMap<String, RunRow>,
    invocations: Table<Key2, InvocationRow>,
    /// `(run, task)` -> the invocation's predecessor counts.
    predecessor_counts: Table<Key2, PredecessorCounts>,
    /// `(run, task)` of every `running` invocation: a claim counts its run's.
    running: Table<Key2, ()>,
    /// `(run, task, predecessor)`.
    edges: Table<(String, String, String, i64), EdgeRow>,
    /// `(run, predecessor, task)` of every first edge: the successor index.
    successor_index: Table<(String, String, String), ()>,
    /// `(run, task, predecessor)` of every first edge whose `seen` is
    /// `pending`: what a readiness load of `(run, task)` counts first.
    pending_edges: Table<(String, String, String), ()>,
    attempts: Table<String, AttemptRow>,
    /// `(run, task, epoch)` -> attempt id.
    attempt_epochs: Table<(String, String, i64), String>,
    /// commit id -> attempt id.
    commits: Table<String, String>,
    acceptances: Table<String, AcceptanceRow>,
    /// `(run, task)` -> commit id.
    accepted: Table<Key2, String>,
    outputs: Table<Key2, OutputRow>,
    /// `(commit, asset, partition)`.
    materializations: BTreeMap<(String, String, String), MaterializationRow>,
    /// `(commit, check, partition)`.
    check_results: BTreeMap<(String, String, String), CheckResultRow>,
    /// digest -> observed schema.
    observed_schemas: BTreeMap<String, ObservedSchemaRow>,
    /// `(commit, slot)`.
    output_schemas: BTreeMap<Key2, OutputSchemaRow>,
    /// `(run, task, epoch)` of the dispatch that deferred.
    checkpoints: BTreeMap<(String, String, i64), CheckpointRow>,
    /// `(commit, slot)` of the output.
    unavailable: BTreeMap<Key2, InputUnavailableRow>,
    workers: BTreeMap<String, WorkerRow>,
    capabilities: BTreeMap<String, String>,
    policies: BTreeMap<i64, PolicyRow>,
    /// `(policy, name)`.
    groups: BTreeMap<(i64, String), TaskGroupRow>,
    domains: BTreeMap<String, DomainRow>,
    /// `(name, generation)`.
    domain_history: BTreeMap<(String, i64), DomainRow>,
    events: Log<EventRow>,
    event_keys: Table<(String, String, i64, EventKind), ()>,
    propagation: BTreeMap<Key2, PropagationRow>,
    generations: BTreeMap<(ScopeKind, String), i64>,
    /// `(run, task, epoch, scope)`.
    reservations: BTreeMap<(String, String, i64, ScopeKey), ReservationRow>,
    /// `(name, slice)` of the asset target.
    once: BTreeMap<Key2, OnceRow>,
    holds: BTreeMap<(String, String, i64), HoldRow>,
    resolutions: BTreeMap<(String, String, i64, ResolutionAction), ResolutionRow>,
    run_links: BTreeMap<String, RunLinkRow>,
    expansions: BTreeMap<(String, String), ExpansionRow>,
    /// `(run, task)` of the bound invocation.
    bindings: BTreeMap<Key2, BindingRow>,
    /// `(kind, scope)`.
    maintenance: BTreeMap<(MaintenanceKind, String), MaintenanceJobRow>,
    project_revisions: BTreeMap<i64, ProjectRevisionRow>,
    flows: BTreeMap<String, FlowRow>,
    resources: BTreeMap<(ResourceKind, String), ResourceRow>,
    tombstones: BTreeMap<String, RunTombstoneRow>,
    pins: BTreeMap<(PinKind, String), RetentionPinRow>,
    /// `(store, digest)`.
    condemned: BTreeMap<Key2, CondemnedRow>,
    automations: BTreeMap<String, AutomationRow>,
    /// `(automation, key)`.
    requests: BTreeMap<Key2, AutomationRequestRow>,
    /// `(automation, evaluation)`.
    evaluations: BTreeMap<(String, i64), AutomationEvaluationRow>,
    /// `(automation, ordinal)`.
    members: BTreeMap<(String, i64), AutomationMemberRow>,
    /// Partitions and ordering.
    partitions_orders: partitions_orders::PartitionsOrders,
    /// Named limits.
    limits: limits::Limits,
    /// Sources and their polls.
    sources: sources::Sources,
    /// Consumers and their applications.
    consumers: consumers::Consumers,
}

/// The tables that grow with the work a deployment holds are journaled
/// ([`journal`]); a write transaction copies only the rest.
macro_rules! journaled {
    ($($field:ident),+ $(,)?) => {
        impl State {
            /// Begin writing: journal the growing tables and copy the rest.
            fn snapshot(&mut self) -> State {
                $(let $field = std::mem::take(&mut self.$field);)+
                let copy = self.clone();
                $(
                    self.$field = $field;
                    self.$field.begin();
                )+
                copy
            }

            /// Undo a transaction begun by [`State::snapshot`].
            fn restore(&mut self, copy: State) {
                $(
                    self.$field.rollback();
                    let $field = std::mem::take(&mut self.$field);
                )+
                *self = copy;
                $(self.$field = $field;)+
            }

            /// Keep a transaction begun by [`State::snapshot`].
            fn keep(&mut self) {
                $(self.$field.commit();)+
            }
        }
    };
}

journaled!(
    invocations,
    predecessor_counts,
    running,
    edges,
    successor_index,
    pending_edges,
    attempts,
    attempt_epochs,
    commits,
    acceptances,
    accepted,
    outputs,
    events,
    event_keys,
);

/// Handles cloned from one store share its state, like connections to one database.
#[derive(Clone)]
pub struct MemoryStore {
    state: Arc<Mutex<State>>,
}

impl MemoryStore {
    /// A fresh active deployment with the v2 format marker.
    pub fn initialize(namespace: &str) -> Self {
        let incarnation = format!("{:032x}", 1);
        let state = State {
            now_ms: 1_000_000,
            next_id: 1,
            deployment: Some(DeploymentRow {
                namespace: namespace.to_owned(),
                incarnation: incarnation.clone(),
                active: true,
                format: FORMAT,
                limits: false,
            }),
            incarnations: vec![(incarnation, 1_000_000)],
            maintenance: MaintenanceKind::ALL
                .iter()
                .map(|kind| {
                    let row = MaintenanceJobRow::initial(*kind, 1_000_000);
                    ((row.kind, row.scope.clone()), row)
                })
                .collect(),
            ..State::default()
        };
        Self {
            state: Arc::new(Mutex::new(state)),
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    /// An independent copy of the whole deployment, for exploring alternative
    /// continuations of one history.
    pub fn fork(&self) -> Self {
        Self {
            state: Arc::new(Mutex::new(self.lock().clone())),
        }
    }

    /// Fault injection: lose the stored outputs of `commit`, as a damaged
    /// or partially restored store would. Nothing else changes.
    pub fn lose_outputs(&self, commit: &str) {
        self.lock().outputs.retain(|(owner, _), _| owner != commit);
    }

    /// Fault injection: lose every stored checkpoint of an invocation.
    pub fn lose_checkpoints(&self, run: &str, task: &str) {
        self.lock()
            .checkpoints
            .retain(|(r, t, _), _| !(r == run && t == task));
    }

    /// Move the store clock forward.
    pub fn advance(&self, ms: i64) {
        self.lock().now_ms += ms;
    }

    /// Overwrite the format marker, as a foreign or older database would have it.
    pub fn set_format(&self, format: i64) {
        if let Some(deployment) = &mut self.lock().deployment {
            deployment.format = format;
        }
    }
}

impl Store for MemoryStore {
    type Tx<'a> = MemoryTx<'a>;

    fn begin(&mut self, intent: Intent) -> StoreResult<MemoryTx<'_>> {
        Ok(MemoryTx {
            state: self.lock(),
            backup: None,
            intent,
        })
    }
}

pub struct MemoryTx<'a> {
    state: MutexGuard<'a, State>,
    /// State before the first mutation; restored unless committed.
    backup: Option<State>,
    intent: Intent,
}

impl Drop for MemoryTx<'_> {
    fn drop(&mut self) {
        if let Some(backup) = self.backup.take() {
            self.state.restore(backup);
        }
    }
}

impl MemoryTx<'_> {
    /// Before the transaction's first change.
    fn writing(&mut self) {
        if self.backup.is_none() {
            self.backup = Some(self.state.snapshot());
        }
    }
}

fn key(id: &InvocationId) -> Key2 {
    (id.run.clone(), id.task.clone())
}

fn conflict<T>(what: impl Into<String>) -> StoreResult<T> {
    Err(StoreError::Conflict(what.into()))
}

impl State {
    fn deployment(&self) -> StoreResult<DeploymentRow> {
        match &self.deployment {
            Some(row) if row.format == FORMAT => Ok(row.clone()),
            Some(row) => Err(StoreError::Format {
                found: format!("execution format {}", row.format),
            }),
            None => Err(StoreError::Format {
                found: "no deployment".into(),
            }),
        }
    }

    /// The commit ids of `run`'s attempts.
    fn commits_of(&self, run: &str) -> BTreeSet<String> {
        self.attempt_epochs
            .range((run.to_owned(), String::new(), i64::MIN)..)
            .take_while(|((owner, _, _), _)| owner == run)
            .filter_map(|(_, id)| self.attempts.get(id).and_then(|a| a.commit.clone()))
            .collect()
    }

    /// The key-ordered rows of `run` in `table`, as removal deletes them.
    fn run_rows(&self, run: &str, table: RunTable) -> usize {
        let of = |owner: &String| owner == run;
        let commits = || self.commits_of(run);
        match table {
            RunTable::Output => {
                let commits = commits();
                self.outputs
                    .keys()
                    .filter(|(c, _)| commits.contains(c))
                    .count()
            }
            RunTable::InputUnavailable => {
                let commits = commits();
                self.unavailable
                    .keys()
                    .filter(|(c, _)| commits.contains(c))
                    .count()
            }
            RunTable::Acceptance => self
                .acceptances
                .values()
                .filter(|a| of(&a.invocation.run))
                .count(),
            RunTable::Checkpoint => self.checkpoints.keys().filter(|(r, _, _)| of(r)).count(),
            RunTable::Binding => self.bindings.keys().filter(|(r, _)| of(r)).count(),
            RunTable::RunLink => usize::from(self.run_links.contains_key(run)),
            RunTable::Expansion => self.expansions.keys().filter(|(r, _)| of(r)).count(),
            RunTable::OutputSchema => self.output_schemas.values().filter(|o| of(&o.run)).count(),
            RunTable::CheckResult => self.check_results.values().filter(|c| of(&c.run)).count(),
            RunTable::Materialization => self
                .materializations
                .values()
                .filter(|m| of(&m.run))
                .count(),
            // The memory store has no lineage emitter or history exporter.
            RunTable::LineageEvent | RunTable::HistoryRun => 0,
            RunTable::RunPartition => self
                .partitions_orders
                .run_partitions
                .keys()
                .filter(|(r, _)| of(r))
                .count(),
            RunTable::AssetInput => self
                .partitions_orders
                .asset_inputs
                .keys()
                .filter(|(r, ..)| of(r))
                .count(),
            RunTable::OrderMember => self
                .partitions_orders
                .order_members
                .keys()
                .filter(|(r, ..)| of(r))
                .count(),
            RunTable::OrderDecision => self
                .partitions_orders
                .decisions
                .keys()
                .filter(|(r, ..)| of(r))
                .count(),
            RunTable::LimitWaiter => self.limits.waiters.keys().filter(|(_, r, _)| of(r)).count(),
            RunTable::LimitReservation => self
                .limits
                .reservations
                .keys()
                .filter(|(_, r, ..)| of(r))
                .count(),
            RunTable::LimitThrottle => self.limits.throttles.keys().filter(|(r, ..)| of(r)).count(),
            RunTable::EventOutbox => self.events.iter().filter(|e| of(&e.run)).count(),
            RunTable::Edge => self.edges.keys().filter(|(r, _, _, _)| of(r)).count(),
            RunTable::Reservation => self.reservations.keys().filter(|(r, ..)| of(r)).count(),
            RunTable::Hold => self.holds.keys().filter(|(r, _, _)| of(r)).count(),
            RunTable::Propagation => self.propagation.keys().filter(|(r, _)| of(r)).count(),
            RunTable::Attempt => self
                .attempts
                .values()
                .filter(|a| of(&a.invocation.run))
                .count(),
            RunTable::Invocation => self.invocations.keys().filter(|(r, _)| of(r)).count(),
            RunTable::Run => usize::from(self.runs.contains_key(run)),
        }
    }

    /// `DeleteRunRows`, behind the guard both SQL renderings have.
    fn delete_run_rows(&mut self, run: &str, table: RunTable, limit: usize) -> StoreResult<()> {
        let expiring = self
            .tombstones
            .get(run)
            .is_some_and(|t| t.state == TombstoneState::Expiring);
        let any = self.run_rows(run, table) > 0;
        if any && !expiring {
            return conflict(format!("{}: delete rejected", table.as_str()));
        }
        fn take<K: Ord + Clone, V>(
            map: &mut impl journal::Rows<K, V>,
            limit: usize,
            mut keep: impl FnMut(&K, &V) -> bool,
        ) -> Vec<(K, V)> {
            let keys: Vec<K> = map
                .rows()
                .iter()
                .filter(|(k, v)| keep(k, v))
                .take(limit)
                .map(|(k, _)| k.clone())
                .collect();
            keys.into_iter()
                .filter_map(|k| map.remove_row(&k).map(|v| (k, v)))
                .collect()
        }
        let of = |owner: &String| owner == run;
        match table {
            RunTable::Output => {
                let commits = self.commits_of(run);
                take(&mut self.outputs, limit, |(c, _), _| commits.contains(c));
            }
            RunTable::InputUnavailable => {
                let commits = self.commits_of(run);
                take(&mut self.unavailable, limit, |(c, _), _| {
                    commits.contains(c)
                });
            }
            RunTable::Acceptance => {
                for (_, row) in take(&mut self.acceptances, limit, |_, a| of(&a.invocation.run)) {
                    self.accepted
                        .remove(&(row.invocation.run, row.invocation.task));
                }
            }
            RunTable::Checkpoint => {
                take(&mut self.checkpoints, limit, |(r, _, _), _| of(r));
            }
            RunTable::Binding => {
                take(&mut self.bindings, limit, |(r, _), _| of(r));
            }
            RunTable::RunLink => {
                self.run_links.remove(run);
            }
            RunTable::Expansion => {
                take(&mut self.expansions, limit, |(r, _), _| of(r));
            }
            RunTable::OutputSchema => {
                take(&mut self.output_schemas, limit, |_, o| of(&o.run));
            }
            RunTable::CheckResult => {
                take(&mut self.check_results, limit, |_, c| of(&c.run));
            }
            RunTable::Materialization => {
                take(&mut self.materializations, limit, |_, m| of(&m.run));
            }
            RunTable::LineageEvent | RunTable::HistoryRun => {}
            RunTable::RunPartition => {
                take(
                    &mut self.partitions_orders.run_partitions,
                    limit,
                    |(r, _), _| of(r),
                );
            }
            RunTable::AssetInput => {
                take(
                    &mut self.partitions_orders.asset_inputs,
                    limit,
                    |(r, ..), _| of(r),
                );
            }
            RunTable::OrderMember => {
                take(
                    &mut self.partitions_orders.order_members,
                    limit,
                    |(r, ..), _| of(r),
                );
            }
            RunTable::OrderDecision => {
                take(
                    &mut self.partitions_orders.decisions,
                    limit,
                    |(r, ..), _| of(r),
                );
            }
            RunTable::LimitWaiter => {
                take(&mut self.limits.waiters, limit, |(_, r, _), _| of(r));
            }
            RunTable::LimitReservation => {
                take(&mut self.limits.reservations, limit, |(_, r, ..), _| of(r));
            }
            RunTable::LimitThrottle => {
                take(&mut self.limits.throttles, limit, |(r, ..), _| of(r));
            }
            RunTable::EventOutbox => {
                let mut left = limit;
                let mut kept = Vec::with_capacity(self.events.len());
                for event in self.events.iter() {
                    if left > 0 && event.run == run {
                        left -= 1;
                        self.event_keys.remove(&(
                            event.run.clone(),
                            event.task.clone(),
                            event.epoch,
                            event.kind,
                        ));
                    } else {
                        kept.push(event.clone());
                    }
                }
                self.events.replace(kept);
            }
            RunTable::Edge => {
                for ((run, task, predecessor, _), _) in
                    take(&mut self.edges, limit, |(r, _, _, _), _| of(r))
                {
                    self.pending_edges
                        .remove(&(run.clone(), task.clone(), predecessor.clone()));
                    self.successor_index.remove(&(run, predecessor, task));
                }
            }
            RunTable::Reservation => {
                take(&mut self.reservations, limit, |(r, ..), _| of(r));
            }
            RunTable::Hold => {
                take(&mut self.holds, limit, |(r, _, _), _| of(r));
            }
            RunTable::Propagation => {
                take(&mut self.propagation, limit, |(r, _), _| of(r));
            }
            RunTable::Attempt => {
                for (id, row) in take(&mut self.attempts, limit, |_, a| of(&a.invocation.run)) {
                    self.attempt_epochs.remove(&(
                        row.invocation.run,
                        row.invocation.task,
                        row.epoch,
                    ));
                    if let Some(commit) = row.commit {
                        self.commits.remove(&commit);
                    }
                    let _ = id;
                }
            }
            RunTable::Invocation => {
                for (position, _) in take(&mut self.invocations, limit, |(r, _), _| of(r)) {
                    self.predecessor_counts.remove(&position);
                    self.running.remove(&position);
                }
            }
            RunTable::Run => {
                self.runs.remove(run);
            }
        }
        Ok(())
    }

    /// What the worker delete guard checks: an attempt names the worker
    /// or it owns a domain.
    /// The schema's checks of an automation row.
    fn check_automation(row: &AutomationRow) -> StoreResult<()> {
        let valid = (1..=63).contains(&row.name.len())
            && row.changed_generation >= 0
            && row.revision >= 0
            && row.evaluation >= 0
            && (row.kind == AutomationKind::Backfill) == row.pinned_revision.is_some()
            && (row.kind == AutomationKind::Sensor || row.flow.is_some());
        if valid {
            Ok(())
        } else {
            conflict("automation: check rejected")
        }
    }

    /// The schema's checks of a request row, and its unique run.
    fn check_request(&self, row: &AutomationRequestRow) -> StoreResult<()> {
        let valid = (1..=64).contains(&row.key.len())
            && row.evaluation >= 0
            && (row.state == RequestState::Dispatched) == row.run.is_some()
            && row.run.is_none() == row.dispatched_at_ms.is_none()
            && row.run.is_none() == row.revision.is_none()
            && row.outcome.is_none() == row.finished_at_ms.is_none()
            && (row.outcome.is_none() || row.run.is_some())
            && (row.state != RequestState::Skipped || row.reason.is_some());
        if !valid {
            return conflict("automation_request: check rejected");
        }
        if let Some(run) = &row.run {
            let taken = self.requests.values().any(|other| {
                other.run.as_ref() == Some(run)
                    && (other.automation != row.automation || other.key != row.key)
            });
            if taken {
                return conflict("automation_request: run exists");
            }
        }
        Ok(())
    }

    fn automation_live(&self, name: &str) -> bool {
        self.automations
            .get(name)
            .is_some_and(|row| !row.state.ended())
    }

    fn referenced(&self, incarnation: &str) -> bool {
        self.attempts
            .values()
            .any(|attempt| attempt.worker_incarnation == incarnation)
            || self
                .domains
                .values()
                .any(|domain| domain.owner.as_deref() == Some(incarnation))
    }

    fn invocation(&self, id: &InvocationId) -> Option<&InvocationRow> {
        self.invocations
            .get(&key(id))
            .filter(|row| row.id.revision == id.revision)
    }

    fn run_of(&self, run: &str) -> StoreResult<RunRow> {
        self.runs
            .get(run)
            .cloned()
            .ok_or_else(|| StoreError::Corrupt(format!("invocation without run {run}")))
    }

    fn edges_of<'a>(&'a self, run: &'a str, task: &'a str) -> impl Iterator<Item = &'a EdgeRow> {
        self.edges
            .range((run.to_owned(), task.to_owned(), String::new(), 0)..)
            .take_while(move |((r, t, _, _), _)| r == run && t == task)
            .map(|(_, edge)| edge)
    }

    fn state_of(&self, run: &str, task: &str) -> StoreResult<InvocationState> {
        self.invocations
            .get(&(run.to_owned(), task.to_owned()))
            .map(|row| row.state)
            .ok_or_else(|| StoreError::Corrupt(format!("edge to missing task {task}")))
    }

    /// Successor tasks of `task`, ascending.
    fn successors(&self, run: &str, task: &str) -> Vec<String> {
        self.successor_index
            .range((run.to_owned(), task.to_owned(), String::new())..)
            .take_while(|((r, p, _), _)| r == run && p == task)
            .map(|((_, _, successor), _)| successor.clone())
            .collect()
    }

    /// `row` with its counts and its first edges: the one from `from`, or
    /// every one.
    fn dependent(&self, row: &InvocationRow, from: Option<&str>) -> StoreResult<Dependent> {
        let (run, task) = (&row.id.run, &row.id.task);
        let edges: Vec<&EdgeRow> = match from {
            // The edge from `from`, and every edge not counted yet.
            Some(predecessor) => {
                let edge = |from: &str| {
                    self.edges
                        .get(&(run.clone(), task.clone(), from.to_owned(), 0))
                };
                let pending = self
                    .pending_edges
                    .range((run.clone(), task.clone(), String::new())..)
                    .take_while(|((r, t, _), _)| r == run && t == task)
                    .filter(|((_, _, other), _)| other != predecessor)
                    .filter_map(|((_, _, other), _)| edge(other));
                edge(predecessor).into_iter().chain(pending).collect()
            }
            None => self
                .edges_of(run, task)
                .filter(|edge| edge.binding == 0)
                .collect(),
        };
        let edges = edges
            .into_iter()
            .map(|edge| {
                Ok(DependentEdge {
                    predecessor: edge.predecessor.clone(),
                    kind: edge.kind,
                    seen: edge.seen,
                    state: self.state_of(&edge.run, &edge.predecessor)?,
                })
            })
            .collect::<StoreResult<_>>()?;
        Ok(Dependent {
            invocation: row.clone(),
            counts: self.counts_of(row),
            edges,
        })
    }

    fn counts_of(&self, row: &InvocationRow) -> PredecessorCounts {
        self.predecessor_counts
            .get(&key(&row.id))
            .copied()
            .unwrap_or_default()
    }

    /// The `waiting` ones among `tasks`, each with its edge from `from`.
    fn waiting_dependents(
        &self,
        run: &str,
        from: &str,
        tasks: &[String],
    ) -> StoreResult<Vec<Dependent>> {
        tasks
            .iter()
            .filter_map(|task| self.invocations.get(&(run.to_owned(), task.clone())))
            .filter(|row| row.state == InvocationState::Waiting)
            .map(|row| self.dependent(row, Some(from)))
            .collect()
    }

    fn reservations_of(&self, run: &str, task: &str, epoch: i64) -> Vec<ReservationRow> {
        self.reservations
            .values()
            .filter(|row| row.run == run && row.task == task && row.epoch == epoch)
            .cloned()
            .collect()
    }

    fn current_attempt(&self, row: &InvocationRow) -> Option<AttemptRow> {
        self.attempt_epochs
            .get(&(row.id.run.clone(), row.id.task.clone(), row.epoch))
            .and_then(|attempt| self.attempts.get(attempt))
            .cloned()
    }
}

impl Tx for MemoryTx<'_> {
    fn load_deployment(&mut self) -> StoreResult<(DeploymentRow, i64)> {
        Ok((self.state.deployment()?, self.state.now_ms))
    }

    fn fresh_id(&mut self) -> StoreResult<String> {
        self.writing();
        self.state.next_id += 1;
        Ok(format!("{:032x}", self.state.next_id))
    }

    fn load_submit_context(&mut self, run: &str) -> StoreResult<SubmitContext> {
        let state = &*self.state;
        Ok(SubmitContext {
            now_ms: state.now_ms,
            deployment: state.deployment()?,
            run: state.runs.get(run).cloned(),
            submitted: state
                .invocations
                .range((run.to_owned(), String::new())..)
                .take_while(|((r, _), _)| r == run)
                .count() as i64,
        })
    }

    fn load_claim_context(
        &mut self,
        selector: &ClaimSelector,
    ) -> StoreResult<Option<ClaimContext>> {
        let state = &*self.state;
        let deployment = state.deployment()?;
        let invocation = match &selector.only {
            Some(id) => state.invocation(id),
            None => state
                .invocations
                .values()
                .filter(|row| {
                    row.state.is_claimable()
                        && row.not_before_ms <= selector.due_by_ms.unwrap_or(state.now_ms)
                        && (selector.queues.is_empty() || selector.queues.contains(&row.queue))
                        && state.runs.get(&row.id.run).is_some_and(|run| run.sealed)
                })
                .map(|row| {
                    let position = ClaimCursor {
                        not_before_ms: row.not_before_ms,
                        run: row.id.run.clone(),
                        task: row.id.task.clone(),
                    };
                    (position, row)
                })
                .filter(|(position, _)| {
                    selector.after.as_ref().is_none_or(|after| position > after)
                })
                .min_by(|a, b| a.0.cmp(&b.0))
                .map(|(_, row)| row),
        };
        let Some(invocation) = invocation.cloned() else {
            return Ok(None);
        };
        let id = &invocation.id;
        let predecessors = state
            .edges_of(&id.run, &id.task)
            .map(|edge| {
                let pair = (edge.run.clone(), edge.predecessor.clone());
                Ok(Predecessor {
                    state: state.state_of(&edge.run, &edge.predecessor)?,
                    acceptance: state
                        .accepted
                        .get(&pair)
                        .or_else(|| state.bindings.get(&pair).map(|bound| &bound.commit))
                        .and_then(|commit| state.acceptances.get(commit))
                        .cloned(),
                    edge: edge.clone(),
                })
            })
            .collect::<StoreResult<_>>()?;
        Ok(Some(ClaimContext {
            now_ms: state.now_ms,
            deployment,
            worker: state.workers.get(&selector.worker_incarnation).cloned(),
            run: state.run_of(&id.run)?,
            run_running: state
                .running
                .range((id.run.clone(), String::new())..)
                .take_while(|((run, _), _)| run == &id.run)
                .count() as i64,
            predecessors,
            invocation,
            scopes: ScopeContext::default(),
            inputs: InputContext::default(),
            checkpoint: None,
            placement: PlacementContext::default(),
            run_limit: None,
            gate: Default::default(),
            asset_inputs: Default::default(),
            limits: Default::default(),
            consumers: Default::default(),
        }))
    }

    fn load_completion_context(
        &mut self,
        fence: &Fence,
        commit: Option<&str>,
        fanout: u32,
    ) -> StoreResult<CompletionContext> {
        let state = &*self.state;
        let id = &fence.invocation;
        let dependents = match commit {
            None => Dependents::Loaded(Vec::new()),
            Some(_) => {
                let successors = state.successors(&id.run, &id.task);
                if successors.len() > fanout as usize {
                    Dependents::Deferred
                } else {
                    Dependents::Loaded(state.waiting_dependents(&id.run, &id.task, &successors)?)
                }
            }
        };
        Ok(CompletionContext {
            now_ms: state.now_ms,
            deployment: state.deployment()?,
            run: state.runs.get(&id.run).cloned(),
            invocation: state.invocation(id).cloned(),
            attempt: state.attempts.get(&fence.attempt).cloned(),
            prior: commit
                .and_then(|commit| state.commits.get(commit))
                .and_then(|attempt| state.attempts.get(attempt))
                .cloned(),
            dependents,
        })
    }

    fn load_settle_context(&mut self, id: &InvocationId) -> StoreResult<SettleContext> {
        let state = &*self.state;
        let invocation = state.invocation(id).cloned();
        Ok(SettleContext {
            now_ms: state.now_ms,
            deployment: state.deployment()?,
            run: state.runs.get(&id.run).cloned(),
            attempt: invocation
                .as_ref()
                .and_then(|row| state.current_attempt(row)),
            invocation,
        })
    }

    fn load_scopes(&mut self, keys: &[ScopeKey], _wait: bool) -> StoreResult<ScopeContext> {
        let state = &*self.state;
        let mut context = ScopeContext::default();
        for key in keys {
            let anchor = (key.kind, key.name.clone());
            if context
                .generations
                .last()
                .is_none_or(|(kind, name, _)| (*kind, name) != (anchor.0, &anchor.1))
            {
                let generation = state.generations.get(&anchor).copied().unwrap_or(0);
                context.generations.push((anchor.0, anchor.1, generation));
            }
            for row in state.reservations.values() {
                if row.state != ReservationState::Released
                    && row.scope.overlaps(key)
                    && !context.reservations.contains(row)
                {
                    context.reservations.push(row.clone());
                }
            }
            if key.kind == ScopeKind::Asset {
                let from = (key.name.clone(), String::new());
                for row in state
                    .once
                    .range(from..)
                    .take_while(|((name, _), _)| name == &key.name)
                    .map(|(_, row)| row)
                    .filter(|row| row.scope.overlaps(key))
                    .take(SCOPE_PAGE)
                {
                    if !context.once.contains(row) {
                        context.once.push(row.clone());
                    }
                }
            }
        }
        Ok(context)
    }

    fn load_hold(&mut self, run: &str, task: &str, epoch: i64) -> StoreResult<Option<HoldDetail>> {
        let state = &*self.state;
        let position = (run.to_owned(), task.to_owned(), epoch);
        Ok(state.holds.get(&position).map(|hold| HoldDetail {
            hold: hold.clone(),
            reservations: state.reservations_of(run, task, epoch),
            limits: state
                .limit_reservations(run, task)
                .into_iter()
                .filter(|row| row.epoch == epoch)
                .collect(),
            resolutions: state
                .resolutions
                .values()
                .filter(|row| row.run == run && row.task == task && row.epoch == epoch)
                .cloned()
                .collect(),
        }))
    }

    fn load_holds(
        &mut self,
        after: Option<&(String, String, i64)>,
        limit: u32,
    ) -> StoreResult<Vec<HoldRow>> {
        let state = &*self.state;
        state.deployment()?;
        Ok(state
            .holds
            .iter()
            .filter(|(position, row)| {
                row.state == HoldState::Open && after.is_none_or(|after| *position > after)
            })
            .take(limit as usize)
            .map(|(_, row)| row.clone())
            .collect())
    }

    fn load_run_page(
        &mut self,
        run: &str,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<RunPage> {
        let state = &*self.state;
        Ok(RunPage {
            now_ms: state.now_ms,
            deployment: state.deployment()?,
            run: state.runs.get(run).cloned(),
            tasks: state
                .invocations
                .range((run.to_owned(), String::new())..)
                .take_while(|((r, _), _)| r == run)
                .filter(|((_, task), _)| after.is_none_or(|after| task.as_str() > after))
                .take(limit as usize)
                .map(|(_, row)| (row.clone(), state.current_attempt(row)))
                .collect(),
        })
    }

    fn load_propagation(&mut self, limit: u32) -> StoreResult<Option<PropagationPage>> {
        let state = &*self.state;
        state.deployment()?;
        let Some(row) = state.propagation.values().next().cloned() else {
            return Ok(None);
        };
        let mut remaining = state.successors(&row.run, &row.task);
        remaining.retain(|task| row.after.as_ref().is_none_or(|after| task > after));
        let more = remaining.len() > limit as usize;
        remaining.truncate(limit as usize);
        Ok(Some(PropagationPage {
            dependents: state.waiting_dependents(&row.run, &row.task, &remaining)?,
            next: remaining.last().filter(|_| more).cloned(),
            row,
            moved: false,
        }))
    }

    fn load_waiting(
        &mut self,
        after: Option<&InvocationId>,
        limit: u32,
    ) -> StoreResult<WaitingPage> {
        let state = &*self.state;
        state.deployment()?;
        let start = after.map(key);
        let mut rows: Vec<&InvocationRow> = state
            .invocations
            .iter()
            .filter(|(position, _)| start.as_ref().is_none_or(|start| *position > start))
            .map(|(_, row)| row)
            .filter(|row| {
                row.state == InvocationState::Waiting
                    && state.runs.get(&row.id.run).is_some_and(|run| run.sealed)
            })
            .take(limit as usize + 1)
            .collect();
        let more = rows.len() > limit as usize;
        rows.truncate(limit as usize);
        Ok(WaitingPage {
            next: rows.last().filter(|_| more).map(|row| row.id.clone()),
            dependents: rows
                .into_iter()
                .map(|row| state.dependent(row, None))
                .collect::<StoreResult<_>>()?,
        })
    }

    fn load_attempt_by_commit(&mut self, commit: &str) -> StoreResult<Option<AttemptRow>> {
        let state = &*self.state;
        state.deployment()?;
        Ok(state
            .commits
            .get(commit)
            .and_then(|attempt| state.attempts.get(attempt))
            .cloned())
    }

    fn load_checkpoint(
        &mut self,
        run: &str,
        task: &str,
        epoch: Option<i64>,
    ) -> StoreResult<Option<CheckpointRow>> {
        let key = |epoch| (run.to_owned(), task.to_owned(), epoch);
        Ok(match epoch {
            Some(epoch) => self.state.checkpoints.get(&key(epoch)),
            None => self
                .state
                .checkpoints
                .range(key(0)..=key(i64::MAX))
                .next_back()
                .map(|(_, row)| row),
        }
        .cloned())
    }

    fn load_asset_records(
        &mut self,
        commit: &str,
    ) -> StoreResult<(Vec<MaterializationRow>, Vec<CheckResultRow>)> {
        let state = &*self.state;
        Ok((
            state
                .materializations
                .values()
                .filter(|m| m.commit == commit)
                .cloned()
                .collect(),
            state
                .check_results
                .values()
                .filter(|c| c.commit == commit)
                .cloned()
                .collect(),
        ))
    }

    fn load_output_schemas(
        &mut self,
        commit: &str,
    ) -> StoreResult<Vec<(OutputSchemaRow, ObservedSchemaRow)>> {
        let state = &*self.state;
        state
            .output_schemas
            .range((commit.to_owned(), String::new())..)
            .take_while(|((c, _), _)| c == commit)
            .map(|(_, row)| {
                let schema = state.observed_schemas.get(&row.schema).ok_or_else(|| {
                    StoreError::Corrupt("an output schema names no observed schema".into())
                })?;
                Ok((row.clone(), schema.clone()))
            })
            .collect()
    }

    fn load_outputs(&mut self, commit: &str) -> StoreResult<Vec<OutputRow>> {
        Ok(self
            .state
            .outputs
            .range((commit.to_owned(), String::new())..)
            .take_while(|((c, _), _)| c == commit)
            .map(|(_, row)| row.clone())
            .collect())
    }

    fn load_inputs(&mut self, commits: &[String]) -> StoreResult<InputContext> {
        let state = &*self.state;
        let of = |commit: &String| (commit.clone(), String::new())..;
        let mut context = InputContext::default();
        let mut commits: Vec<&String> = commits.iter().collect();
        commits.sort();
        commits.dedup();
        for commit in commits {
            context.outputs.extend(
                state
                    .outputs
                    .range(of(commit))
                    .take_while(|((c, _), _)| c == commit)
                    .map(|(_, row)| row.head()),
            );
            context.unavailable.extend(
                state
                    .unavailable
                    .range(of(commit))
                    .take_while(|((c, _), _)| c == commit)
                    .map(|(_, row)| row.clone()),
            );
        }
        Ok(context)
    }

    fn load_unavailable(
        &mut self,
        after: Option<&(String, String)>,
        limit: u32,
    ) -> StoreResult<Vec<InputUnavailableRow>> {
        Ok(self
            .state
            .unavailable
            .iter()
            .filter(|(key, row)| {
                row.state == InputFaultState::Open && after.is_none_or(|after| *key > after)
            })
            .take(limit as usize)
            .map(|(_, row)| row.clone())
            .collect())
    }

    fn load_expiring(&mut self, limit: u32) -> StoreResult<Vec<(InvocationId, i64)>> {
        let mut running: Vec<_> = self
            .state
            .attempts
            .values()
            .filter(|attempt| attempt.state == AttemptState::Running)
            .map(|attempt| (attempt.lease_until_ms, attempt.invocation.clone()))
            .collect();
        running.sort();
        running.truncate(limit as usize);
        Ok(running.into_iter().map(|(lease, id)| (id, lease)).collect())
    }

    fn load_runs(&mut self, after: Option<&str>, limit: u32) -> StoreResult<Vec<RunRow>> {
        let state = &*self.state;
        state.deployment()?;
        Ok(state
            .runs
            .values()
            .filter(|row| after.is_none_or(|after| row.run.as_str() > after))
            .take(limit as usize)
            .cloned()
            .collect())
    }

    fn list_runs(&mut self, query: &RunQuery<'_>) -> StoreResult<Vec<ListedRun>> {
        let state = &*self.state;
        state.deployment()?;
        let run_state = |row: &RunRow| {
            if state.tombstones.contains_key(&row.run) {
                return RunState::Expiring;
            }
            let tasks: Vec<&InvocationRow> = state
                .invocations
                .range((row.run.clone(), String::new())..)
                .take_while(|((run, _), _)| *run == row.run)
                .map(|(_, invocation)| invocation)
                .collect();
            // A failed hook is not its run's failure.
            let has = |wanted: InvocationState| {
                tasks.iter().any(|i| i.state == wanted && !failed_hook(i))
            };
            let waits_for_bytes = |task: &str| {
                state
                    .unavailable
                    .values()
                    .any(|u| u.state == InputFaultState::Open && u.run == row.run && u.task == task)
            };
            let movable_ready = tasks
                .iter()
                .any(|i| i.state == InvocationState::Ready && !waits_for_bytes(&i.id.task));
            RunState::of(
                has,
                has(InvocationState::Ready) && !movable_ready,
                row.cancel_requested_at_ms.is_some(),
            )
        };
        let mut rows: Vec<ListedRun> = state
            .runs
            .values()
            .filter(|row| {
                query
                    .flow
                    .is_none_or(|flow| row.flow.as_deref() == Some(flow))
            })
            .filter(|row| match query.order {
                RunOrder::Key { after } => after.is_none_or(|after| row.run.as_str() > after),
                RunOrder::Newest { before } => {
                    before.is_none_or(|(at, run)| (row.created_at_ms, row.run.as_str()) < (at, run))
                }
            })
            .map(|row| ListedRun {
                state: run_state(row),
                run: row.clone(),
            })
            .filter(|listed| query.state.is_none_or(|state| listed.state == state))
            .collect();
        if let RunOrder::Newest { .. } = query.order {
            rows.sort_by(|a, b| {
                (b.run.created_at_ms, &b.run.run).cmp(&(a.run.created_at_ms, &a.run.run))
            });
        }
        rows.truncate(query.limit as usize);
        Ok(rows)
    }

    fn load_worker(&mut self, incarnation: &str) -> StoreResult<Option<WorkerRow>> {
        let state = &*self.state;
        state.deployment()?;
        Ok(state.workers.get(incarnation).cloned())
    }

    fn load_workers(&mut self, after: Option<&str>, limit: u32) -> StoreResult<Vec<WorkerRow>> {
        let state = &*self.state;
        state.deployment()?;
        Ok(state
            .workers
            .values()
            .filter(|row| after.is_none_or(|after| row.incarnation.as_str() > after))
            .take(limit as usize)
            .cloned()
            .collect())
    }

    fn load_open_workers(
        &mut self,
        logical_id: &str,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<WorkerRow>> {
        let state = &*self.state;
        state.deployment()?;
        Ok(state
            .workers
            .values()
            .filter(|row| row.logical_id == logical_id && row.exited_at_ms.is_none())
            .filter(|row| after.is_none_or(|after| row.incarnation.as_str() > after))
            .take(limit as usize)
            .cloned()
            .collect())
    }

    fn load_unreferenced_workers(
        &mut self,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<WorkerRow>> {
        let state = &*self.state;
        state.deployment()?;
        Ok(state
            .workers
            .values()
            .filter(|row| after.is_none_or(|after| row.incarnation.as_str() > after))
            .filter(|row| !state.referenced(&row.incarnation))
            .take(limit as usize)
            .cloned()
            .collect())
    }

    fn load_maintenance(&mut self) -> StoreResult<Vec<MaintenanceJobRow>> {
        let state = &*self.state;
        state.deployment()?;
        Ok(state.maintenance.values().cloned().collect())
    }

    fn load_capability(&mut self, revision: &str) -> StoreResult<Option<String>> {
        Ok(self.state.capabilities.get(revision).cloned())
    }

    fn load_policy(&mut self) -> StoreResult<Option<PolicyHead>> {
        let state = &*self.state;
        Ok(state
            .policies
            .values()
            .next_back()
            .map(|policy| PolicyHead {
                groups: state
                    .groups
                    .range((policy.generation, String::new())..)
                    .take_while(|((owner, _), _)| *owner == policy.generation)
                    .map(|(_, row)| row.clone())
                    .collect(),
                policy: policy.clone(),
            }))
    }

    fn load_domains(&mut self) -> StoreResult<Vec<DomainRow>> {
        Ok(self.state.domains.values().cloned().collect())
    }

    fn load_events(&mut self, limit: u32) -> StoreResult<Vec<EventRow>> {
        Ok(self
            .state
            .events
            .iter()
            .take(limit as usize)
            .cloned()
            .collect())
    }

    fn load_run_link(&mut self, run: &str) -> StoreResult<Option<RunLinkRow>> {
        Ok(self.state.run_links.get(run).cloned())
    }

    fn load_expansions(&mut self, run: &str) -> StoreResult<Vec<ExpansionRow>> {
        Ok(self
            .state
            .expansions
            .values()
            .filter(|row| row.run == run)
            .cloned()
            .collect())
    }

    fn load_binding(&mut self, run: &str, task: &str) -> StoreResult<Option<BindingRow>> {
        Ok(self
            .state
            .bindings
            .get(&(run.to_owned(), task.to_owned()))
            .cloned())
    }

    fn load_plan(&mut self, revision: &str) -> StoreResult<Option<Vec<u8>>> {
        Ok(self.state.plans.get(revision).cloned())
    }

    fn load_run_summary(&mut self, run: &str) -> StoreResult<Option<RunSummary>> {
        let Some(row) = self.state.runs.get(run) else {
            return Ok(None);
        };
        let mut states = BTreeMap::new();
        let mut failed_hooks = 0;
        let from = (run.to_owned(), String::new());
        for ((_, _), invocation) in self
            .state
            .invocations
            .range(from..)
            .take_while(|((owner, _), _)| owner == run)
        {
            *states.entry(invocation.state).or_insert(0) += 1;
            failed_hooks += i64::from(failed_hook(invocation));
        }
        Ok(Some(RunSummary {
            run: row.clone(),
            states: states.into_iter().collect(),
            failed_hooks,
        }))
    }

    fn load_project(&mut self) -> StoreResult<ProjectState> {
        let state = &*self.state;
        Ok(ProjectState {
            head: state
                .project_revisions
                .values()
                .next_back()
                .map(|row| ProjectRevisionRow {
                    document: String::new(),
                    ..row.clone()
                }),
            flows: state.flows.values().cloned().collect(),
            resources: state.resources.values().cloned().collect(),
        })
    }

    fn load_project_revision(
        &mut self,
        plan_digest: &str,
    ) -> StoreResult<Option<ProjectRevisionRow>> {
        Ok(self
            .state
            .project_revisions
            .values()
            .find(|row| row.plan_digest == plan_digest)
            .cloned())
    }

    fn load_flow(&mut self, name: &str) -> StoreResult<Option<FlowRow>> {
        Ok(self.state.flows.get(name).cloned())
    }

    fn load_resource(
        &mut self,
        kind: ResourceKind,
        name: &str,
    ) -> StoreResult<Option<ResourceRow>> {
        Ok(self.state.resources.get(&(kind, name.to_owned())).cloned())
    }

    fn load_flow_usage(&mut self, flow: &str) -> StoreResult<FlowUsage> {
        let state = &*self.state;
        let runs: BTreeSet<&str> = state
            .runs
            .values()
            .filter(|run| run.flow.as_deref() == Some(flow))
            .map(|run| run.run.as_str())
            .collect();
        Ok(FlowUsage {
            unfinished_runs: state
                .runs
                .values()
                .filter(|run| runs.contains(run.run.as_str()))
                .filter(|run| {
                    !run.sealed
                        || state
                            .invocations
                            .range((run.run.clone(), String::new())..)
                            .take_while(|((owner, _), _)| *owner == run.run)
                            .any(|(_, invocation)| !invocation.state.is_terminal())
                })
                .count() as i64,
            open_holds: state
                .holds
                .values()
                .filter(|hold| hold.state == HoldState::Open && runs.contains(hold.run.as_str()))
                .count() as i64,
            once_admissions: state
                .once
                .values()
                .filter(|once| {
                    once.state == OnceState::Admitted && runs.contains(once.run.as_str())
                })
                .count() as i64,
            gate_waiting: state.gate_waiting(flow),
        })
    }

    fn load_run_admission(
        &mut self,
        flow: &str,
        run: Option<&RunRow>,
        _wait: bool,
    ) -> StoreResult<Option<RunAdmission>> {
        let state = &*self.state;
        let started = |name: &str| {
            state
                .attempt_epochs
                .range((name.to_owned(), String::new(), i64::MIN)..)
                .next()
                .is_some_and(|((owner, _, _), _)| owner == name)
        };
        let active = |row: &RunRow| {
            (!row.sealed && row.cancel_requested_at_ms.is_none())
                || state
                    .invocations
                    .range((row.run.clone(), String::new())..)
                    .take_while(|((owner, _), _)| *owner == row.run)
                    .any(|(_, invocation)| !invocation.state.is_terminal())
        };
        let ahead = state
            .runs
            .values()
            .filter(|row| row.flow.as_deref() == Some(flow))
            .filter(|row| match run {
                None => true,
                Some(of) => {
                    row.run != of.run
                        && ((row.created_at_ms, &row.run) < (of.created_at_ms, &of.run)
                            || started(&row.run))
                }
            })
            .filter(|row| active(row))
            .count() as i64;
        Ok(Some(RunAdmission {
            ahead,
            started: run.is_some_and(|of| started(&of.run)),
        }))
    }

    fn load_tombstone(&mut self, run: &str) -> StoreResult<Option<RunTombstoneRow>> {
        Ok(self.state.tombstones.get(run).cloned())
    }

    fn load_history_runs_pin(
        &mut self,
        _batch: &str,
    ) -> StoreResult<Option<crate::history::HistoryRunsPin>> {
        // The memory store has no history exporter.
        Ok(None)
    }

    fn load_tombstones(
        &mut self,
        after: Option<&str>,
        state: Option<TombstoneState>,
        limit: u32,
    ) -> StoreResult<Vec<RunTombstoneRow>> {
        Ok(self
            .state
            .tombstones
            .values()
            .filter(|row| after.is_none_or(|after| row.run.as_str() > after))
            .filter(|row| state.is_none_or(|state| row.state == state))
            .take(limit as usize)
            .cloned()
            .collect())
    }

    fn load_retention_facts(
        &mut self,
        after: Option<&str>,
        only: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<RetentionFacts>> {
        let state = &*self.state;
        let retained = |run: &str| !state.tombstones.contains_key(run);
        Ok(state
            .runs
            .values()
            .filter(|row| match only {
                Some(only) => row.run == only,
                None => after.is_none_or(|after| row.run.as_str() > after),
            })
            .filter(|row| retained(&row.run))
            .take(limit as usize)
            .map(|row| {
                let run = row.run.as_str();
                let mut states = BTreeMap::new();
                for ((_, _), invocation) in state
                    .invocations
                    .range((run.to_owned(), String::new())..)
                    .take_while(|((owner, _), _)| owner == run)
                    .filter(|(_, invocation)| !failed_hook(invocation))
                {
                    *states.entry(invocation.state).or_insert(0) += 1;
                }
                let events = state.events.iter().filter(|e| e.run == run);
                RetentionFacts {
                    run: row.clone(),
                    states: states.into_iter().collect(),
                    finished_at_ms: events.map(|e| e.at_ms).max().unwrap_or(row.created_at_ms),
                    open_holds: state
                        .holds
                        .values()
                        .filter(|h| h.run == run && h.state == HoldState::Open)
                        .count() as i64,
                    active_reservations: state
                        .reservations
                        .values()
                        .filter(|v| v.run == run && v.state != ReservationState::Released)
                        .count() as i64,
                    pin: state.pins.get(&(PinKind::Run, run.to_owned())).cloned(),
                    linked_runs: (state
                        .run_links
                        .values()
                        .filter(|l| l.parent == run && retained(&l.run))
                        .count()
                        + state
                            .bindings
                            .values()
                            .filter(|b| b.source_run == run && b.run != run && retained(&b.run))
                            .count()) as i64,
                    // The memory store has no history exporter: no run's
                    // manifest is archived.
                    archive_batch: None,
                    // Nor a lineage emitter: nothing is emitted.
                    lineage_emitted: false,
                    automation_evaluator: state
                        .automations
                        .values()
                        .any(|a| a.evaluation_run.as_deref() == Some(run)),
                    current_records: state.current_records(run),
                    pending_consumers: state.pending_consumers(run),
                    unconsumed: state.unconsumed_records(run),
                }
            })
            .collect())
    }

    fn load_newest_terminal(
        &mut self,
        flow: Option<&str>,
        revision: &str,
        limit: u32,
    ) -> StoreResult<Vec<String>> {
        let state = &*self.state;
        let mut found: Vec<&RunRow> = state
            .runs
            .values()
            .filter(|row| match flow {
                Some(flow) => row.flow.as_deref() == Some(flow),
                None => row.flow.is_none() && row.revision == revision,
            })
            .filter(|row| row.sealed && !state.tombstones.contains_key(&row.run))
            .filter(|row| {
                state
                    .invocations
                    .range((row.run.clone(), String::new())..)
                    .take_while(|((owner, _), _)| *owner == row.run)
                    .all(|(_, invocation)| invocation.state.is_terminal())
            })
            .collect();
        found.sort_by(|a, b| (b.created_at_ms, &b.run).cmp(&(a.created_at_ms, &a.run)));
        Ok(found
            .into_iter()
            .take(limit as usize)
            .map(|row| row.run.clone())
            .collect())
    }

    fn load_run_extent(&mut self, run: &str) -> StoreResult<Vec<(RunTable, i64)>> {
        let state = &*self.state;
        Ok(RunTable::ALL
            .iter()
            .map(|table| (*table, state.run_rows(run, *table) as i64))
            .filter(|(_, count)| *count > 0)
            .collect())
    }

    fn load_pin(&mut self, kind: PinKind, name: &str) -> StoreResult<Option<RetentionPinRow>> {
        Ok(self.state.pins.get(&(kind, name.to_owned())).cloned())
    }

    fn load_run_values(&mut self, run: &str) -> StoreResult<Vec<RunValue>> {
        let state = &*self.state;
        let mut found = Vec::new();
        for acceptance in state
            .acceptances
            .values()
            .filter(|a| a.invocation.run == run)
        {
            let Some(invocation) = state
                .invocations
                .get(&(run.to_owned(), acceptance.invocation.task.clone()))
            else {
                continue;
            };
            for (_, output) in state
                .outputs
                .range((acceptance.commit.clone(), String::new())..)
                .take_while(|((c, _), _)| *c == acceptance.commit)
            {
                let materialization = state
                    .materializations
                    .values()
                    .find(|m| m.commit == output.commit && m.slot == output.slot)
                    .map(|m| {
                        !state.materializations.values().any(|n| {
                            n.asset == m.asset
                                && n.partition == m.partition
                                && (n.accepted_at_ms, &n.commit) > (m.accepted_at_ms, &m.commit)
                        })
                    });
                let consumed =
                    materialization.is_some() && state.consumed(&output.commit, &output.slot);
                let unconsumed = state.materializations.values().any(|m| {
                    m.commit == output.commit && m.slot == output.slot && state.unconsumed(m)
                });
                found.push(RunValue {
                    task: acceptance.invocation.task.clone(),
                    epoch: acceptance.epoch,
                    accepted_at_ms: acceptance.accepted_at_ms,
                    writes: invocation.writes.clone(),
                    output: output.head(),
                    materialization,
                    consumed,
                    unconsumed,
                });
            }
        }
        found.sort_by(|a, b| (&a.task, &a.output.slot).cmp(&(&b.task, &b.output.slot)));
        Ok(found)
    }

    fn load_condemned(
        &mut self,
        store: &str,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<CondemnedRow>> {
        Ok(self
            .state
            .condemned
            .range((store.to_owned(), after.unwrap_or_default().to_owned())..)
            .take_while(|((s, _), _)| s == store)
            .filter(|((_, digest), _)| after.is_none_or(|after| digest.as_str() > after))
            .take(limit as usize)
            .map(|(_, row)| row.clone())
            .collect())
    }

    fn load_condemned_object(
        &mut self,
        store: &str,
        digest: &str,
    ) -> StoreResult<Option<CondemnedRow>> {
        Ok(self
            .state
            .condemned
            .get(&(store.to_owned(), digest.to_owned()))
            .cloned())
    }

    fn load_referenced(&mut self, store: &str, digests: &[String]) -> StoreResult<Vec<String>> {
        let state = &*self.state;
        let named = |digest: &String| {
            state.outputs.values().any(|o| {
                o.store.as_deref() == Some(store)
                    && &o.digest == digest
                    && o.expired_at_ms.is_none()
            }) || state
                .checkpoints
                .values()
                .any(|c| c.store.as_deref() == Some(store) && &c.digest == digest)
        };
        let found: BTreeSet<String> = digests.iter().filter(|d| named(d)).cloned().collect();
        Ok(found.into_iter().collect())
    }

    fn load_plan_candidates(
        &mut self,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<PlanCandidate>> {
        let state = &*self.state;
        Ok(state
            .plans
            .keys()
            .filter(|revision| after.is_none_or(|after| revision.as_str() > after))
            .filter(|revision| !state.runs.values().any(|r| &r.revision == *revision))
            .filter(|revision| !state.flows.values().any(|f| &f.revision == *revision))
            .filter(|revision| {
                !state
                    .automations
                    .values()
                    .any(|a| a.pinned_revision.as_ref() == Some(*revision))
            })
            .filter_map(|revision| {
                let newest = state
                    .tombstones
                    .values()
                    .filter(|t| &t.revision == revision)
                    .max_by(|a, b| (a.finished_at_ms, &a.run).cmp(&(b.finished_at_ms, &b.run)))?;
                Some(PlanCandidate {
                    revision: revision.clone(),
                    flow: newest.flow.clone(),
                    last_finished_at_ms: newest.finished_at_ms,
                })
            })
            .take(limit as usize)
            .collect())
    }

    fn load_flow_revisions(&mut self, flow: &str, limit: u32) -> StoreResult<Vec<String>> {
        let state = &*self.state;
        let mut newest: BTreeMap<String, i64> = BTreeMap::new();
        let uses = state
            .runs
            .values()
            .filter(|r| r.flow.as_deref() == Some(flow))
            .map(|r| (&r.revision, r.created_at_ms))
            .chain(
                state
                    .tombstones
                    .values()
                    .filter(|t| t.flow.as_deref() == Some(flow))
                    .map(|t| (&t.revision, t.created_at_ms)),
            );
        for (revision, at) in uses {
            let entry = newest.entry(revision.clone()).or_insert(at);
            *entry = (*entry).max(at);
        }
        let mut ordered: Vec<(i64, String)> = newest
            .into_iter()
            .map(|(revision, at)| (at, revision))
            .collect();
        ordered.sort_by(|a, b| b.cmp(a));
        Ok(ordered
            .into_iter()
            .take(limit as usize)
            .map(|(_, revision)| revision)
            .collect())
    }

    fn load_automation(&mut self, name: &str) -> StoreResult<Option<AutomationRow>> {
        Ok(self.state.automations.get(name).cloned())
    }

    fn load_due_automations(
        &mut self,
        kinds: &[AutomationKind],
        limit: u32,
    ) -> StoreResult<Vec<AutomationRow>> {
        let mut due: Vec<&AutomationRow> = self
            .state
            .automations
            .values()
            .filter(|a| {
                a.due_at_ms.is_some()
                    && a.state == AutomationState::Active
                    && kinds.contains(&a.kind)
            })
            .collect();
        due.sort_by(|a, b| (a.due_at_ms, &a.name).cmp(&(b.due_at_ms, &b.name)));
        Ok(due.into_iter().take(limit as usize).cloned().collect())
    }

    fn load_automations(
        &mut self,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<AutomationRow>> {
        Ok(self
            .state
            .automations
            .values()
            .filter(|a| after.is_none_or(|after| a.name.as_str() > after))
            .take(limit as usize)
            .cloned()
            .collect())
    }

    fn load_pending_requests(&mut self, limit: u32) -> StoreResult<Vec<AutomationRequestRow>> {
        let mut pending: Vec<&AutomationRequestRow> = self
            .state
            .requests
            .values()
            .filter(|q| q.state == RequestState::Pending)
            .collect();
        pending.sort_by(|a, b| {
            (a.not_before_ms, a.created_at_ms, &a.automation, &a.key).cmp(&(
                b.not_before_ms,
                b.created_at_ms,
                &b.automation,
                &b.key,
            ))
        });
        Ok(pending.into_iter().take(limit as usize).cloned().collect())
    }

    fn load_request(
        &mut self,
        automation: &str,
        key: &str,
    ) -> StoreResult<Option<AutomationRequestRow>> {
        Ok(self
            .state
            .requests
            .get(&(automation.to_owned(), key.to_owned()))
            .cloned())
    }

    fn load_open_requests(
        &mut self,
        automation: &str,
        limit: u32,
    ) -> StoreResult<Vec<AutomationRequestRow>> {
        Ok(self
            .state
            .requests
            .range((automation.to_owned(), String::new())..)
            .take_while(|((a, _), _)| a == automation)
            .map(|(_, q)| q)
            .filter(|q| q.outcome.is_none() && q.state != RequestState::Skipped)
            .take(limit as usize)
            .cloned()
            .collect())
    }

    fn load_requests(
        &mut self,
        automation: &str,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<AutomationRequestRow>> {
        Ok(self
            .state
            .requests
            .range((automation.to_owned(), String::new())..)
            .take_while(|((a, _), _)| a == automation)
            .map(|(_, q)| q)
            .filter(|q| after.is_none_or(|after| q.key.as_str() > after))
            .take(limit as usize)
            .cloned()
            .collect())
    }

    fn load_evaluations(
        &mut self,
        automation: &str,
        after: Option<i64>,
        limit: u32,
    ) -> StoreResult<Vec<AutomationEvaluationRow>> {
        let from = after.map_or(i64::MIN, |after| after.saturating_add(1));
        Ok(self
            .state
            .evaluations
            .range((automation.to_owned(), from)..)
            .take_while(|((a, _), _)| a == automation)
            .take(limit as usize)
            .map(|(_, row)| row.clone())
            .collect())
    }

    fn load_members(
        &mut self,
        automation: &str,
        after: Option<i64>,
        limit: u32,
    ) -> StoreResult<Vec<AutomationMemberRow>> {
        let from = after.map_or(i64::MIN, |after| after.saturating_add(1));
        Ok(self
            .state
            .members
            .range((automation.to_owned(), from)..)
            .take_while(|((a, _), _)| a == automation)
            .take(limit as usize)
            .map(|(_, row)| row.clone())
            .collect())
    }

    fn load_finished_runs(
        &mut self,
        flow: &str,
        automation: &str,
        created_from_ms: i64,
        outcomes: &[RunOutcome],
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<FinishedRun>> {
        let state = &*self.state;
        let mut out = Vec::new();
        for row in state.runs.values() {
            if out.len() >= limit as usize {
                break;
            }
            let eligible = row.flow.as_deref() == Some(flow)
                && row.sealed
                && row.created_at_ms >= created_from_ms
                && after.is_none_or(|after| row.run.as_str() > after)
                && !state.tombstones.contains_key(&row.run)
                && !state
                    .requests
                    .contains_key(&(automation.to_owned(), crate::automation::run_key(&row.run)));
            if !eligible {
                continue;
            }
            let mut states: BTreeMap<InvocationState, i64> = BTreeMap::new();
            for ((_, _), invocation) in state
                .invocations
                .range((row.run.clone(), String::new())..)
                .take_while(|((owner, _), _)| *owner == row.run)
                .filter(|(_, invocation)| !failed_hook(invocation))
            {
                *states.entry(invocation.state).or_insert(0) += 1;
            }
            let states: Vec<_> = states.into_iter().collect();
            let Some(outcome) = RunOutcome::of(true, row.cancel_requested_at_ms.is_some(), &states)
                .filter(|outcome| outcomes.contains(outcome))
            else {
                continue;
            };
            let finished_at_ms = state
                .events
                .iter()
                .filter(|e| e.run == row.run)
                .map(|e| e.at_ms)
                .max()
                .unwrap_or(row.created_at_ms);
            out.push(FinishedRun {
                run: row.clone(),
                outcome,
                finished_at_ms,
            });
        }
        Ok(out)
    }

    fn load_latest_materialization(
        &mut self,
        asset: &str,
    ) -> StoreResult<Option<MaterializationRow>> {
        let order = |m: &MaterializationRow| {
            (
                m.accepted_at_ms,
                m.commit.clone(),
                m.partition.clone().unwrap_or_default(),
            )
        };
        Ok(self
            .state
            .materializations
            .values()
            .filter(|m| m.asset == asset)
            .max_by_key(|m| order(m))
            .cloned())
    }

    // Partitions and ordering: `partitions_orders`.

    fn load_partition_domain(
        &mut self,
        name: &str,
    ) -> StoreResult<Option<crate::partitions::PartitionDomainRow>> {
        Ok(self.state.partitions_orders.domains.get(name).cloned())
    }

    fn load_partition_domains(
        &mut self,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<crate::partitions::PartitionDomainRow>> {
        Ok(self
            .state
            .partitions_orders
            .domains
            .values()
            .filter(|row| after.is_none_or(|after| row.name.as_str() > after))
            .take(limit as usize)
            .cloned()
            .collect())
    }

    fn load_partition_domain_revision(
        &mut self,
        domain: &str,
        at_or_before: i64,
    ) -> StoreResult<Option<crate::partitions::DomainRevisionRow>> {
        Ok(self
            .state
            .partitions_orders
            .domain_revisions
            .range((domain.to_owned(), i64::MIN)..=(domain.to_owned(), at_or_before))
            .next_back()
            .map(|(_, row)| row.clone()))
    }

    fn load_partition_members(
        &mut self,
        domain: &str,
        revision: i64,
        after_ordinal: Option<i64>,
        limit: u32,
    ) -> StoreResult<Vec<crate::partitions::PartitionMemberRow>> {
        let mut rows: Vec<_> = self
            .state
            .partitions_orders
            .members
            .values()
            .filter(|row| {
                row.domain == domain
                    && row.member_at(revision)
                    && after_ordinal.is_none_or(|after| row.ordinal > after)
            })
            .cloned()
            .collect();
        rows.sort_by(|a, b| (a.ordinal, &a.key).cmp(&(b.ordinal, &b.key)));
        rows.truncate(limit as usize);
        Ok(rows)
    }

    fn load_partition_member(
        &mut self,
        domain: &str,
        key: &str,
    ) -> StoreResult<Option<crate::partitions::PartitionMemberRow>> {
        Ok(self
            .state
            .partitions_orders
            .members
            .range(
                (domain.to_owned(), key.to_owned(), i64::MIN)
                    ..=(domain.to_owned(), key.to_owned(), i64::MAX),
            )
            .next_back()
            .map(|(_, row)| row.clone()))
    }

    fn load_partition_member_at(
        &mut self,
        domain: &str,
        key: &str,
        revision: i64,
    ) -> StoreResult<Option<crate::partitions::PartitionMemberRow>> {
        Ok(self
            .state
            .partitions_orders
            .members
            .range(
                (domain.to_owned(), key.to_owned(), i64::MIN)
                    ..=(domain.to_owned(), key.to_owned(), i64::MAX),
            )
            .rev()
            .map(|(_, row)| row)
            .find(|row| row.member_at(revision))
            .cloned())
    }

    fn load_partition_members_last(
        &mut self,
        domain: &str,
        revision: i64,
        limit: u32,
    ) -> StoreResult<Vec<crate::partitions::PartitionMemberRow>> {
        let mut rows: Vec<_> = self
            .state
            .partitions_orders
            .members
            .values()
            .filter(|row| row.domain == domain && row.member_at(revision))
            .cloned()
            .collect();
        rows.sort_by(|a, b| (a.ordinal, &a.key).cmp(&(b.ordinal, &b.key)));
        let keep = rows.len().saturating_sub(limit as usize);
        Ok(rows.split_off(keep))
    }

    fn load_partition_member_revision(&mut self, domain: &str) -> StoreResult<Option<i64>> {
        Ok(self
            .state
            .partitions_orders
            .members
            .values()
            .filter(|row| row.domain == domain)
            .map(|row| row.retired_revision.unwrap_or(row.added_revision))
            .max())
    }

    fn load_partition_max_ordinal(&mut self, domain: &str) -> StoreResult<Option<i64>> {
        Ok(self
            .state
            .partitions_orders
            .members
            .values()
            .filter(|row| row.domain == domain)
            .map(|row| row.ordinal)
            .max())
    }

    fn load_asset_partition(
        &mut self,
        asset: &str,
    ) -> StoreResult<Option<crate::partitions::AssetPartitionRow>> {
        Ok(self
            .state
            .partitions_orders
            .asset_partitions
            .get(asset)
            .cloned())
    }

    fn load_asset_partitions(
        &mut self,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<crate::partitions::AssetPartitionRow>> {
        Ok(self
            .state
            .partitions_orders
            .asset_partitions
            .values()
            .filter(|row| after.is_none_or(|after| row.asset.as_str() > after))
            .take(limit as usize)
            .cloned()
            .collect())
    }

    fn load_run_partitions(
        &mut self,
        run: &str,
    ) -> StoreResult<Vec<crate::partitions::RunPartitionRow>> {
        Ok(self
            .state
            .partitions_orders
            .run_partitions
            .values()
            .filter(|row| row.run == run)
            .cloned()
            .collect())
    }

    fn load_open_run_partitions(
        &mut self,
        domain: &str,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<crate::partitions::RunPartitionRow>> {
        let state = &*self.state;
        Ok(state
            .partitions_orders
            .run_partitions
            .values()
            .filter(|row| {
                row.domain == domain
                    && after.is_none_or(|after| row.run.as_str() > after)
                    && state.unfinished(&row.run)
            })
            .take(limit as usize)
            .cloned()
            .collect())
    }

    fn load_asset_inputs(
        &mut self,
        run: &str,
        task: Option<&str>,
    ) -> StoreResult<Vec<crate::partitions::AssetInputRow>> {
        Ok(self
            .state
            .partitions_orders
            .asset_inputs
            .values()
            .filter(|row| row.run == run && task.is_none_or(|task| row.task == task))
            .cloned()
            .collect())
    }

    fn load_slice_records(
        &mut self,
        asset: &str,
        keys: &[String],
    ) -> StoreResult<Vec<MaterializationRow>> {
        let newest = self.state.newest_records(Some(asset));
        let keys: BTreeSet<&String> = keys.iter().collect();
        Ok(keys
            .into_iter()
            .filter_map(|key| newest.get(&(asset.to_owned(), key.clone())))
            .map(|row| (*row).clone())
            .collect())
    }

    fn load_slice_range(
        &mut self,
        asset: &str,
        from_order: i64,
        to_order: i64,
        after: Option<(i64, &str)>,
        limit: u32,
    ) -> StoreResult<Vec<MaterializationRow>> {
        let mut rows: Vec<MaterializationRow> = self
            .state
            .newest_records(Some(asset))
            .into_values()
            .filter(|row| {
                let key = row.partition.as_deref().unwrap_or("");
                (from_order..to_order).contains(&row.order_key)
                    && after.is_none_or(|after| (row.order_key, key) > after)
            })
            .cloned()
            .collect();
        rows.sort_by(|a, b| (a.order_key, &a.partition).cmp(&(b.order_key, &b.partition)));
        rows.truncate(limit as usize);
        Ok(rows)
    }

    fn load_unrequested_materializations(
        &mut self,
        automation: &str,
        asset: &str,
        from_ms: i64,
        limit: u32,
    ) -> StoreResult<Vec<MaterializationRow>> {
        let state = &*self.state;
        let mut rows: Vec<MaterializationRow> = state
            .materializations
            .values()
            .filter(|row| {
                row.asset == asset
                    && row.accepted_at_ms >= from_ms
                    && !state.requests.contains_key(&(
                        automation.to_owned(),
                        crate::partitions::record_key(&row.commit, row.partition.as_deref()),
                    ))
            })
            .cloned()
            .collect();
        rows.sort_by(|a, b| {
            (a.accepted_at_ms, &a.commit, &a.partition).cmp(&(
                b.accepted_at_ms,
                &b.commit,
                &b.partition,
            ))
        });
        rows.truncate(limit as usize);
        Ok(rows)
    }

    fn load_slice_mismatches(&mut self, limit: u32) -> StoreResult<Vec<String>> {
        let state = &*self.state;
        let found: BTreeSet<String> = state
            .materializations
            .values()
            .filter(|row| {
                row.partition.is_some()
                    != state
                        .partitions_orders
                        .asset_partitions
                        .contains_key(&row.asset)
            })
            .map(|row| row.asset.clone())
            .collect();
        Ok(found.into_iter().take(limit as usize).collect())
    }

    fn load_evaluation_export(
        &mut self,
        automation: &str,
    ) -> StoreResult<Option<crate::partitions::EvaluationExport>> {
        let state = &*self.state;
        Ok(state
            .automations
            .get(automation)
            .map(|row| crate::partitions::EvaluationExport {
                evaluation: row.evaluation,
                exported_evaluation: state
                    .partitions_orders
                    .exported
                    .get(automation)
                    .copied()
                    .unwrap_or(0),
            }))
    }

    fn load_evaluation_batch(
        &mut self,
        batch: &str,
    ) -> StoreResult<Option<crate::partitions::EvaluationBatchRow>> {
        Ok(self
            .state
            .partitions_orders
            .evaluation_batches
            .get(batch)
            .cloned())
    }

    fn load_open_evaluation_batches(
        &mut self,
        limit: u32,
    ) -> StoreResult<Vec<crate::partitions::EvaluationBatchRow>> {
        Ok(self
            .state
            .partitions_orders
            .evaluation_batches
            .values()
            .filter(|row| row.manifest_sha256.is_none())
            .take(limit as usize)
            .cloned()
            .collect())
    }

    fn load_gate(
        &mut self,
        query: &crate::orders::GateQuery,
    ) -> StoreResult<crate::orders::GateContext> {
        let state = &*self.state;
        Ok(crate::orders::GateContext {
            streams: query
                .streams
                .iter()
                .map(|leaf| state.stream_standing(leaf))
                .collect(),
            assets: query
                .assets
                .iter()
                .map(|leaf| state.asset_standing(leaf))
                .collect(),
        })
    }

    fn load_order_stream(
        &mut self,
        stream: &str,
    ) -> StoreResult<Option<crate::orders::OrderStreamRow>> {
        Ok(self.state.partitions_orders.streams.get(stream).cloned())
    }

    fn load_order_streams(
        &mut self,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<crate::orders::OrderStreamRow>> {
        Ok(self
            .state
            .partitions_orders
            .streams
            .values()
            .filter(|row| after.is_none_or(|after| row.stream.as_str() > after))
            .take(limit as usize)
            .cloned()
            .collect())
    }

    fn load_order_stream_names(
        &mut self,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<String>> {
        let o = &self.state.partitions_orders;
        let names: BTreeSet<&String> = o
            .units
            .keys()
            .map(|(stream, _)| stream)
            .chain(o.marks.keys().map(|(stream, ..)| stream))
            .filter(|stream| after.is_none_or(|after| stream.as_str() > after))
            .collect();
        Ok(names.into_iter().take(limit as usize).cloned().collect())
    }

    fn load_order_units(
        &mut self,
        stream: &str,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<crate::orders::OrderUnitRow>> {
        Ok(self
            .state
            .partitions_orders
            .units
            .range((stream.to_owned(), after.unwrap_or("").to_owned())..)
            .take_while(|((owner, _), _)| owner == stream)
            .filter(|((_, position), _)| after.is_none_or(|after| position.as_str() > after))
            .take(limit as usize)
            .map(|(_, row)| row.clone())
            .collect())
    }

    fn load_order_latest(
        &mut self,
        stream: &str,
    ) -> StoreResult<Option<crate::orders::OrderUnitRow>> {
        Ok(self
            .state
            .partitions_orders
            .units
            .range((stream.to_owned(), String::new())..)
            .take_while(|((owner, _), _)| owner == stream)
            .filter(|(_, row)| !row.facts.is_empty())
            .last()
            .map(|(_, row)| row.clone()))
    }

    fn load_order_occupants(
        &mut self,
        stream: &str,
        after: Option<(&str, &str, &str)>,
        limit: u32,
    ) -> StoreResult<Vec<crate::orders::OrderOccupant>> {
        let after = after.unwrap_or(("", "", ""));
        let mut out: Vec<crate::orders::OrderOccupant> = self
            .state
            .partitions_orders
            .order_members
            .values()
            .filter(|member| {
                member.stream == stream
                    && (
                        member.position.as_str(),
                        member.run.as_str(),
                        member.task.as_str(),
                    ) > after
            })
            .filter_map(|member| {
                let row = self
                    .state
                    .invocations
                    .get(&(member.run.clone(), member.task.clone()))?;
                (!row.state.is_terminal()).then(|| crate::orders::OrderOccupant {
                    member: member.clone(),
                    state: row.state,
                    epoch: row.epoch,
                    not_before_ms: row.not_before_ms,
                    gate: row.gate.clone(),
                })
            })
            .collect();
        out.sort_by(|a, b| {
            (&a.member.position, &a.member.run, &a.member.task).cmp(&(
                &b.member.position,
                &b.member.run,
                &b.member.task,
            ))
        });
        out.truncate(limit as usize);
        Ok(out)
    }

    fn lock_order_unit(
        &mut self,
        stream: &str,
        position: &str,
    ) -> StoreResult<Option<crate::orders::OrderUnitRow>> {
        Ok(self
            .state
            .partitions_orders
            .units
            .get(&(stream.to_owned(), position.to_owned()))
            .cloned())
    }

    fn load_order_marks(&mut self, stream: &str) -> StoreResult<Vec<crate::orders::OrderMarkRow>> {
        let mut rows: Vec<_> = self
            .state
            .partitions_orders
            .marks
            .iter()
            .filter(|((owner, ..), _)| owner == stream)
            .map(|(key, row)| (row.at_ms, key.clone(), row.clone()))
            .collect();
        rows.sort_by(|a, b| (a.0, &a.1).cmp(&(b.0, &b.1)));
        Ok(rows.into_iter().map(|(_, _, row)| row).collect())
    }

    fn load_order_members(
        &mut self,
        run: &str,
        task: Option<&str>,
    ) -> StoreResult<Vec<crate::orders::OrderMemberRow>> {
        Ok(self
            .state
            .partitions_orders
            .order_members
            .values()
            .filter(|row| row.run == run && task.is_none_or(|task| row.task == task))
            .cloned()
            .collect())
    }

    fn load_order_decisions(
        &mut self,
        run: &str,
        task: Option<&str>,
    ) -> StoreResult<Vec<crate::orders::OrderDecisionRow>> {
        Ok(self
            .state
            .partitions_orders
            .decisions
            .values()
            .filter(|row| row.run == run && task.is_none_or(|task| row.task == task))
            .cloned()
            .collect())
    }

    fn load_source(
        &mut self,
        name: &str,
        _lock: bool,
    ) -> StoreResult<Option<crate::sources::SourceRow>> {
        Ok(self.state.sources.rows.get(name).cloned())
    }

    fn load_sources(
        &mut self,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<crate::sources::SourceRow>> {
        Ok(self.state.sources.page(after, limit))
    }

    fn load_source_polls(
        &mut self,
        source: &str,
        before: Option<i64>,
        limit: u32,
    ) -> StoreResult<Vec<crate::sources::SourcePollRow>> {
        Ok(self.state.sources.polls_of(source, before, limit))
    }

    fn load_source_poll(
        &mut self,
        commit: &str,
    ) -> StoreResult<Option<crate::sources::SourcePollRow>> {
        Ok(self.state.sources.by_commit(commit))
    }

    fn load_observed_schema(&mut self, digest: &str) -> StoreResult<Option<ObservedSchemaRow>> {
        Ok(self.state.observed_schemas.get(digest).cloned())
    }

    fn load_limits(&mut self) -> StoreResult<Vec<crate::limits::LimitRow>> {
        Ok(self.state.limits.rows.values().cloned().collect())
    }

    fn load_limit(&mut self, name: &str) -> StoreResult<Option<crate::limits::LimitRow>> {
        Ok(self.state.limits.rows.get(name).cloned())
    }

    fn lock_consumer(&mut self, _name: &str, _wait: bool) -> StoreResult<bool> {
        Ok(true)
    }

    fn load_consumer(&mut self, name: &str) -> StoreResult<Option<crate::consumers::ConsumerRow>> {
        Ok(self.state.consumers.rows.get(name).cloned())
    }

    fn load_consumers(
        &mut self,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<crate::consumers::ConsumerRow>> {
        Ok(self
            .state
            .consumers
            .rows
            .values()
            .filter(|row| after.is_none_or(|after| row.name.as_str() > after))
            .take(limit as usize)
            .cloned()
            .collect())
    }

    fn load_pending(
        &mut self,
        consumer: &str,
        limit: u32,
    ) -> StoreResult<Vec<crate::consumers::Pending>> {
        Ok(self.state.pending_of(consumer, limit))
    }

    fn load_applications(
        &mut self,
        consumer: &str,
        generation: i64,
        owner: Option<(&str, &str)>,
        limit: u32,
    ) -> StoreResult<Vec<crate::consumers::ApplicationRow>> {
        let mut rows = self.state.applications_of(consumer, generation, owner);
        rows.truncate(limit as usize);
        Ok(rows)
    }

    fn load_owned_applications(
        &mut self,
        run: &str,
        task: Option<&str>,
    ) -> StoreResult<Vec<crate::consumers::ApplicationRow>> {
        Ok(self.state.owned_applications(run, task))
    }

    fn load_consumer_holders(
        &mut self,
        consumer: &str,
        generation: i64,
        run: &str,
        task: &str,
        most: u32,
    ) -> StoreResult<Vec<crate::consumers::ApplicationRow>> {
        let mut rows = self.state.consumer_holders(consumer, generation, run, task);
        rows.truncate(most as usize);
        Ok(rows)
    }

    fn load_consumer_counts(
        &mut self,
        consumer: &str,
    ) -> StoreResult<crate::consumers::ConsumerCounts> {
        Ok(self.state.consumer_counts(consumer))
    }

    fn load_limit_slots(
        &mut self,
        names: &[String],
        run: &str,
        task: &str,
        _wait: bool,
    ) -> StoreResult<crate::limits::LimitSlots> {
        Ok(self.state.limit_slots(names, run, task))
    }

    fn load_limit_reservations(
        &mut self,
        run: &str,
        task: &str,
    ) -> StoreResult<Vec<crate::limits::LimitReservationRow>> {
        Ok(self.state.limit_reservations(run, task))
    }

    fn load_limit_holders(
        &mut self,
        limit: &str,
        most: u32,
    ) -> StoreResult<Vec<crate::limits::LimitReservationRow>> {
        Ok(self.state.limit_holders(limit, most))
    }

    fn load_limit_waiters(
        &mut self,
        limit: &str,
        most: u32,
    ) -> StoreResult<Vec<crate::limits::LimitWaiter>> {
        let mut rows = self.state.limit_waiters(limit);
        rows.truncate(most as usize);
        Ok(rows)
    }

    fn load_limit_usage(&mut self, limit: &str) -> StoreResult<crate::limits::LimitUsage> {
        Ok(self.state.limit_usage(limit))
    }

    fn load_limit_throttles(
        &mut self,
        run: &str,
        task: &str,
        epoch: i64,
    ) -> StoreResult<crate::limits::LimitThrottles> {
        Ok(self.state.limit_throttles(run, task, epoch))
    }

    fn load_run_throttles(&mut self, run: &str) -> StoreResult<Vec<crate::limits::TaskThrottles>> {
        let mut out: Vec<crate::limits::TaskThrottles> = Vec::new();
        // Ascending by `(run, task, epoch)`: a task's last row is its latest.
        for row in self.state.limits.throttles.values() {
            if row.run != run {
                continue;
            }
            match out.last_mut() {
                Some(found) if found.last.task == row.task => {
                    found.used += 1;
                    found.last = row.clone();
                }
                _ => out.push(crate::limits::TaskThrottles {
                    used: 1,
                    last: row.clone(),
                }),
            }
        }
        Ok(out)
    }

    fn load_limit_waits(
        &mut self,
        run: &str,
        task: &str,
    ) -> StoreResult<Vec<crate::limits::LimitWaiterRow>> {
        Ok(self
            .state
            .limits
            .waiters
            .values()
            .filter(|row| row.run == run && row.task == task)
            .cloned()
            .collect())
    }

    fn apply(&mut self, mutations: Vec<Mutation>) -> StoreResult<()> {
        if self.intent != Intent::Write {
            return conflict("apply in a read transaction");
        }
        self.writing();
        let state = &mut *self.state;
        for mutation in mutations {
            match mutation {
                Mutation::SetDeployment {
                    expect_incarnation,
                    incarnation,
                    active,
                } => match &mut state.deployment {
                    Some(row) if row.incarnation == expect_incarnation => {
                        row.incarnation = incarnation;
                        row.active = active;
                    }
                    _ => return conflict("deployment incarnation changed"),
                },
                Mutation::InsertIncarnation { incarnation, at_ms } => {
                    if state
                        .incarnations
                        .iter()
                        .any(|(known, _)| known == &incarnation)
                    {
                        return conflict("incarnation exists");
                    }
                    state.incarnations.push((incarnation, at_ms));
                }
                Mutation::InsertPlan { revision, document } => match state.plans.get(&revision) {
                    Some(stored) if stored == &document => {}
                    Some(_) => return conflict("plan revision holds another document"),
                    None => {
                        state.plans.insert(revision, document);
                    }
                },
                Mutation::InsertRun(row) => {
                    if state.runs.contains_key(&row.run) {
                        return conflict("run exists");
                    }
                    state.runs.insert(row.run.clone(), row);
                }
                Mutation::SealRun { run } => match state.runs.get_mut(&run) {
                    Some(row) if !row.sealed => row.sealed = true,
                    _ => return conflict("run missing or sealed"),
                },
                Mutation::RequestRunCancel { run, at_ms } => match state.runs.get_mut(&run) {
                    Some(row) if row.cancel_requested_at_ms.is_none() => {
                        row.cancel_requested_at_ms = Some(at_ms);
                    }
                    _ => return conflict("run missing or already cancelled"),
                },
                Mutation::InsertInvocation(row) => {
                    state
                        .predecessor_counts
                        .insert(key(&row.id), PredecessorCounts::default());
                    if row.state == InvocationState::Running {
                        state.running.insert_key(key(&row.id));
                    }
                    if state.invocations.insert(key(&row.id), row).is_some() {
                        return conflict("invocation exists");
                    }
                }
                Mutation::InsertEdge(row) => {
                    let position = (
                        row.run.clone(),
                        row.task.clone(),
                        row.predecessor.clone(),
                        row.binding,
                    );
                    if row.binding == 0 {
                        state.successor_index.insert(
                            (row.run.clone(), row.predecessor.clone(), row.task.clone()),
                            (),
                        );
                        if row.seen == PredecessorOutcome::Pending {
                            state.pending_edges.insert_key((
                                row.run.clone(),
                                row.task.clone(),
                                row.predecessor.clone(),
                            ));
                        }
                    }
                    if state.edges.insert(position, row).is_some() {
                        return conflict("edge exists");
                    }
                }
                Mutation::CountPredecessors {
                    run,
                    task,
                    expect,
                    counts,
                    seen,
                } => {
                    let position = (run, task);
                    if !state.invocations.contains_key(&position) {
                        return conflict("counts of a missing invocation");
                    }
                    match state.predecessor_counts.get_mut(&position) {
                        Some(stored) if *stored == expect => *stored = counts,
                        _ => return conflict("predecessor counts changed"),
                    }
                    let (run, task) = position;
                    for (predecessor, outcome) in seen {
                        match state.edges.get_mut(&(
                            run.clone(),
                            task.clone(),
                            predecessor.clone(),
                            0,
                        )) {
                            Some(edge) => edge.seen = outcome,
                            None => return conflict("counted edge missing"),
                        }
                        let pending = (run.clone(), task.clone(), predecessor);
                        if outcome == PredecessorOutcome::Pending {
                            state.pending_edges.insert_key(pending);
                        } else {
                            state.pending_edges.remove(&pending);
                        }
                    }
                }
                Mutation::InsertWorker(row) => {
                    if state.workers.insert(row.incarnation.clone(), row).is_some() {
                        return conflict("worker exists");
                    }
                }
                Mutation::InsertCapability(row) => match state.capabilities.get(&row.revision) {
                    Some(stored) if stored == &row.document => {}
                    Some(_) => return conflict("capability revision holds another document"),
                    None => {
                        state.capabilities.insert(row.revision, row.document);
                    }
                },
                Mutation::SetWorkerCapability {
                    incarnation,
                    expect_revision,
                    revision,
                } => match state.workers.get_mut(&incarnation) {
                    Some(row) if row.capability_revision == expect_revision => {
                        row.capability_revision = revision;
                    }
                    _ => return conflict("worker missing or capability changed"),
                },
                Mutation::InsertPolicy(row) => {
                    if state.policies.insert(row.generation, row).is_some() {
                        return conflict("policy generation exists");
                    }
                }
                Mutation::InsertTaskGroup(row) => {
                    let position = (row.policy, row.name.clone());
                    if state.groups.insert(position, row).is_some() {
                        return conflict("task group exists");
                    }
                }
                Mutation::PutDomain {
                    expect_generation,
                    row,
                } => match (expect_generation, state.domains.get(&row.name)) {
                    (None, None) => {
                        state.domains.insert(row.name.clone(), row);
                    }
                    (Some(expected), Some(stored)) if stored.generation == expected => {
                        state.domains.insert(row.name.clone(), row);
                    }
                    _ => return conflict("domain generation changed"),
                },
                Mutation::InsertDomainGeneration(row) => {
                    let position = (row.name.clone(), row.generation);
                    if state.domain_history.insert(position, row).is_some() {
                        return conflict("domain generation exists");
                    }
                }
                Mutation::DrainWorker { incarnation, at_ms } => {
                    match state.workers.get_mut(&incarnation) {
                        Some(row) if row.drain_requested_at_ms.is_none() => {
                            row.drain_requested_at_ms = Some(at_ms);
                        }
                        _ => return conflict("worker missing or already draining"),
                    }
                }
                Mutation::ExitWorker { incarnation, at_ms } => {
                    if let Some(row) = state.workers.get_mut(&incarnation)
                        && row.exited_at_ms.is_none()
                    {
                        row.exited_at_ms = Some(at_ms);
                    }
                }
                Mutation::TouchWorker { incarnation, at_ms } => {
                    if let Some(row) = state.workers.get_mut(&incarnation) {
                        row.last_seen_at_ms = row.last_seen_at_ms.max(at_ms);
                    }
                }
                Mutation::DeleteWorker { incarnation } => {
                    // The schema's delete guard, as both SQL renderings have it.
                    if state.referenced(&incarnation) {
                        return conflict("worker: referenced delete rejected");
                    }
                    if state.workers.remove(&incarnation).is_none() {
                        return conflict("worker missing");
                    }
                }
                Mutation::UpdateMaintenanceJob { expect_epoch, row } => {
                    match state.maintenance.get_mut(&(row.kind, row.scope.clone())) {
                        Some(stored) if stored.epoch == expect_epoch => *stored = row,
                        _ => return conflict("maintenance job changed"),
                    }
                }
                Mutation::UpdateInvocation {
                    id,
                    expect_state,
                    expect_epoch,
                    set,
                } => match state.invocations.get_mut(&key(&id)) {
                    Some(row)
                        if row.id == id
                            && row.state == expect_state
                            && row.epoch == expect_epoch =>
                    {
                        match (row.state, set.state) {
                            (InvocationState::Running, InvocationState::Running) => {}
                            (InvocationState::Running, _) => {
                                state.running.remove(&key(&id));
                            }
                            (_, InvocationState::Running) => {
                                state.running.insert_key(key(&id));
                            }
                            _ => {}
                        }
                        row.state = set.state;
                        row.epoch = set.epoch;
                        row.retries_used = set.retries_used;
                        row.not_before_ms = set.not_before_ms;
                        row.failure = set.failure;
                        row.cancel_requested = set.cancel_requested;
                    }
                    _ => return conflict(format!("invocation {} changed", id.task)),
                },
                Mutation::InsertAttempt(row) => {
                    let position = (
                        row.invocation.run.clone(),
                        row.invocation.task.clone(),
                        row.epoch,
                    );
                    if state.attempt_epochs.contains_key(&position)
                        || state.attempts.contains_key(&row.id)
                    {
                        return conflict("attempt exists");
                    }
                    state.attempt_epochs.insert(position, row.id.clone());
                    state.attempts.insert(row.id.clone(), row);
                }
                Mutation::UpdateAttempt {
                    attempt,
                    expect_state,
                    set,
                } => {
                    if let Some(commit) = &set.commit
                        && state
                            .commits
                            .get(commit)
                            .is_some_and(|owner| owner != &attempt)
                    {
                        return conflict("commit id belongs to another attempt");
                    }
                    match state.attempts.get_mut(&attempt) {
                        Some(row) if row.state == expect_state => {
                            if let Some(commit) = &set.commit {
                                state.commits.insert(commit.clone(), attempt);
                            }
                            row.state = set.state;
                            row.lease_until_ms = set.lease_until_ms;
                            row.ended_at_ms = set.ended_at_ms;
                            row.commit = set.commit;
                            row.status = set.status;
                            row.outcome = set.outcome;
                            row.failure_class = set.failure_class;
                            row.report = set.report;
                        }
                        _ => return conflict("attempt changed"),
                    }
                }
                Mutation::InsertAcceptance(row) => {
                    let invocation = key(&row.invocation);
                    if state.accepted.contains_key(&invocation)
                        || state.acceptances.contains_key(&row.commit)
                    {
                        return conflict("invocation already has an accepted outcome");
                    }
                    state.accepted.insert(invocation, row.commit.clone());
                    state.acceptances.insert(row.commit.clone(), row);
                }
                Mutation::InsertOutput(row) => {
                    // The schema's own checks.
                    let external = row.representation == Representation::External;
                    if row.size < 0
                        || external != row.store.is_some()
                        || (external && !row.bytes.is_empty())
                        || (row.expired_at_ms.is_some() && !row.bytes.is_empty())
                        || (row.expired_at_ms.is_none()
                            && !external
                            && row.bytes.len() as i64 != row.size)
                    {
                        return conflict("output representation");
                    }
                    let position = (row.commit.clone(), row.slot.clone());
                    if state.outputs.insert(position, row).is_some() {
                        return conflict("output exists");
                    }
                }
                Mutation::InsertMaterialization(row) => {
                    let empty = row.slot.is_empty() && row.size == 0;
                    if row.epoch <= 0
                        || row.size < 0
                        || (row.coverage == crate::partitions::Coverage::Empty && !empty)
                    {
                        return conflict("materialization");
                    }
                    let position = (
                        row.commit.clone(),
                        row.asset.clone(),
                        row.partition.clone().unwrap_or_default(),
                    );
                    if state.materializations.insert(position, row).is_some() {
                        return conflict("materialization exists");
                    }
                }
                Mutation::InsertCheckResult(row) => {
                    let position = (
                        row.commit.clone(),
                        row.check.clone(),
                        row.partition.clone().unwrap_or_default(),
                    );
                    if state.check_results.insert(position, row).is_some() {
                        return conflict("check result exists");
                    }
                }
                Mutation::InsertObservedSchema(row) => {
                    match state.observed_schemas.get(&row.digest) {
                        Some(stored) if stored == &row => {}
                        Some(_) => return conflict("observed schema digest holds another schema"),
                        None if !["arrow/1", "npy/1", "reported/1"]
                            .contains(&row.format.as_str()) =>
                        {
                            return conflict("observed schema format");
                        }
                        None => {
                            state.observed_schemas.insert(row.digest.clone(), row);
                        }
                    }
                }
                Mutation::InsertOutputSchema(row) => {
                    if row.rows.is_some_and(|rows| rows < 0) {
                        return conflict("output schema");
                    }
                    let position = (row.commit.clone(), row.slot.clone());
                    if state.output_schemas.insert(position, row).is_some() {
                        return conflict("output schema exists");
                    }
                }
                Mutation::InsertCheckpoint(row) => {
                    // The schema's own checks.
                    let external = row.representation == Representation::External;
                    if row.epoch <= 0
                        || row.size < 0
                        || row.delay_ms <= 0
                        || external != row.store.is_some()
                        || (external && !row.bytes.is_empty())
                    {
                        return conflict("checkpoint representation");
                    }
                    if state
                        .checkpoints
                        .values()
                        .any(|known| known.commit == row.commit)
                    {
                        return conflict("checkpoint commit exists");
                    }
                    let position = (row.run.clone(), row.task.clone(), row.epoch);
                    if state.checkpoints.insert(position, row).is_some() {
                        return conflict("checkpoint exists");
                    }
                }
                Mutation::PutInputUnavailable(row) => {
                    if row.epoch <= 0
                        || row.reports <= 0
                        || (row.fault == InputFault::Expired) != row.policy_generation.is_some()
                    {
                        return conflict("unavailability record");
                    }
                    state
                        .unavailable
                        .insert((row.commit.clone(), row.slot.clone()), row);
                }
                Mutation::InsertEvent(row) => {
                    let position = (row.run.clone(), row.task.clone(), row.epoch, row.kind);
                    if !state.event_keys.insert_key(position) {
                        return conflict("event exists");
                    }
                    state.events.push(row);
                }
                Mutation::PutPropagation(row) => {
                    state
                        .propagation
                        .insert((row.run.clone(), row.task.clone()), row);
                }
                Mutation::DeletePropagation { run, task } => {
                    state.propagation.remove(&(run, task));
                }
                Mutation::PutScopeGeneration {
                    kind,
                    name,
                    generation,
                } => {
                    state.generations.insert((kind, name), generation);
                }
                Mutation::InsertReservation(row) => {
                    let position = (
                        row.run.clone(),
                        row.task.clone(),
                        row.epoch,
                        row.scope.clone(),
                    );
                    if state.reservations.insert(position, row).is_some() {
                        return conflict("reservation exists");
                    }
                }
                Mutation::SetReservations {
                    run,
                    task,
                    epoch,
                    state: next,
                } => {
                    for row in state.reservations.values_mut().filter(|row| {
                        row.run == run
                            && row.task == task
                            && row.epoch == epoch
                            && row.state != ReservationState::Released
                    }) {
                        row.state = next;
                    }
                }
                Mutation::PutOnce(row) => {
                    let position = (row.scope.name.clone(), row.scope.slice.clone());
                    state.once.insert(position, row);
                }
                Mutation::InsertHold(row) => {
                    let position = (row.run.clone(), row.task.clone(), row.epoch);
                    if state.holds.insert(position, row).is_some() {
                        return conflict("hold exists");
                    }
                }
                Mutation::CloseHold { run, task, epoch } => {
                    match state.holds.get_mut(&(run, task, epoch)) {
                        Some(row) if row.state == HoldState::Open => row.state = HoldState::Closed,
                        _ => return conflict("hold missing or closed"),
                    }
                }
                Mutation::InsertResolution(row) => {
                    let position = (row.run.clone(), row.task.clone(), row.epoch, row.action);
                    if state.resolutions.insert(position, row).is_some() {
                        return conflict("resolution exists");
                    }
                }
                Mutation::InsertRunLink(row) => {
                    if !state.runs.contains_key(&row.run)
                        || state.run_links.insert(row.run.clone(), row).is_some()
                    {
                        return conflict("run link exists or run missing");
                    }
                }
                Mutation::InsertExpansion(row) => {
                    let position = (row.run.clone(), row.producer.clone());
                    let Some(run) = state.runs.get_mut(&row.run) else {
                        return conflict("expansion exists or run missing");
                    };
                    run.tasks += row.children;
                    if row.children < 0 || state.expansions.insert(position, row).is_some() {
                        return conflict("expansion exists or run missing");
                    }
                }
                Mutation::InsertBinding(row) => {
                    let position = (row.run.clone(), row.task.clone());
                    if state.bindings.insert(position, row).is_some() {
                        return conflict("binding exists");
                    }
                }
                Mutation::InsertTombstone(row) => {
                    if state.tombstones.contains_key(&row.run) {
                        return conflict("tombstone exists");
                    }
                    state.tombstones.insert(row.run.clone(), row);
                }
                Mutation::SetTombstoneRemoved { run, at_ms } => {
                    match state.tombstones.get_mut(&run) {
                        Some(row) if row.state == TombstoneState::Expiring => {
                            row.state = TombstoneState::Removed;
                            row.removed_at_ms = Some(at_ms);
                        }
                        _ => return conflict("tombstone missing or removed"),
                    }
                }
                Mutation::DeleteRunRows { run, table, limit } => {
                    state.delete_run_rows(&run, table, limit as usize)?;
                }
                Mutation::PutPin(row) => {
                    state.pins.insert((row.kind, row.name.clone()), row);
                }
                Mutation::DeletePin { kind, name } => {
                    state.pins.remove(&(kind, name));
                }
                Mutation::ExpireOutput {
                    commit,
                    slot,
                    at_ms,
                } => match state.outputs.get_mut(&(commit, slot)) {
                    Some(row) if row.expired_at_ms.is_none() => {
                        row.expired_at_ms = Some(at_ms);
                        row.bytes.clear();
                    }
                    _ => return conflict("output missing or already expired"),
                },
                Mutation::RestoreOutput {
                    commit,
                    slot,
                    bytes,
                } => match state.outputs.get_mut(&(commit, slot)) {
                    Some(row) if row.expired_at_ms.is_some() => {
                        // The schema's own checks.
                        let inline = row.representation == Representation::Inline;
                        if (inline && bytes.len() as i64 != row.size)
                            || (!inline && !bytes.is_empty())
                        {
                            return conflict("output representation");
                        }
                        row.expired_at_ms = None;
                        row.bytes = bytes;
                    }
                    _ => return conflict("output missing or not expired"),
                },
                Mutation::PutCondemned(row) => {
                    let key = (row.store.clone(), row.digest.clone());
                    match state.condemned.get_mut(&key) {
                        Some(known) => {
                            known.state = row.state;
                            known.changed_at_ms = row.changed_at_ms;
                        }
                        None => {
                            state.condemned.insert(key, row);
                        }
                    }
                }
                Mutation::DeleteCondemned { store, digest } => {
                    state.condemned.remove(&(store, digest));
                }
                Mutation::InsertAutomation(row) => {
                    State::check_automation(&row)?;
                    if state.automations.contains_key(&row.name) {
                        return conflict("automation exists");
                    }
                    state.automations.insert(row.name.clone(), row);
                }
                Mutation::UpdateAutomation {
                    expect_revision,
                    expect_evaluation,
                    row,
                } => {
                    State::check_automation(&row)?;
                    if state
                        .partitions_orders
                        .exported
                        .get(&row.name)
                        .copied()
                        .unwrap_or(0)
                        > row.evaluation
                    {
                        return conflict("automation: check rejected");
                    }
                    match state.automations.get_mut(&row.name) {
                        Some(stored)
                            if stored.revision == expect_revision
                                && stored.evaluation == expect_evaluation
                                && stored.kind == row.kind =>
                        {
                            if stored.flow != row.flow
                                || stored.pinned_revision != row.pinned_revision
                            {
                                return conflict("automation: immutable column update rejected");
                            }
                            *stored = row;
                        }
                        _ => return conflict("automation missing or changed"),
                    }
                }
                Mutation::DeleteAutomation { name } => {
                    // The schema's guard.
                    let recorded = state.requests.keys().any(|(a, _)| *a == name)
                        || state.evaluations.keys().any(|(a, _)| *a == name)
                        || state.members.keys().any(|(a, _)| *a == name);
                    if state.automation_live(&name) || recorded {
                        return conflict("automation: referenced delete rejected");
                    }
                    state.automations.remove(&name);
                    state.partitions_orders.exported.remove(&name);
                }
                Mutation::InsertRequest(row) => {
                    state.check_request(&row)?;
                    let position = (row.automation.clone(), row.key.clone());
                    if state.requests.contains_key(&position) {
                        return conflict("request exists");
                    }
                    state.requests.insert(position, row);
                }
                Mutation::UpdateRequest {
                    automation,
                    key,
                    expect_state,
                    set,
                } => {
                    let position = (automation, key);
                    let mut row = match state.requests.get(&position) {
                        Some(stored) if stored.state == expect_state => stored.clone(),
                        _ => return conflict("request missing or changed"),
                    };
                    row.apply(set);
                    state.check_request(&row)?;
                    state.requests.insert(position, row);
                }
                Mutation::DeleteRequest { automation, key } => {
                    let position = (automation, key);
                    if let Some(row) = state.requests.get(&position) {
                        let run_exists = row
                            .run
                            .as_ref()
                            .is_some_and(|run| state.runs.contains_key(run));
                        if row.state == RequestState::Pending || run_exists {
                            return conflict("automation_request: referenced delete rejected");
                        }
                        state.requests.remove(&position);
                    }
                }
                Mutation::InsertEvaluation(row) => {
                    if row.evaluation <= 0 || row.requests < 0 {
                        return conflict("automation_evaluation: check rejected");
                    }
                    let position = (row.automation.clone(), row.evaluation);
                    if state.evaluations.contains_key(&position) {
                        return conflict("evaluation exists");
                    }
                    state.evaluations.insert(position, row);
                }
                Mutation::DeleteEvaluation {
                    automation,
                    evaluation,
                } => {
                    let current = state
                        .automations
                        .get(&automation)
                        .is_some_and(|a| a.evaluation == evaluation && !a.state.ended());
                    let position = (automation, evaluation);
                    if state.evaluations.contains_key(&position) {
                        if current {
                            return conflict("automation_evaluation: referenced delete rejected");
                        }
                        state.evaluations.remove(&position);
                    }
                }
                Mutation::InsertMember(row) => {
                    if row.ordinal < 0 || !(1..=64).contains(&row.key.len()) {
                        return conflict("automation_member: check rejected");
                    }
                    let position = (row.automation.clone(), row.ordinal);
                    let key_taken = state
                        .members
                        .values()
                        .any(|m| m.automation == row.automation && m.key == row.key);
                    if key_taken || state.members.contains_key(&position) {
                        return conflict("member exists");
                    }
                    state.members.insert(position, row);
                }
                Mutation::Partitions(mutation) => state.apply_partition(mutation)?,
                Mutation::Orders(mutation) => state.apply_order(mutation)?,
                Mutation::Limits(mutation) => state.apply_limit(mutation)?,
                Mutation::Capture(mutation) => state.sources.apply(mutation)?,
                Mutation::Consumers(mutation) => state.apply_consumer(mutation)?,
                Mutation::DeleteMembers { automation, limit } => {
                    let doomed: Vec<_> = state
                        .members
                        .range((automation.clone(), i64::MIN)..)
                        .take_while(|((a, _), _)| *a == automation)
                        .take(limit as usize)
                        .map(|(position, _)| position.clone())
                        .collect();
                    if !doomed.is_empty() && state.automation_live(&automation) {
                        return conflict("automation_member: referenced delete rejected");
                    }
                    for position in doomed {
                        state.members.remove(&position);
                    }
                }
                Mutation::DeletePlan { revision } => {
                    // The schema's guard.
                    if state.runs.values().any(|r| r.revision == revision)
                        || state.flows.values().any(|f| f.revision == revision)
                        || state
                            .automations
                            .values()
                            .any(|a| a.pinned_revision.as_ref() == Some(&revision))
                    {
                        return conflict("plan: delete rejected");
                    }
                    if state.plans.remove(&revision).is_none() {
                        return conflict("plan missing");
                    }
                }
                Mutation::InsertProjectRevision(row) => {
                    if state
                        .project_revisions
                        .values()
                        .any(|stored| stored.plan_digest == row.plan_digest)
                        || state
                            .project_revisions
                            .insert(row.generation, row)
                            .is_some()
                    {
                        return conflict("project revision exists");
                    }
                }
                Mutation::PutFlow {
                    expect_generation,
                    row,
                } => match (expect_generation, state.flows.get_mut(&row.name)) {
                    (None, None) => {
                        state.flows.insert(row.name.clone(), row);
                    }
                    (Some(expected), Some(stored)) if stored.changed_generation == expected => {
                        *stored = row;
                    }
                    _ => return conflict("flow changed"),
                },
                Mutation::PutResource {
                    expect_generation,
                    row,
                } => {
                    let position = (row.kind, row.name.clone());
                    match (expect_generation, state.resources.get_mut(&position)) {
                        (None, None) => {
                            state.resources.insert(position, row);
                        }
                        (Some(expected), Some(stored)) if stored.changed_generation == expected => {
                            *stored = row;
                        }
                        _ => return conflict("resource changed"),
                    }
                }
            }
        }
        Ok(())
    }

    fn commit(mut self) -> StoreResult<CommitOutcome> {
        if self.backup.take().is_some() {
            self.state.keep();
        }
        Ok(CommitOutcome::Committed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn worker(incarnation: &str) -> Mutation {
        Mutation::InsertWorker(WorkerRow {
            incarnation: incarnation.into(),
            deployment_incarnation: "d".into(),
            logical_id: "w".into(),
            host: "h".into(),
            registered_at_ms: 0,
            capability_revision: "c".into(),
            drain_requested_at_ms: None,
            last_seen_at_ms: 0,
            named: false,
            exited_at_ms: None,
        })
    }

    fn workers(store: &MemoryStore) -> usize {
        store.lock().workers.len()
    }

    #[test]
    fn a_transaction_is_all_or_nothing_and_reads_its_own_writes() {
        let mut store = MemoryStore::initialize("deployment");
        let mut tx = store.begin(Intent::Write).unwrap();
        tx.apply(vec![worker("a")]).unwrap();
        let selector = ClaimSelector {
            worker_incarnation: "a".into(),
            queues: vec![],
            only: None,
            after: None,
            due_by_ms: None,
        };
        assert!(tx.load_claim_context(&selector).unwrap().is_none());
        // A failed mutation poisons the transaction; dropping it undoes all of it.
        assert!(matches!(
            tx.apply(vec![worker("b"), worker("a")]),
            Err(StoreError::Conflict(_))
        ));
        drop(tx);
        assert_eq!(workers(&store), 0);

        let mut tx = store.begin(Intent::Write).unwrap();
        tx.apply(vec![worker("a")]).unwrap();
        assert_eq!(tx.commit().unwrap(), CommitOutcome::Committed);
        assert_eq!(workers(&store), 1);
        let fork = store.fork();
        let mut tx = store.begin(Intent::Read).unwrap();
        assert!(matches!(
            tx.apply(vec![worker("c")]),
            Err(StoreError::Conflict(_))
        ));
        drop(tx);
        assert_eq!((workers(&store), workers(&fork)), (1, 1));
    }

    #[test]
    fn any_other_format_marker_is_refused_by_name() {
        let mut store = MemoryStore::initialize("deployment");
        store.set_format(106);
        let error = store
            .begin(Intent::Read)
            .unwrap()
            .load_deployment()
            .unwrap_err();
        assert!(matches!(&error, StoreError::Format { found } if found == "execution format 106"));
        assert_eq!(
            error.to_string(),
            format!(
                "unsupported store format: found execution format 106, this build reads only execution format {FORMAT}"
            )
        );
        store.set_format(FORMAT);
        assert!(store.begin(Intent::Read).unwrap().load_deployment().is_ok());
    }
}
