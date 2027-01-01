//! Backend-independent test controls over any [`Store`].
//!
//! [`Controlled`] wraps a store and, without help from the backend, lets a
//! test move or stop the clock every command sees, make a commit report
//! [`CommitOutcome::Unknown`] with or without having taken effect, and lose
//! propagation rows. The conformance suite in `flow-engine` uses only this
//! wrapper and a way to open stores, so the same cases run on every backend.

use crate::rows::*;
use crate::tx::*;
use flow_model::native_task::{Fence, InvocationId};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

/// Called before each output read ([`Tx::load_outputs`]).
type OutputReadHook = Arc<dyn Fn() + Send + Sync>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitFault {
    /// The commit takes effect but the caller is told `Unknown`.
    AcknowledgementLost,
    /// The transaction rolls back and the caller is told `Unknown`.
    CommitLost,
}

/// Shared by every handle of one test deployment.
#[derive(Clone)]
pub struct Controls {
    clock_offset_ms: Arc<AtomicI64>,
    /// `i64::MIN` while the clock runs; otherwise the frozen instant every
    /// command sees, before `clock_offset_ms`.
    frozen_at_ms: Arc<AtomicI64>,
    /// 0 none, 1 acknowledgement lost, 2 commit lost; consumed by the next write commit.
    commit_fault: Arc<AtomicU8>,
    lose_propagation: Arc<AtomicBool>,
    /// The next admission-anchor read that does not wait finds the anchor
    /// taken by another transaction; consumed by that read.
    admission_busy: Arc<AtomicBool>,
    /// Expiring-lease reads begun so far: an ordering hook for recovery.
    expiry_scans: Arc<AtomicU64>,
    /// Named-limit loads so far, of every kind.
    limit_reads: Arc<AtomicU64>,
    on_output_read: Arc<Mutex<Option<OutputReadHook>>>,
    /// Dependant edges returned by readiness loads so far.
    dependent_edge_reads: Arc<AtomicU64>,
    /// Every durable write commit of any handle, in commit order.
    durable: Arc<Mutex<Vec<DurableCommit>>>,
}

/// One durable write commit: a write transaction committed on its own, or
/// a commit group ([`Store::group`]) with every transaction it kept. The
/// counts are of the mutations those transactions applied.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DurableCommit {
    /// Write transactions made durable by this commit.
    pub transactions: u32,
    /// Attempts inserted: claims.
    pub claims: u32,
    /// Attempts given an outcome under a commit id: completions.
    pub outcomes: u32,
}

impl DurableCommit {
    fn add(&mut self, other: Self) {
        self.transactions += other.transactions;
        self.claims += other.claims;
        self.outcomes += other.outcomes;
    }
}

impl Default for Controls {
    fn default() -> Self {
        Self {
            clock_offset_ms: Arc::default(),
            frozen_at_ms: Arc::new(AtomicI64::new(i64::MIN)),
            commit_fault: Arc::default(),
            lose_propagation: Arc::default(),
            admission_busy: Arc::default(),
            expiry_scans: Arc::default(),
            limit_reads: Arc::default(),
            on_output_read: Arc::default(),
            dependent_edge_reads: Arc::default(),
            durable: Arc::default(),
        }
    }
}

impl Controls {
    /// Stop the clock: from now on every command sees `at_ms` plus later
    /// [`Controls::advance`]s, however much real time passes. Pass a time
    /// a command just saw, so the clock does not jump.
    pub fn freeze_clock(&self, at_ms: i64) {
        self.clock_offset_ms.store(0, Ordering::SeqCst);
        self.frozen_at_ms.store(at_ms, Ordering::SeqCst);
    }

    /// The time a command sees when the backend read `now_ms`.
    fn now(&self, now_ms: i64) -> i64 {
        let offset = self.clock_offset_ms.load(Ordering::SeqCst);
        match self.frozen_at_ms.load(Ordering::SeqCst) {
            i64::MIN => now_ms + offset,
            frozen => frozen + offset,
        }
    }

    pub fn advance(&self, ms: i64) {
        self.clock_offset_ms.fetch_add(ms, Ordering::SeqCst);
    }

    pub fn fail_next_commit(&self, fault: CommitFault) {
        let code = match fault {
            CommitFault::AcknowledgementLost => 1,
            CommitFault::CommitLost => 2,
        };
        self.commit_fault.store(code, Ordering::SeqCst);
    }

    /// While set, propagation rows are silently not written.
    /// Make the next [`Tx::load_run_admission`] that does not wait report
    /// the flow's admission anchor as taken by another transaction.
    pub fn admission_busy_once(&self) {
        self.admission_busy.store(true, Ordering::SeqCst);
    }

    pub fn lose_propagation(&self, lose: bool) {
        self.lose_propagation.store(lose, Ordering::SeqCst);
    }

    /// How many expiring-lease reads any handle has begun. Recovery reads
    /// them before it settles anything, so once this has grown by two, a
    /// whole recovery step of that handle ran in between.
    pub fn expiry_scans(&self) -> u64 {
        self.expiry_scans.load(Ordering::SeqCst)
    }

    /// Call `hook` before every output read of any handle from now on: a
    /// test makes time pass while a worker reads its input values.
    pub fn on_output_read(&self, hook: impl Fn() + Send + Sync + 'static) {
        *self
            .on_output_read
            .lock()
            .unwrap_or_else(|poison| poison.into_inner()) = Some(Arc::new(hook));
    }

    /// How many named-limit loads (`Tx::load_limits` and every
    /// `Tx::load_limit_*`) any handle has made.
    pub fn limit_reads(&self) -> u64 {
        self.limit_reads.load(Ordering::SeqCst)
    }

    /// How many dependant edges (each with its predecessor's state) the
    /// readiness loads of any handle returned: completion contexts,
    /// propagation pages and waiting pages. It measures the readiness work
    /// of a run whatever the backend.
    pub fn dependent_edge_reads(&self) -> u64 {
        self.dependent_edge_reads.load(Ordering::SeqCst)
    }

    /// Every durable write commit any handle made so far, in order. A
    /// commit reported `Unknown` is recorded only when it took effect.
    pub fn durable_commits(&self) -> Vec<DurableCommit> {
        self.durable
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .clone()
    }

    fn record(&self, commit: DurableCommit) {
        self.durable
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .push(commit);
    }

    fn read_dependents(&self, dependents: &[Dependent]) {
        let edges: usize = dependents.iter().map(|d| d.edges.len()).sum();
        self.dependent_edge_reads
            .fetch_add(edges as u64, Ordering::SeqCst);
    }
}

pub struct Controlled<S> {
    pub inner: S,
    pub controls: Controls,
    /// What the open commit group kept so far; `None` outside a group.
    pub group: Option<Arc<Mutex<DurableCommit>>>,
}

impl<S> Controlled<S> {
    pub fn new(inner: S, controls: Controls) -> Self {
        Self {
            inner,
            controls,
            group: None,
        }
    }
}

impl<S: Store> Store for Controlled<S> {
    type Tx<'a>
        = ControlledTx<S::Tx<'a>>
    where
        S: 'a;

    fn begin(&mut self, intent: Intent) -> StoreResult<Self::Tx<'_>> {
        Ok(ControlledTx {
            inner: self.inner.begin(intent)?,
            controls: self.controls.clone(),
            wrote: false,
            kept: DurableCommit::default(),
            group: self.group.clone(),
        })
    }

    fn group(&mut self) -> StoreResult<bool> {
        let grouped = self.inner.group()?;
        if grouped && self.group.is_none() {
            self.group = Some(Arc::default());
        }
        Ok(grouped)
    }

    /// The injected commit fault applies to the group's commit, not to the
    /// savepoints of its transactions.
    fn commit_group(&mut self) -> StoreResult<CommitOutcome> {
        let Some(group) = self.group.take() else {
            return self.inner.commit_group();
        };
        let kept = *group.lock().unwrap_or_else(|poison| poison.into_inner());
        let fault = if kept.transactions > 0 {
            self.controls.commit_fault.swap(0, Ordering::SeqCst)
        } else {
            0
        };
        let outcome = match fault {
            1 => self.inner.commit_group().map(|_| CommitOutcome::Unknown),
            2 => {
                // Lost: the group is rolled back, as a process that stopped
                // before its commit; the handle goes on with its next group.
                self.inner.abandon_group()?;
                return Ok(CommitOutcome::Unknown);
            }
            _ => self.inner.commit_group(),
        }?;
        if kept.transactions > 0 && (fault == 1 || outcome == CommitOutcome::Committed) {
            self.controls.record(kept);
        }
        Ok(outcome)
    }

    fn abandon_group(&mut self) -> StoreResult<()> {
        self.group = None;
        self.inner.abandon_group()
    }
}

pub struct ControlledTx<T> {
    inner: T,
    controls: Controls,
    wrote: bool,
    /// What this transaction applied.
    kept: DurableCommit,
    /// The open commit group this transaction is part of.
    group: Option<Arc<Mutex<DurableCommit>>>,
}

impl<T> ControlledTx<T> {
    fn now(&self, now_ms: i64) -> i64 {
        self.controls.now(now_ms)
    }
}

impl<T: Tx> Tx for ControlledTx<T> {
    fn load_deployment(&mut self) -> StoreResult<(DeploymentRow, i64)> {
        let (row, now_ms) = self.inner.load_deployment()?;
        Ok((row, self.now(now_ms)))
    }

    fn lock_deployment(&mut self) -> StoreResult<(DeploymentRow, i64)> {
        let (row, now_ms) = self.inner.lock_deployment()?;
        Ok((row, self.now(now_ms)))
    }

    fn fresh_id(&mut self) -> StoreResult<String> {
        self.inner.fresh_id()
    }

    fn load_submit_context(&mut self, run: &str) -> StoreResult<SubmitContext> {
        let mut context = self.inner.load_submit_context(run)?;
        context.now_ms = self.now(context.now_ms);
        Ok(context)
    }

    fn load_claim_context(
        &mut self,
        selector: &ClaimSelector,
    ) -> StoreResult<Option<ClaimContext>> {
        // Discovery compares `not_before_ms` with the time this handle's
        // commands see, not the backend's own clock.
        let mut due = selector.clone();
        if due.only.is_none() && due.due_by_ms.is_none() {
            let (_, now_ms) = self.inner.load_deployment()?;
            due.due_by_ms = Some(self.now(now_ms));
        }
        let mut context = self.inner.load_claim_context(&due)?;
        if let Some(context) = &mut context {
            context.now_ms = self.now(context.now_ms);
        }
        Ok(context)
    }

    fn load_completion_context(
        &mut self,
        fence: &Fence,
        commit: Option<&str>,
        fanout: u32,
    ) -> StoreResult<CompletionContext> {
        let mut context = self.inner.load_completion_context(fence, commit, fanout)?;
        context.now_ms = self.now(context.now_ms);
        if let Dependents::Loaded(dependents) = &context.dependents {
            self.controls.read_dependents(dependents);
        }
        Ok(context)
    }

    fn load_settle_context(&mut self, id: &InvocationId) -> StoreResult<SettleContext> {
        let mut context = self.inner.load_settle_context(id)?;
        context.now_ms = self.now(context.now_ms);
        Ok(context)
    }

    fn load_scopes(&mut self, keys: &[ScopeKey], wait: bool) -> StoreResult<ScopeContext> {
        self.inner.load_scopes(keys, wait)
    }

    fn load_hold(&mut self, run: &str, task: &str, epoch: i64) -> StoreResult<Option<HoldDetail>> {
        self.inner.load_hold(run, task, epoch)
    }

    fn load_holds(
        &mut self,
        after: Option<&(String, String, i64)>,
        limit: u32,
    ) -> StoreResult<Vec<HoldRow>> {
        self.inner.load_holds(after, limit)
    }

    fn load_run_page(
        &mut self,
        run: &str,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<RunPage> {
        let mut page = self.inner.load_run_page(run, after, limit)?;
        page.now_ms = self.now(page.now_ms);
        Ok(page)
    }

    fn load_propagation(&mut self, limit: u32) -> StoreResult<Option<PropagationPage>> {
        let page = self.inner.load_propagation(limit)?;
        if let Some(page) = &page {
            self.controls.read_dependents(&page.dependents);
        }
        Ok(page)
    }

    fn load_waiting(
        &mut self,
        after: Option<&InvocationId>,
        limit: u32,
    ) -> StoreResult<WaitingPage> {
        let page = self.inner.load_waiting(after, limit)?;
        self.controls.read_dependents(&page.dependents);
        Ok(page)
    }

    fn load_attempt_by_commit(&mut self, commit: &str) -> StoreResult<Option<AttemptRow>> {
        self.inner.load_attempt_by_commit(commit)
    }

    fn load_checkpoint(
        &mut self,
        run: &str,
        task: &str,
        epoch: Option<i64>,
    ) -> StoreResult<Option<CheckpointRow>> {
        self.inner.load_checkpoint(run, task, epoch)
    }

    fn load_outputs(&mut self, commit: &str) -> StoreResult<Vec<OutputRow>> {
        let hook = self
            .controls
            .on_output_read
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .clone();
        if let Some(hook) = hook {
            hook();
        }
        self.inner.load_outputs(commit)
    }

    fn load_asset_records(
        &mut self,
        commit: &str,
    ) -> StoreResult<(Vec<MaterializationRow>, Vec<CheckResultRow>)> {
        self.inner.load_asset_records(commit)
    }

    fn load_output_schemas(
        &mut self,
        commit: &str,
    ) -> StoreResult<Vec<(OutputSchemaRow, ObservedSchemaRow)>> {
        self.inner.load_output_schemas(commit)
    }

    fn load_inputs(&mut self, commits: &[String]) -> StoreResult<InputContext> {
        self.inner.load_inputs(commits)
    }

    fn load_unavailable(
        &mut self,
        after: Option<&(String, String)>,
        limit: u32,
    ) -> StoreResult<Vec<InputUnavailableRow>> {
        self.inner.load_unavailable(after, limit)
    }

    fn load_expiring(&mut self, limit: u32) -> StoreResult<Vec<(InvocationId, i64)>> {
        self.controls.expiry_scans.fetch_add(1, Ordering::SeqCst);
        self.inner.load_expiring(limit)
    }

    fn load_runs(&mut self, after: Option<&str>, limit: u32) -> StoreResult<Vec<RunRow>> {
        self.inner.load_runs(after, limit)
    }

    fn list_runs(&mut self, query: &RunQuery<'_>) -> StoreResult<Vec<ListedRun>> {
        self.inner.list_runs(query)
    }

    fn load_worker(&mut self, incarnation: &str) -> StoreResult<Option<WorkerRow>> {
        self.inner.load_worker(incarnation)
    }

    fn load_workers(&mut self, after: Option<&str>, limit: u32) -> StoreResult<Vec<WorkerRow>> {
        self.inner.load_workers(after, limit)
    }

    fn load_open_workers(
        &mut self,
        logical_id: &str,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<WorkerRow>> {
        self.inner.load_open_workers(logical_id, after, limit)
    }

    fn load_unreferenced_workers(
        &mut self,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<WorkerRow>> {
        self.inner.load_unreferenced_workers(after, limit)
    }

    fn load_maintenance(&mut self) -> StoreResult<Vec<MaintenanceJobRow>> {
        self.inner.load_maintenance()
    }

    fn load_project(&mut self) -> StoreResult<ProjectState> {
        self.inner.load_project()
    }

    fn load_project_revision(
        &mut self,
        plan_digest: &str,
    ) -> StoreResult<Option<ProjectRevisionRow>> {
        self.inner.load_project_revision(plan_digest)
    }

    fn load_flow(&mut self, name: &str) -> StoreResult<Option<FlowRow>> {
        self.inner.load_flow(name)
    }

    fn load_resource(
        &mut self,
        kind: ResourceKind,
        name: &str,
    ) -> StoreResult<Option<ResourceRow>> {
        self.inner.load_resource(kind, name)
    }

    fn load_flow_usage(&mut self, flow: &str) -> StoreResult<FlowUsage> {
        self.inner.load_flow_usage(flow)
    }

    fn load_run_admission(
        &mut self,
        flow: &str,
        run: Option<&RunRow>,
        wait: bool,
    ) -> StoreResult<Option<RunAdmission>> {
        if !wait && self.controls.admission_busy.swap(false, Ordering::SeqCst) {
            return Ok(None);
        }
        self.inner.load_run_admission(flow, run, wait)
    }

    fn load_tombstone(&mut self, run: &str) -> StoreResult<Option<RunTombstoneRow>> {
        self.inner.load_tombstone(run)
    }

    fn load_history_runs_pin(
        &mut self,
        batch: &str,
    ) -> StoreResult<Option<crate::history::HistoryRunsPin>> {
        self.inner.load_history_runs_pin(batch)
    }

    fn load_tombstones(
        &mut self,
        after: Option<&str>,
        state: Option<TombstoneState>,
        limit: u32,
    ) -> StoreResult<Vec<RunTombstoneRow>> {
        self.inner.load_tombstones(after, state, limit)
    }

    fn load_retention_facts(
        &mut self,
        after: Option<&str>,
        only: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<RetentionFacts>> {
        self.inner.load_retention_facts(after, only, limit)
    }

    fn load_newest_terminal(
        &mut self,
        flow: Option<&str>,
        revision: &str,
        limit: u32,
    ) -> StoreResult<Vec<String>> {
        self.inner.load_newest_terminal(flow, revision, limit)
    }

    fn load_run_extent(&mut self, run: &str) -> StoreResult<Vec<(RunTable, i64)>> {
        self.inner.load_run_extent(run)
    }

    fn load_pin(&mut self, kind: PinKind, name: &str) -> StoreResult<Option<RetentionPinRow>> {
        self.inner.load_pin(kind, name)
    }

    fn load_run_values(&mut self, run: &str) -> StoreResult<Vec<RunValue>> {
        self.inner.load_run_values(run)
    }

    fn load_condemned(
        &mut self,
        store: &str,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<CondemnedRow>> {
        self.inner.load_condemned(store, after, limit)
    }

    fn load_condemned_object(
        &mut self,
        store: &str,
        digest: &str,
    ) -> StoreResult<Option<CondemnedRow>> {
        self.inner.load_condemned_object(store, digest)
    }

    fn load_referenced(&mut self, store: &str, digests: &[String]) -> StoreResult<Vec<String>> {
        self.inner.load_referenced(store, digests)
    }

    fn load_plan_candidates(
        &mut self,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<PlanCandidate>> {
        self.inner.load_plan_candidates(after, limit)
    }

    fn load_flow_revisions(&mut self, flow: &str, limit: u32) -> StoreResult<Vec<String>> {
        self.inner.load_flow_revisions(flow, limit)
    }

    fn load_automation(&mut self, name: &str) -> StoreResult<Option<AutomationRow>> {
        self.inner.load_automation(name)
    }

    fn load_due_automations(
        &mut self,
        kinds: &[AutomationKind],
        limit: u32,
    ) -> StoreResult<Vec<AutomationRow>> {
        self.inner.load_due_automations(kinds, limit)
    }

    fn load_automations(
        &mut self,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<AutomationRow>> {
        self.inner.load_automations(after, limit)
    }

    fn load_pending_requests(&mut self, limit: u32) -> StoreResult<Vec<AutomationRequestRow>> {
        self.inner.load_pending_requests(limit)
    }

    fn load_request(
        &mut self,
        automation: &str,
        key: &str,
    ) -> StoreResult<Option<AutomationRequestRow>> {
        self.inner.load_request(automation, key)
    }

    fn load_open_requests(
        &mut self,
        automation: &str,
        limit: u32,
    ) -> StoreResult<Vec<AutomationRequestRow>> {
        self.inner.load_open_requests(automation, limit)
    }

    fn load_requests(
        &mut self,
        automation: &str,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<AutomationRequestRow>> {
        self.inner.load_requests(automation, after, limit)
    }

    fn load_evaluations(
        &mut self,
        automation: &str,
        after: Option<i64>,
        limit: u32,
    ) -> StoreResult<Vec<AutomationEvaluationRow>> {
        self.inner.load_evaluations(automation, after, limit)
    }

    fn load_members(
        &mut self,
        automation: &str,
        after: Option<i64>,
        limit: u32,
    ) -> StoreResult<Vec<AutomationMemberRow>> {
        self.inner.load_members(automation, after, limit)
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
        self.inner
            .load_finished_runs(flow, automation, created_from_ms, outcomes, after, limit)
    }

    fn load_latest_materialization(
        &mut self,
        asset: &str,
    ) -> StoreResult<Option<MaterializationRow>> {
        self.inner.load_latest_materialization(asset)
    }
    // Partitions and ordering.

    fn load_partition_domain(
        &mut self,
        name: &str,
    ) -> StoreResult<Option<crate::partitions::PartitionDomainRow>> {
        self.inner.load_partition_domain(name)
    }

    fn load_partition_domains(
        &mut self,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<crate::partitions::PartitionDomainRow>> {
        self.inner.load_partition_domains(after, limit)
    }

    fn load_partition_domain_revision(
        &mut self,
        domain: &str,
        at_or_before: i64,
    ) -> StoreResult<Option<crate::partitions::DomainRevisionRow>> {
        self.inner
            .load_partition_domain_revision(domain, at_or_before)
    }

    fn load_partition_members(
        &mut self,
        domain: &str,
        revision: i64,
        after_ordinal: Option<i64>,
        limit: u32,
    ) -> StoreResult<Vec<crate::partitions::PartitionMemberRow>> {
        self.inner
            .load_partition_members(domain, revision, after_ordinal, limit)
    }

    fn load_partition_member(
        &mut self,
        domain: &str,
        key: &str,
    ) -> StoreResult<Option<crate::partitions::PartitionMemberRow>> {
        self.inner.load_partition_member(domain, key)
    }

    fn load_partition_member_revision(&mut self, domain: &str) -> StoreResult<Option<i64>> {
        self.inner.load_partition_member_revision(domain)
    }

    fn load_partition_max_ordinal(&mut self, domain: &str) -> StoreResult<Option<i64>> {
        self.inner.load_partition_max_ordinal(domain)
    }

    fn load_partition_member_at(
        &mut self,
        domain: &str,
        key: &str,
        revision: i64,
    ) -> StoreResult<Option<crate::partitions::PartitionMemberRow>> {
        self.inner.load_partition_member_at(domain, key, revision)
    }

    fn load_partition_members_last(
        &mut self,
        domain: &str,
        revision: i64,
        limit: u32,
    ) -> StoreResult<Vec<crate::partitions::PartitionMemberRow>> {
        self.inner
            .load_partition_members_last(domain, revision, limit)
    }

    fn load_asset_partition(
        &mut self,
        asset: &str,
    ) -> StoreResult<Option<crate::partitions::AssetPartitionRow>> {
        self.inner.load_asset_partition(asset)
    }

    fn load_asset_partitions(
        &mut self,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<crate::partitions::AssetPartitionRow>> {
        self.inner.load_asset_partitions(after, limit)
    }

    fn load_run_partitions(
        &mut self,
        run: &str,
    ) -> StoreResult<Vec<crate::partitions::RunPartitionRow>> {
        self.inner.load_run_partitions(run)
    }

    fn load_open_run_partitions(
        &mut self,
        domain: &str,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<crate::partitions::RunPartitionRow>> {
        self.inner.load_open_run_partitions(domain, after, limit)
    }

    fn load_asset_inputs(
        &mut self,
        run: &str,
        task: Option<&str>,
    ) -> StoreResult<Vec<crate::partitions::AssetInputRow>> {
        self.inner.load_asset_inputs(run, task)
    }

    fn load_slice_records(
        &mut self,
        asset: &str,
        keys: &[String],
    ) -> StoreResult<Vec<MaterializationRow>> {
        self.inner.load_slice_records(asset, keys)
    }

    fn load_slice_range(
        &mut self,
        asset: &str,
        from_order: i64,
        to_order: i64,
        after: Option<(i64, &str)>,
        limit: u32,
    ) -> StoreResult<Vec<MaterializationRow>> {
        self.inner
            .load_slice_range(asset, from_order, to_order, after, limit)
    }

    fn load_unrequested_materializations(
        &mut self,
        automation: &str,
        asset: &str,
        from_ms: i64,
        limit: u32,
    ) -> StoreResult<Vec<MaterializationRow>> {
        self.inner
            .load_unrequested_materializations(automation, asset, from_ms, limit)
    }

    fn load_slice_mismatches(&mut self, limit: u32) -> StoreResult<Vec<String>> {
        self.inner.load_slice_mismatches(limit)
    }

    fn load_evaluation_export(
        &mut self,
        automation: &str,
    ) -> StoreResult<Option<crate::partitions::EvaluationExport>> {
        self.inner.load_evaluation_export(automation)
    }

    fn load_evaluation_batch(
        &mut self,
        batch: &str,
    ) -> StoreResult<Option<crate::partitions::EvaluationBatchRow>> {
        self.inner.load_evaluation_batch(batch)
    }

    fn load_open_evaluation_batches(
        &mut self,
        limit: u32,
    ) -> StoreResult<Vec<crate::partitions::EvaluationBatchRow>> {
        self.inner.load_open_evaluation_batches(limit)
    }

    fn load_gate(
        &mut self,
        query: &crate::orders::GateQuery,
    ) -> StoreResult<crate::orders::GateContext> {
        self.inner.load_gate(query)
    }

    fn load_order_stream(
        &mut self,
        stream: &str,
    ) -> StoreResult<Option<crate::orders::OrderStreamRow>> {
        self.inner.load_order_stream(stream)
    }

    fn load_order_streams(
        &mut self,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<crate::orders::OrderStreamRow>> {
        self.inner.load_order_streams(after, limit)
    }

    fn load_order_stream_names(
        &mut self,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<String>> {
        self.inner.load_order_stream_names(after, limit)
    }

    fn load_order_units(
        &mut self,
        stream: &str,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<crate::orders::OrderUnitRow>> {
        self.inner.load_order_units(stream, after, limit)
    }

    fn load_order_latest(
        &mut self,
        stream: &str,
    ) -> StoreResult<Option<crate::orders::OrderUnitRow>> {
        self.inner.load_order_latest(stream)
    }

    fn load_order_occupants(
        &mut self,
        stream: &str,
        after: Option<(&str, &str, &str)>,
        limit: u32,
    ) -> StoreResult<Vec<crate::orders::OrderOccupant>> {
        self.inner.load_order_occupants(stream, after, limit)
    }

    fn lock_order_unit(
        &mut self,
        stream: &str,
        position: &str,
    ) -> StoreResult<Option<crate::orders::OrderUnitRow>> {
        self.inner.lock_order_unit(stream, position)
    }

    fn load_order_marks(&mut self, stream: &str) -> StoreResult<Vec<crate::orders::OrderMarkRow>> {
        self.inner.load_order_marks(stream)
    }

    fn load_order_members(
        &mut self,
        run: &str,
        task: Option<&str>,
    ) -> StoreResult<Vec<crate::orders::OrderMemberRow>> {
        self.inner.load_order_members(run, task)
    }

    fn load_order_decisions(
        &mut self,
        run: &str,
        task: Option<&str>,
    ) -> StoreResult<Vec<crate::orders::OrderDecisionRow>> {
        self.inner.load_order_decisions(run, task)
    }

    fn load_source(
        &mut self,
        name: &str,
        lock: bool,
    ) -> StoreResult<Option<crate::sources::SourceRow>> {
        self.inner.load_source(name, lock)
    }

    fn load_sources(
        &mut self,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<crate::sources::SourceRow>> {
        self.inner.load_sources(after, limit)
    }

    fn load_source_polls(
        &mut self,
        source: &str,
        before: Option<i64>,
        limit: u32,
    ) -> StoreResult<Vec<crate::sources::SourcePollRow>> {
        self.inner.load_source_polls(source, before, limit)
    }

    fn load_source_poll(
        &mut self,
        commit: &str,
    ) -> StoreResult<Option<crate::sources::SourcePollRow>> {
        self.inner.load_source_poll(commit)
    }

    fn load_observed_schema(&mut self, digest: &str) -> StoreResult<Option<ObservedSchemaRow>> {
        self.inner.load_observed_schema(digest)
    }

    fn lock_consumer(&mut self, name: &str, wait: bool) -> StoreResult<bool> {
        self.inner.lock_consumer(name, wait)
    }

    fn load_consumer(&mut self, name: &str) -> StoreResult<Option<crate::consumers::ConsumerRow>> {
        self.inner.load_consumer(name)
    }

    fn load_consumers(
        &mut self,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<crate::consumers::ConsumerRow>> {
        self.inner.load_consumers(after, limit)
    }

    fn load_pending(
        &mut self,
        consumer: &str,
        limit: u32,
    ) -> StoreResult<Vec<crate::consumers::Pending>> {
        self.inner.load_pending(consumer, limit)
    }

    fn load_applications(
        &mut self,
        consumer: &str,
        generation: i64,
        owner: Option<(&str, &str)>,
        limit: u32,
    ) -> StoreResult<Vec<crate::consumers::ApplicationRow>> {
        self.inner
            .load_applications(consumer, generation, owner, limit)
    }

    fn load_owned_applications(
        &mut self,
        run: &str,
        task: Option<&str>,
    ) -> StoreResult<Vec<crate::consumers::ApplicationRow>> {
        self.inner.load_owned_applications(run, task)
    }

    fn load_consumer_holders(
        &mut self,
        consumer: &str,
        generation: i64,
        run: &str,
        task: &str,
        most: u32,
    ) -> StoreResult<Vec<crate::consumers::ApplicationRow>> {
        self.inner
            .load_consumer_holders(consumer, generation, run, task, most)
    }

    fn load_consumer_counts(
        &mut self,
        consumer: &str,
    ) -> StoreResult<crate::consumers::ConsumerCounts> {
        self.inner.load_consumer_counts(consumer)
    }

    fn load_limits(&mut self) -> StoreResult<Vec<crate::limits::LimitRow>> {
        self.controls.limit_reads.fetch_add(1, Ordering::SeqCst);
        self.inner.load_limits()
    }

    fn load_limit(&mut self, name: &str) -> StoreResult<Option<crate::limits::LimitRow>> {
        self.controls.limit_reads.fetch_add(1, Ordering::SeqCst);
        self.inner.load_limit(name)
    }

    fn load_limit_slots(
        &mut self,
        names: &[String],
        run: &str,
        task: &str,
        wait: bool,
    ) -> StoreResult<crate::limits::LimitSlots> {
        self.controls.limit_reads.fetch_add(1, Ordering::SeqCst);
        self.inner.load_limit_slots(names, run, task, wait)
    }

    fn load_limit_reservations(
        &mut self,
        run: &str,
        task: &str,
    ) -> StoreResult<Vec<crate::limits::LimitReservationRow>> {
        self.controls.limit_reads.fetch_add(1, Ordering::SeqCst);
        self.inner.load_limit_reservations(run, task)
    }

    fn load_limit_holders(
        &mut self,
        limit: &str,
        most: u32,
    ) -> StoreResult<Vec<crate::limits::LimitReservationRow>> {
        self.controls.limit_reads.fetch_add(1, Ordering::SeqCst);
        self.inner.load_limit_holders(limit, most)
    }

    fn load_limit_waiters(
        &mut self,
        limit: &str,
        most: u32,
    ) -> StoreResult<Vec<crate::limits::LimitWaiter>> {
        self.controls.limit_reads.fetch_add(1, Ordering::SeqCst);
        self.inner.load_limit_waiters(limit, most)
    }

    fn load_limit_usage(&mut self, limit: &str) -> StoreResult<crate::limits::LimitUsage> {
        self.controls.limit_reads.fetch_add(1, Ordering::SeqCst);
        self.inner.load_limit_usage(limit)
    }

    fn load_limit_throttles(
        &mut self,
        run: &str,
        task: &str,
        epoch: i64,
    ) -> StoreResult<crate::limits::LimitThrottles> {
        self.controls.limit_reads.fetch_add(1, Ordering::SeqCst);
        self.inner.load_limit_throttles(run, task, epoch)
    }

    fn load_run_throttles(&mut self, run: &str) -> StoreResult<Vec<crate::limits::TaskThrottles>> {
        self.controls.limit_reads.fetch_add(1, Ordering::SeqCst);
        self.inner.load_run_throttles(run)
    }

    fn load_limit_waits(
        &mut self,
        run: &str,
        task: &str,
    ) -> StoreResult<Vec<crate::limits::LimitWaiterRow>> {
        self.controls.limit_reads.fetch_add(1, Ordering::SeqCst);
        self.inner.load_limit_waits(run, task)
    }

    fn load_capability(&mut self, revision: &str) -> StoreResult<Option<String>> {
        self.inner.load_capability(revision)
    }

    fn load_policy(&mut self) -> StoreResult<Option<PolicyHead>> {
        self.inner.load_policy()
    }

    fn load_domains(&mut self) -> StoreResult<Vec<DomainRow>> {
        self.inner.load_domains()
    }

    fn load_events(&mut self, limit: u32) -> StoreResult<Vec<EventRow>> {
        self.inner.load_events(limit)
    }

    fn load_plan(&mut self, revision: &str) -> StoreResult<Option<Vec<u8>>> {
        self.inner.load_plan(revision)
    }

    fn load_run_summary(&mut self, run: &str) -> StoreResult<Option<RunSummary>> {
        self.inner.load_run_summary(run)
    }

    fn load_run_link(&mut self, run: &str) -> StoreResult<Option<RunLinkRow>> {
        self.inner.load_run_link(run)
    }

    fn load_expansions(&mut self, run: &str) -> StoreResult<Vec<ExpansionRow>> {
        self.inner.load_expansions(run)
    }

    fn load_binding(&mut self, run: &str, task: &str) -> StoreResult<Option<BindingRow>> {
        self.inner.load_binding(run, task)
    }

    fn apply(&mut self, mut mutations: Vec<Mutation>) -> StoreResult<()> {
        if self.controls.lose_propagation.load(Ordering::SeqCst) {
            mutations.retain(|mutation| !matches!(mutation, Mutation::PutPropagation(_)));
        }
        self.wrote = true;
        for mutation in &mutations {
            match mutation {
                Mutation::InsertAttempt(_) => self.kept.claims += 1,
                Mutation::UpdateAttempt { set, .. } if set.commit.is_some() => {
                    self.kept.outcomes += 1;
                }
                _ => {}
            }
        }
        self.inner.apply(mutations)
    }

    fn commit(self) -> StoreResult<CommitOutcome> {
        let kept = DurableCommit {
            transactions: 1,
            ..self.kept
        };
        // A transaction of a group is kept in the group; the fault is the
        // group commit's.
        if let Some(group) = &self.group {
            let outcome = self.inner.commit()?;
            if self.wrote {
                group
                    .lock()
                    .unwrap_or_else(|poison| poison.into_inner())
                    .add(kept);
            }
            return Ok(outcome);
        }
        let fault = if self.wrote {
            self.controls.commit_fault.swap(0, Ordering::SeqCst)
        } else {
            0
        };
        let outcome = match fault {
            1 => self.inner.commit().map(|_| CommitOutcome::Unknown),
            2 => return Ok(CommitOutcome::Unknown), // dropping the inner transaction rolls back
            _ => self.inner.commit(),
        }?;
        if self.wrote && (fault == 1 || outcome == CommitOutcome::Committed) {
            self.controls.record(kept);
        }
        Ok(outcome)
    }
}
