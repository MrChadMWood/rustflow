//! Value retention, the orphan sweep and plan retention.
//!
//! ```text
//! output ──retention.values──► expired ──restore──► output
//!  value       (one tx)        head kept,            same bytes,
//!                              record `expired`      record cleared
//!
//! object ──sweep, unreferenced──► condemned ──next pass──► deleting ──► deleted ──grace──► (row gone)
//!   ▲      and older than grace     │  a completion naming it is told to store again
//!   └──────── referenced again ─────┘
//! ```
//!
//! **Value retention** (`retention.values`, a step in the store) lets the
//! values of finished runs go while their outputs' heads, acceptances and
//! history stay. The policy is the applied `retention_policy` resource
//! `values`: `keep-for` (age from acceptance), `keep-last` (the newest
//! finished runs of a flow, or of a plan revision without a flow, keep
//! their values) and `store-expiry` (the artifact store's own expiry: an
//! external value older than it is gone whatever else holds it). Only
//! explicitly set rules count; a deployment without them expires nothing.
//! Guards keep every value of a run that is not finished, is pinned or that
//! a retained linked run links to or binds, and every value bound to an
//! asset by the asset rules ([`asset_kept`]). Expiry empties an inline value's bytes, marks
//! the output `expired_at_ms` and opens the output's guard-8 record with
//! fault `expired` and the policy generation, so a consumer waits and a
//! linked rerun reports `RERUN_INPUT_EXPIRED`. [`Engine::restore_value`]
//! puts verified bytes back and clears the record.
//!
//! **The orphan sweep** (`artifacts.sweep`, a step the worker performs
//! against its publication store) removes objects that no unexpired output
//! and no checkpoint names, never before `retention.orphans.grace` after
//! the store last wrote them, and only while `retention.orphans.sweep` is
//! set. One pass lists the store in digest order, a page per step
//! ([`Engine::sweep_page`]); an unreferenced old object is `condemned`; a
//! later pass marks it `deleting` and the worker deletes it
//! ([`Engine::sweep_deleted`]). A completion or deferral whose external
//! value names a condemned, deleting or deleted object is refused with
//! [`Error::StoreAgain`], writing nothing; the worker stores the object
//! again and records it ([`Engine::stored_again`]) before it completes.
//! Every sweep decision and every completion read the rows under the
//! deployment lock, the sweep's exclusively, so a completion is either
//! seen as a reference or sees the row.
//!
//! **Plan retention** is a phase of `retention.runs`: a plan revision that
//! no run and no flow names, and that removed runs used, is deleted once
//! its explicit `retention_policy` `plans` rules let it go (`keep-for`
//! from its newest removed run's finish, `keep-last` the newest revisions
//! of its flow). The schema's guard refuses the delete while a run or a
//! flow names the revision.

use crate::maintenance::{MaintenanceFence, MaintenanceSettings};
use crate::project::{duration_ms, stored_values};
use crate::retention::{RunPolicy, policy as run_policy};
use crate::*;
use serde_json::{Value as Json, json};

/// The `retention_policy` resource of value retention.
pub const VALUE_RETENTION: &str = "values";
/// The `retention_policy` resource of the orphan sweep.
pub const ORPHAN_RETENTION: &str = "orphans";
/// The `retention_policy` resource of plan retention.
pub const PLAN_RETENTION: &str = "plans";
/// Default `retention.orphans.grace`.
pub const DEFAULT_ORPHAN_GRACE_MS: i64 = 7 * 24 * 60 * 60 * 1000;
/// Interval between two sweep passes, and the least time between an
/// object's condemnation and its removal.
pub const DEFAULT_SWEEP_INTERVAL_MS: i64 = 60 * 60 * 1000;
/// The `retention.runs` cursor prefix of the plan phase. `/` is never part
/// of a run id.
const PLAN_PHASE: &str = "plans/";

/// The explicit rules of the applied value retention policy.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ValuePolicy {
    /// `None`: not set; `Some(None)`: `forever`.
    pub keep_for_ms: Option<Option<i64>>,
    pub keep_last: Option<i64>,
    pub store_expiry_ms: Option<i64>,
    /// The project generation that last changed the policy.
    pub generation: i64,
}

impl ValuePolicy {
    /// Some explicit rule can let a value go.
    pub fn active(&self) -> bool {
        matches!(self.keep_for_ms, Some(Some(_)))
            || self.keep_last.is_some()
            || self.store_expiry_ms.is_some()
    }

    pub fn json(&self) -> Json {
        json!({
            "keep_for_ms": match self.keep_for_ms {
                None => Json::Null,
                Some(None) => json!("forever"),
                Some(Some(ms)) => json!(ms),
            },
            "keep_last": self.keep_last,
            "store_expiry_ms": self.store_expiry_ms,
            "generation": self.generation,
            "active": self.active(),
        })
    }
}

/// The applied orphan sweep settings.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrphanPolicy {
    /// `retention.orphans.sweep`: the sweep runs at all.
    pub sweep: bool,
    pub grace_ms: i64,
}

impl Default for OrphanPolicy {
    fn default() -> Self {
        Self {
            sweep: false,
            grace_ms: DEFAULT_ORPHAN_GRACE_MS,
        }
    }
}

/// The explicit rules of the applied plan retention policy.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PlanPolicy {
    pub keep_for_ms: Option<Option<i64>>,
    pub keep_last: Option<i64>,
}

impl PlanPolicy {
    pub fn active(&self) -> bool {
        matches!(self.keep_for_ms, Some(Some(_))) || self.keep_last.is_some()
    }
}

fn values_of<T: Tx + ?Sized>(
    tx: &mut T,
    name: &str,
) -> StoreResult<Option<(i64, Vec<crate::project::Value>)>> {
    let Some(row) = tx.load_resource(ResourceKind::RetentionPolicy, name)? else {
        return Ok(None);
    };
    let values = stored_values(&row.document)
        .ok_or_else(|| StoreError::Corrupt(format!("retention policy {name}")))?;
    Ok(Some((row.changed_generation, values)))
}

fn duration(value: &Json) -> Option<Option<i64>> {
    value.as_str().and_then(duration_ms)
}

pub(crate) fn value_policy<T: Tx + ?Sized>(tx: &mut T) -> StoreResult<ValuePolicy> {
    let mut policy = ValuePolicy::default();
    if let Some((generation, values)) = values_of(tx, VALUE_RETENTION)? {
        policy.generation = generation;
        for value in values.iter().filter(|value| value.origin == "explicit") {
            match value.path.as_str() {
                "keep-for" => policy.keep_for_ms = duration(&value.value),
                "keep-last" => policy.keep_last = value.value.as_i64().filter(|n| *n >= 0),
                "store-expiry" => policy.store_expiry_ms = duration(&value.value).flatten(),
                _ => {}
            }
        }
    }
    Ok(policy)
}

pub(crate) fn orphan_policy<T: Tx + ?Sized>(tx: &mut T) -> StoreResult<OrphanPolicy> {
    let mut policy = OrphanPolicy::default();
    if let Some((_, values)) = values_of(tx, ORPHAN_RETENTION)? {
        for value in values {
            match value.path.as_str() {
                "sweep" => policy.sweep = value.value.as_bool().unwrap_or(false),
                "grace" => {
                    if let Some(Some(ms)) = duration(&value.value) {
                        policy.grace_ms = ms;
                    }
                }
                _ => {}
            }
        }
    }
    Ok(policy)
}

pub(crate) fn plan_policy<T: Tx + ?Sized>(tx: &mut T) -> StoreResult<PlanPolicy> {
    let mut policy = PlanPolicy::default();
    if let Some((_, values)) = values_of(tx, PLAN_RETENTION)? {
        for value in values.iter().filter(|value| value.origin == "explicit") {
            match value.path.as_str() {
                "keep-for" => policy.keep_for_ms = duration(&value.value),
                "keep-last" => policy.keep_last = value.value.as_i64().filter(|n| *n >= 0),
                _ => {}
            }
        }
    }
    Ok(policy)
}

/// Whether a value of a task that writes these scopes is bound to an
/// asset: the task writes at least one asset scope.
pub fn asset_bound(writes: &str) -> bool {
    !matches!(crate::plan::stored_writes(writes).as_deref(), Some([]))
}

/// The asset rules of value retention: whether a value is kept because it
/// is an asset's version.
///
/// A recorded materialization ([`crate::assets`]) that is its asset's
/// current one (no later materialization of the same asset and partition
/// was accepted) is always kept: it is the asset's value. A superseded
/// materialization is an ordinary value, and the value rules decide it.
/// A value of a task that writes an asset scope but records no
/// materialization for it says nothing about which version is current, so
/// it is kept, as before materializations were recorded.
pub fn asset_kept(value: &RunValue) -> bool {
    match value.materialization {
        Some(current) => current,
        None => asset_bound(&value.writes),
    }
}

/// Why a value stays. Stable codes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum ValueReason {
    UnfinishedRun,
    Pinned,
    LinkedRerun,
    /// An unfinished run pinned this value as an input slice
    /// (`RunValue::consumed`): only the pinned values, not the rest of
    /// their run's.
    PendingConsumer,
    /// A consumer has not consumed this materialization yet
    /// (`RunValue::unconsumed`): only those values, not the rest of their
    /// run's.
    Unconsumed,
    Asset,
    KeepFor,
    KeepLast,
    NoRule,
}

impl ValueReason {
    pub fn code(self) -> &'static str {
        match self {
            Self::UnfinishedRun => "unfinished_run",
            Self::Pinned => "pinned",
            Self::LinkedRerun => "linked_rerun",
            Self::PendingConsumer => "pending_consumer",
            Self::Unconsumed => "unconsumed",
            Self::Asset => "asset",
            Self::KeepFor => "keep_for",
            Self::KeepLast => "keep_last",
            Self::NoRule => "no_rule",
        }
    }
}

/// The run-level guards of value retention.
fn run_guards(facts: &RetentionFacts, runs: &RunPolicy) -> Vec<ValueReason> {
    use crate::retention::Reason;
    let mut found = Vec::new();
    for reason in crate::retention::guards_of(facts, runs) {
        let mapped = match reason {
            Reason::Pinned => ValueReason::Pinned,
            Reason::LinkedRerun => ValueReason::LinkedRerun,
            // History export and an automation hold the run's rows, not
            // its values; a slice's current record keeps its value through
            // the asset rule, and a pending consumer keeps only the values
            // it pinned (`RunValue::consumed`).
            Reason::UnexportedHistory
            | Reason::AutomationEvaluator
            | Reason::CurrentRecord
            | Reason::PendingConsumer
            | Reason::Unconsumed => {
                continue;
            }
            _ => ValueReason::UnfinishedRun,
        };
        if !found.contains(&mapped) {
            found.push(mapped);
        }
    }
    found
}

/// The decision for one unexpired value: `Ok(())` when it expires, else
/// why it stays.
fn decide_value(
    value: &RunValue,
    policy: &ValuePolicy,
    guards: &[ValueReason],
    in_newest: Option<bool>,
    now_ms: i64,
) -> std::result::Result<(), Vec<ValueReason>> {
    if asset_kept(value) {
        return Err(vec![ValueReason::Asset]);
    }
    let age = now_ms - value.accepted_at_ms;
    // The store's own expiry is a fact, not a rule: the bytes are gone.
    if value.output.representation == Representation::External
        && policy.store_expiry_ms.is_some_and(|ms| age >= ms)
    {
        return Ok(());
    }
    if value.consumed || value.unconsumed {
        let mut kept = guards.to_vec();
        if value.consumed {
            kept.push(ValueReason::PendingConsumer);
        }
        if value.unconsumed {
            kept.push(ValueReason::Unconsumed);
        }
        kept.sort();
        kept.dedup();
        return Err(kept);
    }
    if !guards.is_empty() {
        return Err(guards.to_vec());
    }
    let mut kept = Vec::new();
    let mut expired = false;
    match policy.keep_for_ms {
        None => {}
        Some(None) => kept.push(ValueReason::KeepFor),
        Some(Some(ms)) if age < ms => kept.push(ValueReason::KeepFor),
        Some(Some(_)) => expired = true,
    }
    match in_newest {
        Some(true) => kept.push(ValueReason::KeepLast),
        Some(false) => expired = true,
        None => {}
    }
    if !kept.is_empty() {
        Err(kept)
    } else if expired {
        Ok(())
    } else {
        Err(vec![ValueReason::NoRule])
    }
}

/// What one retention step does (shared shape with [`crate::retention`]).
pub(crate) struct Step {
    pub mutations: Vec<Mutation>,
    pub items: Vec<String>,
    pub cursor: Option<String>,
    pub more: bool,
}

/// One bounded `retention.values` step, under the exclusive deployment
/// lock: decide a page of runs and expire the values that may go, at most
/// [`MaintenanceSettings::batch`] values (and always every value of at
/// least one run).
pub(crate) fn step<T: Tx + ?Sized>(
    tx: &mut T,
    settings: &MaintenanceSettings,
    cursor: Option<&str>,
    now_ms: i64,
) -> StoreResult<Step> {
    let policy = value_policy(tx)?;
    if !policy.active() {
        return Ok(Step {
            mutations: Vec::new(),
            items: Vec::new(),
            cursor: None,
            more: false,
        });
    }
    let runs = run_policy(tx)?;
    let page = tx.load_retention_facts(cursor, None, settings.batch)?;
    let mut mutations = Vec::new();
    let mut items = Vec::new();
    let mut last = None;
    let mut stopped = false;
    for facts in &page {
        let values = tx.load_run_values(&facts.run.run)?;
        let open: Vec<&RunValue> = values
            .iter()
            .filter(|value| value.output.expired_at_ms.is_none())
            .collect();
        if !items.is_empty() && items.len() + open.len() > settings.batch as usize {
            stopped = true;
            break;
        }
        last = Some(facts.run.run.clone());
        if open.is_empty() {
            continue;
        }
        let guards = run_guards(facts, &runs);
        let in_newest = match policy.keep_last {
            Some(keep_last) if guards.is_empty() => {
                let limit = u32::try_from(keep_last).unwrap_or(u32::MAX);
                let newest = if limit == 0 {
                    Vec::new()
                } else {
                    tx.load_newest_terminal(facts.run.flow.as_deref(), &facts.run.revision, limit)?
                };
                Some(newest.contains(&facts.run.run))
            }
            _ => None,
        };
        for value in open {
            if decide_value(value, &policy, &guards, in_newest, now_ms).is_err() {
                continue;
            }
            let output = &value.output;
            mutations.push(Mutation::ExpireOutput {
                commit: output.commit.clone(),
                slot: output.slot.clone(),
                at_ms: now_ms,
            });
            mutations.push(Mutation::PutInputUnavailable(InputUnavailableRow {
                commit: output.commit.clone(),
                slot: output.slot.clone(),
                state: InputFaultState::Open,
                fault: InputFault::Expired,
                run: facts.run.run.clone(),
                task: value.task.clone(),
                epoch: value.epoch.max(1),
                reported_at_ms: now_ms,
                reports: 1,
                cleared_at_ms: None,
                policy_generation: Some(policy.generation),
            }));
            items.push(format!("{}:{}", output.commit, output.slot));
        }
    }
    let full = stopped || page.len() >= settings.batch as usize;
    let next = if full { last } else { None };
    Ok(Step {
        mutations,
        items,
        more: next.is_some(),
        cursor: next,
    })
}

/// Whether a `retention.values` step has anything to do.
pub(crate) fn values_due<T: Tx + ?Sized>(tx: &mut T) -> StoreResult<bool> {
    Ok(value_policy(tx)?.active())
}

/// Whether an `artifacts.sweep` step has anything to do.
pub(crate) fn sweep_due<T: Tx + ?Sized>(tx: &mut T) -> StoreResult<bool> {
    Ok(orphan_policy(tx)?.sweep)
}

/// Whether plan retention has anything to do.
pub(crate) fn plans_due<T: Tx + ?Sized>(tx: &mut T) -> StoreResult<bool> {
    Ok(plan_policy(tx)?.active())
}

/// The cursor of the plan phase of `retention.runs`, when `cursor` is one.
pub(crate) fn plan_phase(cursor: Option<&str>) -> Option<Option<&str>> {
    cursor
        .and_then(|cursor| cursor.strip_prefix(PLAN_PHASE))
        .map(|after| (!after.is_empty()).then_some(after))
}

/// The cursor that starts the plan phase.
pub(crate) fn plan_phase_start() -> String {
    PLAN_PHASE.to_owned()
}

/// One bounded page of plan retention, after `after`.
pub(crate) fn plan_step<T: Tx + ?Sized>(
    tx: &mut T,
    settings: &MaintenanceSettings,
    after: Option<&str>,
    now_ms: i64,
) -> StoreResult<Step> {
    let policy = plan_policy(tx)?;
    let page = if policy.active() {
        tx.load_plan_candidates(after, settings.batch)?
    } else {
        Vec::new()
    };
    let mut mutations = Vec::new();
    let mut items = Vec::new();
    let mut newest: std::collections::BTreeMap<String, Vec<String>> = Default::default();
    for candidate in &page {
        let mut kept = false;
        let mut expired = false;
        match policy.keep_for_ms {
            None => {}
            Some(None) => kept = true,
            Some(Some(ms)) if now_ms - candidate.last_finished_at_ms < ms => kept = true,
            Some(Some(_)) => expired = true,
        }
        if let (Some(keep_last), Some(flow)) = (policy.keep_last, &candidate.flow) {
            if !newest.contains_key(flow) {
                let limit = u32::try_from(keep_last).unwrap_or(u32::MAX);
                let found = if limit == 0 {
                    Vec::new()
                } else {
                    tx.load_flow_revisions(flow, limit)?
                };
                newest.insert(flow.clone(), found);
            }
            if newest[flow].contains(&candidate.revision) {
                kept = true;
            } else {
                expired = true;
            }
        }
        if expired && !kept {
            mutations.push(Mutation::DeletePlan {
                revision: candidate.revision.clone(),
            });
            items.push(candidate.revision.clone());
        }
    }
    let next = (page.len() >= settings.batch as usize)
        .then(|| page.last().map(|c| format!("{PLAN_PHASE}{}", c.revision)))
        .flatten();
    Ok(Step {
        mutations,
        items,
        more: next.is_some(),
        cursor: next,
    })
}

/// One object an artifact store listed, as the sweep reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedObject {
    pub digest: String,
    pub size: i64,
    /// When the store last wrote it, on the store's clock.
    pub modified_at_ms: i64,
}

/// What the worker does after one sweep page.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SweepPage {
    /// Objects to delete now; report them with [`Engine::sweep_deleted`].
    pub delete: Vec<String>,
    /// Objects condemned by this page.
    pub condemned: Vec<String>,
    /// Condemned objects found named again and kept.
    pub rescued: Vec<String>,
}

/// Why a completion, deferral or restore was refused: these objects are
/// on their way out of their store and must be stored again first.
pub type StoreAgain = Vec<CondemnedRow>;

/// The sweep rows a write naming these external objects would collide
/// with, from `mutations` about to be applied.
pub(crate) fn condemned_objects<T: Tx + ?Sized>(
    tx: &mut T,
    mutations: &[Mutation],
) -> StoreResult<StoreAgain> {
    let mut found = Vec::new();
    for mutation in mutations {
        let (store, digest) = match mutation {
            Mutation::InsertOutput(row) => (&row.store, &row.digest),
            Mutation::InsertCheckpoint(row) => (&row.store, &row.digest),
            _ => continue,
        };
        if let Some(store) = store
            && let Some(row) = tx.load_condemned_object(store, digest)?
            && !found.contains(&row)
        {
            found.push(row);
        }
    }
    Ok(found)
}

impl<S: Store> Engine<S> {
    /// The applied value retention policy.
    pub fn value_policy(&mut self) -> Result<ValuePolicy> {
        Ok(value_policy(&mut self.store.begin(Intent::Read)?)?)
    }

    /// The applied orphan sweep settings.
    pub fn orphan_policy(&mut self) -> Result<OrphanPolicy> {
        Ok(orphan_policy(&mut self.store.begin(Intent::Read)?)?)
    }

    /// Put an expired value back: `bytes` must be exactly the value (size
    /// and digest of the output row) for an inline output, and empty for
    /// an external one, whose object the caller has stored and verified
    /// first. Clears the output's `expired` record. Returns `false` when
    /// the output is not expired. Refused with [`Error::StoreAgain`] while
    /// the sweep is removing the external object.
    pub fn restore_value(&mut self, commit: &str, slot: &str, bytes: &[u8]) -> Result<bool> {
        require(valid_key(commit) && valid_key(slot))?;
        let mut tx = self.store.begin(Intent::Write)?;
        let (row, now_ms) = tx.load_deployment()?;
        Self::active(&self.deployment, &row)?;
        let Some(output) = tx
            .load_outputs(commit)?
            .into_iter()
            .find(|output| output.slot == slot)
        else {
            return Err(Rejection::Invalid.into());
        };
        if output.expired_at_ms.is_none() {
            return Ok(false);
        }
        match output.representation {
            Representation::Inline => require(
                output.size == bytes.len() as i64
                    && output.digest == flow_model::identity::blob_digest(bytes),
            )?,
            Representation::External => {
                require(bytes.is_empty())?;
                if let Some(store) = &output.store
                    && let Some(row) = tx.load_condemned_object(store, &output.digest)?
                {
                    return Err(Error::StoreAgain(vec![row]));
                }
            }
        }
        let mut mutations = vec![Mutation::RestoreOutput {
            commit: commit.to_owned(),
            slot: slot.to_owned(),
            bytes: bytes.to_vec(),
        }];
        if let Some(open) = tx
            .load_inputs(&[commit.to_owned()])?
            .unavailable
            .into_iter()
            .find(|record| record.slot == slot && record.state == InputFaultState::Open)
        {
            mutations.push(Mutation::PutInputUnavailable(InputUnavailableRow {
                state: InputFaultState::Cleared,
                cleared_at_ms: Some(now_ms),
                ..open
            }));
        }
        tx.apply(mutations)?;
        committed(tx)?;
        Ok(true)
    }

    /// Record that the object of a sweep row was stored again after its
    /// state was observed as `observed`: the row is removed only when it
    /// is still exactly that row, so a removal decided in between is never
    /// mistaken for a stored object. Returns whether the row was removed
    /// (or was already gone); `false` means read it again.
    pub fn stored_again(&mut self, observed: &CondemnedRow) -> Result<bool> {
        require(valid_key(&observed.store) && valid_digest(&observed.digest))?;
        let mut tx = self.store.begin(Intent::Write)?;
        let (row, _) = tx.lock_deployment()?;
        Self::active(&self.deployment, &row)?;
        match tx.load_condemned_object(&observed.store, &observed.digest)? {
            None => Ok(true),
            Some(row) if row == *observed && row.state != CondemnedState::Deleting => {
                tx.apply(vec![Mutation::DeleteCondemned {
                    store: row.store,
                    digest: row.digest,
                }])?;
                committed(tx)?;
                Ok(true)
            }
            Some(_) => Ok(false),
        }
    }

    /// Up to `limit` sweep rows of `store` after `after`.
    pub fn condemned(
        &mut self,
        store: &str,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<CondemnedRow>> {
        require(valid_key(store) && (1..=MAX_DISCOVERY_PAGE).contains(&limit))?;
        Ok(self
            .store
            .begin(Intent::Read)?
            .load_condemned(store, after, limit)?)
    }

    /// Decide one page of an `artifacts.sweep` pass over `store` under the
    /// fenced claim, and record where the next page starts: `next` is the
    /// last listed digest when the listing has more, `None` at its end.
    /// At the end of a pass the step also takes up the store's sweep rows:
    /// condemned rows still unreferenced after an interval go `deleting`,
    /// `deleting` rows are deleted again, and `deleted` rows older than the
    /// grace are dropped. Returns what to delete.
    pub fn sweep_page(
        &mut self,
        fence: &MaintenanceFence,
        store: &str,
        objects: &[ListedObject],
        next: Option<&str>,
    ) -> Result<SweepPage> {
        require(
            self.valid_fence(fence)
                && fence.kind == MaintenanceKind::ArtifactsSweep
                && valid_key(store)
                && objects.len() <= MAX_DISCOVERY_PAGE as usize
                && objects.iter().all(|object| valid_digest(&object.digest))
                && next.is_none_or(valid_digest),
        )?;
        let mut tx = self.store.begin(Intent::Write)?;
        // Exclusive: every completion that could name an object orders
        // before or after this decision.
        let (row, now_ms) = tx.lock_deployment()?;
        Self::active(&self.deployment, &row)?;
        let job = crate::maintenance::live_job(&mut tx, fence, now_ms)?;
        let (page, mut mutations) =
            sweep_decision(&mut tx, &self.maintenance, store, objects, next, now_ms)?;
        mutations.push(Mutation::UpdateMaintenanceJob {
            expect_epoch: job.epoch,
            row: MaintenanceJobRow {
                cursor: next.map(str::to_owned),
                changed_at_ms: now_ms,
                ..job.clone()
            },
        });
        tx.apply(mutations)?;
        committed(tx)?;
        Ok(page)
    }

    /// What [`Self::sweep_page`] would decide for this page of `store`,
    /// read in one transaction that writes nothing and needs no claim
    /// (`rflow maintenance run --dry-run`).
    pub fn rehearse_sweep(
        &mut self,
        store: &str,
        objects: &[ListedObject],
        next: Option<&str>,
    ) -> Result<SweepPage> {
        require(
            valid_key(store)
                && objects.len() <= MAX_DISCOVERY_PAGE as usize
                && objects.iter().all(|object| valid_digest(&object.digest))
                && next.is_none_or(valid_digest),
        )?;
        let mut tx = self.store.begin(Intent::Read)?;
        let (row, now_ms) = tx.load_deployment()?;
        Self::active(&self.deployment, &row)?;
        let (page, _) = sweep_decision(&mut tx, &self.maintenance, store, objects, next, now_ms)?;
        Ok(page)
    }

    /// Record that the worker holding `fence` deleted these objects of
    /// `store`: their `deleting` rows become `deleted`.
    pub fn sweep_deleted(
        &mut self,
        fence: &MaintenanceFence,
        store: &str,
        digests: &[String],
    ) -> Result<()> {
        require(
            self.valid_fence(fence)
                && fence.kind == MaintenanceKind::ArtifactsSweep
                && valid_key(store)
                && digests.len() <= MAX_DISCOVERY_PAGE as usize
                && digests.iter().all(|digest| valid_digest(digest)),
        )?;
        let mut tx = self.store.begin(Intent::Write)?;
        let (row, now_ms) = tx.lock_deployment()?;
        Self::active(&self.deployment, &row)?;
        crate::maintenance::live_job(&mut tx, fence, now_ms)?;
        let mut mutations = Vec::new();
        for digest in digests {
            if let Some(row) = tx.load_condemned_object(store, digest)?
                && row.state == CondemnedState::Deleting
            {
                mutations.push(Mutation::PutCondemned(CondemnedRow {
                    state: CondemnedState::Deleted,
                    changed_at_ms: now_ms,
                    ..row
                }));
            }
        }
        if mutations.is_empty() {
            return Ok(());
        }
        tx.apply(mutations)?;
        committed(tx)
    }
}

/// The decision of one `artifacts.sweep` page ([`Engine::sweep_page`]):
/// what to delete, condemn and rescue, and the sweep-row writes, read in
/// `tx` and applied by the caller.
fn sweep_decision<T: Tx + ?Sized>(
    tx: &mut T,
    settings: &MaintenanceSettings,
    store: &str,
    objects: &[ListedObject],
    next: Option<&str>,
    now_ms: i64,
) -> StoreResult<(SweepPage, Vec<Mutation>)> {
    let policy = orphan_policy(tx)?;
    let mut page = SweepPage {
        delete: Vec::new(),
        condemned: Vec::new(),
        rescued: Vec::new(),
    };
    let mut mutations = Vec::new();
    if policy.sweep {
        let digests: Vec<String> = objects.iter().map(|o| o.digest.clone()).collect();
        let referenced = tx.load_referenced(store, &digests)?;
        for object in objects {
            let known = tx.load_condemned_object(store, &object.digest)?;
            if referenced.contains(&object.digest) {
                if let Some(row) = known {
                    mutations.push(Mutation::DeleteCondemned {
                        store: row.store,
                        digest: row.digest,
                    });
                    page.rescued.push(object.digest.clone());
                }
                continue;
            }
            match known {
                None if now_ms - object.modified_at_ms >= policy.grace_ms => {
                    mutations.push(Mutation::PutCondemned(CondemnedRow {
                        store: store.to_owned(),
                        digest: object.digest.clone(),
                        size: object.size,
                        state: CondemnedState::Condemned,
                        condemned_at_ms: now_ms,
                        changed_at_ms: now_ms,
                    }));
                    page.condemned.push(object.digest.clone());
                }
                // Stored again after its removal, and named by nothing:
                // condemned again once older than the grace, removed by
                // a later pass; a younger copy is an ordinary new object.
                Some(row) if row.state == CondemnedState::Deleted => {
                    if now_ms - object.modified_at_ms >= policy.grace_ms {
                        mutations.push(Mutation::PutCondemned(CondemnedRow {
                            state: CondemnedState::Condemned,
                            condemned_at_ms: now_ms,
                            changed_at_ms: now_ms,
                            ..row
                        }));
                        page.condemned.push(object.digest.clone());
                    } else {
                        mutations.push(Mutation::DeleteCondemned {
                            store: row.store,
                            digest: row.digest,
                        });
                    }
                }
                _ => {}
            }
        }
        if next.is_none() {
            let mut after: Option<String> = None;
            loop {
                let rows = tx.load_condemned(store, after.as_deref(), settings.batch)?;
                let Some(last) = rows.last() else { break };
                after = Some(last.digest.clone());
                let digests: Vec<String> = rows.iter().map(|r| r.digest.clone()).collect();
                let referenced = tx.load_referenced(store, &digests)?;
                for row in &rows {
                    if page.condemned.contains(&row.digest) {
                        continue;
                    }
                    match row.state {
                        CondemnedState::Condemned if referenced.contains(&row.digest) => {
                            mutations.push(Mutation::DeleteCondemned {
                                store: row.store.clone(),
                                digest: row.digest.clone(),
                            });
                            page.rescued.push(row.digest.clone());
                        }
                        CondemnedState::Condemned
                            if now_ms - row.changed_at_ms >= settings.sweep_interval_ms =>
                        {
                            mutations.push(Mutation::PutCondemned(CondemnedRow {
                                state: CondemnedState::Deleting,
                                changed_at_ms: now_ms,
                                ..row.clone()
                            }));
                            page.delete.push(row.digest.clone());
                        }
                        CondemnedState::Deleting => page.delete.push(row.digest.clone()),
                        CondemnedState::Deleted
                            if now_ms - row.changed_at_ms >= policy.grace_ms =>
                        {
                            mutations.push(Mutation::DeleteCondemned {
                                store: row.store.clone(),
                                digest: row.digest.clone(),
                            });
                        }
                        _ => {}
                    }
                }
                if page.delete.len() >= MAX_DISCOVERY_PAGE as usize
                    || rows.len() < settings.batch as usize
                {
                    break;
                }
            }
        }
    }
    Ok((page, mutations))
}

fn valid_digest(digest: &str) -> bool {
    flow_model::native_task::valid_digest(digest)
}
