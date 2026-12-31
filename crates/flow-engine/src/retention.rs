//! Run retention: which finished runs the applied policy lets go, why every
//! other run stays, and the bounded removal that leaves a tombstone.
//!
//! ```text
//! retained ──mark──► expiring ──delete rows, bounded──► removed
//!            (one tx)  tombstone       (later txs)      tombstone
//! ```
//!
//! The policy is the applied `retention_policy` resource `runs`
//! (`keep-for`, `keep-last`, `failed.keep-for`). Only explicitly set rules
//! count, and they are a union: a run stays while any rule that applies to
//! it keeps it. A run no explicit rule applies to stays forever, so a
//! deployment without a policy removes nothing. `keep-last` counts the
//! newest finished runs of one registered flow, or of one plan revision for
//! runs submitted without a flow.
//!
//! Guards come before rules and keep a run whatever the policy says: an
//! unfinished, held or deferred task, an open hold, an active reservation,
//! a pin, a retained linked rerun that binds the run, when a history
//! destination is declared, history not yet exported, and, while run
//! events are emitted to a lineage destination ([`crate::lineage`]), a
//! run whose terminal event is not yet acknowledged.
//!
//! A `retention.runs` step either continues the removal of an expiring run
//! (at most [`MaintenanceSettings::batch`] rows, in the schema's removal
//! order, then the run row and `removed`), or, when none is expiring,
//! decides one page of runs again under the exclusive deployment lock and
//! marks the removable ones `expiring`. The schema refuses every delete of
//! a run's rows while it has no `expiring` tombstone, on every backend. A
//! worker that stops mid-removal leaves the tombstone `expiring`; the next
//! step finishes it. A reader that sees a tombstone answers from it and
//! never from the run's remaining rows.

use crate::maintenance::MaintenanceSettings;
use crate::project::{duration_ms, stored_values};
use crate::*;
use serde_json::{Value as Json, json};
use std::collections::BTreeMap;

/// The `retention_policy` resource whose values decide run retention.
pub const RUN_RETENTION: &str = "runs";

/// The explicit rules of the applied run retention policy. `None`: the rule
/// is not set; `Some(None)`: `forever`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RunPolicy {
    pub keep_for_ms: Option<Option<i64>>,
    pub keep_last: Option<i64>,
    pub failed_keep_for_ms: Option<Option<i64>>,
    /// The project generation that last changed the policy; `0` without one.
    pub generation: i64,
    /// A history destination is declared: unexported history keeps a run.
    pub history_export: bool,
    /// Run events are emitted to a lineage destination: a run whose
    /// terminal event is not acknowledged stays.
    pub lineage_emit: bool,
    /// Evaluator runs are emitted too (`lineage.include-evaluations`);
    /// otherwise the emitter leaves them out, so lineage never keeps one.
    pub lineage_evaluations: bool,
    /// Flows whose `generate.history.export: false` override leaves their
    /// runs out of history export, by name: history never keeps one.
    pub history_excluded: Vec<String>,
    /// Flows whose overrides leave their run events out of lineage
    /// (`lineage.emit: false`, or `lineage.events` without `run`), by
    /// name: lineage never keeps one of their runs.
    pub lineage_excluded: Vec<String>,
    /// Partitions Q4: an explicit `keep-current: false` lets
    /// a run that holds the current record of a slice go by the rules;
    /// by default such a run is kept.
    pub release_current: bool,
}

impl RunPolicy {
    /// Some explicit rule can let a run go.
    pub fn active(&self) -> bool {
        self.keep_for_ms.is_some() || self.keep_last.is_some() || self.failed_keep_for_ms.is_some()
    }

    fn json(&self) -> Json {
        let duration = |rule: Option<Option<i64>>| match rule {
            None => Json::Null,
            Some(None) => json!("forever"),
            Some(Some(ms)) => json!(ms),
        };
        json!({
            "keep_for_ms": duration(self.keep_for_ms),
            "keep_last": self.keep_last,
            "failed_keep_for_ms": duration(self.failed_keep_for_ms),
            "generation": self.generation,
            "history_export": self.history_export,
            "lineage_emit": self.lineage_emit,
            "lineage_evaluations": self.lineage_evaluations,
            "history_excluded": self.history_excluded,
            "lineage_excluded": self.lineage_excluded,
            "active": self.active(),
        })
    }
}

/// Read the applied policy in `tx`.
pub(crate) fn policy<T: Tx + ?Sized>(tx: &mut T) -> StoreResult<RunPolicy> {
    let mut policy = RunPolicy::default();
    if let Some(row) = tx.load_resource(ResourceKind::RetentionPolicy, RUN_RETENTION)? {
        policy.generation = row.changed_generation;
        let values = stored_values(&row.document)
            .ok_or_else(|| StoreError::Corrupt("retention policy runs".into()))?;
        for value in values.iter().filter(|value| value.origin == "explicit") {
            let duration = || value.value.as_str().and_then(duration_ms);
            match value.path.as_str() {
                "keep-for" => policy.keep_for_ms = duration(),
                "failed.keep-for" => policy.failed_keep_for_ms = duration(),
                "keep-last" => policy.keep_last = value.value.as_i64().filter(|n| *n >= 0),
                "keep-current" => policy.release_current = value.value.as_bool() == Some(false),
                _ => {}
            }
        }
    }
    policy.history_export = crate::history::applied(tx)?.is_some();
    let emit = crate::lineage::applied(tx)?.filter(|emit| emit.runs());
    policy.lineage_emit = emit.is_some();
    policy.lineage_evaluations = emit.is_some_and(|emit| emit.include_evaluations);
    if policy.history_export || policy.lineage_emit {
        let flows = crate::generation::FlowExports::load(tx)?;
        policy.history_excluded = flows.excluded(crate::generation::Export::History);
        policy.lineage_excluded = flows.lineage_without_runs();
    }
    Ok(policy)
}

/// Why a run stays, or which rules let it go. Stable codes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Reason {
    UnfinishedTask,
    HeldTask,
    DeferredTask,
    OpenHold,
    ActiveReservation,
    Pinned,
    LinkedRerun,
    UnexportedHistory,
    UnemittedLineage,
    AutomationEvaluator,
    CurrentRecord,
    PendingConsumer,
    /// A consumer of an asset the run materialized has not consumed one
    /// of its versions ([`crate::consumers`]). Kept without limit; only
    /// `rflow consumers skip` lets the version go.
    Unconsumed,
    KeepFor,
    KeepLast,
    FailedKeepFor,
    NoRule,
}

impl Reason {
    pub fn code(self) -> &'static str {
        match self {
            Self::UnfinishedTask => "unfinished_task",
            Self::HeldTask => "held_task",
            Self::DeferredTask => "deferred_task",
            Self::OpenHold => "open_hold",
            Self::ActiveReservation => "active_reservation",
            Self::Pinned => "pinned",
            Self::LinkedRerun => "linked_rerun",
            Self::UnexportedHistory => "unexported_history",
            Self::UnemittedLineage => "unemitted_lineage",
            Self::AutomationEvaluator => "automation_evaluator",
            Self::CurrentRecord => "current_record",
            Self::PendingConsumer => "pending_consumer",
            Self::Unconsumed => "unconsumed",
            Self::KeepFor => "keep_for",
            Self::KeepLast => "keep_last",
            Self::FailedKeepFor => "failed_keep_for",
            Self::NoRule => "no_rule",
        }
    }
}

/// The retention decision for one run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Decision {
    /// Kept, for every listed reason.
    Kept(Vec<Reason>),
    /// No guard and no rule keeps it: the rules that expired, in order.
    Due(Vec<Reason>),
}

/// The retention view of one run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunRetention {
    pub run: String,
    pub flow: Option<String>,
    pub revision: String,
    /// `None` while unfinished.
    pub outcome: Option<RunOutcome>,
    pub created_at_ms: i64,
    pub finished_at_ms: i64,
    pub decision: Decision,
    /// For a run with a tombstone, the tombstone; its decision is `Due`.
    pub tombstone: Option<RunTombstoneRow>,
}

impl RunRetention {
    pub fn state(&self) -> &'static str {
        match (&self.tombstone, &self.decision) {
            (Some(t), _) => t.state.as_str(),
            (None, Decision::Kept(_)) => "kept",
            (None, Decision::Due(_)) => "due",
        }
    }

    pub fn json(&self) -> Json {
        let (kept, reasons) = match &self.decision {
            Decision::Kept(reasons) => (true, reasons),
            Decision::Due(reasons) => (false, reasons),
        };
        let mut out = json!({
            "run": self.run,
            "flow": self.flow,
            "revision": self.revision,
            "outcome": self.outcome.map(RunOutcome::as_str),
            "created_at_ms": self.created_at_ms,
            "finished_at_ms": self.finished_at_ms,
            "state": self.state(),
            "kept": kept && self.tombstone.is_none(),
            "reasons": reasons.iter().map(|r| r.code()).collect::<Vec<_>>(),
        });
        if let Some(t) = &self.tombstone {
            out["tombstone"] = tombstone_json(t);
        }
        out
    }
}

pub fn tombstone_json(t: &RunTombstoneRow) -> Json {
    json!({
        "run": t.run,
        "flow": t.flow,
        "revision": t.revision,
        "outcome": t.outcome.as_str(),
        "tasks": t.tasks,
        "created_at_ms": t.created_at_ms,
        "finished_at_ms": t.finished_at_ms,
        "rule": t.rule,
        "policy_generation": t.policy_generation,
        "decided_at_ms": t.decided_at_ms,
        "state": t.state.as_str(),
        "removed_at_ms": t.removed_at_ms,
        "archive_batch": t.archive_batch,
    })
}

/// What `explain` answers: the policy and the runs it was asked about.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetentionReport {
    pub now_ms: i64,
    pub policy: RunPolicy,
    pub runs: Vec<RunRetention>,
    /// Where the next page starts, when there is one.
    pub next: Option<String>,
}

impl RetentionReport {
    pub fn json(&self) -> Json {
        json!({
            "version": 1,
            "now_ms": self.now_ms,
            "policy": self.policy.json(),
            "runs": self.runs.iter().map(RunRetention::json).collect::<Vec<_>>(),
            "next": self.next,
        })
    }
}

/// The outcome of a finished run, as `inspect` names its state, or `None`
/// while any task can still move.
fn outcome(facts: &RetentionFacts) -> Option<RunOutcome> {
    RunOutcome::of(
        facts.run.sealed,
        facts.run.cancel_requested_at_ms.is_some(),
        &facts.states,
    )
}

/// The guards that keep a run whatever the policy says.
pub(crate) fn guards_of(facts: &RetentionFacts, policy: &RunPolicy) -> Vec<Reason> {
    guards(facts, policy)
}

fn guards(facts: &RetentionFacts, policy: &RunPolicy) -> Vec<Reason> {
    let mut found = Vec::new();
    let count = |states: &[InvocationState]| {
        facts
            .states
            .iter()
            .filter(|(s, _)| states.contains(s))
            .map(|(_, n)| *n)
            .sum::<i64>()
    };
    use InvocationState as S;
    if !facts.run.sealed || count(&[S::Waiting, S::Ready, S::Running, S::RetryWait]) > 0 {
        found.push(Reason::UnfinishedTask);
    }
    if count(&[S::Held]) > 0 {
        found.push(Reason::HeldTask);
    }
    if count(&[S::Deferred]) > 0 {
        found.push(Reason::DeferredTask);
    }
    if facts.open_holds > 0 {
        found.push(Reason::OpenHold);
    }
    if facts.active_reservations > 0 {
        found.push(Reason::ActiveReservation);
    }
    if facts.pin.is_some() {
        found.push(Reason::Pinned);
    }
    if facts.linked_runs > 0 {
        found.push(Reason::LinkedRerun);
    }
    // The export itself is the history owner's; until it records rows as
    // exported, a declared destination keeps every run with history.
    // A run of a flow whose override leaves it out of an export is never
    // exported, so that export keeps nothing.
    let of_flow = |flows: &[String]| {
        facts
            .run
            .flow
            .as_ref()
            .is_some_and(|flow| flows.binary_search(flow).is_ok())
    };
    if policy.history_export && !of_flow(&policy.history_excluded) && facts.archive_batch.is_none()
    {
        found.push(Reason::UnexportedHistory);
    }
    // Likewise the emitter's: it records a run's terminal event last.
    // An evaluator run the emitter leaves out has no event to wait for.
    let emitted = policy.lineage_evaluations
        || !crate::automation::started::StartedBy::of(facts.run.context.as_deref())
            .is_some_and(|started| started.evaluation);
    if policy.lineage_emit
        && emitted
        && !of_flow(&policy.lineage_excluded)
        && !facts.lineage_emitted
    {
        found.push(Reason::UnemittedLineage);
    }
    // A sensor's latest evaluator run: its automation names it, and a
    // restore checks that the run exists.
    if facts.automation_evaluator {
        found.push(Reason::AutomationEvaluator);
    }
    // Removing the run would make a slice look missing (Q4 of
    // the partitions design), unless the policy opts out.
    if facts.current_records > 0 && !policy.release_current {
        found.push(Reason::CurrentRecord);
    }
    // An unfinished run pinned an input slice to one of its records.
    if facts.pending_consumers > 0 {
        found.push(Reason::PendingConsumer);
    }
    // A version a consumer has not consumed yet.
    if facts.unconsumed > 0 {
        found.push(Reason::Unconsumed);
    }
    found
}

/// The newest `keep-last` finished runs of a run's group, by group.
type Newest = BTreeMap<(Option<String>, String), Vec<String>>;

fn newest<T: Tx + ?Sized>(
    tx: &mut T,
    cache: &mut Newest,
    run: &RunRow,
    keep_last: i64,
) -> StoreResult<bool> {
    let key = match &run.flow {
        Some(flow) => (Some(flow.clone()), String::new()),
        None => (None, run.revision.clone()),
    };
    if !cache.contains_key(&key) {
        let limit = u32::try_from(keep_last).unwrap_or(u32::MAX);
        let found = if limit == 0 {
            Vec::new()
        } else {
            tx.load_newest_terminal(run.flow.as_deref(), &run.revision, limit)?
        };
        cache.insert(key.clone(), found);
    }
    Ok(cache[&key].contains(&run.run))
}

/// The retention decision for one retained run. Reads only the group's
/// newest runs, for `keep-last`.
fn decide<T: Tx + ?Sized>(
    tx: &mut T,
    cache: &mut Newest,
    facts: &RetentionFacts,
    policy: &RunPolicy,
    now_ms: i64,
) -> StoreResult<(Option<RunOutcome>, Decision)> {
    let outcome = outcome(facts);
    let guards = guards(facts, policy);
    if !guards.is_empty() {
        return Ok((outcome, Decision::Kept(guards)));
    }
    let Some(outcome) = outcome else {
        return Ok((None, Decision::Kept(vec![Reason::UnfinishedTask])));
    };
    let age = now_ms - facts.finished_at_ms;
    let mut kept = Vec::new();
    let mut expired = Vec::new();
    let mut age_rule = |rule: Option<Option<i64>>, reason: Reason| match rule {
        None => {}
        Some(None) => kept.push(reason),
        Some(Some(ms)) if age < ms => kept.push(reason),
        Some(Some(_)) => expired.push(reason),
    };
    age_rule(policy.keep_for_ms, Reason::KeepFor);
    if outcome == RunOutcome::Failed {
        age_rule(policy.failed_keep_for_ms, Reason::FailedKeepFor);
    }
    if let Some(keep_last) = policy.keep_last {
        if newest(tx, cache, &facts.run, keep_last)? {
            kept.push(Reason::KeepLast);
        } else {
            expired.push(Reason::KeepLast);
        }
    }
    kept.sort_unstable();
    expired.sort_unstable();
    Ok((
        Some(outcome),
        if !kept.is_empty() {
            Decision::Kept(kept)
        } else if expired.is_empty() {
            Decision::Kept(vec![Reason::NoRule])
        } else {
            Decision::Due(expired)
        },
    ))
}

fn view(facts: &RetentionFacts, outcome: Option<RunOutcome>, decision: Decision) -> RunRetention {
    RunRetention {
        run: facts.run.run.clone(),
        flow: facts.run.flow.clone(),
        revision: facts.run.revision.clone(),
        outcome,
        created_at_ms: facts.run.created_at_ms,
        finished_at_ms: facts.finished_at_ms,
        decision,
        tombstone: None,
    }
}

fn from_tombstone(t: RunTombstoneRow) -> RunRetention {
    RunRetention {
        run: t.run.clone(),
        flow: t.flow.clone(),
        revision: t.revision.clone(),
        outcome: Some(t.outcome),
        created_at_ms: t.created_at_ms,
        finished_at_ms: t.finished_at_ms,
        decision: Decision::Due(Vec::new()),
        tombstone: Some(t),
    }
}

fn rule_text(reasons: &[Reason]) -> String {
    reasons
        .iter()
        .map(|r| r.code())
        .collect::<Vec<_>>()
        .join(",")
}

/// What one `retention.runs` step does.
pub(crate) struct Step {
    pub mutations: Vec<Mutation>,
    /// Runs this step removed.
    pub items: Vec<String>,
    pub cursor: Option<String>,
    pub more: bool,
}

/// One bounded `retention.runs` step, in a write transaction that holds
/// the exclusive deployment lock.
pub(crate) fn step<T: Tx + ?Sized>(
    tx: &mut T,
    settings: &MaintenanceSettings,
    cursor: Option<&str>,
    now_ms: i64,
) -> StoreResult<Step> {
    if let Some(expiring) = tx
        .load_tombstones(None, Some(TombstoneState::Expiring), 1)?
        .pop()
    {
        return finish(tx, settings, expiring, cursor, now_ms);
    }
    if let Some(after) = crate::values::plan_phase(cursor) {
        let step = crate::values::plan_step(tx, settings, after, now_ms)?;
        return Ok(Step {
            mutations: step.mutations,
            items: step.items,
            cursor: step.cursor,
            more: step.more,
        });
    }
    let policy = policy(tx)?;
    // After the last page of runs, or without a run rule, the plan phase.
    let plans = crate::values::plans_due(tx)?;
    if !policy.active() {
        return Ok(Step {
            mutations: Vec::new(),
            items: Vec::new(),
            cursor: plans.then(crate::values::plan_phase_start),
            more: plans,
        });
    }
    let page = tx.load_retention_facts(cursor, None, settings.batch)?;
    let mut cache = Newest::new();
    let mut mutations = Vec::new();
    for facts in &page {
        if let (Some(outcome), Decision::Due(rules)) =
            decide(tx, &mut cache, facts, &policy, now_ms)?
        {
            mutations.push(Mutation::InsertTombstone(RunTombstoneRow {
                run: facts.run.run.clone(),
                flow: facts.run.flow.clone(),
                revision: facts.run.revision.clone(),
                outcome,
                tasks: facts.run.tasks,
                created_at_ms: facts.run.created_at_ms,
                finished_at_ms: facts.finished_at_ms,
                rule: rule_text(&rules),
                policy_generation: policy.generation,
                decided_at_ms: now_ms,
                state: TombstoneState::Expiring,
                removed_at_ms: None,
                archive_batch: facts.archive_batch.clone(),
            }));
        }
    }
    let full = page.len() >= settings.batch as usize;
    let mut next = full
        .then(|| page.last().map(|facts| facts.run.run.clone()))
        .flatten();
    if next.is_none() && mutations.is_empty() && plans {
        next = Some(crate::values::plan_phase_start());
    }
    let more = next.is_some() || !mutations.is_empty();
    Ok(Step {
        mutations,
        items: Vec::new(),
        cursor: next,
        more,
    })
}

/// Delete up to one batch of an expiring run's rows, in removal order, and
/// mark it removed once nothing of it is left.
fn finish<T: Tx + ?Sized>(
    tx: &mut T,
    settings: &MaintenanceSettings,
    tombstone: RunTombstoneRow,
    cursor: Option<&str>,
    now_ms: i64,
) -> StoreResult<Step> {
    let extent = tx.load_run_extent(&tombstone.run)?;
    let mut budget = i64::from(settings.batch);
    let mut mutations = Vec::new();
    let mut whole = true;
    for (table, rows) in extent {
        if budget == 0 {
            whole = false;
            break;
        }
        let take = rows.min(budget);
        mutations.push(Mutation::DeleteRunRows {
            run: tombstone.run.clone(),
            table,
            limit: u32::try_from(take).unwrap_or(u32::MAX),
        });
        budget -= take;
        if take < rows {
            whole = false;
            break;
        }
    }
    let mut items = Vec::new();
    if whole {
        mutations.push(Mutation::SetTombstoneRemoved {
            run: tombstone.run.clone(),
            at_ms: now_ms,
        });
        items.push(tombstone.run);
    }
    Ok(Step {
        mutations,
        items,
        cursor: cursor.map(str::to_owned),
        more: true,
    })
}

/// Whether a `retention.runs` step has anything to do.
pub(crate) fn due<T: Tx + ?Sized>(tx: &mut T) -> StoreResult<bool> {
    Ok(!tx
        .load_tombstones(None, Some(TombstoneState::Expiring), 1)?
        .is_empty()
        || policy(tx)?.active()
        || crate::values::plans_due(tx)?)
}

fn refusal(code: &'static str, message: impl Into<String>) -> Error {
    Error::Invalid(vec![Diagnostic {
        code,
        task: None,
        message: message.into(),
    }])
}

/// The refusal of a run id that names a removed or expiring run.
pub(crate) fn expired(run: &str) -> Error {
    refusal(
        "RUN_EXPIRED",
        format!("run {run} was removed by retention; its id is not reused"),
    )
}

impl<S: Store> Engine<S> {
    /// The tombstone of a run that retention removed or is removing.
    pub fn tombstone(&mut self, run: &str) -> Result<Option<RunTombstoneRow>> {
        require(valid_key(run))?;
        Ok(self.store.begin(Intent::Read)?.load_tombstone(run)?)
    }

    /// Up to `limit` tombstones after `after`, in key order.
    pub fn tombstones(&mut self, after: Option<&str>, limit: u32) -> Result<Vec<RunTombstoneRow>> {
        require(after.is_none_or(valid_key) && (1..=MAX_DISCOVERY_PAGE).contains(&limit))?;
        Ok(self
            .store
            .begin(Intent::Read)?
            .load_tombstones(after, None, limit)?)
    }

    /// The applied run retention policy.
    pub fn run_policy(&mut self) -> Result<RunPolicy> {
        Ok(policy(&mut self.store.begin(Intent::Read)?)?)
    }

    /// Why `run` stays or goes, or, without `run`, up to `limit` retained
    /// runs after `after` followed by nothing else. A read, from one
    /// snapshot: it locks nothing and decides nothing durable. `None`
    /// when `run` is neither retained nor tombstoned.
    pub fn explain_retention(
        &mut self,
        run: Option<&str>,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Option<RetentionReport>> {
        require(
            run.is_none_or(valid_key)
                && after.is_none_or(valid_key)
                && (1..=MAX_DISCOVERY_PAGE).contains(&limit),
        )?;
        let mut tx = self.store.begin(Intent::Read)?;
        let (_, now_ms) = tx.load_deployment()?;
        let policy = policy(&mut tx)?;
        if let Some(run) = run
            && let Some(t) = tx.load_tombstone(run)?
        {
            return Ok(Some(RetentionReport {
                now_ms,
                policy,
                runs: vec![from_tombstone(t)],
                next: None,
            }));
        }
        let page = tx.load_retention_facts(after, run, limit)?;
        if run.is_some() && page.is_empty() {
            return Ok(None);
        }
        let mut cache = Newest::new();
        let mut runs = Vec::with_capacity(page.len());
        for facts in &page {
            let (outcome, decision) = decide(&mut tx, &mut cache, facts, &policy, now_ms)?;
            runs.push(view(facts, outcome, decision));
        }
        let next = (run.is_none() && page.len() >= limit as usize)
            .then(|| page.last().map(|facts| facts.run.run.clone()))
            .flatten();
        Ok(Some(RetentionReport {
            now_ms,
            policy,
            runs,
            next,
        }))
    }

    /// Keep `run` whatever the policy says, until [`Engine::unpin_run`].
    /// Replaces the reason of an existing pin. Refuses a run with a
    /// tombstone (`RUN_EXPIRED`) and an unknown run.
    pub fn pin_run(&mut self, run: &str, reason: Option<&str>) -> Result<RetentionPinRow> {
        require(valid_key(run) && reason.is_none_or(|r| r.len() <= MAX_EXPLANATION_BYTES))?;
        let mut tx = self.store.begin(Intent::Write)?;
        // Exclusive: a removal step's decision and this pin are ordered.
        let (row, now_ms) = tx.lock_deployment()?;
        Self::active(&self.deployment, &row)?;
        if tx.load_tombstone(run)?.is_some() {
            return Err(expired(run));
        }
        if tx.load_run_summary(run)?.is_none() {
            return Err(refusal(
                "RUN_NOT_FOUND",
                format!("no run {run} in this deployment"),
            ));
        }
        let pin = RetentionPinRow {
            kind: PinKind::Run,
            name: run.to_owned(),
            reason: reason.map(str::to_owned),
            pinned_at_ms: now_ms,
        };
        tx.apply(vec![Mutation::PutPin(pin.clone())])?;
        committed(tx)?;
        Ok(pin)
    }

    /// Remove the pin of `run`. Returns whether there was one.
    pub fn unpin_run(&mut self, run: &str) -> Result<bool> {
        require(valid_key(run))?;
        let mut tx = self.store.begin(Intent::Write)?;
        let (row, _) = tx.lock_deployment()?;
        Self::active(&self.deployment, &row)?;
        let existed = tx.load_pin(PinKind::Run, run)?.is_some();
        if existed {
            tx.apply(vec![Mutation::DeletePin {
                kind: PinKind::Run,
                name: run.to_owned(),
            }])?;
            committed(tx)?;
        }
        Ok(existed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use flow_store_api::{PinKind, RetentionPinRow};

    fn facts(states: &[(InvocationState, i64)]) -> RetentionFacts {
        RetentionFacts {
            run: RunRow {
                run: "r".into(),
                revision: "sha256:0".into(),
                parameters: "{}".into(),
                created_at_ms: 0,
                deadline_at_ms: None,
                max_running: None,
                tasks: states.iter().map(|(_, n)| n).sum(),
                sealed: true,
                cancel_requested_at_ms: None,
                flow: Some("daily".into()),
                context: None,
            },
            states: states.to_vec(),
            finished_at_ms: 0,
            open_holds: 0,
            active_reservations: 0,
            pin: None,
            linked_runs: 0,
            archive_batch: None,
            lineage_emitted: false,
            automation_evaluator: false,
            current_records: 0,
            pending_consumers: 0,
            unconsumed: 0,
        }
    }

    #[test]
    fn every_guard_is_named_and_a_finished_run_has_none() {
        use InvocationState as S;
        let policy = RunPolicy::default();
        assert_eq!(guards(&facts(&[(S::Succeeded, 2)]), &policy), vec![]);
        assert_eq!(
            guards(&facts(&[(S::Deferred, 1), (S::Succeeded, 1)]), &policy),
            vec![Reason::DeferredTask]
        );
        assert_eq!(
            guards(&facts(&[(S::Held, 1)]), &policy),
            vec![Reason::HeldTask]
        );
        assert_eq!(
            guards(&facts(&[(S::RetryWait, 1)]), &policy),
            vec![Reason::UnfinishedTask]
        );
        let mut unsealed = facts(&[(S::Succeeded, 1)]);
        unsealed.run.sealed = false;
        assert_eq!(guards(&unsealed, &policy), vec![Reason::UnfinishedTask]);
        let mut held = facts(&[(S::Succeeded, 1)]);
        held.open_holds = 1;
        held.active_reservations = 2;
        held.linked_runs = 1;
        held.pin = Some(RetentionPinRow {
            kind: PinKind::Run,
            name: "r".into(),
            reason: None,
            pinned_at_ms: 0,
        });
        assert_eq!(
            guards(&held, &policy),
            vec![
                Reason::OpenHold,
                Reason::ActiveReservation,
                Reason::Pinned,
                Reason::LinkedRerun
            ]
        );
        // Unexported history keeps a run only when a destination is declared.
        let exported = RunPolicy {
            history_export: true,
            ..RunPolicy::default()
        };
        let finished = facts(&[(S::Succeeded, 1)]);
        assert_eq!(
            guards(&finished, &exported),
            vec![Reason::UnexportedHistory]
        );
        let mut none = finished;
        none.archive_batch = Some(format!("sha256:{}", "a".repeat(64)));
        assert_eq!(guards(&none, &exported), vec![]);
        // Unemitted lineage keeps a run only while run events are emitted.
        let emitting = RunPolicy {
            lineage_emit: true,
            ..RunPolicy::default()
        };
        assert_eq!(guards(&none, &emitting), vec![Reason::UnemittedLineage]);
        // An evaluator run is left out of lineage unless evaluations are
        // included, so lineage keeps it only then.
        let mut evaluator = none.clone();
        evaluator.run.context =
            Some(r#"{"automation":"s","cursor_revision":1,"key":"eval-1","kind":"sensor"}"#.into());
        assert_eq!(guards(&evaluator, &emitting), vec![]);
        let including = RunPolicy {
            lineage_evaluations: true,
            ..emitting.clone()
        };
        assert_eq!(
            guards(&evaluator, &including),
            vec![Reason::UnemittedLineage]
        );
        // A run of a flow whose override leaves it out of an export is
        // kept by neither export; another flow's run is kept by both.
        let mut payroll = facts(&[(S::Succeeded, 1)]);
        payroll.run.flow = Some("hr.payroll".into());
        let excluding = RunPolicy {
            history_export: true,
            lineage_emit: true,
            history_excluded: vec!["hr.payroll".into()],
            lineage_excluded: vec!["hr.payroll".into()],
            ..RunPolicy::default()
        };
        assert_eq!(guards(&payroll, &excluding), vec![]);
        payroll.run.flow = Some("etl.orders".into());
        assert_eq!(
            guards(&payroll, &excluding),
            vec![Reason::UnexportedHistory, Reason::UnemittedLineage]
        );
        none.lineage_emitted = true;
        assert_eq!(guards(&none, &emitting), vec![]);
        // A sensor's latest evaluator run is kept.
        none.automation_evaluator = true;
        assert_eq!(guards(&none, &emitting), vec![Reason::AutomationEvaluator]);
        // The current record of a slice keeps its run unless the policy
        // opts out; a pending consumer always does.
        let mut current = facts(&[(S::Succeeded, 1)]);
        current.current_records = 2;
        assert_eq!(guards(&current, &policy), vec![Reason::CurrentRecord]);
        let released = RunPolicy {
            release_current: true,
            ..RunPolicy::default()
        };
        assert_eq!(guards(&current, &released), vec![]);
        current.pending_consumers = 1;
        assert_eq!(guards(&current, &released), vec![Reason::PendingConsumer]);
        // A deferred run is not finished either.
        assert_eq!(outcome(&facts(&[(S::Deferred, 1)])), None);
    }
}
