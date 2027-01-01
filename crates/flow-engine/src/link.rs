//! Linked runs: a rerun is a submission with a parent run and a selection.
//!
//! The decision is pure over rows loaded in the first submission page's
//! transaction and is stored with the run (`run_link`), so every later page,
//! a continuation after a crash and a replay use the same one. Per task of
//! the new plan it says one of three things:
//!
//! - `run`: a fresh invocation of the new revision. Selected tasks, their
//!   downstream closure when asked, every task whose declaration (definition,
//!   inputs, output contract or edges) differs from the parent's and every
//!   dependant of such a task, and, when asked, the upstream tasks a selected
//!   task needs and the parent cannot supply.
//! - `bind`: the parent's accepted success is reused by receipt. The new
//!   invocation is `succeeded` and a `binding` row names the accepted commit;
//!   dependants read that acceptance and its outputs as their input evidence.
//!   Only an unchanged task with no re-executed ancestor whose parent outcome
//!   is a success with every declared output present, intact (size and
//!   content digest equal the recorded ones) and of the declared contract.
//! - `skip`: everything else (unselected tasks downstream of re-executed work
//!   without the downstream closure, unselected failures). `skipped` with
//!   failure `not_selected`.
//!
//! This carries the meaning of the route-based `plan_preview_rerun`
//! (`preview_rerun_source.rs`) and `Mode::LinkedResume`: a selected task must
//! have a decided parent outcome (`RERUN_UNCERTAIN`), a selected once-only
//! task that was admitted is not repeated by a rerun (`RERUN_ONCE_ONLY`),
//! and a selected task whose unselected predecessor has no retained success
//! blocks (`RERUN_MISSING_PREREQUISITE`) unless the upstream closure is asked.
//! A linked parent is allowed: its bindings resolve to the original commit.

use crate::plan::{self, Diagnostic, PlanSpec};
use crate::{ArtifactCheck, output_intact};
use flow_model::native_task::OutcomeStatus;
use flow_store_api::*;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

/// What a linked run re-executes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Rerun {
    pub parent: String,
    /// Selected tasks. Order and duplicates do not matter.
    pub seeds: Vec<String>,
    /// Also re-execute every dependant of a selected task.
    pub downstream: bool,
    /// Also re-execute the upstream tasks a selected task needs that the
    /// parent has no retained success for.
    pub upstream: bool,
    /// The slices to re-execute: a selection document
    /// (`{DOMAIN: {"keys": [..]} | {"range": [F, L]} | "all"}`) naming a
    /// subset of the parent's selection, or `None` for the parent's. It
    /// becomes the child's `context.partitions`; a task whose port slices
    /// it narrows re-executes on them and the rest bind, so a slice it
    /// leaves out keeps the parent's record.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partitions: Option<serde_json::Value>,
}

impl Rerun {
    /// The canonical request text stored in `run_link.request`.
    pub fn request(&self) -> String {
        let mut canonical = self.clone();
        canonical.seeds.sort();
        canonical.seeds.dedup();
        serde_json::to_string(&canonical).expect("rerun request serializes")
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Action {
    Run,
    Bind,
    Skip,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Reason {
    /// Named in the selection.
    Selected,
    /// A dependant of a selected task, with the downstream closure.
    Downstream,
    /// Needed by a re-executed task, with the upstream closure.
    Upstream,
    /// Absent from the parent or declared differently there.
    Changed,
    /// A dependant of a changed task.
    DependsOnChanged,
    /// The parent's accepted success, bound by receipt.
    Reused,
    /// Neither selected nor reusable.
    NotSelected,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskDecision {
    pub task: String,
    pub action: Action,
    pub reason: Reason,
    /// For `bind`: the run whose acceptance is bound and its commit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_run: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit: Option<String>,
}

/// The per-task decision of a linked run, in plan task order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RerunDecision {
    pub parent: String,
    pub parent_revision: String,
    pub tasks: Vec<TaskDecision>,
}

impl RerunDecision {
    pub fn document(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("rerun decision serializes")
    }

    pub fn parse(document: &[u8]) -> Option<Self> {
        serde_json::from_slice(document).ok()
    }

    pub fn task(&self, task: &str) -> Option<&TaskDecision> {
        self.tasks
            .binary_search_by(|decision| decision.task.as_str().cmp(task))
            .ok()
            .map(|at| &self.tasks[at])
    }

    pub fn count(&self, action: Action) -> usize {
        self.tasks.iter().filter(|t| t.action == action).count()
    }
}

/// One parent invocation as the decision sees it.
pub struct ParentTask {
    pub row: InvocationRow,
    /// The accepted success this invocation carries: `(source run, commit)`.
    pub success: Option<(String, String)>,
    /// Outputs of that commit.
    pub outputs: Vec<OutputRow>,
    /// Every one of those outputs still has its recorded bytes: an inline
    /// value in its row, an external one in its artifact store.
    pub intact: bool,
    /// When value retention let one of those outputs go: the policy
    /// generation of its `expired` record.
    pub expired: Option<i64>,
}

/// Everything the decision reads, loaded from one transaction.
pub struct Parent {
    pub run: RunRow,
    pub plan: PlanSpec,
    pub tasks: BTreeMap<String, ParentTask>,
}

fn diagnostic(code: &'static str, task: Option<&str>, message: impl Into<String>) -> Diagnostic {
    Diagnostic {
        code,
        task: task.map(str::to_owned),
        message: message.into(),
    }
}

/// Load what [`decide`] reads. `Ok(None)` when the parent run is unknown.
pub fn load<T: Tx + ?Sized>(
    tx: &mut T,
    parent: &str,
    check: Option<&ArtifactCheck>,
) -> StoreResult<Option<Parent>> {
    let Some(summary) = tx.load_run_summary(parent)? else {
        return Ok(None);
    };
    let run = summary.run;
    let document = tx
        .load_plan(&run.revision)?
        .ok_or_else(|| StoreError::Corrupt(format!("run {parent} without its plan")))?;
    let plan = PlanSpec::parse(&document)
        .ok_or_else(|| StoreError::Corrupt(format!("plan of run {parent} does not parse")))?;
    let link = match tx.load_run_link(parent)? {
        Some(row) => Some(RerunDecision::parse(&row.decision).ok_or_else(|| {
            StoreError::Corrupt(format!("link decision of run {parent} does not parse"))
        })?),
        None => None,
    };
    let mut tasks = BTreeMap::new();
    let mut after: Option<String> = None;
    loop {
        let page = tx.load_run_page(parent, after.as_deref(), 256)?;
        let Some(last) = page.tasks.last() else { break };
        after = Some(last.0.id.task.clone());
        for (row, attempt) in page.tasks {
            let bound = link
                .as_ref()
                .and_then(|decision| decision.task(&row.id.task))
                .filter(|decision| decision.action == Action::Bind)
                .and_then(|decision| decision.source_run.clone().zip(decision.commit.clone()));
            let success = if row.state != InvocationState::Succeeded {
                None
            } else if let Some(bound) = bound {
                tx.load_attempt_by_commit(&bound.1)?
                    .filter(|attempt| attempt.status == Some(OutcomeStatus::Succeeded))
                    .map(|_| bound)
            } else {
                attempt
                    .filter(|attempt| attempt.status == Some(OutcomeStatus::Succeeded))
                    .and_then(|attempt| attempt.commit)
                    .map(|commit| (parent.to_owned(), commit))
            };
            let outputs = match &success {
                Some((_, commit)) => tx.load_outputs(commit)?,
                None => Vec::new(),
            };
            let expired = match (&success, outputs.iter().any(|o| o.expired_at_ms.is_some())) {
                (Some((_, commit)), true) => Some(
                    tx.load_inputs(std::slice::from_ref(commit))?
                        .unavailable
                        .iter()
                        .filter(|record| record.fault == InputFault::Expired)
                        .filter_map(|record| record.policy_generation)
                        .max()
                        .unwrap_or(0),
                ),
                _ => None,
            };
            tasks.insert(
                row.id.task.clone(),
                ParentTask {
                    row,
                    success,
                    intact: outputs.iter().all(|output| output_intact(output, check)),
                    expired,
                    outputs,
                },
            );
        }
    }
    Ok(Some(Parent { run, plan, tasks }))
}

/// Every declared output is present, of the declared contract, and its
/// bytes still have the recorded size and content digest.
fn outputs_intact(spec: &plan::TaskSpec, before: &ParentTask) -> bool {
    before.intact
        && spec.outputs.iter().all(|slot| {
            let found = before
                .outputs
                .iter()
                .find(|output| output.slot == slot.slot);
            match found {
                Some(output) => output.codec_contract == slot.codec_contract,
                None => !slot.required,
            }
        })
}

/// The port-slices digest an invocation stored at submission, if it has
/// partitions.
fn stored_digest(row: &InvocationRow) -> Option<String> {
    crate::assets::TaskAssets::parse(&row.assets)
        .and_then(|assets| assets.partitions)
        .map(|partitions| partitions.digest)
}

/// The decision of a linked run of `plan` from `parent`. `slices` is the
/// port-slices digest of each partitioned task of the new run
/// ([`crate::partition::TaskSlices::digest`]): a task whose digest differs
/// from the one its parent invocation stored re-executes.
pub fn decide(
    plan: &PlanSpec,
    rerun: &Rerun,
    parent: &Parent,
    slices: &BTreeMap<String, String>,
) -> Result<RerunDecision, Vec<Diagnostic>> {
    let mut found = Vec::new();
    // Inheriting a parent's sealed children is not built: a run with an
    // expansion is continued, not rerun.
    if !plan.expand.is_empty() {
        return Err(vec![diagnostic(
            crate::expansion::RERUN_EXPANSION_UNSUPPORTED,
            None,
            "a plan with keyed children is not rerun; resume the run, or run it again",
        )]);
    }
    if !parent.run.sealed {
        found.push(diagnostic(
            "RERUN_PARENT_UNSEALED",
            None,
            format!("parent run {} is still being submitted", parent.run.run),
        ));
    }
    let index: BTreeMap<&str, &plan::TaskSpec> =
        plan.tasks.iter().map(|t| (t.task.as_str(), t)).collect();
    let seeds: BTreeSet<&str> = rerun.seeds.iter().map(String::as_str).collect();
    if seeds.is_empty() {
        found.push(diagnostic(
            "RERUN_EMPTY_SELECTION",
            None,
            "a rerun selects at least one task",
        ));
    }
    for seed in &seeds {
        if !index.contains_key(seed) {
            found.push(diagnostic(
                "RERUN_UNKNOWN_TASK",
                Some(seed),
                "the selected task is not in the plan",
            ));
        }
    }
    if !found.is_empty() {
        return Err(found);
    }
    let parent_specs: BTreeMap<&str, &plan::TaskSpec> = parent
        .plan
        .tasks
        .iter()
        .map(|t| (t.task.as_str(), t))
        .collect();
    let mut successors: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for spec in &plan.tasks {
        for edge in &spec.after {
            successors
                .entry(edge.predecessor.as_str())
                .or_default()
                .push(spec.task.as_str());
        }
    }
    let changed = |spec: &plan::TaskSpec| match (
        parent.tasks.get(&spec.task),
        parent_specs.get(spec.task.as_str()),
    ) {
        (Some(before), Some(declared)) => {
            before.row.checkpoint != spec.checkpoint
                || before.row.definition != spec.definition
                || before.row.inputs != spec.inputs
                || before.row.output_contract != plan::output_contract(&plan.stored_slots(spec)).1
                || declared.after != spec.after
                || stored_digest(&before.row) != slices.get(&spec.task).cloned()
        }
        _ => true,
    };
    let mut run: BTreeMap<&str, Reason> = BTreeMap::new();
    for seed in &seeds {
        run.insert(seed, Reason::Selected);
    }
    if rerun.downstream {
        closure(
            &successors,
            &mut run,
            seeds.iter().copied().collect(),
            Reason::Downstream,
        );
    }
    let changes: Vec<&str> = plan
        .tasks
        .iter()
        .filter(|spec| changed(spec))
        .map(|spec| spec.task.as_str())
        .collect();
    for task in &changes {
        run.entry(task).or_insert(Reason::Changed);
    }
    closure(&successors, &mut run, changes, Reason::DependsOnChanged);
    // A task binds only when none of its ancestors re-executes; tasks are
    // in topological order, so one forward pass decides it.
    let topological = topological(plan);
    let bindable = |spec: &plan::TaskSpec| {
        parent
            .tasks
            .get(&spec.task)
            .is_some_and(|before| before.success.is_some() && outputs_intact(spec, before))
    };
    let missing = loop {
        let mut tainted: BTreeSet<&str> = BTreeSet::new();
        for task in &topological {
            let spec = index[task];
            if run.contains_key(task)
                || spec
                    .after
                    .iter()
                    .any(|e| tainted.contains(e.predecessor.as_str()))
            {
                tainted.insert(task);
            }
        }
        // Unselected predecessors of re-executed tasks that cannot bind.
        let mut missing: Vec<(&str, &str)> = Vec::new();
        for task in run.keys() {
            for edge in &index[task].after {
                let predecessor = edge.predecessor.as_str();
                if !run.contains_key(predecessor)
                    && (tainted.contains(predecessor) || !bindable(index[predecessor]))
                {
                    missing.push((task, predecessor));
                }
            }
        }
        if !rerun.upstream || missing.is_empty() {
            break missing;
        }
        for (_, predecessor) in missing {
            run.insert(predecessor, Reason::Upstream);
        }
    };
    for (task, predecessor) in missing {
        let expired = parent
            .tasks
            .get(predecessor)
            .and_then(|before| before.expired);
        found.push(match expired {
            Some(generation) => diagnostic(
                "RERUN_INPUT_EXPIRED",
                Some(task),
                format!(
                    "the value of predecessor {predecessor} in run {} is expired \
                     (fault expired, value retention policy generation {generation}); \
                     include upstream to run its producer again, or restore it",
                    parent.run.run
                ),
            ),
            None => diagnostic(
                "RERUN_MISSING_PREREQUISITE",
                Some(task),
                format!(
                    "predecessor {predecessor} has no retained, intact success in run {} \
                     and is not selected; select it or include upstream",
                    parent.run.run
                ),
            ),
        });
    }
    for task in run.keys() {
        let Some(before) = parent.tasks.get(*task) else {
            continue;
        };
        if !before.row.state.is_terminal() {
            found.push(diagnostic(
                "RERUN_UNCERTAIN",
                Some(task),
                format!(
                    "the parent invocation is {} and its outcome is not decided",
                    before.row.state.as_str()
                ),
            ));
        } else if index[task].once && before.row.epoch > 0 {
            found.push(diagnostic(
                "RERUN_ONCE_ONLY",
                Some(task),
                "a once-only task that was admitted is not repeated by a rerun",
            ));
        }
    }
    if !found.is_empty() {
        return Err(found);
    }
    let mut tainted: BTreeSet<&str> = BTreeSet::new();
    let mut decided: BTreeMap<&str, TaskDecision> = BTreeMap::new();
    for task in &topological {
        let spec = index[task];
        let upstream_runs = spec
            .after
            .iter()
            .any(|e| tainted.contains(e.predecessor.as_str()));
        let decision = if let Some(reason) = run.get(task) {
            tainted.insert(task);
            TaskDecision {
                task: task.to_string(),
                action: Action::Run,
                reason: *reason,
                source_run: None,
                commit: None,
            }
        } else if !upstream_runs && bindable(spec) {
            let (source, commit) = parent.tasks[*task].success.clone().expect("bindable");
            TaskDecision {
                task: task.to_string(),
                action: Action::Bind,
                reason: Reason::Reused,
                source_run: Some(source),
                commit: Some(commit),
            }
        } else {
            if upstream_runs {
                tainted.insert(task);
            }
            TaskDecision {
                task: task.to_string(),
                action: Action::Skip,
                reason: Reason::NotSelected,
                source_run: None,
                commit: None,
            }
        };
        decided.insert(task, decision);
    }
    Ok(RerunDecision {
        parent: parent.run.run.clone(),
        parent_revision: parent.run.revision.clone(),
        tasks: decided.into_values().collect(),
    })
}

/// Add every transitive dependant of `start` not yet in `into`.
fn closure<'a>(
    successors: &BTreeMap<&'a str, Vec<&'a str>>,
    into: &mut BTreeMap<&'a str, Reason>,
    start: Vec<&'a str>,
    reason: Reason,
) {
    let mut stack = start;
    while let Some(task) = stack.pop() {
        for next in successors.get(task).into_iter().flatten() {
            if !into.contains_key(next) {
                into.insert(next, reason);
                stack.push(next);
            }
        }
    }
}

/// Plan tasks with every predecessor before its dependants. The plan is
/// validated acyclic before this runs.
fn topological(plan: &PlanSpec) -> Vec<&str> {
    let mut done: BTreeSet<&str> = BTreeSet::new();
    let mut order = Vec::with_capacity(plan.tasks.len());
    while order.len() < plan.tasks.len() {
        let before = order.len();
        for spec in &plan.tasks {
            if !done.contains(spec.task.as_str())
                && spec
                    .after
                    .iter()
                    .all(|e| done.contains(e.predecessor.as_str()))
            {
                done.insert(spec.task.as_str());
                order.push(spec.task.as_str());
            }
        }
        assert!(order.len() > before, "validated plans are acyclic");
    }
    order
}

/// How a task of a run counts in its dependants' trigger rules when the
/// run is submitted: as [`initial_state`] starts it, `succeeded` when bound,
/// `skipped` when skipped, otherwise open. `decision` is the run's link
/// decision, `None` for a run that is not linked.
pub fn initial_outcome(decision: Option<&RerunDecision>, task: &str) -> PredecessorOutcome {
    match decision
        .and_then(|decision| decision.task(task))
        .map(|d| d.action)
    {
        Some(Action::Bind) => PredecessorOutcome::Succeeded,
        Some(Action::Skip) => PredecessorOutcome::Skipped,
        _ => PredecessorOutcome::Open,
    }
}

/// The state a linked run's invocation starts in.
/// `producers` are the tasks the invocation has `asset` edges from: they
/// order only, so a producer that is bound or skipped (terminal from the
/// start) does not hold the task back.
pub fn initial_state(
    decision: &RerunDecision,
    spec: &plan::TaskSpec,
    producers: &[String],
) -> InvocationState {
    let decided = |task: &str, ready: &[Action]| {
        decision
            .task(task)
            .is_some_and(|d| ready.contains(&d.action))
    };
    match decision.task(&spec.task).map(|d| d.action) {
        Some(Action::Bind) => InvocationState::Succeeded,
        Some(Action::Skip) => InvocationState::Skipped,
        _ if spec
            .after
            .iter()
            .all(|edge| decided(&edge.predecessor, &[Action::Bind]))
            && producers
                .iter()
                .all(|producer| decided(producer, &[Action::Bind, Action::Skip])) =>
        {
            InvocationState::Ready
        }
        _ => InvocationState::Waiting,
    }
}

/// A rerun's `partitions` names a slice, or a domain, its parent's
/// selection does not.
pub const RERUN_PARTITION_OUTSIDE_PARENT: &str = "RERUN_PARTITION_OUTSIDE_PARENT";

/// The failure recorded on an invocation a linked run skips.
pub const NOT_SELECTED: &str = "not_selected";

/// The run context key listing the tasks a run never executes
/// (`run.context.exclude`, part of the run's identity): an automatic
/// backfill's members carry the flow's tasks marked `backfill: false`
/// (AU-10). It only removes work; nothing selects a task on its own.
pub const EXCLUDE: &str = "exclude";
/// An exclusion names a task the plan does not have.
pub const EXCLUDE_UNKNOWN_TASK: &str = "EXCLUDE_UNKNOWN_TASK";
/// An exclusion leaves no task to run.
pub const EXCLUDE_EMPTY: &str = "EXCLUDE_EMPTY";

/// The tasks a run excluding `exclude` never runs: those tasks and every
/// transitive dependant of them (a dependant would lack its input).
pub fn excluded<'a>(
    plan: &'a PlanSpec,
    exclude: &'a [String],
) -> Result<BTreeSet<&'a str>, Vec<Diagnostic>> {
    let known: BTreeSet<&str> = plan.tasks.iter().map(|t| t.task.as_str()).collect();
    let unknown: Vec<Diagnostic> = exclude
        .iter()
        .filter(|task| !known.contains(task.as_str()))
        .map(|task| {
            diagnostic(
                EXCLUDE_UNKNOWN_TASK,
                Some(task),
                "the exclusion names a task the plan does not have",
            )
        })
        .collect();
    if !unknown.is_empty() {
        return Err(unknown);
    }
    let mut successors: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for spec in &plan.tasks {
        for edge in &spec.after {
            successors
                .entry(edge.predecessor.as_str())
                .or_default()
                .push(spec.task.as_str());
        }
    }
    let mut out: BTreeMap<&str, Reason> = exclude
        .iter()
        .map(|task| (task.as_str(), Reason::NotSelected))
        .collect();
    let start = out.keys().copied().collect();
    closure(&successors, &mut out, start, Reason::NotSelected);
    if out.len() == known.len() {
        return Err(vec![diagnostic(
            EXCLUDE_EMPTY,
            None,
            "the exclusion leaves no task of the plan to run",
        )]);
    }
    Ok(out.into_keys().collect())
}

/// The decision of a fresh run excluding `exclude`: every task
/// [`excluded`] is skipped (`not_selected`), the rest run (`selected`).
/// Pure, so every submission page and replay recomputes it.
pub fn exclude(plan: &PlanSpec, exclude: &[String]) -> Result<Vec<TaskDecision>, Vec<Diagnostic>> {
    let never = excluded(plan, exclude)?;
    Ok(plan
        .tasks
        .iter()
        .map(|spec| {
            let skip = never.contains(spec.task.as_str());
            TaskDecision {
                task: spec.task.clone(),
                action: if skip { Action::Skip } else { Action::Run },
                reason: if skip {
                    Reason::NotSelected
                } else {
                    Reason::Selected
                },
                source_run: None,
                commit: None,
            }
        })
        .collect())
}

/// Narrow a linked run's decision to `exclude`: a task [`excluded`] that
/// the decision would re-execute is skipped (`not_selected`); a bound
/// success stays bound, since binding runs nothing.
pub fn restrict(
    plan: &PlanSpec,
    exclude: &[String],
    decision: &mut RerunDecision,
) -> Result<(), Vec<Diagnostic>> {
    let never = excluded(plan, exclude)?;
    for task in &mut decision.tasks {
        if task.action == Action::Run && never.contains(task.task.as_str()) {
            task.action = Action::Skip;
            task.reason = Reason::NotSelected;
        }
    }
    Ok(())
}

/// The run context key restricting a fresh run to some tasks
/// (`run.context.select`, part of the run's identity): `{"tasks": [..],
/// "assets": [..]}`. The selected tasks and the producers of the selected
/// assets run, with every task they need by an `after` edge; the rest are
/// skipped (`not_selected`). A task's asset inputs are not followed: guard
/// 8 reads the records that exist. A linked run ignores it (its rerun
/// selects).
pub const SELECT: &str = "select";
/// A selection names a task the plan does not have.
pub const SELECT_UNKNOWN_TASK: &str = "SELECT_UNKNOWN_TASK";
/// A selection names an asset no task of the plan materializes.
pub const SELECT_UNKNOWN_ASSET: &str = "SELECT_UNKNOWN_ASSET";
/// A selection names no task and no asset.
pub const SELECT_EMPTY: &str = "SELECT_EMPTY";

/// A fresh run's selection (`run.context.select`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Select {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tasks: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub assets: Vec<String>,
}

/// The decision of a fresh run restricted to `select`: the seeds (selected
/// tasks and the producers of selected assets) run (`selected`), with their
/// transitive `after` predecessors (`upstream`); every other task is
/// skipped (`not_selected`). Pure, so every page and replay recomputes it.
pub fn select(plan: &PlanSpec, select: &Select) -> Result<Vec<TaskDecision>, Vec<Diagnostic>> {
    let known: BTreeSet<&str> = plan.tasks.iter().map(|t| t.task.as_str()).collect();
    let mut found = Vec::new();
    if select.tasks.is_empty() && select.assets.is_empty() {
        found.push(diagnostic(
            SELECT_EMPTY,
            None,
            "a run selection names at least one task or asset",
        ));
    }
    let mut run: BTreeMap<&str, Reason> = BTreeMap::new();
    for task in &select.tasks {
        match known.get(task.as_str()) {
            Some(name) => {
                run.insert(name, Reason::Selected);
            }
            None => found.push(diagnostic(
                SELECT_UNKNOWN_TASK,
                Some(task),
                "the run selection names a task the plan does not have",
            )),
        }
    }
    for asset in &select.assets {
        let producers: Vec<&str> = plan
            .tasks
            .iter()
            .filter(|spec| {
                plan.assets
                    .get(&spec.task)
                    .is_some_and(|assets| assets.outputs.contains_key(asset))
            })
            .map(|spec| spec.task.as_str())
            .collect();
        if producers.is_empty() {
            found.push(diagnostic(
                SELECT_UNKNOWN_ASSET,
                None,
                format!(
                    "the run selection names asset {asset}, which no task of the plan materializes"
                ),
            ));
        }
        for producer in producers {
            run.insert(producer, Reason::Selected);
        }
    }
    if !found.is_empty() {
        return Err(found);
    }
    let mut predecessors: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for spec in &plan.tasks {
        for edge in &spec.after {
            predecessors
                .entry(spec.task.as_str())
                .or_default()
                .push(edge.predecessor.as_str());
        }
    }
    let start = run.keys().copied().collect();
    closure(&predecessors, &mut run, start, Reason::Upstream);
    Ok(plan
        .tasks
        .iter()
        .map(|spec| {
            let reason = run.get(spec.task.as_str()).copied();
            TaskDecision {
                task: spec.task.clone(),
                action: if reason.is_some() {
                    Action::Run
                } else {
                    Action::Skip
                },
                reason: reason.unwrap_or(Reason::NotSelected),
                source_run: None,
                commit: None,
            }
        })
        .collect())
}

/// What a fresh run's selection narrows a subsettable producer to: for
/// each task whose asset slots are optional (it returns any nonempty
/// subset of its assets) and that produces a selected asset, the selected
/// keys it declares. Its invocation then has only those asset slots, each
/// required, and only the checks over them ([`narrow`]). Any other
/// producer of a selected asset records all of its assets: its invocation
/// is indivisible. Pure, like [`select`].
pub fn narrowed(plan: &PlanSpec, select: &Select) -> BTreeMap<String, BTreeSet<String>> {
    let mut found: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for spec in &plan.tasks {
        let Some(assets) = plan.assets.get(&spec.task) else {
            continue;
        };
        let optional = |slot: &str| {
            spec.outputs
                .iter()
                .any(|contract| contract.slot == slot && !contract.required)
        };
        let subsettable =
            !assets.outputs.is_empty() && assets.outputs.values().all(|slot| optional(slot));
        if !subsettable {
            continue;
        }
        let keys: BTreeSet<String> = select
            .assets
            .iter()
            .filter(|key| assets.outputs.contains_key(*key))
            .cloned()
            .collect();
        if !keys.is_empty() {
            found.insert(spec.task.clone(), keys);
        }
    }
    found
}

/// A subsettable producer's stored slots and asset declaration narrowed to
/// `keys` ([`narrowed`]): its other asset slots and the checks over them
/// are left out, and each kept asset slot is required.
pub fn narrow(
    slots: Vec<plan::SlotContract>,
    assets: &crate::assets::TaskAssets,
    keys: &BTreeSet<String>,
) -> (Vec<plan::SlotContract>, crate::assets::TaskAssets) {
    let kept: BTreeSet<&str> = assets
        .outputs
        .iter()
        .filter(|(asset, _)| keys.contains(*asset))
        .map(|(_, slot)| slot.as_str())
        .collect();
    let slots = slots
        .into_iter()
        .filter(|slot| assets.asset_of(&slot.slot).is_none() || kept.contains(slot.slot.as_str()))
        .map(|slot| plan::SlotContract {
            required: slot.required || kept.contains(slot.slot.as_str()),
            ..slot
        })
        .collect();
    let narrowed = crate::assets::TaskAssets {
        outputs: assets
            .outputs
            .iter()
            .filter(|(asset, _)| keys.contains(*asset))
            .map(|(asset, slot)| (asset.clone(), slot.clone()))
            .collect(),
        checks: assets
            .checks
            .iter()
            .filter(|(_, check)| keys.contains(&check.asset))
            .map(|(name, check)| (name.clone(), check.clone()))
            .collect(),
        partitions: assets.partitions.clone(),
        expands: None,
    };
    (slots, narrowed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::{EdgeSpec, TaskSpec};
    use flow_model::identity::blob_digest;
    use flow_model::native_task::LossPolicy;

    fn task(name: &str, after: &[&str]) -> TaskSpec {
        TaskSpec {
            task: name.into(),
            definition: blob_digest(name.as_bytes()),
            inputs: blob_digest(b"input"),
            outputs: Vec::new(),
            loss_policy: LossPolicy::Hold,
            queue: plan::DEFAULT_QUEUE.into(),
            trigger_rule: TriggerRule::AllSuccess,
            retry: None,
            deadline_at_ms: None,
            attempt_timeout_ms: None,
            after: after.iter().map(|p| EdgeSpec::control(p)).collect(),
            writes: Vec::new(),
            once: false,
            checkpoint: None,
        }
    }

    /// a -> b -> c, and d alone.
    fn plan() -> PlanSpec {
        PlanSpec::new(vec![
            task("a", &[]),
            task("b", &["a"]),
            task("c", &["b"]),
            task("d", &[]),
        ])
    }

    fn names(names: &[&str]) -> Vec<String> {
        names.iter().map(|name| name.to_string()).collect()
    }

    fn slot(name: &str, required: bool) -> plan::SlotContract {
        plan::SlotContract {
            slot: name.into(),
            codec_contract: "plain".into(),
            required,
            keyed: false,
        }
    }

    #[test]
    fn a_selection_narrows_only_a_subsettable_producer_to_its_keys() {
        use crate::assets::{CheckSpec, TaskAssets};
        let mut subset = task("a", &[]);
        subset.outputs = vec![
            slot("east", false),
            slot("west", false),
            slot("result", true),
        ];
        let mut whole = task("d", &[]);
        whole.outputs = vec![slot("only", true), slot("more", false)];
        let mut plan = PlanSpec::new(vec![subset.clone(), whole, task("b", &["a"])]);
        let declared = |pairs: &[(&str, &str)]| TaskAssets {
            outputs: pairs
                .iter()
                .map(|(key, slot)| (key.to_string(), slot.to_string()))
                .collect(),
            ..TaskAssets::default()
        };
        let mut regions = declared(&[("s:east", "east"), ("s:west", "west")]);
        for (name, key) in [("east_ok", "s:east"), ("west_ok", "s:west")] {
            regions.checks.insert(
                name.into(),
                CheckSpec {
                    asset: key.into(),
                    severity: flow_store_api::CheckSeverity::Error,
                },
            );
        }
        plan.assets.insert("a".into(), regions.clone());
        plan.assets.insert(
            "d".into(),
            declared(&[("s:only", "only"), ("s:more", "more")]),
        );
        let select = Select {
            tasks: Vec::new(),
            assets: names(&["s:west", "s:only"]),
        };
        // `d` has a required asset slot: its invocation is indivisible.
        let found = narrowed(&plan, &select);
        assert_eq!(
            found,
            BTreeMap::from([("a".to_owned(), BTreeSet::from(["s:west".to_owned()]))])
        );
        let (slots, assets) = narrow(subset.outputs, &regions, &found["a"]);
        assert_eq!(slots, vec![slot("west", true), slot("result", true)]);
        assert_eq!(
            assets.outputs,
            BTreeMap::from([("s:west".to_owned(), "west".to_owned())])
        );
        assert_eq!(assets.checks.keys().collect::<Vec<_>>(), ["west_ok"]);
        assert!(narrowed(&plan, &Select::default()).is_empty());
    }

    #[test]
    fn an_exclusion_skips_the_task_and_its_dependants() {
        let decided: Vec<(String, Action, Reason)> = exclude(&plan(), &names(&["b"]))
            .unwrap()
            .into_iter()
            .map(|t| (t.task, t.action, t.reason))
            .collect();
        assert_eq!(
            decided,
            vec![
                ("a".into(), Action::Run, Reason::Selected),
                ("b".into(), Action::Skip, Reason::NotSelected),
                ("c".into(), Action::Skip, Reason::NotSelected),
                ("d".into(), Action::Run, Reason::Selected),
            ]
        );
    }

    #[test]
    fn unknown_tasks_and_exclusions_of_everything_are_refused() {
        let code = |exclude: &[&str]| -> Vec<&'static str> {
            excluded(&plan(), &names(exclude))
                .unwrap_err()
                .into_iter()
                .map(|d| d.code)
                .collect()
        };
        assert_eq!(code(&["z"]), vec![EXCLUDE_UNKNOWN_TASK]);
        assert_eq!(code(&["a", "d"]), vec![EXCLUDE_EMPTY]);
    }

    #[test]
    fn a_rerun_never_re_executes_an_excluded_task() {
        let mut decision = RerunDecision {
            parent: "p".into(),
            parent_revision: "r".into(),
            tasks: ["a", "b", "c", "d"]
                .into_iter()
                .map(|task| TaskDecision {
                    task: task.into(),
                    action: Action::Run,
                    reason: Reason::Selected,
                    source_run: None,
                    commit: None,
                })
                .collect(),
        };
        restrict(&plan(), &names(&["b"]), &mut decision).unwrap();
        let actions: Vec<Action> = decision.tasks.iter().map(|t| t.action).collect();
        assert_eq!(
            actions,
            vec![Action::Run, Action::Skip, Action::Skip, Action::Run]
        );
    }

    #[test]
    fn a_selection_runs_its_seeds_and_what_they_need() {
        let mut plan = plan();
        plan.assets.insert(
            "c".into(),
            crate::assets::TaskAssets {
                outputs: [("report".to_string(), "out".to_string())].into(),
                ..Default::default()
            },
        );
        let decided = |chosen: &Select| -> Vec<(String, Action, Reason)> {
            select(&plan, chosen)
                .unwrap()
                .into_iter()
                .map(|t| (t.task, t.action, t.reason))
                .collect()
        };
        assert_eq!(
            decided(&Select {
                tasks: names(&["b"]),
                assets: Vec::new()
            }),
            vec![
                ("a".into(), Action::Run, Reason::Upstream),
                ("b".into(), Action::Run, Reason::Selected),
                ("c".into(), Action::Skip, Reason::NotSelected),
                ("d".into(), Action::Skip, Reason::NotSelected),
            ]
        );
        let by_asset = decided(&Select {
            tasks: Vec::new(),
            assets: names(&["report"]),
        });
        assert_eq!(by_asset[2], ("c".into(), Action::Run, Reason::Selected));
        assert_eq!(by_asset[3].1, Action::Skip);
        let codes = |chosen: Select| -> Vec<&'static str> {
            select(&plan, &chosen)
                .unwrap_err()
                .into_iter()
                .map(|found| found.code)
                .collect()
        };
        assert_eq!(codes(Select::default()), vec![SELECT_EMPTY]);
        assert_eq!(
            codes(Select {
                tasks: names(&["z"]),
                assets: names(&["nothing"])
            }),
            vec![SELECT_UNKNOWN_TASK, SELECT_UNKNOWN_ASSET]
        );
    }
}
