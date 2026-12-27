//! Guard 9's gate as a plan declares it, as an invocation stores it and as
//! a claim reads it (R32-M4-04): `task` and `asset` subjects.
//!
//! - A plan declares a task's gate in [`crate::PlanSpec::requires`]; the
//!   [`problem`] of each is a plan diagnostic. A `task` subject is a
//!   predecessor of the gated task (the lowering adds the control edge),
//!   so guard 4 normally waits for it before guard 9 reads it.
//! - Submission stores [`GateSpec::text`] as `invocation.gate`: `{}`
//!   without a gate, else `{"requires": GATE}` with every default spelled
//!   out. It is fixed with the invocation.
//! - A claim fills [`flow_store_api::ClaimContext::gate`] ([`query`] and
//!   [`commits`] say what to read), and [`evaluate`] judges the gate from
//!   it, purely. `decide::guard_gate` turns the value into a verdict; an
//!   admission or a settlement keeps the evaluated tree as one
//!   `order_decision` row ([`decision`]) in the claim transaction.
//!
//! Facts of a subject at the cut:
//! - **task**: pending (unknown) while not terminal, held while `held`.
//!   A terminal task has `succeeded` when its accepted (or bound) outcome
//!   succeeded, `materialized` when that commit recorded a
//!   materialization, and `checked` when it did and every `error`-severity
//!   check of each of its materializations passed in that same commit. Any
//!   other terminal state has no facts.
//! - **asset**: pending while an active (`reserved` or `held`) write
//!   reservation overlaps it; else `materialized` while it has a
//!   whole-asset materialization and `checked` while that
//!   materialization's own commit passed every `error`-severity check. A
//!   verdict of an earlier version never answers for a newer one (S08).

use crate::evidence::{self, Checks, Fact, Gate, GateSubjects, Node, Standing, Subject};
use crate::plan::{Diagnostic, PlanSpec, TaskSpec};
use flow_model::native_task::OutcomeStatus;
use flow_store_api::orders::{
    AssetLeaf, AssetStanding, GateQuery, MAX_GATE_DECISION, OrderDecisionKind, OrderDecisionRow,
    OrderMutation,
};
use flow_store_api::{
    CheckResultRow, ClaimContext, InvocationState, MaterializationRow, Mutation, StoreError,
};
use serde_json::{Value as Json, json};
use std::collections::BTreeSet;

/// A gate naming a task that is not in the plan, or one that is not a
/// predecessor of the gated task.
pub const GATE_UNKNOWN_TASK: &str = "GATE_UNKNOWN_TASK";

/// `failure` of a task a gate settled `skipped`.
pub const FAILURE_GATE_UNSATISFIED: &str = "gate_unsatisfied";
/// `failure` of a task a gate settled `upstream_failed`.
pub const FAILURE_GATE_FAILED: &str = "gate_failed";

/// The stored gate of one invocation (`invocation.gate`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GateSpec {
    /// The declared gate, if any.
    pub requires: Option<Gate>,
}

impl GateSpec {
    /// The gate `plan` declares for `task`. A declaration that does not
    /// parse is the plan validation's to refuse.
    pub fn of(plan: &PlanSpec, task: &str) -> Self {
        Self {
            requires: plan
                .requires
                .get(task)
                .and_then(|declared| Gate::parse(declared).ok()),
        }
    }

    /// The stored text: `{}` without a gate.
    pub fn text(&self) -> String {
        match &self.requires {
            None => "{}".to_owned(),
            Some(gate) => crate::project::canonical(&json!({"requires": gate.canonical()})),
        }
    }

    /// Parse a stored `invocation.gate`.
    pub fn parse(text: &str) -> Result<Self, StoreError> {
        let unreadable = || StoreError::Corrupt(format!("stored gate {text:?} does not parse"));
        let value: Json = serde_json::from_str(text).map_err(|_| unreadable())?;
        let Some(object) = value.as_object() else {
            return Err(unreadable());
        };
        let mut spec = Self::default();
        for (key, value) in object {
            match key.as_str() {
                "requires" => {
                    spec.requires = Some(Gate::parse(value).map_err(|_| unreadable())?);
                }
                _ => return Err(unreadable()),
            }
        }
        Ok(spec)
    }
}

/// Why the gate `declared` of `task` is not admissible in `plan`.
pub fn problem(plan: &PlanSpec, task: &TaskSpec, declared: &Json) -> Option<Diagnostic> {
    let refused = |code, message: String| {
        Some(Diagnostic {
            code,
            task: Some(task.task.clone()),
            message,
        })
    };
    let gate = match Gate::parse(declared) {
        Ok(gate) => gate,
        Err(refusal) => return refused(refusal.code, refusal.message),
    };
    for subject in gate.subjects() {
        let Subject::Task(name) = subject else {
            continue;
        };
        if !plan.tasks.iter().any(|known| known.task == name) {
            return refused(
                GATE_UNKNOWN_TASK,
                format!("the gate names task {name}, which is not a task of this plan"),
            );
        }
        if !task.after.iter().any(|edge| edge.predecessor == name) {
            return refused(
                GATE_UNKNOWN_TASK,
                format!(
                    "the gate names task {name}, which is not a predecessor of {}: \
                     a task subject is also an edge in after",
                    task.task
                ),
            );
        }
    }
    None
}

/// The stored gate of the claim's invocation; `None` without one.
pub fn stored(ctx: &ClaimContext) -> Result<Option<Gate>, StoreError> {
    if ctx.invocation.gate == "{}" {
        return Ok(None);
    }
    Ok(GateSpec::parse(&ctx.invocation.gate)?.requires)
}

/// What [`flow_store_api::Tx::load_gate`] is asked for `gate`: one
/// whole-asset leaf per asset subject, in subject order.
pub fn query(gate: &Gate) -> GateQuery {
    GateQuery {
        streams: Vec::new(),
        assets: gate
            .subjects()
            .into_iter()
            .filter_map(|subject| match subject {
                Subject::Asset(asset) => Some(AssetLeaf {
                    asset,
                    partition: None,
                }),
                Subject::Task(_) => None,
            })
            .collect(),
    }
}

/// The accepted commits of the gate's task subjects whose records
/// ([`flow_store_api::Tx::load_asset_records`]) the claim reads.
pub fn commits(gate: &Gate, ctx: &ClaimContext) -> Vec<String> {
    let mut out = BTreeSet::new();
    for subject in gate.subjects() {
        if let Subject::Task(name) = subject
            && let Some(accepted) = predecessor(ctx, &name).and_then(|p| p.acceptance.as_ref())
        {
            out.insert(accepted.commit.clone());
        }
    }
    out.into_iter().collect()
}

fn predecessor<'a>(ctx: &'a ClaimContext, task: &str) -> Option<&'a flow_store_api::Predecessor> {
    ctx.predecessors
        .iter()
        .find(|predecessor| predecessor.edge.binding == 0 && predecessor.edge.predecessor == task)
}

fn evidence_of(pairs: &[(&str, Json)]) -> serde_json::Map<String, Json> {
    pairs
        .iter()
        .map(|(key, value)| ((*key).to_owned(), value.clone()))
        .collect()
}

/// Add `checked` to `facts` when every materialization passed its own
/// commit's `error`-severity checks, or name the first that did not.
fn judge_checks(
    materializations: &[&MaterializationRow],
    checks: &[CheckResultRow],
    facts: &mut BTreeSet<Fact>,
    evidence: &mut serde_json::Map<String, Json>,
) {
    if materializations.is_empty() {
        return;
    }
    facts.insert(Fact::Materialized);
    let unpassed = materializations.iter().find_map(|record| {
        match Checks::of(&record.asset, record.partition.as_deref(), checks) {
            Checks::Passed => None,
            Checks::Unpassed { check, verdict } => Some((check, verdict)),
        }
    });
    match unpassed {
        None => {
            facts.insert(Fact::Checked);
        }
        Some((check, verdict)) => {
            evidence.insert("check".into(), json!(check));
            evidence.insert("verdict".into(), json!(verdict.as_str()));
        }
    }
}

fn task_standing(ctx: &ClaimContext, task: &str) -> Option<Standing> {
    let predecessor = predecessor(ctx, task)?;
    let state = predecessor.state;
    let mut standing = Standing {
        evidence: evidence_of(&[("state", json!(state.as_str()))]),
        ..Standing::default()
    };
    if !state.is_terminal() {
        standing.pending = true;
        standing.held = state == InvocationState::Held;
        return Some(standing);
    }
    match &predecessor.acceptance {
        Some(accepted)
            if state == InvocationState::Succeeded
                && accepted.status == OutcomeStatus::Succeeded =>
        {
            standing.facts.insert(Fact::Succeeded);
            standing
                .evidence
                .insert("commit".into(), json!(accepted.commit));
            // Records not read leave the leaf unknown, never false.
            let (materializations, checks) = ctx.gate.records.get(&accepted.commit)?;
            let own: Vec<&MaterializationRow> = materializations.iter().collect();
            judge_checks(&own, checks, &mut standing.facts, &mut standing.evidence);
        }
        _ => {}
    }
    Some(standing)
}

fn asset_standing(read: &AssetStanding) -> Standing {
    let mut standing = Standing::default();
    if read.reserved {
        standing.pending = true;
        standing.evidence.insert("reserved".into(), json!(true));
    }
    if let Some(record) = &read.materialization {
        standing.evidence.insert(
            "version".into(),
            json!([record.accepted_at_ms, record.commit]),
        );
        judge_checks(
            &[record],
            &read.checks,
            &mut standing.facts,
            &mut standing.evidence,
        );
    }
    standing
}

/// The standing of every subject of `gate` at the claim's cut.
pub fn subjects(gate: &Gate, ctx: &ClaimContext) -> GateSubjects {
    let mut out = GateSubjects::default();
    let mut assets = ctx.gate.context.assets.iter();
    for subject in gate.subjects() {
        let standing = match &subject {
            Subject::Task(task) => task_standing(ctx, task),
            Subject::Asset(_) => assets.next().map(asset_standing),
        };
        if let Some(standing) = standing {
            out.standings.insert(subject, standing);
        }
    }
    out
}

/// The stored gate and its evaluation at the claim's cut; `None` without
/// a gate.
pub fn evaluate(ctx: &ClaimContext) -> Result<Option<(Gate, Node)>, StoreError> {
    let Some(gate) = stored(ctx)? else {
        return Ok(None);
    };
    let node = evidence::evaluate_gate(&gate, &subjects(&gate, ctx));
    Ok(Some((gate, node)))
}

/// The retained text of an evaluated tree, at most [`MAX_GATE_DECISION`]
/// bytes: the whole tree, or, when that is longer, its value and decisive
/// leaf marked `truncated`.
pub fn decision_text(gate: &Gate, node: &Node) -> String {
    let whole = crate::project::canonical(&node.json);
    if whole.len() <= MAX_GATE_DECISION {
        return whole;
    }
    let (_, leaf) = gate.decisive(&node.json);
    let reduced = crate::project::canonical(&json!({
        "value": node.value.as_str(),
        "decisive": leaf,
        "truncated": true,
    }));
    if reduced.len() <= MAX_GATE_DECISION {
        return reduced;
    }
    crate::project::canonical(&json!({"value": node.value.as_str(), "truncated": true}))
}

/// Guard 9's retained decision for the claim's invocation at `epoch` (the
/// new epoch of an admission, the unchanged one of a settlement).
pub fn decision(
    ctx: &ClaimContext,
    kind: OrderDecisionKind,
    epoch: i64,
    gate: &Gate,
    node: &Node,
) -> Mutation {
    Mutation::Orders(OrderMutation::InsertOrderDecision(OrderDecisionRow {
        run: ctx.invocation.id.run.clone(),
        task: ctx.invocation.id.task.clone(),
        epoch,
        kind,
        gates: decision_text(gate, node),
        cut_ms: ctx.now_ms,
        decided_at_ms: ctx.now_ms,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::evidence::{Response, Truth};

    fn gate(value: Json) -> Gate {
        Gate::parse(&value).unwrap()
    }

    use crate::decide::{GUARDS, Settlement, Verdict, Wait, verdicts};
    use flow_model::native_task::{InvocationId, LossPolicy};
    use flow_store_api::{
        AcceptanceRow, DeploymentRow, EdgeKind, EdgeRow, InvocationRow, Predecessor, RunRow,
        TriggerRule,
    };

    fn id(task: &str) -> InvocationId {
        InvocationId {
            run: "run".into(),
            revision: "rev".into(),
            task: task.into(),
        }
    }

    /// A ready `child` of `parent` whose stored gate is `gate`, `parent`
    /// standing in `state` with, when it succeeded, commit `c` that
    /// recorded `materialized` assets.
    fn context(gate: &Gate, state: InvocationState, materialized: bool) -> ClaimContext {
        let accepted = (state == InvocationState::Succeeded).then(|| AcceptanceRow {
            commit: "c".into(),
            invocation: id("parent"),
            epoch: 1,
            attempt: "a".into(),
            status: OutcomeStatus::Succeeded,
            outcome: String::new(),
            accepted_at_ms: 1,
        });
        let mut ctx = ClaimContext {
            now_ms: 100,
            deployment: DeploymentRow {
                namespace: "deployment".into(),
                incarnation: "i".into(),
                active: true,
                format: 217,
            },
            worker: None,
            run: RunRow {
                run: "run".into(),
                revision: "rev".into(),
                parameters: String::new(),
                created_at_ms: 0,
                deadline_at_ms: None,
                max_running: None,
                tasks: 2,
                sealed: true,
                cancel_requested_at_ms: None,
                flow: None,
                context: None,
            },
            invocation: InvocationRow {
                id: id("child"),
                state: InvocationState::Ready,
                epoch: 0,
                retries_used: 0,
                not_before_ms: 0,
                deadline_at_ms: None,
                attempt_timeout_ms: None,
                definition: String::new(),
                inputs: String::new(),
                output_contract: String::new(),
                output_slots: "[]".into(),
                loss_policy: LossPolicy::Hold,
                queue: "default".into(),
                trigger_rule: TriggerRule::AllDone,
                retry: None,
                failure: None,
                cancel_requested: false,
                writes: "[]".into(),
                once: false,
                placement: "{}".into(),
                checkpoint: None,
                assets: "{}".into(),
                gate: GateSpec {
                    requires: Some(gate.clone()),
                }
                .text(),
            },
            predecessors: vec![Predecessor {
                edge: EdgeRow {
                    run: "run".into(),
                    task: "child".into(),
                    predecessor: "parent".into(),
                    kind: EdgeKind::Control,
                    slot: None,
                    parameter: None,
                    optional: false,
                    binding: 0,
                },
                state,
                acceptance: accepted,
            }],
            run_running: 0,
            scopes: Default::default(),
            inputs: Default::default(),
            placement: Default::default(),
            checkpoint: None,
            run_limit: None,
            gate: Default::default(),
        };
        for commit in commits(gate, &ctx) {
            let records = if materialized {
                vec![MaterializationRow {
                    commit: commit.clone(),
                    asset: "x".into(),
                    partition: None,
                    run: "run".into(),
                    task: "parent".into(),
                    epoch: 1,
                    attempt: "a".into(),
                    slot: "asset.0".into(),
                    size: 1,
                    digest: String::new(),
                    accepted_at_ms: 1,
                    coverage: flow_store_api::partitions::Coverage::Value,
                    order_key: 0,
                }]
            } else {
                Vec::new()
            };
            ctx.gate.records.insert(commit, (records, Vec::new()));
        }
        ctx
    }

    fn guard_9(ctx: &ClaimContext) -> Verdict {
        verdicts(ctx)
            .into_iter()
            .find(|(name, _)| name.starts_with("9 "))
            .map(|(_, verdict)| verdict)
            .unwrap()
    }

    #[test]
    fn guard_9_sits_after_inputs_and_before_scopes_and_once() {
        let names: Vec<&str> = GUARDS.iter().map(|(name, _)| *name).collect();
        let at = |prefix: &str| names.iter().position(|name| name.starts_with(prefix));
        assert!(at("8 ") < at("9 ") && at("9 ") < at("10 ") && at("10 ") < at("12 "));
    }

    #[test]
    fn a_task_subject_waits_while_pending_and_follows_its_response_when_false() {
        use InvocationState::*;
        let wait = |reason, held| {
            Verdict::Wait(Wait::Gate {
                subject: "task:parent".into(),
                reason,
                held,
            })
        };
        for otherwise in [Response::Wait, Response::Skip, Response::Fail] {
            let gate = Gate::Leaf(evidence::Leaf {
                subject: Subject::Task("parent".into()),
                is: evidence::Requirement::Fact(Fact::Materialized),
                otherwise,
            });
            let unsatisfied = match otherwise {
                Response::Wait => wait("unsatisfied", false),
                Response::Skip => Verdict::Settle(Settlement::GateSkipped),
                Response::Fail => Verdict::Settle(Settlement::GateFailed),
            };
            for (state, materialized, expected) in [
                (Waiting, false, wait("pending", false)),
                (Ready, false, wait("pending", false)),
                (Running, false, wait("pending", false)),
                (RetryWait, false, wait("pending", false)),
                (Deferred, false, wait("pending", false)),
                (Held, false, wait("pending", true)),
                (Succeeded, true, Verdict::Admit),
                (Succeeded, false, unsatisfied.clone()),
                (Failed, false, unsatisfied.clone()),
                (Skipped, false, unsatisfied.clone()),
                (UpstreamFailed, false, unsatisfied.clone()),
                (Cancelled, false, unsatisfied.clone()),
            ] {
                let ctx = context(&gate, state, materialized);
                assert_eq!(guard_9(&ctx), expected, "{state:?} under {otherwise:?}");
            }
        }
        // Records not read never read as false.
        let gate =
            Gate::parse(&json!({"task": "parent", "is": "materialized", "otherwise": "fail"}))
                .unwrap();
        let mut ctx = context(&gate, Succeeded, false);
        ctx.gate.records.clear();
        assert_eq!(guard_9(&ctx), wait("pending", false));
    }

    #[test]
    fn the_first_false_leaf_of_an_all_gives_the_response() {
        let gate = Gate::parse(&json!({"all": [
            {"task": "parent", "is": "succeeded", "otherwise": "fail"},
            {"task": "parent", "is": "materialized", "otherwise": "skip"},
        ]}))
        .unwrap();
        let ctx = context(&gate, InvocationState::Succeeded, false);
        assert_eq!(guard_9(&ctx), Verdict::Settle(Settlement::GateSkipped));
        let ctx = context(&gate, InvocationState::Failed, false);
        assert_eq!(guard_9(&ctx), Verdict::Settle(Settlement::GateFailed));
        // `not` decides by the leaf that made its inner gate true.
        let gate = Gate::parse(
            &json!({"not": {"task": "parent", "is": "materialized", "otherwise": "skip"}}),
        )
        .unwrap();
        let ctx = context(&gate, InvocationState::Succeeded, true);
        assert_eq!(guard_9(&ctx), Verdict::Settle(Settlement::GateSkipped));
        let ctx = context(&gate, InvocationState::Succeeded, false);
        assert_eq!(guard_9(&ctx), Verdict::Admit);
    }

    #[test]
    fn the_stored_text_spells_out_defaults_and_round_trips() {
        assert_eq!(GateSpec::default().text(), "{}");
        let spec = GateSpec {
            requires: Some(gate(json!({"task": "extract", "is": "materialized"}))),
        };
        let text = spec.text();
        assert_eq!(
            text,
            r#"{"requires":{"is":"materialized","otherwise":"wait","task":"extract"}}"#
        );
        assert_eq!(GateSpec::parse(&text).unwrap(), spec);
        assert_eq!(GateSpec::parse("{}").unwrap(), GateSpec::default());
        for bad in ["", "[]", r#"{"requires":{"task":"x"}}"#, r#"{"other":1}"#] {
            assert!(GateSpec::parse(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn a_large_tree_keeps_its_value_and_decisive_leaf() {
        let leaves: Vec<Json> = (0..31)
            .map(|at| json!({"asset": format!("a{at:02}"), "is": "checked", "otherwise": "skip"}))
            .collect();
        let gate = gate(json!({"all": leaves}));
        let mut subjects = GateSubjects::default();
        for (at, subject) in gate.subjects().into_iter().enumerate() {
            let mut standing = Standing {
                evidence: evidence_of(&[("version", json!([at, "c".repeat(64)]))]),
                ..Standing::default()
            };
            standing.facts.insert(Fact::Materialized);
            if at != 3 {
                standing.facts.insert(Fact::Checked);
            }
            subjects.standings.insert(subject, standing);
        }
        let node = evidence::evaluate_gate(&gate, &subjects);
        assert_eq!(node.value, Truth::False);
        let (leaf, _) = gate.decisive(&node.json);
        assert_eq!(leaf.subject, Subject::Asset("a03".into()));
        assert_eq!(leaf.otherwise, Response::Skip);
        let text = decision_text(&gate, &node);
        assert!(text.len() <= MAX_GATE_DECISION);
        let kept: Json = serde_json::from_str(&text).unwrap();
        assert_eq!(kept["truncated"], true);
        assert_eq!(kept["value"], "false");
        assert_eq!(kept["decisive"]["asset"], "a03");
        assert_eq!(kept["decisive"]["lacking"], "checked");
    }
}
