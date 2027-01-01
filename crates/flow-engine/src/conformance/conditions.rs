//! Triggers on every backend: a condition over runs and
//! unpartitioned assets, applied from the project (`triggers:`),
//! evaluated by any automation worker. "Run B after A" requests B exactly
//! once per finished run of A across evaluators and lost commits, with the
//! longest run id; false and unknown values carry their reasons in the
//! stored explanation, and an unchanged state records nothing; asset
//! deltas are per subject, an outstanding request suppresses another and a
//! trigger's own update is absorbed; pause and resume follow `--catch-up`
//! (R32-S15 for runs and unpartitioned assets; R32-AU06-1..4). The
//! evidence kernel's fact predicates `materialized` and `checked` read the
//! newest materialization and its own commit's checks, so a pass of v1
//! never answers for v2.

use super::*;
use crate::automation::condition::{CONDITION_INVALID, Resume};
use crate::eligibility::PolicySpec;
use crate::project::{CalendarSource, Desired, DesiredAutomation, DesiredFlow, OnMissing, Value};
use serde_json::{Value as Json, json};

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "a_run_trigger_requests_its_flow_once_per_finished_upstream_run",
            once_per_run,
        ),
        (
            "a_lost_commit_or_acknowledgement_never_requests_an_upstream_run_twice",
            lost_commits,
        ),
        (
            "false_and_unknown_conditions_record_their_reasons_once_and_request_nothing",
            reasons,
        ),
        (
            "asset_updates_are_per_subject_deltas_suppressed_while_in_flight",
            asset_deltas,
        ),
        (
            "a_gated_upstream_run_waits_for_its_asset_and_pause_resume_follow_catch_up",
            gates_and_resume,
        ),
        (
            "triggers_are_planned_checked_applied_and_retired_from_the_project",
            project,
        ),
        (
            "materialized_and_checked_read_the_newest_materializations_own_commit",
            materialized_and_checked,
        ),
        (
            "an_accepted_empty_record_satisfies_no_materialization_predicate",
            empty_record,
        ),
        (
            "a_wake_makes_each_active_trigger_due_now_whatever_its_every",
            wake,
        ),
    ]
}

const A: &str = "etl.extract";
const B: &str = "etl.load";
const T: &str = "after-extract";
const ORDERS: &str = "sales:orders";

fn value(path: &str, value: Json) -> Value {
    Value {
        path: path.into(),
        value,
        origin: "explicit".into(),
        source: "rflow_project.yml:9".into(),
    }
}

fn trigger(name: &str, when: Json, extra: &[(&str, Json)]) -> DesiredAutomation {
    let mut values = vec![value("flow", json!(B)), value("when", when)];
    values.extend(extra.iter().map(|(path, v)| value(path, v.clone())));
    DesiredAutomation {
        kind: AutomationKind::Condition,
        name: name.into(),
        flow: B.into(),
        values,
        calendar: CalendarSource {
            zone: "UTC".into(),
            tzif: None,
            start_utc: 0,
            end_utc: 1,
        },
    }
}

fn desired(triggers: Vec<DesiredAutomation>, flows: &[&str]) -> Desired {
    Desired {
        project: "sales".into(),
        target: "prod".into(),
        namespace: "deployment".into(),
        flows: flows
            .iter()
            .map(|flow| DesiredFlow {
                name: (*flow).into(),
                plan: plan_of(vec![task("a")]),
                values: vec![value("file", json!(format!("flows/{flow}.py")))],
            })
            .collect(),
        policy: PolicySpec::parse(b"{}").unwrap(),
        policy_values: Vec::new(),
        resources: Vec::new(),
        warnings: Vec::new(),
        on_missing: OnMissing::Warn,
        take_ownership: false,
        automations: triggers,
        automation_on_missing: OnMissing::Retire,
        partitions: Default::default(),
    }
}

fn apply_desired<S: Store>(e: &mut Engine<S>, desired: &Desired) {
    let planned = e.plan_project(desired).unwrap();
    e.apply_project(&planned.document, None, None).unwrap();
}

/// Flows A and B and the triggers applied, on a frozen clock.
fn start<B2: Backend>(h: &mut Harness<B2>, triggers: Vec<DesiredAutomation>) -> E<B2> {
    let mut e = h.engine();
    let now = e.now_ms().unwrap();
    h.controls.freeze_clock(now + SLACK);
    apply_desired(&mut e, &desired(triggers, &[A, B]));
    e
}

fn run_after(extra: &[(&str, Json)]) -> DesiredAutomation {
    trigger(T, json!({"run": A, "is": "succeeded"}), extra)
}

fn evaluate<S: Store>(e: &mut Engine<S>) -> Evaluated {
    e.evaluate_automations(16).unwrap()
}

fn dispatch<S: Store>(e: &mut Engine<S>) -> Dispatched {
    e.dispatch_requests(16).unwrap()
}

fn row_of<S: Store>(e: &mut Engine<S>, name: &str) -> AutomationRow {
    let mut tx = e.store_mut().begin(Intent::Read).unwrap();
    tx.load_automation(name).unwrap().unwrap()
}

fn requests<S: Store>(e: &mut Engine<S>, name: &str) -> Vec<AutomationRequestRow> {
    let mut tx = e.store_mut().begin(Intent::Read).unwrap();
    tx.load_requests(name, None, 256).unwrap()
}

fn evaluations<S: Store>(e: &mut Engine<S>, name: &str) -> Vec<AutomationEvaluationRow> {
    let mut tx = e.store_mut().begin(Intent::Read).unwrap();
    tx.load_evaluations(name, None, 256).unwrap()
}

fn explanation(row: &AutomationEvaluationRow) -> Json {
    serde_json::from_str(&row.explanation).unwrap()
}

fn keys(rows: &[AutomationRequestRow]) -> Vec<String> {
    rows.iter().map(|row| row.key.clone()).collect()
}

/// Run every claimable task to its end: each commit is named by a short
/// counter (a commit id is a key too), and tasks of the runs in `fails`
/// fail.
fn work<S: Store>(e: &mut Engine<S>, worker: &str, fails: &[&str]) {
    loop {
        drain(e);
        let Some(next) = e.claim(worker, &Selector::default(), LEASE).unwrap() else {
            break;
        };
        let commit = format!(
            "c{}",
            blob_digest(next.invocation.id.run.as_bytes())[7..23].to_owned()
        );
        if fails.contains(&next.invocation.id.run.as_str()) {
            e.complete(&fail(&next, &commit, "boom")).unwrap();
        } else {
            e.complete(&succeed(&next, &commit)).unwrap();
        }
    }
    drain(e);
}

/// A whole-asset materialization of `asset`, written by `run`.
fn materialize<B2: Backend>(h: &mut Harness<B2>, asset: &str, commit: &str, run: &str, at_ms: i64) {
    materialize_part(h, asset, None, commit, run, at_ms);
}

fn materialize_part<B2: Backend>(
    h: &mut Harness<B2>,
    asset: &str,
    partition: Option<&str>,
    commit: &str,
    run: &str,
    at_ms: i64,
) {
    let mut store = h.connect();
    let mut tx = store.begin(Intent::Write).unwrap();
    tx.apply(vec![Mutation::InsertMaterialization(MaterializationRow {
        commit: commit.into(),
        asset: asset.into(),
        partition: partition.map(str::to_owned),
        run: run.into(),
        task: "a".into(),
        epoch: 1,
        attempt: blob_digest(commit.as_bytes()),
        slot: "asset.0".into(),
        size: 1,
        digest: blob_digest(b"1"),
        accepted_at_ms: at_ms,
        coverage: flow_store_api::partitions::Coverage::Value,
        order_key: 0,
    })])
    .unwrap();
    assert_eq!(tx.commit().unwrap(), CommitOutcome::Committed);
}

/// Accepted evidence, written by `run`, that the whole `asset` is empty.
fn materialize_empty<B2: Backend>(h: &mut Harness<B2>, asset: &str, commit: &str, at_ms: i64) {
    let mut store = h.connect();
    let mut tx = store.begin(Intent::Write).unwrap();
    tx.apply(vec![Mutation::InsertMaterialization(MaterializationRow {
        commit: commit.into(),
        asset: asset.into(),
        partition: None,
        run: commit.into(),
        task: "a".into(),
        epoch: 1,
        attempt: blob_digest(commit.as_bytes()),
        slot: String::new(),
        size: 0,
        digest: blob_digest(b""),
        accepted_at_ms: at_ms,
        coverage: flow_store_api::partitions::Coverage::Empty,
        order_key: 0,
    })])
    .unwrap();
    assert_eq!(tx.commit().unwrap(), CommitOutcome::Committed);
}

/// A whole-asset materialization of `asset` with check verdicts of its
/// own commit, written by `run`.
fn materialize_checked<B2: Backend>(
    h: &mut Harness<B2>,
    asset: &str,
    commit: &str,
    at_ms: i64,
    checks: &[(&str, CheckSeverity, CheckVerdict)],
) {
    materialize(h, asset, commit, "x", at_ms);
    let mut store = h.connect();
    let mut tx = store.begin(Intent::Write).unwrap();
    tx.apply(
        checks
            .iter()
            .map(|(check, severity, verdict)| {
                Mutation::InsertCheckResult(CheckResultRow {
                    commit: commit.into(),
                    check: (*check).into(),
                    asset: asset.into(),
                    partition: None,
                    run: "x".into(),
                    task: "a".into(),
                    severity: *severity,
                    verdict: *verdict,
                    accepted_at_ms: at_ms,
                })
            })
            .collect(),
    )
    .unwrap();
    assert_eq!(tx.commit().unwrap(), CommitOutcome::Committed);
}

fn once_per_run<B2: Backend>(h: &mut Harness<B2>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let now = e.now_ms().unwrap();
    h.controls.freeze_clock(now + SLACK);
    // A run of A created before the trigger is applied never counts.
    apply_desired(&mut e, &desired(Vec::new(), &[A, B]));
    e.submit_flow(A, &request("before")).unwrap();
    work(&mut e, &worker, &[]);
    h.controls.advance(1);
    apply_desired(&mut e, &desired(vec![run_after(&[])], &[A, B]));
    let longest = "z".repeat(128);
    for run in ["a1", "a2", longest.as_str()] {
        e.submit_flow(A, &request(run)).unwrap();
    }
    e.submit_flow(A, &request("a3")).unwrap();
    work(&mut e, &worker, &["a2"]);
    let mut other = h.engine();
    let first = evaluate(&mut e);
    assert_eq!(
        first.automations,
        vec![(T.to_owned(), EvaluationResult::Requested)]
    );
    // a1, a3 and the longest succeeded; a2 failed; `before` predates it.
    assert_eq!(first.requested, 3);
    assert_eq!(
        evaluate(&mut other).requested,
        0,
        "a second evaluator adds nothing"
    );
    let digest = flow_store_api::automation::run_key(&longest);
    assert_eq!(digest.len(), 64);
    let mut expected = vec!["a1".to_owned(), "a3".to_owned(), digest.clone()];
    expected.sort();
    assert_eq!(keys(&requests(&mut e, T)), expected);
    let long = requests(&mut e, T)
        .into_iter()
        .find(|row| row.key == digest)
        .unwrap();
    let context: Json = serde_json::from_str(&long.context).unwrap();
    assert_eq!(context["kind"], "condition");
    assert_eq!(context["upstream"]["run"], json!(longest));
    assert_eq!(context["upstream"]["flow"], A);
    assert_eq!(context["upstream"]["outcome"], "succeeded");
    // Dispatch: one run of B per request, `TRIGGER:KEY`, with its context.
    assert_eq!(dispatch(&mut e).dispatched, 3);
    assert_eq!(dispatch(&mut other), Dispatched::default());
    let run = format!("{T}:{digest}");
    assert!(run.len() <= 128);
    let summary = e.run_summary(&run).unwrap().unwrap();
    assert_eq!(summary.run.flow.as_deref(), Some(B));
    assert_eq!(summary.run.context.as_deref(), Some(long.context.as_str()));
    // B's runs finishing never request more (B is not watched), and a new
    // run of A requests one more.
    work(&mut e, &worker, &[]);
    // Before the next evaluation records the outcomes, `show` reads them
    // from the runs: no finished run's request is open.
    assert!(
        requests(&mut e, T)
            .iter()
            .any(|row| row.state == RequestState::Dispatched && row.outcome.is_none()),
        "recorded only at the next evaluation"
    );
    let view = e.show_automation(T, None, 20).unwrap().unwrap();
    assert_eq!(view.open_requests, 0, "{:?}", view.requests);
    assert!(
        view.requests
            .iter()
            .chain(&view.recent)
            .filter(|row| row.state == RequestState::Dispatched)
            .all(|row| row.outcome == Some(RunOutcome::Succeeded)),
        "{:?}",
        view.requests
    );
    h.controls.advance(SLACK);
    assert_eq!(evaluate(&mut e).requested, 0);
    e.submit_flow(A, &request("a4")).unwrap();
    work(&mut e, &worker, &[]);
    h.controls.advance(SLACK);
    assert_eq!(evaluate(&mut e).requested, 1);
    let outcomes: Vec<_> = requests(&mut e, T)
        .iter()
        .map(|row| (row.key.clone(), row.outcome))
        .collect();
    assert!(
        outcomes
            .iter()
            .filter(|(key, _)| key != "a4")
            .all(|(_, outcome)| *outcome == Some(RunOutcome::Succeeded)),
        "{outcomes:?}"
    );
}

fn lost_commits<B2: Backend>(h: &mut Harness<B2>) {
    let mut e = start(h, vec![run_after(&[])]);
    let worker = e.register_worker("worker", "host").unwrap();
    e.submit_flow(A, &request("a1")).unwrap();
    work(&mut e, &worker, &[]);
    h.controls.fail_next_commit(CommitFault::CommitLost);
    assert_eq!(evaluate(&mut e), Evaluated::default());
    assert!(requests(&mut e, T).is_empty());
    h.controls
        .fail_next_commit(CommitFault::AcknowledgementLost);
    assert_eq!(evaluate(&mut e), Evaluated::default());
    // The anti-join finds the request: the next evaluation adds nothing.
    assert_eq!(evaluate(&mut e).requested, 0);
    assert_eq!(keys(&requests(&mut e, T)), ["a1"]);
    // A dispatch whose acknowledgement is lost replays the same run.
    h.controls
        .fail_next_commit(CommitFault::AcknowledgementLost);
    assert_eq!(dispatch(&mut e).deferred, 1);
    assert_eq!(dispatch(&mut e).replayed, 1);
    assert_eq!(e.runs(None, 256).unwrap().len(), 2, "a1 and one run of B");
}

fn reasons<B2: Backend>(h: &mut Harness<B2>) {
    let missing_flow = trigger(
        "after-other",
        json!({"run": "etl.other", "is": "succeeded"}),
        &[],
    );
    let partitioned = trigger(
        "partitioned",
        json!({"asset": "sales:daily", "is": "updated"}),
        &[],
    );
    let not_missing = trigger(
        "present",
        json!({"not": {"asset": ORDERS, "is": "missing"}}),
        &[],
    );
    let mut e = start(
        h,
        vec![run_after(&[]), missing_flow, partitioned, not_missing],
    );
    let now = e.now_ms().unwrap();
    materialize_part(h, "sales:daily", Some("2026-12-01"), "p1", "x", now);
    let first = evaluate(&mut e);
    assert_eq!(first.requested, 0);
    let tree = |e: &mut E<B2>, name: &str| {
        let rows = evaluations(e, name);
        explanation(rows.last().unwrap())["tree"].clone()
    };
    // Unknown: the watched flow is not registered; a partitioned asset.
    assert_eq!(
        tree(&mut e, "after-other"),
        json!({"run": "etl.other", "is": "succeeded", "value": "unknown",
               "reason": "flow_not_registered"})
    );
    let daily = tree(&mut e, "partitioned");
    assert_eq!(
        (daily["value"].clone(), daily["reason"].clone()),
        (json!("unknown"), json!("partitioned"))
    );
    // False: no finished run; an asset with no materialization.
    assert_eq!(tree(&mut e, T)["reason"], "no_finished_run");
    let present = tree(&mut e, "present");
    assert_eq!(present["value"], "false");
    assert_eq!(present["not"]["reason"], "no_materialization");
    assert_eq!(
        row_of(&mut e, T).last_result,
        Some(EvaluationResult::NoAction)
    );
    // An unchanged state records no second evaluation.
    for name in [T, "after-other", "partitioned", "present"] {
        assert_eq!(evaluations(&mut e, name).len(), 1, "{name}");
    }
    h.controls
        .advance(crate::automation::condition::DEFAULT_EVERY_MS);
    assert_eq!(
        evaluate(&mut e).automations.len(),
        4,
        "every trigger is due again"
    );
    for name in [T, "after-other", "partitioned", "present"] {
        assert_eq!(evaluations(&mut e, name).len(), 1, "{name}");
        assert!(requests(&mut e, name).is_empty());
    }
    // Nothing due: a pass writes nothing.
    assert_eq!(evaluate(&mut e), Evaluated::default());
    let cut: Json = serde_json::from_str(
        evaluations(&mut e, "partitioned")[0]
            .cut
            .as_deref()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(cut["assets"]["sales:daily"], "partitioned");
}

fn asset_deltas<B2: Backend>(h: &mut Harness<B2>) {
    let updated = trigger(
        "on-orders",
        json!({"asset": ORDERS, "is": "updated"}),
        &[("every", json!("1s"))],
    );
    let mut e = start(h, vec![updated]);
    let worker = e.register_worker("worker", "host").unwrap();
    let now = e.now_ms().unwrap();
    // Accepted before the trigger's start: not an update.
    materialize(h, ORDERS, "m0", "x", now - 1);
    assert_eq!(evaluate(&mut e).requested, 0);
    h.controls.advance(1_000);
    materialize(h, ORDERS, "m1", "x", now + 1);
    // Two evaluations of the same cut: one request (same-tick suppression).
    let mut other = h.engine();
    assert_eq!(evaluate(&mut e).requested, 1);
    assert_eq!(evaluate(&mut other).requested, 0);
    let first = requests(&mut e, "on-orders");
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].key.len(), 64, "keyed by the evidence digest");
    // A newer update while the request is outstanding is suppressed.
    h.controls.advance(1_000);
    materialize(h, ORDERS, "m2", "x", now + 2_000);
    assert_eq!(
        evaluate(&mut e).automations,
        vec![("on-orders".to_owned(), EvaluationResult::BacklogFull)]
    );
    let last = evaluations(&mut e, "on-orders").pop().unwrap();
    assert_eq!(explanation(&last)["suppressed"], "in_flight");
    assert_eq!(requests(&mut e, "on-orders").len(), 1);
    // Once the run finished, the pending update requests once more.
    dispatch(&mut e);
    work(&mut e, &worker, &[]);
    h.controls.advance(1_000);
    assert_eq!(evaluate(&mut e).requested, 1);
    dispatch(&mut e);
    work(&mut e, &worker, &[]);
    // The trigger's own run's update is absorbed, never a reason to run.
    let own = requests(&mut e, "on-orders")[1].run.clone().unwrap();
    h.controls.advance(1_000);
    materialize(h, ORDERS, "m3", &own, now + 4_000);
    assert_eq!(evaluate(&mut e).requested, 0);
    let last = evaluations(&mut e, "on-orders").pop().unwrap();
    assert_eq!(explanation(&last)["tree"]["reason"], "own_run");
    h.controls.advance(1_000);
    assert_eq!(evaluate(&mut e).requested, 0);
    let cursor = row_of(&mut e, "on-orders").cursor.unwrap();
    assert!(cursor.contains("m3"), "absorbed into the cursor: {cursor}");
    assert_eq!(requests(&mut e, "on-orders").len(), 2);
}

fn gates_and_resume<B2: Backend>(h: &mut Harness<B2>) {
    let gated = trigger(
        T,
        json!({"all": [{"run": A, "is": "finished"}, {"asset": ORDERS, "is": "updated"}]}),
        &[("every", json!("1s"))],
    );
    let mut e = start(h, vec![gated]);
    let worker = e.register_worker("worker", "host").unwrap();
    let now = e.now_ms().unwrap();
    e.submit_flow(A, &request("a1")).unwrap();
    work(&mut e, &worker, &["a1"]);
    // a1 finished (failed counts for `finished`), but the gate is false.
    assert_eq!(evaluate(&mut e).requested, 0);
    let last = evaluations(&mut e, T).pop().unwrap();
    let json = explanation(&last);
    assert_eq!(json["waiting"], "a1");
    assert_eq!(json["tree"]["value"], "false");
    assert_eq!(json["tree"]["all"][1]["reason"], "no_materialization");
    h.controls.advance(1_000);
    materialize(h, ORDERS, "m1", "x", now + 1);
    assert_eq!(evaluate(&mut e).requested, 1);
    assert_eq!(keys(&requests(&mut e, T)), ["a1"]);
    let context: Json = serde_json::from_str(&requests(&mut e, T)[0].context).unwrap();
    assert_eq!(context["upstream"]["outcome"], "failed");

    // Paused, the trigger is not evaluated; resumed with `none`, a run of
    // A finished meanwhile never counts.
    let paused = e.pause_trigger(T).unwrap();
    assert_eq!(
        (paused.state, paused.due_at_ms),
        (AutomationState::Paused, None)
    );
    assert_eq!(
        e.pause_trigger(T).unwrap(),
        paused,
        "pausing again changes nothing"
    );
    e.submit_flow(A, &request("a2")).unwrap();
    work(&mut e, &worker, &[]);
    h.controls.advance(1_000);
    materialize(h, ORDERS, "m2", "x", now + 2_000);
    h.controls.advance(1_000);
    assert_eq!(evaluate(&mut e), Evaluated::default());
    e.resume_trigger(T, Resume::None).unwrap();
    h.controls.advance(1_000);
    evaluate(&mut e);
    assert_eq!(keys(&requests(&mut e, T)), ["a1"]);

    // With `latest`, only the newest run of A finished meanwhile counts.
    e.pause_trigger(T).unwrap();
    for run in ["a3", "a4"] {
        e.submit_flow(A, &request(run)).unwrap();
        work(&mut e, &worker, &[]);
        h.controls.advance(1_000);
    }
    materialize(h, ORDERS, "m3", "x", e.now_ms().unwrap());
    h.controls.advance(1_000);
    e.resume_trigger(T, Resume::Latest).unwrap();
    assert_eq!(evaluate(&mut e).requested, 1);
    assert_eq!(keys(&requests(&mut e, T)), ["a1", "a4"]);

    // With `all`, every one counts (each waits for its own update).
    e.pause_trigger(T).unwrap();
    for run in ["a5", "a6"] {
        e.submit_flow(A, &request(run)).unwrap();
        work(&mut e, &worker, &[]);
        h.controls.advance(1_000);
    }
    materialize(h, ORDERS, "m5", "x", e.now_ms().unwrap());
    h.controls.advance(1_000);
    e.resume_trigger(T, Resume::All).unwrap();
    assert_eq!(evaluate(&mut e).requested, 1, "a5 takes the update");
    assert_eq!(
        evaluations(&mut e, T)
            .pop()
            .map(|row| explanation(&row)["waiting"].clone()),
        Some(json!("a6"))
    );
    h.controls.advance(1_000);
    materialize(h, ORDERS, "m6", "x", e.now_ms().unwrap());
    h.controls.advance(1_000);
    assert_eq!(evaluate(&mut e).requested, 1);
    assert_eq!(keys(&requests(&mut e, T)), ["a1", "a4", "a5", "a6"]);
}

fn refusal_code(error: Error) -> &'static str {
    match error {
        Error::Invalid(found) => found[0].code,
        other => panic!("expected a refusal, got {other:?}"),
    }
}

fn project<B2: Backend>(h: &mut Harness<B2>) {
    let mut e = h.engine();
    let refused = |e: &mut E<B2>, when: Json| {
        refusal_code(
            e.plan_project(&desired(vec![trigger(T, when, &[])], &[A, B]))
                .unwrap_err(),
        )
    };
    assert_eq!(
        refused(
            &mut e,
            json!({"asset": ORDERS, "is": "updated", "partition": "2026-12-01"})
        ),
        CONDITION_INVALID
    );
    assert_eq!(
        refused(
            &mut e,
            json!({"all": [{"run": A, "is": "succeeded"}, {"deps": ORDERS, "any": "updated"}]})
        ),
        CONDITION_INVALID,
        "a run-scoped trigger reads whole assets"
    );
    assert_eq!(
        refused(&mut e, json!({"run": B, "is": "succeeded"})),
        CONDITION_INVALID,
        "a trigger never waits for its own flow"
    );
    assert_eq!(
        refused(&mut e, json!({"run": A, "is": "started"})),
        CONDITION_INVALID
    );
    let plan = e
        .plan_project(&desired(vec![run_after(&[])], &[A]))
        .unwrap_err();
    assert_eq!(
        refusal_code(plan),
        crate::project::AUTOMATION_TARGET_MISSING
    );
    // Applied: active, due at once, starting from the apply.
    apply_desired(&mut e, &desired(vec![run_after(&[])], &[A, B]));
    let row = row_of(&mut e, T);
    assert_eq!(
        (row.kind, row.state),
        (AutomationKind::Condition, AutomationState::Active)
    );
    assert!(row.due_at_ms.is_some());
    let listed = e
        .list_automations(AutomationKind::Condition, None, 16)
        .unwrap();
    assert_eq!(listed.len(), 1);
    assert!(
        e.list_automations(AutomationKind::Schedule, None, 16)
            .unwrap()
            .is_empty()
    );
    // The same project plans no change; `paused: true` pauses it.
    let again = e
        .plan_project(&desired(vec![run_after(&[])], &[A, B]))
        .unwrap();
    assert_eq!(again.changes, 0);
    apply_desired(
        &mut e,
        &desired(vec![run_after(&[("paused", json!(true))])], &[A, B]),
    );
    assert_eq!(row_of(&mut e, T).state, AutomationState::Paused);
    // Removed: retired, even under `schedules.on-missing: warn`.
    let mut removed = desired(Vec::new(), &[A, B]);
    removed.automation_on_missing = OnMissing::Warn;
    apply_desired(&mut e, &removed);
    assert_eq!(row_of(&mut e, T).state, AutomationState::Retired);
    assert_eq!(
        refusal_code(e.resume_trigger(T, Resume::Latest).unwrap_err()),
        crate::automation::condition::TRIGGER_ENDED
    );
    assert_eq!(
        refusal_code(e.pause_trigger("absent").unwrap_err()),
        crate::automation::condition::TRIGGER_NOT_FOUND
    );
}

fn materialized_and_checked<B2: Backend>(h: &mut Harness<B2>) {
    use CheckSeverity::{Error as Hard, Warn};
    use CheckVerdict::{Fail, NotRun, Pass};
    let checked = trigger(
        "checked",
        json!({"asset": ORDERS, "is": "checked"}),
        &[("every", json!("1s"))],
    );
    let present = trigger(
        "present",
        json!({"asset": ORDERS, "is": "materialized"}),
        &[("every", json!("1s"))],
    );
    let gated = trigger(
        T,
        json!({"all": [{"run": A, "is": "succeeded"}, {"asset": ORDERS, "is": "checked"}]}),
        &[("every", json!("1s"))],
    );
    let mut e = start(h, vec![checked, present, gated]);
    let worker = e.register_worker("worker", "host").unwrap();
    let now = e.now_ms().unwrap();
    let tree = |e: &mut E<B2>, name: &str| {
        let rows = evaluations(e, name);
        explanation(rows.last().unwrap())["tree"].clone()
    };
    // Nothing materialized: both facts are false.
    assert_eq!(evaluate(&mut e).requested, 0);
    for name in ["checked", "present"] {
        let node = tree(&mut e, name);
        assert_eq!(
            (node["value"].clone(), node["reason"].clone()),
            (json!("false"), json!("no_materialization")),
            "{name}"
        );
    }
    // v1: its error check passed (a failed warning does not count).
    h.controls.advance(1_000);
    materialize_checked(
        h,
        ORDERS,
        "v1",
        now + 1,
        &[("rows", Hard, Pass), ("style", Warn, Fail)],
    );
    assert_eq!(evaluate(&mut e).requested, 2);
    assert_eq!(tree(&mut e, "checked")["reason"], "checks_passed");
    assert_eq!(tree(&mut e, "present")["reason"], "materialized");
    assert_eq!(tree(&mut e, "present")["version"], json!([now + 1, "v1"]));
    // v2: its error check did not run. v1's pass never answers for it, and
    // a run of A waits for its gate.
    e.submit_flow(A, &request("a1")).unwrap();
    work(&mut e, &worker, &[]);
    h.controls.advance(1_000);
    materialize_checked(h, ORDERS, "v2", now + 2_000, &[("rows", Hard, NotRun)]);
    assert_eq!(evaluate(&mut e).requested, 0);
    let node = tree(&mut e, "checked");
    assert_eq!(
        (
            node["value"].clone(),
            node["reason"].clone(),
            node["check"].clone()
        ),
        (json!("false"), json!("check_not_run"), json!("rows"))
    );
    assert_eq!(node["version"], json!([now + 2_000, "v2"]));
    let waiting = explanation(&evaluations(&mut e, T).pop().unwrap());
    assert_eq!(waiting["waiting"], "a1");
    assert_eq!(waiting["tree"]["all"][1]["reason"], "check_not_run");
    // v3: checked again; the waiting run of A is requested.
    h.controls.advance(1_000);
    materialize_checked(h, ORDERS, "v3", now + 3_000, &[("rows", Hard, Pass)]);
    evaluate(&mut e);
    assert_eq!(keys(&requests(&mut e, T)), ["a1"]);
    assert_eq!(tree(&mut e, T)["all"][1]["reason"], "checks_passed");
}

/// Trigger conditions: the newest record of an asset being accepted
/// evidence that it is empty makes `materialized`, `checked` and `updated`
/// false and `missing` false too (reason `empty`), so nothing is
/// requested; a later value makes `materialized` true again.
fn empty_record<B2: Backend>(h: &mut Harness<B2>) {
    let every = [("every", json!("1s"))];
    let present = trigger(
        "present",
        json!({"asset": ORDERS, "is": "materialized"}),
        &every,
    );
    let checked = trigger("checked", json!({"asset": ORDERS, "is": "checked"}), &every);
    let absent = trigger("absent", json!({"asset": ORDERS, "is": "missing"}), &every);
    let changed = trigger("changed", json!({"asset": ORDERS, "is": "updated"}), &every);
    let mut e = start(h, vec![present, checked, absent, changed]);
    let now = e.now_ms().unwrap();
    let tree = |e: &mut E<B2>, name: &str| {
        let rows = evaluations(e, name);
        explanation(rows.last().unwrap())["tree"].clone()
    };
    // Nothing recorded: only `missing` holds.
    assert_eq!(evaluate(&mut e).requested, 1);
    assert_eq!(keys(&requests(&mut e, "absent")).len(), 1);
    h.controls.advance(1_000);
    materialize_empty(h, ORDERS, "blank", now + 1);
    assert_eq!(
        evaluate(&mut e).requested,
        0,
        "an empty record requests nothing"
    );
    for name in ["present", "checked", "absent", "changed"] {
        let node = tree(&mut e, name);
        assert_eq!(
            (node["value"].clone(), node["reason"].clone()),
            (json!("false"), json!("empty")),
            "{name}"
        );
        assert_eq!(node["version"], json!([now + 1, "blank"]), "{name}");
    }
    // A value accepted after it is a materialization.
    h.controls.advance(1_000);
    materialize_part(h, ORDERS, None, "v1", "v1", now + 2_000);
    evaluate(&mut e);
    assert_eq!(tree(&mut e, "present")["reason"], "materialized");
    assert_eq!(keys(&requests(&mut e, "present")).len(), 1);
    assert_eq!(tree(&mut e, "absent")["reason"], "materialized");
}

/// `Engine::wake_triggers` (a worker about to exit after finishing tasks):
/// an active trigger stored as due later is due now, so the next pass
/// evaluates it and requests the run a finished upstream run asks for; a
/// paused trigger and one already due are left alone.
fn wake<B2: Backend>(h: &mut Harness<B2>) {
    let mut e = start(
        h,
        vec![
            run_after(&[("every", json!("1h"))]),
            trigger(
                "paused",
                json!({"run": A, "is": "succeeded"}),
                &[("paused", json!(true))],
            ),
        ],
    );
    let worker = e.register_worker("worker", "host").unwrap();
    evaluate(&mut e);
    e.submit_flow(A, &request("a1")).unwrap();
    work(&mut e, &worker, &[]);
    // A finished; the trigger is next due in an hour.
    let now = e.now_ms().unwrap();
    assert!(row_of(&mut e, T).due_at_ms.is_some_and(|due| due > now));
    assert!(!e.automation_work().unwrap().due());
    assert_eq!(evaluate(&mut e), Evaluated::default());
    assert_eq!(e.wake_triggers().unwrap(), 1);
    let woken = row_of(&mut e, T);
    assert_eq!(woken.due_at_ms, Some(now));
    assert_eq!(row_of(&mut e, "paused").due_at_ms, None);
    assert!(e.automation_work().unwrap().due());
    assert_eq!(e.wake_triggers().unwrap(), 0, "already due");
    let evaluated = evaluate(&mut e);
    assert_eq!(evaluated.requested, 1);
    assert_eq!(keys(&requests(&mut e, T)), ["a1"]);
    assert!(row_of(&mut e, T).due_at_ms.is_some_and(|due| due > now));
    // Woken again over the same state: evaluated, nothing more requested.
    assert_eq!(e.wake_triggers().unwrap(), 1);
    assert_eq!(evaluate(&mut e).requested, 0);
    assert_eq!(keys(&requests(&mut e, T)), ["a1"]);
}
