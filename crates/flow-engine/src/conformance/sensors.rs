//! Sensors (AU-05) on every backend: an evaluation is one run of the
//! sensor's evaluator flow, started by exactly one of two evaluators; the
//! completion that accepts the body's result compares the cursor revision
//! and applies its requests and cursor in the same transaction (R32-S13
//! cursor and request clauses, R32-P09); a key already requested replays
//! and a different payload under it conflicts, and a cursor reset
//! supersedes an outstanding evaluation (R32-S14); a lost commit or
//! acknowledgement of the completion applies the evaluation once, and a
//! failed evaluator run keeps the cursor (the sensor half of R32-E). The
//! due probe is kind-aware: no row of another kind or state starves a
//! sensor (AU-02's probe).

use super::runs::FLOW;
use super::*;
use crate::eligibility::PolicySpec;
use crate::project::{Desired, DesiredAutomation, DesiredFlow, OnMissing, Value, canonical};
use serde_json::{Value as Json, json};

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "a_sensor_evaluation_applies_its_requests_and_cursor_with_the_accepted_outcome",
            requests_and_cursor,
        ),
        (
            "two_evaluators_start_one_evaluation_and_a_stale_evaluator_attempt_applies_nothing",
            two_evaluators,
        ),
        (
            "a_requested_key_replays_a_changed_payload_conflicts_and_a_reset_supersedes",
            replay_conflict_reset,
        ),
        (
            "a_lost_completion_commit_or_acknowledgement_applies_an_evaluation_once",
            lost_completion,
        ),
        (
            "a_failed_or_refused_evaluation_is_recorded_and_keeps_the_cursor",
            failed_evaluation,
        ),
        (
            "an_evaluator_flow_is_refused_by_hand_and_a_paused_sensor_starts_nothing",
            refusals_and_pause,
        ),
        (
            "the_due_probe_finds_a_sensor_behind_paused_and_unevaluated_rows",
            probe_by_kind,
        ),
        (
            "a_manual_evaluation_requests_runs_moves_the_cursor_and_keeps_the_due_time",
            manual_evaluation,
        ),
        (
            "a_manual_and_a_scheduled_evaluation_start_one_evaluation_in_either_order",
            manual_races_scheduled,
        ),
        (
            "a_manual_evaluation_of_a_paused_retired_or_busy_sensor_is_refused",
            manual_refusals,
        ),
    ]
}

const SENSOR: &str = "files.watch";
const MINUTE: i64 = 60_000;

fn value(path: &str, value: Json) -> Value {
    Value {
        path: path.into(),
        value,
        origin: "explicit".into(),
        source: "rflow_project.yml:9".into(),
    }
}

/// The evaluator flow's plan, as the planner lowers an `@sensor` function.
fn evaluator_plan() -> PlanSpec {
    let mut watch = task("watch");
    watch.outputs.clear();
    watch.loss_policy = LossPolicy::RetrySafe;
    let mut plan = plan_of(vec![watch]);
    plan.evaluator = Some(Evaluator::Sensor);
    plan
}

/// Apply a project with the target flow and sensor `files.watch`.
fn apply<S: Store>(e: &mut Engine<S>) {
    apply_project(e, true);
}

/// Apply the project with the sensor (and its evaluator flow), or without:
/// the sensor is retired.
fn apply_project<S: Store>(e: &mut Engine<S>, with_sensor: bool) {
    let flow = |name: &str, plan: PlanSpec| DesiredFlow {
        name: name.into(),
        plan,
        values: vec![value("file", json!(format!("flows/{name}.py")))],
    };
    let desired = Desired {
        project: "sales".into(),
        target: "prod".into(),
        namespace: "deployment".into(),
        flows: if with_sensor {
            vec![
                flow(FLOW, plan_of(vec![task("a")])),
                flow(SENSOR, evaluator_plan()),
            ]
        } else {
            vec![flow(FLOW, plan_of(vec![task("a")]))]
        },
        policy: PolicySpec::parse(b"{}").unwrap(),
        policy_values: Vec::new(),
        resources: Vec::new(),
        warnings: Vec::new(),
        on_missing: OnMissing::Warn,
        take_ownership: false,
        automations: [DesiredAutomation {
            kind: AutomationKind::Sensor,
            name: SENSOR.into(),
            flow: SENSOR.into(),
            values: vec![
                value("every", json!("1m")),
                value("flow", json!(SENSOR)),
                value("paused", Json::Null),
            ],
            calendar: crate::project::CalendarSource {
                zone: "UTC".into(),
                tzif: None,
                start_utc: 0,
                end_utc: 1,
            },
        }]
        .into_iter()
        .filter(|_| with_sensor)
        .collect(),
        automation_on_missing: OnMissing::Retire,
        partitions: Default::default(),
    };
    let planned = e.plan_project(&desired).unwrap();
    e.apply_project(&planned.document, None, None).unwrap();
}

fn start<B: Backend>(h: &mut Harness<B>) -> (E<B>, String) {
    let mut e = h.engine();
    apply(&mut e);
    let now = e.now_ms().unwrap();
    h.controls.freeze_clock(now + MINUTE);
    let worker = e.register_worker("worker", "host").unwrap();
    (e, worker)
}

fn row_of<S: Store>(e: &mut Engine<S>) -> AutomationRow {
    let mut tx = e.store_mut().begin(Intent::Read).unwrap();
    tx.load_automation(SENSOR).unwrap().unwrap()
}

fn requests<S: Store>(e: &mut Engine<S>) -> Vec<AutomationRequestRow> {
    let mut tx = e.store_mut().begin(Intent::Read).unwrap();
    tx.load_requests(SENSOR, None, 256).unwrap()
}

/// The requested runs' keys, without the evaluator requests.
fn requested<S: Store>(e: &mut Engine<S>) -> Vec<String> {
    requests(e)
        .into_iter()
        .filter(|row| !crate::automation::sensor::is_evaluator_key(&row.key))
        .map(|row| row.key)
        .collect()
}

fn evaluations<S: Store>(e: &mut Engine<S>) -> Vec<AutomationEvaluationRow> {
    let mut tx = e.store_mut().begin(Intent::Read).unwrap();
    tx.load_evaluations(SENSOR, None, 256).unwrap()
}

fn results<S: Store>(e: &mut Engine<S>) -> Vec<(i64, EvaluationResult)> {
    evaluations(e)
        .iter()
        .map(|row| (row.evaluation, row.result))
        .collect()
}

fn ask(key: &str, params: Json) -> EvaluationRequest {
    EvaluationRequest {
        flow: FLOW.into(),
        key: key.into(),
        params: canonical(&params),
        partitions: None,
    }
}

fn evaluation(requests: Vec<EvaluationRequest>, cursor: Option<Json>) -> Evaluation {
    Evaluation {
        requests,
        cursor: cursor.as_ref().map(canonical),
        more: false,
        recovery: None,
        discoveries: Default::default(),
        retirements: Default::default(),
    }
}

/// Evaluate and dispatch: the evaluator run of the next evaluation.
fn begin<S: Store>(e: &mut Engine<S>) -> String {
    let started = e.evaluate_automations(16).unwrap();
    assert_eq!(started.requested, 1, "one evaluator request: {started:?}");
    assert!(e.dispatch_requests(16).unwrap().dispatched >= 1);
    let run = row_of(e).evaluation_run.unwrap();
    assert!(e.run_summary(&run).unwrap().is_some(), "{run} dispatched");
    run
}

fn invocation<S: Store>(e: &mut Engine<S>, run: &str) -> InvocationId {
    InvocationId {
        run: run.into(),
        revision: e.run_summary(run).unwrap().unwrap().run.revision,
        task: "watch".into(),
    }
}

fn returned(admission: &Admission, commit: &str, evaluation: Evaluation) -> Envelope {
    Envelope {
        fence: admission.fence.clone(),
        commit: commit.into(),
        status: Status::Succeeded,
        outputs: Vec::new(),
        report: Vec::new(),
        checks: Vec::new(),
        evaluation: Some(evaluation),
        empty: Vec::new(),
        paced: Vec::new(),
        capture: None,
        consumption: None,
        expanded: None,
    }
}

/// Run evaluator run `run` to success with `evaluation`.
fn answer<S: Store>(e: &mut Engine<S>, worker: &str, run: &str, evaluation: Evaluation) {
    let id = invocation(e, run);
    let admission = admit(e, worker, &id);
    e.complete(&returned(&admission, &format!("{run}-c"), evaluation))
        .unwrap();
    drain(e);
}

fn requests_and_cursor<B: Backend>(h: &mut Harness<B>) {
    let (mut e, worker) = start(h);
    let run = begin(&mut e);
    assert_eq!(run, format!("{SENSOR}:eval-1"));
    let row = row_of(&mut e);
    assert_eq!(
        (row.evaluation, row.revision, row.cursor.clone()),
        (1, 0, None)
    );
    // The evaluator run reads the cursor and its revision from its context.
    let summary = e.run_summary(&run).unwrap().unwrap();
    assert_eq!(summary.run.flow.as_deref(), Some(SENSOR));
    let context: Json = serde_json::from_str(summary.run.context.as_deref().unwrap()).unwrap();
    assert_eq!(
        context,
        json!({"automation": SENSOR, "kind": "sensor", "key": "eval-1", "cursor": null,
               "cursor_revision": 0})
    );
    // At most one evaluation is outstanding: due again, it starts nothing.
    h.controls.advance(MINUTE);
    assert_eq!(e.evaluate_automations(16).unwrap().requested, 0);
    assert_eq!(row_of(&mut e).evaluation, 1);
    // Acceptance applies the requests and the cursor with the outcome.
    answer(
        &mut e,
        &worker,
        &run,
        evaluation(
            vec![ask("b", json!({"n": 2})), ask("a", json!({"n": 1}))],
            Some(json!({"after": "b"})),
        ),
    );
    let row = row_of(&mut e);
    assert_eq!(row.cursor.as_deref(), Some(r#"{"after":"b"}"#));
    assert_eq!(row.revision, 1);
    assert_eq!(row.last_result, Some(EvaluationResult::Requested));
    assert_eq!(requested(&mut e), vec!["a", "b"]);
    let recorded = evaluations(&mut e);
    assert_eq!(recorded.len(), 1);
    assert_eq!(
        (
            recorded[0].evaluation,
            recorded[0].result,
            recorded[0].requests
        ),
        (1, EvaluationResult::Requested, 2)
    );
    assert_eq!(
        (recorded[0].revision_before, recorded[0].revision_after),
        (0, 1)
    );
    assert_eq!(recorded[0].run.as_deref(), Some(run.as_str()));
    // The requests run as AUTOMATION:KEY with the params in their context.
    assert_eq!(e.dispatch_requests(16).unwrap().dispatched, 2);
    let a = e.run_summary(&format!("{SENSOR}:a")).unwrap().unwrap();
    assert_eq!(a.run.flow.as_deref(), Some(FLOW));
    let context: Json = serde_json::from_str(a.run.context.as_deref().unwrap()).unwrap();
    assert_eq!(context["params"], json!({"n": 1}));
    // The next evaluation reads the moved cursor.
    h.controls.advance(MINUTE);
    let second = begin(&mut e);
    let context: Json = serde_json::from_str(
        e.run_summary(&second)
            .unwrap()
            .unwrap()
            .run
            .context
            .as_deref()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        (
            context["cursor"].clone(),
            context["cursor_revision"].clone()
        ),
        (json!({"after": "b"}), json!(1))
    );
    // An empty evaluation that keeps the cursor records nothing; `more`
    // makes the sensor due at once.
    let kept = row_of(&mut e).cursor;
    answer(
        &mut e,
        &worker,
        &second,
        Evaluation {
            recovery: None,
            discoveries: Default::default(),
            retirements: Default::default(),
            requests: Vec::new(),
            cursor: kept,
            more: true,
        },
    );
    assert_eq!(evaluations(&mut e).len(), 1);
    let row = row_of(&mut e);
    assert_eq!(row.revision, 1);
    assert_eq!(row.due_at_ms, Some(e.now_ms().unwrap()));
    assert_eq!(begin(&mut e), format!("{SENSOR}:eval-3"));
}

fn two_evaluators<B: Backend>(h: &mut Harness<B>) {
    let (mut e, worker) = start(h);
    let mut other = h.engine();
    // Two evaluators: one starts the evaluation, the other finds it started.
    assert_eq!(e.evaluate_automations(16).unwrap().requested, 1);
    assert_eq!(
        other.evaluate_automations(16).unwrap(),
        Evaluated::default()
    );
    assert_eq!(requests(&mut e).len(), 1);
    assert_eq!(e.dispatch_requests(16).unwrap().dispatched, 1);
    assert_eq!(other.dispatch_requests(16).unwrap(), Dispatched::default());
    let run = row_of(&mut e).evaluation_run.unwrap();
    // The first attempt is lost; the evaluator task is retry_safe, so a
    // second worker runs it again.
    let id = invocation(&mut e, &run);
    let stale = admit(&mut e, &worker, &id);
    h.controls.advance(i64::from(LEASE) + 1);
    let stale_envelope = returned(
        &stale,
        "stale",
        evaluation(vec![ask("old", json!({}))], Some(json!("old"))),
    );
    rejected(e.complete(&stale_envelope), Rejection::Stale);
    assert_eq!(other.recover_expired(&id).unwrap(), Recovery::Ready);
    let second = other.register_worker("second", "host").unwrap();
    let fresh = admit(&mut other, &second, &id);
    other
        .complete(&returned(
            &fresh,
            "fresh",
            evaluation(vec![ask("new", json!({}))], Some(json!("new"))),
        ))
        .unwrap();
    // The stale attempt still applies nothing after the fresh one.
    rejected(e.complete(&stale_envelope), Rejection::Stale);
    assert_eq!(requested(&mut e), vec!["new"]);
    assert_eq!(row_of(&mut e).cursor.as_deref(), Some(r#""new""#));
    assert_eq!(results(&mut e), vec![(1, EvaluationResult::Requested)]);
}

fn replay_conflict_reset<B: Backend>(h: &mut Harness<B>) {
    let (mut e, worker) = start(h);
    let run = begin(&mut e);
    answer(
        &mut e,
        &worker,
        &run,
        evaluation(vec![ask("k1", json!({"n": 1}))], Some(json!(1))),
    );
    // A reset while an evaluation is outstanding supersedes it: its result
    // applies nothing and the sensor is due at once.
    h.controls.advance(MINUTE);
    let second = begin(&mut e);
    let reset = e.reset_sensor_cursor(SENSOR, None).unwrap();
    assert_eq!((reset.cursor.clone(), reset.revision), (None, 2));
    answer(
        &mut e,
        &worker,
        &second,
        evaluation(vec![ask("k2", json!({}))], Some(json!(2))),
    );
    let row = row_of(&mut e);
    assert_eq!((row.cursor.clone(), row.revision), (None, 2));
    assert_eq!(row.last_result, Some(EvaluationResult::CursorSuperseded));
    assert_eq!(row.due_at_ms, Some(e.now_ms().unwrap()));
    assert_eq!(requested(&mut e), vec!["k1"]);
    // After the reset the body returns k1 again with the same payload: a
    // replay, never a second run; the cursor moves.
    let third = begin(&mut e);
    answer(
        &mut e,
        &worker,
        &third,
        evaluation(vec![ask("k1", json!({"n": 1}))], Some(json!(1))),
    );
    assert_eq!(requested(&mut e), vec!["k1"]);
    let recorded = evaluations(&mut e);
    let last = recorded.last().unwrap();
    assert_eq!(
        (last.evaluation, last.result),
        (3, EvaluationResult::Advanced)
    );
    let explanation: Json = serde_json::from_str(&last.explanation).unwrap();
    assert_eq!(explanation["replayed"], json!(["k1"]));
    // A different payload under k1 refuses the whole evaluation: k3 is not
    // requested and the cursor stays.
    h.controls.advance(MINUTE);
    let fourth = begin(&mut e);
    answer(
        &mut e,
        &worker,
        &fourth,
        evaluation(
            vec![ask("k1", json!({"n": 9})), ask("k3", json!({}))],
            Some(json!(4)),
        ),
    );
    let row = row_of(&mut e);
    assert_eq!((row.cursor.as_deref(), row.revision), (Some("1"), 3));
    assert_eq!(row.last_result, Some(EvaluationResult::RequestConflict));
    assert_eq!(requested(&mut e), vec!["k1"]);
    let last = evaluations(&mut e).pop().unwrap();
    let explanation: Json = serde_json::from_str(&last.explanation).unwrap();
    assert_eq!(explanation["conflicts"], json!(["k1"]));
    // So does the same key twice with different payloads in one evaluation.
    h.controls.advance(MINUTE);
    let fifth = begin(&mut e);
    answer(
        &mut e,
        &worker,
        &fifth,
        evaluation(
            vec![ask("k5", json!({"n": 1})), ask("k5", json!({"n": 2}))],
            None,
        ),
    );
    assert_eq!(
        row_of(&mut e).last_result,
        Some(EvaluationResult::RequestConflict)
    );
    assert_eq!(requested(&mut e), vec!["k1"]);
    assert_eq!(
        e.runs(None, 256).unwrap().len(),
        6,
        "five evaluator runs and k1's run once"
    );
}

fn lost_completion<B: Backend>(h: &mut Harness<B>) {
    let (mut e, worker) = start(h);
    let run = begin(&mut e);
    let id = invocation(&mut e, &run);
    let admission = admit(&mut e, &worker, &id);
    let envelope = returned(
        &admission,
        "c1",
        evaluation(vec![ask("k", json!({}))], Some(json!("c"))),
    );
    // A lost commit stores nothing: no request, no cursor.
    h.controls.fail_next_commit(CommitFault::CommitLost);
    assert!(matches!(e.complete(&envelope), Err(Error::CommitUnknown)));
    assert!(requested(&mut e).is_empty());
    assert_eq!(row_of(&mut e).revision, 0);
    // A lost acknowledgement stores all of it, once; the retry is a replay.
    h.controls
        .fail_next_commit(CommitFault::AcknowledgementLost);
    assert!(matches!(e.complete(&envelope), Err(Error::CommitUnknown)));
    let receipt = e.complete(&envelope).unwrap();
    assert_eq!(e.complete(&envelope).unwrap(), receipt);
    assert_eq!(requested(&mut e), vec!["k"]);
    let row = row_of(&mut e);
    assert_eq!((row.cursor.as_deref(), row.revision), (Some(r#""c""#), 1));
    assert_eq!(results(&mut e), vec![(1, EvaluationResult::Requested)]);
    // A process that stops after acceptance and before dispatch leaves the
    // request pending for any dispatcher.
    drop(e);
    let mut other = h.engine();
    assert!(other.automation_work().unwrap().due());
    assert_eq!(other.dispatch_requests(16).unwrap().dispatched, 1);
    assert!(other.run_summary(&format!("{SENSOR}:k")).unwrap().is_some());
}

fn failed_evaluation<B: Backend>(h: &mut Harness<B>) {
    let (mut e, worker) = start(h);
    // The evaluator body fails: the next evaluation records it failed and
    // starts again from the same cursor.
    let run = begin(&mut e);
    let id = invocation(&mut e, &run);
    let admission = admit(&mut e, &worker, &id);
    e.complete(&fail(&admission, "failed", "ValueError"))
        .unwrap();
    drain(&mut e);
    h.controls.advance(MINUTE);
    let again = begin(&mut e);
    assert_eq!(again, format!("{SENSOR}:eval-2"));
    assert_eq!(results(&mut e), vec![(1, EvaluationResult::Failed)]);
    let row = row_of(&mut e);
    assert_eq!((row.cursor.clone(), row.revision), (None, 0));
    // A request the bounds refuse (a reserved key, params that are not an
    // object) fails the evaluation: nothing applies, the cursor stays.
    let refused = Evaluation {
        recovery: None,
        discoveries: Default::default(),
        retirements: Default::default(),
        requests: vec![
            ask("eval-9", json!({})),
            EvaluationRequest {
                flow: FLOW.into(),
                key: "ok".into(),
                params: "[1]".into(),
                partitions: None,
            },
        ],
        cursor: Some(canonical(&json!("moved"))),
        more: false,
    };
    answer(&mut e, &worker, &again, refused);
    assert_eq!(
        results(&mut e),
        vec![(1, EvaluationResult::Failed), (2, EvaluationResult::Failed)]
    );
    let explanation: Json =
        serde_json::from_str(&evaluations(&mut e).pop().unwrap().explanation).unwrap();
    assert_eq!(explanation["refused"].as_array().unwrap().len(), 2);
    assert!(requested(&mut e).is_empty());
    assert_eq!(row_of(&mut e).cursor, None);
}

fn refusals_and_pause<B: Backend>(h: &mut Harness<B>) {
    let (mut e, worker) = start(h);
    // Only the sensor starts its evaluator flow's runs.
    let by_hand = RunRequest {
        run: Some("by-hand".into()),
        ..request("by-hand")
    };
    assert_eq!(
        code(e.submit_flow(SENSOR, &by_hand)),
        crate::automation::sensor::FLOW_IS_EVALUATOR
    );
    // An evaluator plan has one task and no outputs.
    let mut wide = evaluator_plan();
    wide.tasks.push(task("z"));
    let found = crate::plan::validate(&wide, &request("wide"), &Limits::default());
    assert_eq!(found[0].code, INVALID_EVALUATOR_PLAN);
    // Nor is an evaluator plan submitted by hand, with or without a flow.
    let plan = evaluator_plan();
    assert_eq!(
        code(e.submit(&plan, &request("x"))),
        crate::automation::sensor::FLOW_IS_EVALUATOR
    );
    assert_eq!(
        code(e.submit_as(&plan, &request("y"), SENSOR)),
        crate::automation::sensor::FLOW_IS_EVALUATOR
    );
    // Paused, the sensor is not due; resumed, it is due at once.
    let paused = e.pause_sensor(SENSOR).unwrap();
    assert_eq!(
        (paused.state, paused.due_at_ms),
        (AutomationState::Paused, None)
    );
    assert_eq!(e.evaluate_automations(16).unwrap(), Evaluated::default());
    assert!(requests(&mut e).is_empty());
    let resumed = e.resume_sensor(SENSOR).unwrap();
    assert_eq!(resumed.state, AutomationState::Active);
    let run = begin(&mut e);
    // Pausing does not stop the evaluation in flight from applying.
    e.pause_sensor(SENSOR).unwrap();
    answer(
        &mut e,
        &worker,
        &run,
        evaluation(vec![ask("p", json!({}))], None),
    );
    assert_eq!(requested(&mut e), vec!["p"]);
    assert_eq!(row_of(&mut e).state, AutomationState::Paused);
    assert_eq!(
        code(e.pause_sensor("absent")),
        crate::automation::sensor::SENSOR_NOT_FOUND
    );
}

fn code<T: std::fmt::Debug>(result: Result<T>) -> &'static str {
    match result {
        Err(Error::Invalid(found)) => found[0].code,
        other => panic!("expected a refusal, got {other:?}"),
    }
}

fn probe_by_kind<B: Backend>(h: &mut Harness<B>) {
    let (mut e, _) = start(h);
    let due = row_of(&mut e).due_at_ms.unwrap();
    // Rows that sort first by due time but are paused or retired must not
    // hide the due sensor. (AU-11: every kind is evaluated now, so the
    // retired recovery row stands in for the former unevaluated kind.)
    let mut tx = e.store_mut().begin(Intent::Write).unwrap();
    let mut rows = Vec::new();
    for (name, kind, state) in [
        (
            "a-recovery",
            AutomationKind::Recovery,
            AutomationState::Retired,
        ),
        (
            "b-paused",
            AutomationKind::Schedule,
            AutomationState::Paused,
        ),
    ] {
        let mut row = row_of_template(name, kind, state);
        row.due_at_ms = Some(due - MINUTE);
        rows.push(Mutation::InsertAutomation(row));
    }
    tx.apply(rows).unwrap();
    assert_eq!(tx.commit().unwrap(), CommitOutcome::Committed);
    assert!(e.automation_work().unwrap().due());
    let evaluated = e.evaluate_automations(1).unwrap();
    assert_eq!(
        evaluated.automations.len(),
        0,
        "a started evaluation records no result"
    );
    assert_eq!(evaluated.requested, 1);
    assert_eq!(row_of(&mut e).evaluation, 1);
}

fn row_of_template(name: &str, kind: AutomationKind, state: AutomationState) -> AutomationRow {
    let document = canonical(&json!([]));
    AutomationRow {
        name: name.into(),
        kind,
        flow: Some(FLOW.into()),
        state,
        digest: blob_digest(document.as_bytes()),
        document,
        managed_by: "project:sales".into(),
        changed_generation: 1,
        pinned_revision: None,
        cursor: None,
        revision: 0,
        evaluation: 0,
        evaluation_run: None,
        due_at_ms: None,
        paused_at_ms: None,
        last_evaluated_at_ms: None,
        last_result: None,
        changed_at_ms: 0,
    }
}

/// The `manual` field a manual evaluation by `actor` at `at_ms` records.
fn manual_by(actor: &str, at_ms: i64) -> Json {
    json!({"actor": actor, "at_ms": at_ms})
}

fn context_of<S: Store>(e: &mut Engine<S>, run: &str) -> Json {
    let summary = e.run_summary(run).unwrap().unwrap();
    serde_json::from_str(summary.run.context.as_deref().unwrap()).unwrap()
}

fn manual_evaluation<B: Backend>(h: &mut Harness<B>) {
    let (mut e, worker) = start(h);
    // A scheduled evaluation first: the sensor is next due a minute on.
    let first = begin(&mut e);
    answer(
        &mut e,
        &worker,
        &first,
        evaluation(Vec::new(), Some(json!(0))),
    );
    let due = row_of(&mut e).due_at_ms;
    let now = e.now_ms().unwrap();
    assert!(due.is_some_and(|due| due > now), "not due: {due:?}");
    // Not due, a manual evaluation starts evaluation 2 at once, through
    // the scheduled path, and leaves the due time.
    let started = e.evaluate_sensor(SENSOR, "alice").unwrap();
    assert_eq!(
        (started.evaluation, started.evaluation_run.as_deref()),
        (2, Some(format!("{SENSOR}:eval-2").as_str()))
    );
    assert_eq!(started.due_at_ms, due);
    assert_eq!(started, row_of(&mut e));
    assert_eq!(e.dispatch_requests(16).unwrap().dispatched, 1);
    let run = format!("{SENSOR}:eval-2");
    assert_eq!(
        context_of(&mut e, &run),
        json!({"automation": SENSOR, "kind": "sensor", "key": "eval-2", "cursor": 0,
               "cursor_revision": 1, "manual": manual_by("alice", now)})
    );
    // Its acceptance requests the runs and moves the cursor, recorded as
    // manual with the actor and the time.
    answer(
        &mut e,
        &worker,
        &run,
        evaluation(vec![ask("m1", json!({"n": 1}))], Some(json!(1))),
    );
    let row = row_of(&mut e);
    assert_eq!(
        (row.cursor.as_deref(), row.revision, row.last_result),
        (Some("1"), 2, Some(EvaluationResult::Requested))
    );
    assert_eq!(row.due_at_ms, due, "the due time is unchanged");
    assert_eq!(requested(&mut e), vec!["m1"]);
    let recorded = evaluations(&mut e).pop().unwrap();
    assert_eq!(
        (recorded.evaluation, recorded.result, recorded.requests),
        (2, EvaluationResult::Requested, 1)
    );
    let explanation: Json = serde_json::from_str(&recorded.explanation).unwrap();
    assert_eq!(explanation["manual"], manual_by("alice", now));
    assert_eq!(explanation["requested"], json!(["m1"]));
    // The requested run dispatches as a scheduled evaluation's does.
    assert_eq!(e.dispatch_requests(16).unwrap().dispatched, 1);
    assert!(e.run_summary(&format!("{SENSOR}:m1")).unwrap().is_some());
    // A manual evaluation that finds nothing is still recorded: no_action.
    h.controls.advance(1_000);
    let later = e.now_ms().unwrap();
    e.evaluate_sensor(SENSOR, "bob").unwrap();
    assert_eq!(e.dispatch_requests(16).unwrap().dispatched, 1);
    let third = format!("{SENSOR}:eval-3");
    answer(
        &mut e,
        &worker,
        &third,
        evaluation(Vec::new(), Some(json!(1))),
    );
    let recorded = evaluations(&mut e).pop().unwrap();
    assert_eq!(
        (recorded.evaluation, recorded.result),
        (3, EvaluationResult::NoAction)
    );
    let explanation: Json = serde_json::from_str(&recorded.explanation).unwrap();
    assert_eq!(explanation["manual"], manual_by("bob", later));
    let row = row_of(&mut e);
    assert_eq!((row.revision, row.due_at_ms), (2, due));
    // A failed manual evaluation is recorded failed, still manual, and
    // keeps the cursor.
    e.evaluate_sensor(SENSOR, "carol").unwrap();
    assert_eq!(e.dispatch_requests(16).unwrap().dispatched, 1);
    let fourth = format!("{SENSOR}:eval-4");
    let id = invocation(&mut e, &fourth);
    let admission = admit(&mut e, &worker, &id);
    e.complete(&fail(&admission, "failed", "ValueError"))
        .unwrap();
    drain(&mut e);
    // The scheduled pass, once due, records it and starts the next.
    h.controls.advance(MINUTE);
    let fifth = begin(&mut e);
    assert_eq!(fifth, format!("{SENSOR}:eval-5"));
    let failed = evaluations(&mut e).pop().unwrap();
    assert_eq!(
        (failed.evaluation, failed.result),
        (4, EvaluationResult::Failed)
    );
    let explanation: Json = serde_json::from_str(&failed.explanation).unwrap();
    assert_eq!(explanation["manual"]["actor"], json!("carol"));
    assert_eq!(row_of(&mut e).cursor.as_deref(), Some("1"));
    // The scheduled evaluation carries no manual mark.
    assert!(context_of(&mut e, &fifth).get("manual").is_none());
}

fn manual_races_scheduled<B: Backend>(h: &mut Harness<B>) {
    let (mut e, worker) = start(h);
    let mut other = h.engine();
    // Due: the manual evaluation takes the row lock first; the scheduled
    // pass then finds an evaluation outstanding and starts nothing.
    let before = row_of(&mut e);
    let started = e.evaluate_sensor(SENSOR, "alice").unwrap();
    assert_eq!(started.evaluation, 1);
    assert_eq!(started.due_at_ms, before.due_at_ms);
    assert_eq!(other.evaluate_automations(16).unwrap().requested, 0);
    assert_eq!(requests(&mut e).len(), 1);
    assert_eq!(row_of(&mut e).evaluation, 1);
    assert_eq!(other.dispatch_requests(16).unwrap().dispatched, 1);
    let run = row_of(&mut e).evaluation_run.unwrap();
    answer(
        &mut e,
        &worker,
        &run,
        evaluation(vec![ask("a", json!({}))], Some(json!("a"))),
    );
    // The scheduled pass took the row first: the manual one is refused and
    // writes nothing.
    h.controls.advance(MINUTE);
    assert_eq!(other.evaluate_automations(16).unwrap().requested, 1);
    let scheduled = row_of(&mut e);
    assert_eq!(scheduled.evaluation, 2);
    assert_eq!(
        code(e.evaluate_sensor(SENSOR, "bob")),
        crate::automation::sensor::SENSOR_REFUSED
    );
    assert_eq!(row_of(&mut e), scheduled);
    // The run of `a` and evaluation 2.
    assert_eq!(e.dispatch_requests(16).unwrap().dispatched, 2);
    let second = scheduled.evaluation_run.unwrap();
    // The scheduled evaluation read the cursor the manual one moved: one
    // advance each, no request twice.
    assert_eq!(context_of(&mut e, &second)["cursor_revision"], json!(1));
    answer(
        &mut e,
        &worker,
        &second,
        evaluation(
            vec![ask("a", json!({})), ask("b", json!({}))],
            Some(json!("b")),
        ),
    );
    let row = row_of(&mut e);
    assert_eq!((row.cursor.as_deref(), row.revision), (Some(r#""b""#), 2));
    assert_eq!(requested(&mut e), vec!["a", "b"]);
    assert_eq!(
        results(&mut e),
        vec![
            (1, EvaluationResult::Requested),
            (2, EvaluationResult::Requested)
        ]
    );
    // A manual evaluation whose start commit is lost stores nothing; the
    // retry starts it once.
    h.controls.fail_next_commit(CommitFault::CommitLost);
    assert!(matches!(
        e.evaluate_sensor(SENSOR, "carol"),
        Err(Error::CommitUnknown)
    ));
    assert_eq!(row_of(&mut e).evaluation, 2);
    assert_eq!(e.evaluate_sensor(SENSOR, "carol").unwrap().evaluation, 3);
    assert_eq!(
        code(other.evaluate_sensor(SENSOR, "carol")),
        crate::automation::sensor::SENSOR_REFUSED
    );
    assert_eq!(
        requests(&mut e)
            .iter()
            .filter(|row| crate::automation::sensor::is_evaluator_key(&row.key))
            .count(),
        3
    );
}

fn manual_refusals<B: Backend>(h: &mut Harness<B>) {
    let (mut e, _) = start(h);
    // Paused: refused, nothing written.
    let paused = e.pause_sensor(SENSOR).unwrap();
    assert_eq!(
        code(e.evaluate_sensor(SENSOR, "alice")),
        crate::automation::sensor::SENSOR_REFUSED
    );
    assert_eq!(row_of(&mut e), paused);
    assert!(requests(&mut e).is_empty());
    // An actor that is not a name, and a sensor that does not exist.
    e.resume_sensor(SENSOR).unwrap();
    assert_eq!(
        code(e.evaluate_sensor(SENSOR, "Jane Doe")),
        crate::automation::sensor::SENSOR_REFUSED
    );
    assert_eq!(
        code(e.evaluate_sensor("absent", "alice")),
        crate::automation::sensor::SENSOR_NOT_FOUND
    );
    // In flight: one evaluation at a time.
    let started = e.evaluate_sensor(SENSOR, "alice").unwrap();
    assert_eq!(
        code(e.evaluate_sensor(SENSOR, "alice")),
        crate::automation::sensor::SENSOR_REFUSED
    );
    assert_eq!(row_of(&mut e), started);
    assert_eq!(requests(&mut e).len(), 1);
    // Retired by a project without it: refused, nothing written.
    apply_project(&mut e, false);
    let retired = row_of(&mut e);
    assert_eq!(retired.state, AutomationState::Retired);
    assert_eq!(
        code(e.evaluate_sensor(SENSOR, "alice")),
        crate::automation::sensor::SENSOR_REFUSED
    );
    assert_eq!(row_of(&mut e), retired);
    assert_eq!(requests(&mut e).len(), 1);
}
