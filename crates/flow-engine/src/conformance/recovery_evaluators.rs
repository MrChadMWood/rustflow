//! Recovery evaluators (AU-11) on every backend. An evaluator is asked once
//! per open hold its selector matches; the completion that accepts its
//! body's result records the action through `decide_resolve`, so every
//! refusal is the one an operator gets (R32-AU11-1, R32-AU11-2); the first
//! writer wins against an operator in both orders (R32-AU11-3); a lost or
//! failed evaluator leaves the hold for the operator and `max-actions`
//! refuses a second automatic action (R32-AU11-4); a held task leaves
//! `held` only through `resolve`, and holds of evaluator runs are never
//! evaluated (R32-AU11-5, W15 on this route); settings are checked at plan
//! time (R32-AU11-6).

use super::*;
use crate::automation::recovery::{self, ACTOR_PREFIX, RESOLUTION_ACTOR_RESERVED};
use crate::eligibility::PolicySpec;
use crate::project::{Desired, DesiredAutomation, DesiredFlow, OnMissing, Value};
use serde_json::{Value as Json, json};

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "a_recovery_evaluator_is_asked_once_per_hold_and_resolves_it_as_evaluator_name",
            resolves_once,
        ),
        (
            "an_evaluator_that_declines_or_steps_outside_allow_leaves_the_hold_open",
            declines_and_allow,
        ),
        (
            "every_decide_resolve_refusal_is_the_same_for_an_evaluator_as_for_an_operator",
            same_refusals,
        ),
        (
            "the_first_writer_wins_between_an_operator_and_an_evaluator_in_both_orders",
            first_writer_wins,
        ),
        (
            "a_lost_or_failed_evaluator_leaves_the_hold_and_max_actions_refuses_a_second_action",
            lost_failed_and_max_actions,
        ),
        (
            "a_held_task_leaves_held_only_through_resolve_and_evaluator_holds_are_not_evaluated",
            only_through_resolve,
        ),
        (
            "recovery_settings_are_checked_when_the_project_is_planned",
            plan_checks,
        ),
    ]
}

pub(super) const EVALUATOR: &str = "fix.unlock";
pub(super) const HELD_FLOW: &str = "orders";
pub(super) const MINUTE: i64 = 60_000;

fn value(path: &str, value: Json) -> Value {
    Value {
        path: path.into(),
        value,
        origin: "explicit".into(),
        source: "rflow_project.yml:9".into(),
    }
}

/// The evaluator flow's plan, as the planner lowers a `@recovery` function.
fn evaluator_plan() -> PlanSpec {
    let mut body = task("unlock");
    body.outputs.clear();
    body.loss_policy = LossPolicy::RetrySafe;
    let mut plan = plan_of(vec![body]);
    plan.evaluator = Some(Evaluator::Recovery);
    plan
}

/// The held flow: `load` keeps the default loss policy (hold); `other` is
/// a second task the selector does not name.
fn held_plan() -> PlanSpec {
    plan_of(vec![task("load"), task("other")])
}

pub(super) fn settings(allow: &[&str], extra: &[(&str, Json)]) -> Vec<Value> {
    let mut values = vec![
        value("allow", json!(allow)),
        value("every", json!("1m")),
        value("flow", json!(EVALUATOR)),
        value("max-actions", Json::Null),
        value("paused", Json::Null),
        value("select.flow", json!(HELD_FLOW)),
        value("select.task", json!("load")),
    ];
    for (path, set) in extra {
        values.retain(|v| v.path != *path);
        values.push(value(path, set.clone()));
    }
    values.sort_by(|a, b| a.path.cmp(&b.path));
    values
}

fn desired(values: Vec<Value>) -> Desired {
    desired_with(values, held_plan())
}

/// The project of [`desired`] with `held` as the held flow's plan.
pub(super) fn desired_with(values: Vec<Value>, held: PlanSpec) -> Desired {
    let flow = |name: &str, plan: PlanSpec| DesiredFlow {
        name: name.into(),
        plan,
        values: vec![value("file", json!(format!("flows/{name}.py")))],
    };
    Desired {
        project: "sales".into(),
        target: "prod".into(),
        namespace: "deployment".into(),
        flows: vec![flow(HELD_FLOW, held), flow(EVALUATOR, evaluator_plan())],
        policy: PolicySpec::parse(b"{}").unwrap(),
        policy_values: Vec::new(),
        resources: Vec::new(),
        warnings: Vec::new(),
        on_missing: OnMissing::Warn,
        take_ownership: false,
        automations: vec![DesiredAutomation {
            kind: AutomationKind::Recovery,
            name: EVALUATOR.into(),
            flow: EVALUATOR.into(),
            values,
            calendar: crate::project::CalendarSource {
                zone: "UTC".into(),
                tzif: None,
                start_utc: 0,
                end_utc: 1,
            },
        }],
        automation_on_missing: OnMissing::Retire,
        partitions: Default::default(),
    }
}

fn apply<S: Store>(e: &mut Engine<S>, values: Vec<Value>) {
    let planned = e.plan_project(&desired(values)).unwrap();
    e.apply_project(&planned.document, None, None).unwrap();
}

fn start<B: Backend>(h: &mut Harness<B>, allow: &[&str], extra: &[(&str, Json)]) -> (E<B>, String) {
    let mut e = h.engine();
    apply(&mut e, settings(allow, extra));
    let now = e.now_ms().unwrap();
    h.controls.freeze_clock(now + MINUTE);
    let worker = e.register_worker("worker", "host").unwrap();
    (e, worker)
}

fn row_of<S: Store>(e: &mut Engine<S>) -> AutomationRow {
    let mut tx = e.store_mut().begin(Intent::Read).unwrap();
    tx.load_automation(EVALUATOR).unwrap().unwrap()
}

fn requests<S: Store>(e: &mut Engine<S>) -> Vec<AutomationRequestRow> {
    let mut tx = e.store_mut().begin(Intent::Read).unwrap();
    tx.load_requests(EVALUATOR, None, 256).unwrap()
}

fn results<S: Store>(e: &mut Engine<S>) -> Vec<(EvaluationResult, Json)> {
    let mut tx = e.store_mut().begin(Intent::Read).unwrap();
    tx.load_evaluations(EVALUATOR, None, 256)
        .unwrap()
        .into_iter()
        .map(|row| (row.result, serde_json::from_str(&row.explanation).unwrap()))
        .collect()
}

/// The last recorded evaluation: its result and refusal word, if any.
fn last<S: Store>(e: &mut Engine<S>) -> (EvaluationResult, Option<String>) {
    let (result, explanation) = results(e).pop().unwrap();
    (result, explanation["refused"].as_str().map(str::to_owned))
}

/// Submit run `run` of the held flow and lose its `load` dispatch: the
/// attempt's lease lapses and recovery holds it. Returns the invocation.
fn held<B: Backend>(h: &Harness<B>, e: &mut E<B>, worker: &str, run: &str) -> InvocationId {
    let submitted = e.submit_flow(HELD_FLOW, &request(run)).unwrap();
    let load = id(&submitted, "load");
    lose(h, e, worker, &load);
    load
}

fn lose<B: Backend>(h: &Harness<B>, e: &mut E<B>, worker: &str, load: &InvocationId) {
    admit(e, worker, load);
    h.controls.advance(i64::from(LEASE) + SLACK);
    assert_eq!(e.recover_expired(load).unwrap(), Recovery::Held);
}

fn epoch_of<S: Store>(e: &mut Engine<S>, load: &InvocationId) -> i64 {
    e.hold(load, None).unwrap().unwrap().detail.hold.epoch
}

fn hold_state<S: Store>(e: &mut Engine<S>, load: &InvocationId, epoch: i64) -> HoldState {
    e.hold(load, Some(epoch))
        .unwrap()
        .unwrap()
        .detail
        .hold
        .state
}

pub(super) fn resolutions<S: Store>(
    e: &mut Engine<S>,
    load: &InvocationId,
    epoch: i64,
) -> Vec<ResolutionRow> {
    e.hold(load, Some(epoch))
        .unwrap()
        .unwrap()
        .detail
        .resolutions
}

/// One scan and one dispatch: the evaluator runs dispatched by this pass.
pub(super) fn scan<B: Backend>(h: &Harness<B>, e: &mut E<B>) -> Vec<String> {
    let before: Vec<String> = requests(e).into_iter().filter_map(|row| row.run).collect();
    h.controls.advance(MINUTE);
    e.evaluate_automations(16).unwrap();
    e.dispatch_requests(16).unwrap();
    requests(e)
        .into_iter()
        .filter(|row| row.state == RequestState::Dispatched)
        .filter_map(|row| row.run)
        .filter(|run| !before.contains(run))
        .collect()
}

fn evaluator_id<S: Store>(e: &mut Engine<S>, run: &str) -> InvocationId {
    InvocationId {
        run: run.into(),
        revision: e.run_summary(run).unwrap().unwrap().run.revision,
        task: "unlock".into(),
    }
}

pub(super) fn decision(action: Option<ResolutionAction>, evidence: bool) -> Evaluation {
    Evaluation {
        recovery: Some(RecoveryDecision {
            action,
            reason: "the warehouse has no batch row for this run".into(),
            evidence: evidence.then(|| blob_digest(b"select count(*) from batches")),
            risk: (action == Some(ResolutionAction::AuthoriseRepeat))
                .then(|| REPEAT_RISK.to_owned()),
            receipt: None,
            changed_rows: None,
        }),
        ..Evaluation::default()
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
pub(super) fn answer<S: Store>(e: &mut Engine<S>, worker: &str, run: &str, evaluation: Evaluation) {
    let id = evaluator_id(e, run);
    let admission = admit(e, worker, &id);
    e.complete(&returned(&admission, &format!("{run}-c"), evaluation))
        .unwrap();
    drain(e);
}

fn operator(load: &InvocationId, epoch: i64, action: Resolve) -> ResolveRequest {
    protected::resolution(load, epoch, action)
}

fn resolves_once<B: Backend>(h: &mut Harness<B>) {
    let (mut e, worker) = start(h, &["established_non_start", "abandon"], &[]);
    let load = held(h, &mut e, &worker, "r1");
    let epoch = epoch_of(&mut e, &load);
    let runs = scan(h, &mut e);
    let key = recovery::hold_key("r1", "load", epoch);
    assert_eq!(runs, vec![format!("{EVALUATOR}:{key}")]);
    // The run context carries the hold, the task, the attempt and the worker.
    let summary = e.run_summary(&runs[0]).unwrap().unwrap();
    assert_eq!(summary.run.flow.as_deref(), Some(EVALUATOR));
    let context: Json = serde_json::from_str(summary.run.context.as_deref().unwrap()).unwrap();
    assert_eq!(
        (&context["kind"], &context["key"], &context["hold"]["run"]),
        (&json!("recovery"), &json!(key), &json!("r1"))
    );
    assert_eq!(
        context["hold"]["reason"],
        json!("prior_dispatch_unresolved")
    );
    assert_eq!(context["hold"]["flow"], json!(HELD_FLOW));
    assert_eq!(context["task"]["loss_policy"], json!("hold"));
    assert_eq!(context["attempt"]["epoch"], json!(epoch));
    assert_eq!(context["worker"]["logical_id"], json!("worker"));
    assert_eq!(
        (&context["resolution_count"], &context["automatic_actions"]),
        (&json!(0), &json!(0))
    );
    // Another scan asks nothing more about the same hold.
    assert!(scan(h, &mut e).iter().all(|run| *run == runs[0]));
    assert_eq!(requests(&mut e).len(), 1);
    // The body's action is recorded with the outcome, as evaluator:NAME.
    answer(
        &mut e,
        &worker,
        &runs[0],
        decision(Some(ResolutionAction::EstablishedNonStart), true),
    );
    let recorded = resolutions(&mut e, &load, epoch);
    assert_eq!(recorded.len(), 1);
    assert_eq!(
        (recorded[0].action, recorded[0].actor.as_str()),
        (
            ResolutionAction::EstablishedNonStart,
            format!("{ACTOR_PREFIX}{EVALUATOR}").as_str()
        )
    );
    assert_eq!(
        recorded[0].explanation,
        "the warehouse has no batch row for this run"
    );
    assert_eq!(
        recorded[0].evidence.as_deref(),
        Some(blob_digest(b"select count(*) from batches").as_str())
    );
    assert_eq!(hold_state(&mut e, &load, epoch), HoldState::Closed);
    assert_eq!(state(&mut e, &load), InvocationState::Ready);
    let (result, explanation) = results(&mut e).pop().unwrap();
    assert_eq!(result, EvaluationResult::Resolved);
    assert_eq!(explanation["action"], json!("established_non_start"));
    assert_eq!(row_of(&mut e).last_result, Some(EvaluationResult::Resolved));
    // The released task runs again and succeeds; nothing else is asked.
    let again = admit(&mut e, &worker, &load);
    e.complete(&succeed(&again, "load-again")).unwrap();
    assert_eq!(state(&mut e, &load), InvocationState::Succeeded);
    scan(h, &mut e);
    assert_eq!(requests(&mut e).len(), 1);
}

fn declines_and_allow<B: Backend>(h: &mut Harness<B>) {
    let (mut e, worker) = start(h, &["established_non_start"], &[]);
    let first = held(h, &mut e, &worker, "r1");
    let second = held(h, &mut e, &worker, "r2");
    let runs = scan(h, &mut e);
    assert_eq!(runs.len(), 2);
    let run_of = |id: &InvocationId, epoch: i64| {
        format!(
            "{EVALUATOR}:{}",
            recovery::hold_key(&id.run, &id.task, epoch)
        )
    };
    let (e1, e2) = (epoch_of(&mut e, &first), epoch_of(&mut e, &second));
    // No action: the hold stays for the operator, nothing is recorded on it.
    answer(&mut e, &worker, &run_of(&first, e1), decision(None, false));
    assert_eq!(last(&mut e), (EvaluationResult::NoAction, None));
    assert_eq!(hold_state(&mut e, &first, e1), HoldState::Open);
    assert!(resolutions(&mut e, &first, e1).is_empty());
    assert_eq!(state(&mut e, &first), InvocationState::Held);
    // An action outside `allow` is refused; the operator's view is unchanged.
    answer(
        &mut e,
        &worker,
        &run_of(&second, e2),
        decision(Some(ResolutionAction::AuthoriseRepeat), false),
    );
    assert_eq!(
        last(&mut e),
        (
            EvaluationResult::ResolutionRefused,
            Some("not_allowed".into())
        )
    );
    assert_eq!(hold_state(&mut e, &second, e2), HoldState::Open);
    assert!(resolutions(&mut e, &second, e2).is_empty());
    // The operator still resolves both.
    e.resolve(&operator(&first, e1, Resolve::Abandon)).unwrap();
    e.resolve(&operator(&second, e2, Resolve::Abandon)).unwrap();
    assert_eq!(state(&mut e, &second), InvocationState::Cancelled);
    // A body that returns no evaluation declines too.
    let third = held(h, &mut e, &worker, "r3");
    let e3 = epoch_of(&mut e, &third);
    scan(h, &mut e);
    let id = evaluator_id(&mut e, &run_of(&third, e3));
    let admission = admit(&mut e, &worker, &id);
    let mut envelope = returned(&admission, "none-c", Evaluation::default());
    envelope.evaluation = None;
    e.complete(&envelope).unwrap();
    assert_eq!(last(&mut e), (EvaluationResult::NoAction, None));
    assert_eq!(hold_state(&mut e, &third, e3), HoldState::Open);
}

/// Each rule `decide_resolve` refuses by is refused for the evaluator with
/// the same word as for the operator. The operator's refused attempt writes
/// nothing, so it does not count as a resolution recorded on the hold.
fn same_refusals<B: Backend>(h: &mut Harness<B>) {
    let all = [
        "established_non_start",
        "release_exclusion",
        "authorise_repeat",
        "abandon",
    ];
    let (mut e, worker) = start(h, &all, &[("max-actions", json!(100))]);
    let word = |rejection: Rejection| match rejection {
        Rejection::Stale => "stale",
        Rejection::Conflict => "conflict",
        Rejection::Invalid => "invalid",
        Rejection::Inactive => "inactive",
    };
    // (run, the evaluator's decision, the operator's request, setup)
    let wrong_risk = Evaluation {
        recovery: Some(RecoveryDecision {
            action: Some(ResolutionAction::AuthoriseRepeat),
            reason: "repeat it".into(),
            evidence: None,
            risk: Some("sure".into()),
            receipt: None,
            changed_rows: None,
        }),
        ..Evaluation::default()
    };
    type Scenario = (&'static str, Evaluation, Resolve, bool);
    let scenarios: Vec<Scenario> = vec![
        // No reservations to release.
        (
            "r1",
            decision(Some(ResolutionAction::ReleaseExclusion), true),
            Resolve::ReleaseExclusion,
            false,
        ),
        // The acknowledgement must be the exact risk text.
        (
            "r2",
            wrong_risk,
            Resolve::AuthoriseRepeat {
                risk: "sure".into(),
            },
            false,
        ),
        // Non-start asserts a fact: evidence is required.
        (
            "r3",
            decision(Some(ResolutionAction::EstablishedNonStart), false),
            Resolve::EstablishedNonStart,
            false,
        ),
        // No repeat after the run was cancelled.
        (
            "r4",
            decision(Some(ResolutionAction::AuthoriseRepeat), false),
            protected::repeat(),
            true,
        ),
    ];
    for (run, evaluation, action, cancel) in scenarios {
        let load = held(h, &mut e, &worker, run);
        let epoch = epoch_of(&mut e, &load);
        let mut operator = operator(&load, epoch, action);
        if operator.action == Resolve::EstablishedNonStart {
            operator.evidence = None;
        }
        if cancel {
            e.cancel_run(run).unwrap();
        }
        let refused = match e.resolve(&operator) {
            Err(Error::Rejected(rejection)) => word(rejection),
            other => panic!("{run}: the operator's request must be refused: {other:?}"),
        };
        scan(h, &mut e);
        let evaluator = format!("{EVALUATOR}:{}", recovery::hold_key(run, "load", epoch));
        answer(&mut e, &worker, &evaluator, evaluation);
        assert_eq!(
            last(&mut e),
            (EvaluationResult::ResolutionRefused, Some(refused.into())),
            "{run}"
        );
        assert!(resolutions(&mut e, &load, epoch).is_empty(), "{run}");
        assert_eq!(hold_state(&mut e, &load, epoch), HoldState::Open, "{run}");
    }
    // An operator may not record a resolution as an evaluator.
    let load = held(h, &mut e, &worker, "r5");
    let epoch = epoch_of(&mut e, &load);
    let mut forged = operator(&load, epoch, Resolve::Abandon);
    forged.actor = format!("{ACTOR_PREFIX}{EVALUATOR}");
    match e.resolve(&forged) {
        Err(Error::Invalid(found)) => assert_eq!(found[0].code, RESOLUTION_ACTOR_RESERVED),
        other => panic!("an evaluator actor must be refused: {other:?}"),
    }
    assert!(resolutions(&mut e, &load, epoch).is_empty());
}

fn first_writer_wins<B: Backend>(h: &mut Harness<B>) {
    let (mut e, worker) = start(h, &["established_non_start", "abandon"], &[]);
    // The operator first: the evaluator's later action is refused and the
    // hold keeps only the operator's record.
    let first = held(h, &mut e, &worker, "r1");
    let e1 = epoch_of(&mut e, &first);
    let runs = scan(h, &mut e);
    e.resolve(&operator(&first, e1, Resolve::Abandon)).unwrap();
    answer(
        &mut e,
        &worker,
        &runs[0],
        decision(Some(ResolutionAction::EstablishedNonStart), true),
    );
    assert_eq!(
        last(&mut e),
        (
            EvaluationResult::ResolutionRefused,
            Some("superseded".into())
        )
    );
    let recorded = resolutions(&mut e, &first, e1);
    assert_eq!(
        recorded
            .iter()
            .map(|r| r.actor.as_str())
            .collect::<Vec<_>>(),
        ["operator"]
    );
    assert_eq!(state(&mut e, &first), InvocationState::Cancelled);
    // The evaluator first: the operator's later action is refused.
    let second = held(h, &mut e, &worker, "r2");
    let e2 = epoch_of(&mut e, &second);
    let runs = scan(h, &mut e);
    answer(
        &mut e,
        &worker,
        &runs[0],
        decision(Some(ResolutionAction::EstablishedNonStart), true),
    );
    rejected(
        e.resolve(&operator(&second, e2, Resolve::Abandon)),
        Rejection::Stale,
    );
    let recorded = resolutions(&mut e, &second, e2);
    assert_eq!(recorded.len(), 1);
    assert!(recorded[0].actor.starts_with(ACTOR_PREFIX));
    assert_eq!(state(&mut e, &second), InvocationState::Ready);
    // A hold closed before its evaluator run is dispatched is never
    // evaluated: the request is recorded `skipped: hold_closed`.
    let third = held(h, &mut e, &worker, "r3");
    let e3 = epoch_of(&mut e, &third);
    h.controls.advance(MINUTE);
    assert_eq!(e.evaluate_automations(16).unwrap().requested, 1);
    e.resolve(&operator(&third, e3, Resolve::Abandon)).unwrap();
    assert_eq!(e.dispatch_requests(16).unwrap().skipped, 1);
    let key = recovery::hold_key("r3", "load", e3);
    let request = requests(&mut e).into_iter().find(|r| r.key == key).unwrap();
    assert_eq!(
        (request.state, request.reason),
        (RequestState::Skipped, Some(RequestReason::HoldClosed))
    );
    assert!(
        e.run_summary(&format!("{EVALUATOR}:{key}"))
            .unwrap()
            .is_none()
    );
}

fn lost_failed_and_max_actions<B: Backend>(h: &mut Harness<B>) {
    let (mut e, worker) = start(h, &["established_non_start", "abandon"], &[]);
    // A failed evaluator run decides nothing: the hold stays, the failure
    // is recorded once and the hold is never asked about again.
    let first = held(h, &mut e, &worker, "r1");
    let e1 = epoch_of(&mut e, &first);
    let runs = scan(h, &mut e);
    let id = evaluator_id(&mut e, &runs[0]);
    let admission = admit(&mut e, &worker, &id);
    e.complete(&fail(&admission, "failed-c", "error")).unwrap();
    drain(&mut e);
    assert!(scan(h, &mut e).is_empty());
    assert_eq!(last(&mut e).0, EvaluationResult::Failed);
    assert_eq!(requests(&mut e).len(), 1);
    assert_eq!(hold_state(&mut e, &first, e1), HoldState::Open);
    assert!(resolutions(&mut e, &first, e1).is_empty());
    e.resolve(&operator(&first, e1, Resolve::Abandon)).unwrap();
    // A lost evaluator attempt is dispatched again (retry_safe); a lost
    // commit records nothing and a lost acknowledgement records the action
    // once, its retry a replay.
    let second = held(h, &mut e, &worker, "r2");
    let e2 = epoch_of(&mut e, &second);
    let runs = scan(h, &mut e);
    let id = evaluator_id(&mut e, &runs[0]);
    admit(&mut e, &worker, &id);
    h.controls.advance(i64::from(LEASE) + SLACK);
    assert_eq!(e.recover_expired(&id).unwrap(), Recovery::Ready);
    let admission = admit(&mut e, &worker, &id);
    let envelope = returned(
        &admission,
        "lost-c",
        decision(Some(ResolutionAction::EstablishedNonStart), true),
    );
    h.controls.fail_next_commit(CommitFault::CommitLost);
    assert!(matches!(e.complete(&envelope), Err(Error::CommitUnknown)));
    assert!(resolutions(&mut e, &second, e2).is_empty());
    h.controls
        .fail_next_commit(CommitFault::AcknowledgementLost);
    assert!(matches!(e.complete(&envelope), Err(Error::CommitUnknown)));
    let receipt = e.complete(&envelope).unwrap();
    assert_eq!(e.complete(&envelope).unwrap(), receipt);
    drain(&mut e);
    assert_eq!(resolutions(&mut e, &second, e2).len(), 1);
    assert_eq!(
        results(&mut e)
            .iter()
            .filter(|(result, _)| *result == EvaluationResult::Resolved)
            .count(),
        1
    );
    // The released task is lost again: a new hold at a new epoch, asked
    // about once more, and `max-actions` (1) refuses a second action.
    lose(h, &mut e, &worker, &second);
    let later = epoch_of(&mut e, &second);
    assert!(later > e2);
    let runs = scan(h, &mut e);
    assert_eq!(runs.len(), 1);
    let context: Json = serde_json::from_str(
        e.run_summary(&runs[0])
            .unwrap()
            .unwrap()
            .run
            .context
            .as_deref()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(context["automatic_actions"], json!(1));
    answer(
        &mut e,
        &worker,
        &runs[0],
        decision(Some(ResolutionAction::EstablishedNonStart), true),
    );
    assert_eq!(
        last(&mut e),
        (
            EvaluationResult::ResolutionRefused,
            Some("max_actions".into())
        )
    );
    assert_eq!(hold_state(&mut e, &second, later), HoldState::Open);
    assert_eq!(state(&mut e, &second), InvocationState::Held);
}

fn only_through_resolve<B: Backend>(h: &mut Harness<B>) {
    let (mut e, worker) = start(h, &["abandon"], &[]);
    let load = held(h, &mut e, &worker, "r1");
    let epoch = epoch_of(&mut e, &load);
    // The evaluator flow is never run by hand.
    match e.submit_flow(EVALUATOR, &request("by-hand")) {
        Err(Error::Invalid(found)) => {
            assert_eq!(found[0].code, crate::automation::sensor::FLOW_IS_EVALUATOR);
        }
        other => panic!("a run of the evaluator flow must be refused: {other:?}"),
    }
    let runs = scan(h, &mut e);
    // While its evaluator runs, the held task is neither claimable nor
    // released: only a resolution moves it.
    assert!(claim(&mut e, &worker, &load).is_none());
    // A body that returns requests instead of a recovery is refused and
    // requests nothing.
    let sensor_shaped = Evaluation {
        requests: vec![EvaluationRequest {
            flow: HELD_FLOW.into(),
            key: "again".into(),
            params: "{}".into(),
            partitions: None,
        }],
        ..Evaluation::default()
    };
    answer(&mut e, &worker, &runs[0], sensor_shaped);
    assert_eq!(
        last(&mut e),
        (EvaluationResult::ResolutionRefused, Some("invalid".into()))
    );
    assert_eq!(requests(&mut e).len(), 1);
    assert_eq!(state(&mut e, &load), InvocationState::Held);
    assert_eq!(hold_state(&mut e, &load, epoch), HoldState::Open);
    // A paused evaluator is asked nothing new, and an action in flight
    // when it was paused is refused.
    let second = held(h, &mut e, &worker, "r2");
    let e2 = epoch_of(&mut e, &second);
    let runs = scan(h, &mut e);
    assert_eq!(runs.len(), 1);
    apply(&mut e, settings(&["abandon"], &[("paused", json!(true))]));
    assert_eq!(row_of(&mut e).state, AutomationState::Paused);
    answer(
        &mut e,
        &worker,
        &runs[0],
        decision(Some(ResolutionAction::Abandon), false),
    );
    assert_eq!(
        last(&mut e),
        (EvaluationResult::ResolutionRefused, Some("paused".into()))
    );
    assert_eq!(hold_state(&mut e, &second, e2), HoldState::Open);
    held(h, &mut e, &worker, "r3");
    assert!(scan(h, &mut e).is_empty());
    assert_eq!(requests(&mut e).len(), 2);
    // Resumed, it asks about the hold it missed; holds of an evaluator's
    // own runs are never evaluated (a cancelled evaluator run is held).
    apply(
        &mut e,
        settings(
            &["abandon"],
            &[("paused", json!(false)), ("select.task", Json::Null)],
        ),
    );
    let runs = scan(h, &mut e);
    assert_eq!(runs.len(), 1, "{runs:?}");
    let id = evaluator_id(&mut e, &runs[0]);
    admit(&mut e, &worker, &id);
    e.cancel_run(&runs[0]).unwrap();
    h.controls.advance(i64::from(LEASE) + SLACK);
    assert_eq!(e.recover_expired(&id).unwrap(), Recovery::Held);
    let before = requests(&mut e).len();
    scan(h, &mut e);
    assert_eq!(
        requests(&mut e).len(),
        before,
        "an evaluator's own hold was evaluated"
    );
}

fn plan_checks<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let refused =
        |e: &mut E<B>, values: Vec<Value>, needle: &str| match e.plan_project(&desired(values)) {
            Err(Error::Invalid(found)) => {
                assert_eq!(found[0].code, recovery::RECOVERY_INVALID);
                assert!(found[0].message.contains(needle), "{}", found[0].message);
            }
            other => panic!("expected RECOVERY_INVALID ({needle}): {other:?}"),
        };
    let mut without_allow = settings(&["abandon"], &[]);
    without_allow.retain(|v| v.path != "allow");
    refused(&mut e, without_allow, "allow is required");
    refused(&mut e, settings(&[], &[]), "at least one action");
    refused(&mut e, settings(&["repeat"], &[]), "not an action");
    refused(
        &mut e,
        settings(&["abandon"], &[("select.flow", json!("absent"))]),
        "not a flow the project declares",
    );
    refused(
        &mut e,
        settings(&["abandon"], &[("select.flow", json!(EVALUATOR))]),
        "is an evaluator",
    );
    refused(
        &mut e,
        settings(&["abandon"], &[("select.task", json!("absent"))]),
        "not a task of flow",
    );
    refused(
        &mut e,
        settings(&["abandon"], &[("max-actions", json!(0))]),
        "max-actions",
    );
    refused(
        &mut e,
        settings(&["abandon"], &[("select.reason", json!(["lost"]))]),
        "not a hold reason",
    );
    // Valid settings apply; nothing was written by the refused plans.
    apply(&mut e, settings(&["abandon"], &[]));
    let row = row_of(&mut e);
    assert_eq!(
        (
            row.kind,
            row.state,
            row.flow.as_deref(),
            row.cursor.as_deref()
        ),
        (
            AutomationKind::Recovery,
            AutomationState::Active,
            Some(EVALUATOR),
            None
        )
    );
    let applied = recovery::settings(&row.document).unwrap();
    assert_eq!(applied.max_actions, recovery::DEFAULT_MAX_ACTIONS);
    assert_eq!(applied.allow, vec![ResolutionAction::Abandon]);
}
