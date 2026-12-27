//! Operator actions on schedules and their display (PC-11, AU-04) on every
//! backend: pause stops evaluation and resume catches up from the cursor,
//! an operator skip is a request row the evaluator keeps, skipping a tick
//! already decided is refused, retention keeps a skip whose tick is ahead, an operator pause of a project-managed
//! `paused` is planned as drift that apply restores, the next ticks carry
//! their gap and fold rule, and a cron or a start the engine cannot
//! evaluate is refused at plan.

use super::runs::{FLOW, apply};
use super::*;
use crate::automation::operator::AUTOMATION_ENDED;
use crate::automation::retention::Keep;
use crate::automation::schedule::{
    SCHEDULE_NOT_A_TICK, SCHEDULE_TICK_DISPATCHED, SCHEDULE_TICK_PASSED, SCHEDULE_TICK_REQUESTED,
};
use crate::eligibility::PolicySpec;
use crate::project::{
    AUTOMATION_CRON, AUTOMATION_START, CalendarSource, Desired, DesiredAutomation, DesiredFlow,
    OnMissing, Value, canonical,
};
use flow_core::tick::{self, CivilRule};
use serde_json::{Value as Json, json};

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "pause_stops_evaluation_and_resume_catches_up_from_the_cursor",
            pause_and_resume,
        ),
        (
            "an_operator_skip_is_a_request_row_the_evaluator_keeps_and_never_runs",
            skip,
        ),
        (
            "skipping_a_decided_dispatched_or_requested_tick_or_a_non_tick_is_refused",
            skip_refusals,
        ),
        (
            "an_operator_pause_of_a_managed_paused_is_planned_as_drift_and_apply_restores_it",
            drift,
        ),
        (
            "next_ticks_carry_their_gap_and_fold_rule_and_mark_ticks_skipped_ahead",
            next_ticks,
        ),
        (
            "a_cron_or_a_start_the_engine_cannot_evaluate_is_refused_at_plan",
            plan_refusals,
        ),
    ]
}

const HOUR: i64 = 3_600_000;
const DAY: i64 = 24 * HOUR;
/// 2027-01-15, and the horizon its plan pins: 2025-01-01 to 2040-01-01.
const NOW: i64 = 1_800_000_000_000;
const HORIZON: (i64, i64) = (1_735_689_600, 2_208_988_800);
const NEW_YORK: &[u8] =
    include_bytes!("../../../../tests/fixtures/calendar/monthly/America_New_York.tzif");

fn code<T: std::fmt::Debug>(result: Result<T>) -> &'static str {
    match result {
        Err(Error::Invalid(found)) => found[0].code,
        other => panic!("expected a refusal, got {other:?}"),
    }
}

/// An hourly schedule as project apply writes it, evaluated through
/// `cursor_ms`, with `catchup` mode `mode`.
fn hourly(name: &str, mode: &str, cursor_ms: i64) -> AutomationRow {
    let mut values = [
        ("catchup.mode", json!(mode)),
        ("every", json!("1h")),
        ("flow", json!(FLOW)),
        ("max-backlog", json!(16)),
    ];
    values.sort_by_key(|(path, _)| *path);
    let document = canonical(&Json::Array(
        values
            .iter()
            .map(|(path, value)| {
                json!({"path": path, "value": value, "origin": "explicit", "source": "rflow_project.yml:1"})
            })
            .collect(),
    ));
    AutomationRow {
        name: name.into(),
        kind: AutomationKind::Schedule,
        flow: Some(FLOW.into()),
        state: AutomationState::Active,
        digest: blob_digest(document.as_bytes()),
        document,
        managed_by: "project:sales".into(),
        changed_generation: 1,
        pinned_revision: None,
        cursor: Some(cursor_ms.to_string()),
        revision: 0,
        evaluation: 0,
        evaluation_run: None,
        due_at_ms: Some(cursor_ms),
        paused_at_ms: None,
        last_evaluated_at_ms: None,
        last_result: None,
        changed_at_ms: cursor_ms,
    }
}

fn insert<S: Store>(e: &mut Engine<S>, row: AutomationRow) {
    let mut tx = e.store_mut().begin(Intent::Write).unwrap();
    tx.apply(vec![Mutation::InsertAutomation(row)]).unwrap();
    assert_eq!(tx.commit().unwrap(), CommitOutcome::Committed);
}

fn row_of<S: Store>(e: &mut Engine<S>, name: &str) -> AutomationRow {
    let mut tx = e.store_mut().begin(Intent::Read).unwrap();
    tx.load_automation(name).unwrap().unwrap()
}

fn requests<S: Store>(e: &mut Engine<S>, name: &str) -> Vec<(String, RequestState)> {
    let mut tx = e.store_mut().begin(Intent::Read).unwrap();
    tx.load_requests(name, None, 256)
        .unwrap()
        .into_iter()
        .map(|row| (row.key, row.state))
        .collect()
}

fn latest_explanation<S: Store>(e: &mut Engine<S>, name: &str) -> Json {
    let mut tx = e.store_mut().begin(Intent::Read).unwrap();
    let rows = tx.load_evaluations(name, None, 256).unwrap();
    serde_json::from_str(&rows.last().unwrap().explanation).unwrap()
}

fn retention<S: Store>(e: &mut Engine<S>, name: &str) -> Vec<(String, Option<Keep>)> {
    e.explain_automation_retention(name, None, 256)
        .unwrap()
        .unwrap()
        .requests
}

fn key(at_ms: i64) -> String {
    tick::key(at_ms / 1000)
}

/// A registered one-task flow and a frozen clock on a day boundary at
/// least a day ahead.
fn start<B: Backend>(h: &mut Harness<B>) -> (E<B>, i64) {
    let mut e = h.engine();
    apply(&mut e, &plan_of(vec![task("a")]), None);
    let now = e.now_ms().unwrap();
    let t0 = (now / DAY + 2) * DAY;
    h.controls.freeze_clock(t0);
    (e, t0)
}

fn pause_and_resume<B: Backend>(h: &mut Harness<B>) {
    let (mut e, t0) = start(h);
    insert(&mut e, hourly("hourly", "latest", t0 - 1));
    let paused = e
        .pause_automation(AutomationKind::Schedule, "hourly")
        .unwrap()
        .unwrap();
    assert!(paused.changed);
    assert_eq!(
        (
            paused.row.state,
            paused.row.due_at_ms,
            paused.row.paused_at_ms
        ),
        (AutomationState::Paused, None, Some(t0))
    );
    assert_eq!(
        (paused.row.revision, paused.row.cursor.clone()),
        (0, Some((t0 - 1).to_string())),
        "the cursor stays where it was"
    );
    // Again: nothing to write. Another kind of that name: none.
    let again = e
        .pause_automation(AutomationKind::Schedule, "hourly")
        .unwrap()
        .unwrap();
    assert!(!again.changed);
    assert_eq!(again.row, paused.row);
    assert_eq!(
        e.pause_automation(AutomationKind::Sensor, "hourly")
            .unwrap(),
        None
    );
    assert_eq!(
        e.pause_automation(AutomationKind::Schedule, "ghost")
            .unwrap(),
        None
    );

    // Paused through three ticks: nothing is evaluated.
    h.controls.advance(3 * HOUR + HOUR / 2);
    assert_eq!(e.evaluate_automations(16).unwrap(), Evaluated::default());
    assert!(requests(&mut e, "hourly").is_empty());

    // Resume: due now, and the missed ticks follow `latest` from the
    // cursor: the latest runs, the three before it are coalesced.
    let resumed = e
        .resume_automation(AutomationKind::Schedule, "hourly")
        .unwrap()
        .unwrap();
    assert!(resumed.changed);
    assert_eq!(
        (
            resumed.row.state,
            resumed.row.due_at_ms,
            resumed.row.paused_at_ms
        ),
        (
            AutomationState::Active,
            Some(t0 + 3 * HOUR + HOUR / 2),
            None
        )
    );
    assert_eq!(resumed.row.cursor, Some((t0 - 1).to_string()));
    assert!(
        !e.resume_automation(AutomationKind::Schedule, "hourly")
            .unwrap()
            .unwrap()
            .changed
    );
    let evaluated = e.evaluate_automations(16).unwrap();
    assert_eq!(
        evaluated.automations,
        vec![("hourly".to_owned(), EvaluationResult::Requested)]
    );
    assert_eq!(
        requests(&mut e, "hourly"),
        vec![(key(t0 + 3 * HOUR), RequestState::Pending)]
    );
    assert_eq!(
        latest_explanation(&mut e, "hourly")["coalesced"],
        json!({"from": tick::rfc3339(t0 / 1000), "to": tick::rfc3339((t0 + 2 * HOUR) / 1000)})
    );

    // A pending request still dispatches while its schedule is paused.
    e.pause_automation(AutomationKind::Schedule, "hourly")
        .unwrap()
        .unwrap();
    assert_eq!(e.dispatch_requests(16).unwrap().dispatched, 1);

    // A retired schedule is ended: neither action applies.
    let mut retired = row_of(&mut e, "hourly");
    let (revision, evaluation) = (retired.revision, retired.evaluation);
    retired.state = AutomationState::Retired;
    retired.due_at_ms = None;
    let mut tx = e.store_mut().begin(Intent::Write).unwrap();
    tx.apply(vec![Mutation::UpdateAutomation {
        row: retired,
        expect_revision: revision,
        expect_evaluation: evaluation,
    }])
    .unwrap();
    assert_eq!(tx.commit().unwrap(), CommitOutcome::Committed);
    assert_eq!(
        code(e.resume_automation(AutomationKind::Schedule, "hourly")),
        AUTOMATION_ENDED
    );
    assert_eq!(
        code(e.pause_automation(AutomationKind::Schedule, "hourly")),
        AUTOMATION_ENDED
    );
    assert_eq!(
        code(e.skip_tick("hourly", (t0 + 9 * HOUR) / 1000, "maintenance")),
        AUTOMATION_ENDED
    );
}

fn skip<B: Backend>(h: &mut Harness<B>) {
    let (mut e, t0) = start(h);
    insert(&mut e, hourly("hourly", "all", t0 - 1));
    let at = (t0 + 2 * HOUR) / 1000;
    let skipped = e.skip_tick("hourly", at, "change freeze").unwrap().unwrap();
    assert!(!skipped.replayed);
    let request = &skipped.request;
    assert_eq!(
        (
            request.key.as_str(),
            request.state,
            request.reason,
            request.evaluation,
            request.run.as_deref(),
            request.not_before_ms,
        ),
        (
            key(t0 + 2 * HOUR).as_str(),
            RequestState::Skipped,
            Some(RequestReason::Operator),
            0,
            None,
            t0 + 2 * HOUR,
        )
    );
    let context: Json = serde_json::from_str(&request.context).unwrap();
    assert_eq!(
        context["skip"],
        json!({"by": "operator", "reason": "change freeze", "at_ms": t0})
    );
    assert_eq!(context["scheduled_at"], json!(tick::rfc3339(at)));
    // Again: the same row, nothing written.
    let again = e.skip_tick("hourly", at, "other words").unwrap().unwrap();
    assert!(again.replayed);
    assert_eq!(again.request, skipped.request);
    assert_eq!(e.skip_tick("ghost", at, "x").unwrap(), None);
    // Retention keeps the skip while its tick is ahead: without it the
    // tick would run after all.
    assert_eq!(
        retention(&mut e, "hourly"),
        vec![(key(t0 + 2 * HOUR), Some(Keep::KindRule))]
    );

    // The skipped tick is listed ahead and marked among the next ticks.
    let view = e.show_schedule("hourly", None, 10, 4).unwrap().unwrap();
    assert_eq!(view.ahead, vec![skipped.request.clone()]);
    let upcoming = view.upcoming.unwrap();
    assert_eq!(
        upcoming.iter().map(|t| t.at_s * 1000).collect::<Vec<_>>(),
        [t0, t0 + HOUR, t0 + 2 * HOUR, t0 + 3 * HOUR]
    );

    // Evaluated through four ticks under `all`: the skipped one is
    // recorded as it is and never becomes a run.
    h.controls.advance(3 * HOUR + HOUR / 2);
    e.evaluate_automations(16).unwrap();
    let explanation = latest_explanation(&mut e, "hourly");
    assert_eq!(explanation["recorded"], json!([key(t0 + 2 * HOUR)]));
    assert_eq!(
        requests(&mut e, "hourly"),
        vec![
            (key(t0), RequestState::Pending),
            (key(t0 + HOUR), RequestState::Pending),
            (key(t0 + 2 * HOUR), RequestState::Skipped),
            (key(t0 + 3 * HOUR), RequestState::Pending),
        ]
    );
    assert_eq!(e.dispatch_requests(16).unwrap().dispatched, 3);
    let run = format!("hourly:{}", key(t0 + 2 * HOUR));
    assert!(e.run_summary(&run).unwrap().is_none());
    let view = e.show_schedule("hourly", None, 10, 0).unwrap().unwrap();
    assert!(view.ahead.is_empty(), "the cursor passed it");
    let decided = retention(&mut e, "hourly");
    assert!(
        decided
            .iter()
            .all(|(_, keep)| *keep != Some(Keep::KindRule)),
        "a decided skip is kept only by the rules every request has: {decided:?}"
    );
    assert_eq!(
        view.recent
            .iter()
            .map(|r| r.key.clone())
            .collect::<Vec<_>>(),
        [
            key(t0 + 3 * HOUR),
            key(t0 + 2 * HOUR),
            key(t0 + HOUR),
            key(t0)
        ],
        "the latest evaluation's requests, newest first"
    );
}

fn skip_refusals<B: Backend>(h: &mut Harness<B>) {
    let (mut e, t0) = start(h);
    insert(&mut e, hourly("hourly", "latest", t0 - 1));
    // Not a tick: the refusal names the next one.
    match e.skip_tick("hourly", (t0 + HOUR / 2) / 1000, "x") {
        Err(Error::Invalid(found)) => {
            assert_eq!(found[0].code, SCHEDULE_NOT_A_TICK);
            assert!(
                found[0]
                    .message
                    .contains(&tick::rfc3339((t0 + HOUR) / 1000)),
                "{}",
                found[0].message
            );
        }
        other => panic!("{other:?}"),
    }
    for reason in ["", "  ", "line\nbreak", &"x".repeat(1025)] {
        assert!(
            matches!(
                e.skip_tick("hourly", t0 / 1000, reason),
                Err(Error::Rejected(Rejection::Invalid))
            ),
            "{reason:?}"
        );
    }

    // Two hours later under `latest`: t0 coalesced, t0+1h pending.
    h.controls.advance(HOUR + HOUR / 2);
    e.evaluate_automations(16).unwrap();
    assert_eq!(
        code(e.skip_tick("hourly", t0 / 1000, "x")),
        SCHEDULE_TICK_PASSED,
        "coalesced"
    );
    assert_eq!(
        code(e.skip_tick("hourly", (t0 + HOUR) / 1000, "x")),
        SCHEDULE_TICK_REQUESTED
    );
    e.dispatch_requests(16).unwrap();
    match e.skip_tick("hourly", (t0 + HOUR) / 1000, "x") {
        Err(Error::Invalid(found)) => {
            assert_eq!(found[0].code, SCHEDULE_TICK_DISPATCHED);
            assert!(
                found[0]
                    .message
                    .contains(&format!("hourly:{}", key(t0 + HOUR))),
                "{}",
                found[0].message
            );
        }
        other => panic!("{other:?}"),
    }
    // Behind the cursor without a row: decided, never runs.
    insert(&mut e, hourly("late", "none", t0 + 5 * HOUR));
    assert_eq!(
        code(e.skip_tick("late", (t0 + 4 * HOUR) / 1000, "x")),
        SCHEDULE_TICK_PASSED
    );
    assert!(requests(&mut e, "late").is_empty());
}

fn value(path: &str, value: Json) -> Value {
    Value {
        path: path.into(),
        value,
        origin: "explicit".into(),
        source: "rflow_project.yml:9".into(),
    }
}

fn schedule(name: &str, cron: &str, extra: Vec<Value>) -> DesiredAutomation {
    let zone = "America/New_York";
    let mut values = vec![
        value("flow", json!("orders")),
        value("cron", json!(cron)),
        value("timezone", json!(zone)),
        value("catchup.mode", json!("latest")),
        value("max-backlog", json!(16)),
        value("protect", json!(false)),
        value("paused", Json::Null),
        value("start", Json::Null),
    ];
    for item in extra {
        values.retain(|existing| existing.path != item.path);
        values.push(item);
    }
    DesiredAutomation {
        kind: AutomationKind::Schedule,
        name: name.into(),
        flow: "orders".into(),
        values,
        calendar: CalendarSource {
            zone: zone.into(),
            tzif: Some(NEW_YORK.to_vec()),
            start_utc: HORIZON.0,
            end_utc: HORIZON.1,
        },
    }
}

fn desired(automations: Vec<DesiredAutomation>) -> Desired {
    Desired {
        project: "sales".into(),
        target: "prod".into(),
        namespace: "deployment".into(),
        flows: vec![DesiredFlow {
            name: "orders".into(),
            plan: plan_of(vec![task("a")]),
            values: vec![value("file", json!("flows/orders.py"))],
        }],
        policy: PolicySpec::parse(b"{}").unwrap(),
        policy_values: Vec::new(),
        resources: Vec::new(),
        warnings: Vec::new(),
        on_missing: OnMissing::Warn,
        take_ownership: false,
        automations,
        automation_on_missing: OnMissing::Retire,
        partitions: Default::default(),
    }
}

fn schedule_action(plan: &[u8], name: &str) -> Json {
    let plan: Json = serde_json::from_slice(plan).unwrap();
    plan["actions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["kind"] == "schedule" && a["name"] == name)
        .cloned()
        .unwrap()
}

fn drift<B: Backend>(h: &mut Harness<B>) {
    h.controls.freeze_clock(NOW);
    let mut e = h.engine();
    let managed = desired(vec![
        schedule("nightly", "0 2 * * *", vec![value("paused", json!(false))]),
        schedule("loose", "0 3 * * *", vec![]),
    ]);
    let planned = e.plan_project(&managed).unwrap();
    e.apply_project(&planned.document, None, None).unwrap();

    // An operator pause where the project leaves `paused` unset is not
    // drift; where it sets `paused: false` it is.
    e.pause_automation(AutomationKind::Schedule, "loose")
        .unwrap()
        .unwrap();
    assert_eq!(e.plan_project(&managed).unwrap().changes, 0);
    e.pause_automation(AutomationKind::Schedule, "nightly")
        .unwrap()
        .unwrap();
    let planned = e.plan_project(&managed).unwrap();
    assert_eq!(planned.changes, 1);
    let action = schedule_action(&planned.document, "nightly");
    assert_eq!(action["action"], "drifted");
    assert_eq!(
        action["drift"],
        json!({"state": {"before": "paused", "after": "active"}})
    );
    e.apply_project(&planned.document, None, None).unwrap();
    let row = e.show_automation("nightly", None, 1).unwrap().unwrap().row;
    assert_eq!(
        (row.state, row.due_at_ms),
        (AutomationState::Active, Some(NOW))
    );
    assert_eq!(e.plan_project(&managed).unwrap().changes, 0);
    // `paused: true` managed: an operator resume drifts the other way.
    let held = desired(vec![
        schedule("nightly", "0 2 * * *", vec![value("paused", json!(true))]),
        schedule("loose", "0 3 * * *", vec![]),
    ]);
    let planned = e.plan_project(&held).unwrap();
    e.apply_project(&planned.document, None, None).unwrap();
    e.resume_automation(AutomationKind::Schedule, "nightly")
        .unwrap()
        .unwrap();
    let action = schedule_action(&e.plan_project(&held).unwrap().document, "nightly");
    assert_eq!(
        (action["action"].clone(), action["drift"].clone()),
        (
            json!("drifted"),
            json!({"state": {"before": "active", "after": "paused"}})
        )
    );
}

fn next_ticks<B: Backend>(h: &mut Harness<B>) {
    h.controls.freeze_clock(NOW);
    let mut e = h.engine();
    // New York, 2027: the clocks go forward at 02:00 on 14 March and back
    // at 02:00 on 7 November.
    let gap = schedule(
        "gap",
        "30 2 * * *",
        vec![value("start", json!("2027-03-13T00:00:00Z"))],
    );
    let fold = schedule(
        "fold",
        "30 1 * * *",
        vec![value("start", json!("2027-11-06T00:00:00Z"))],
    );
    let want = desired(vec![gap.clone(), fold.clone()]);
    let planned = e.plan_project(&want).unwrap();
    e.apply_project(&planned.document, None, None).unwrap();

    let rules = |ticks: &[tick::Tick]| {
        ticks
            .iter()
            .map(|t| (tick::rfc3339(t.at_s), t.rule))
            .collect::<Vec<_>>()
    };
    let expect_gap = vec![
        ("2027-03-13T07:30:00Z".to_owned(), CivilRule::Exact),
        ("2027-03-14T07:00:00Z".to_owned(), CivilRule::Gap),
        ("2027-03-15T06:30:00Z".to_owned(), CivilRule::Exact),
    ];
    let expect_fold = vec![
        ("2027-11-06T05:30:00Z".to_owned(), CivilRule::Exact),
        ("2027-11-07T05:30:00Z".to_owned(), CivilRule::Fold),
        ("2027-11-08T06:30:00Z".to_owned(), CivilRule::Exact),
    ];
    // The preview a plan computes and the stored definition agree.
    assert_eq!(
        rules(&crate::project::preview(&gap, NOW, 3).unwrap()),
        expect_gap
    );
    assert_eq!(
        rules(&crate::project::preview(&fold, NOW, 3).unwrap()),
        expect_fold
    );
    let view = e.show_schedule("gap", None, 1, 3).unwrap().unwrap();
    assert_eq!(rules(&view.upcoming.unwrap()), expect_gap);
    let view = e.show_schedule("fold", None, 1, 3).unwrap().unwrap();
    let upcoming = view.upcoming.unwrap();
    assert_eq!(rules(&upcoming), expect_fold);
    let json = crate::automation::schedule::tick_json(&upcoming[1]);
    assert_eq!(json["rule"], "civil_fold");
    assert_eq!(json["local"], "2027-11-07T01:30:00-04:00");
    let gap_json =
        crate::automation::schedule::tick_json(&crate::project::preview(&gap, NOW, 2).unwrap()[1]);
    assert_eq!(
        (gap_json["named"].clone(), gap_json["local"].clone()),
        (
            json!("2027-03-14T02:30:00"),
            json!("2027-03-14T03:00:00-04:00")
        )
    );
    assert!(matches!(
        e.show_schedule("gap", None, 1, 101),
        Err(Error::Rejected(Rejection::Invalid))
    ));
}

fn plan_refusals<B: Backend>(h: &mut Harness<B>) {
    h.controls.freeze_clock(NOW);
    let mut e = h.engine();
    for cron in ["0 25 * * *", "*/0 * * * *", "0 2 * *", "0 2 * * MON"] {
        let want = desired(vec![schedule("nightly", cron, vec![])]);
        match e.plan_project(&want) {
            Err(Error::Invalid(found)) => {
                assert_eq!(found[0].code, AUTOMATION_CRON, "{cron}");
                assert!(
                    found[0].message.contains("schedule nightly"),
                    "{}",
                    found[0].message
                );
            }
            other => panic!("{cron}: {other:?}"),
        }
    }
    // A start at or after the end of the pinned calendar is refused, not
    // stretched: no tick of it could be computed.
    let late = desired(vec![schedule(
        "nightly",
        "0 2 * * *",
        vec![value("start", json!("2040-01-01T00:00:00Z"))],
    )]);
    assert_eq!(code(e.plan_project(&late)), AUTOMATION_START);
    assert_eq!(
        code(crate::project::preview(&late.automations[0], NOW, 3)),
        AUTOMATION_START
    );
    let inside = desired(vec![schedule(
        "nightly",
        "0 2 * * *",
        vec![value("start", json!("2039-12-31T00:00:00Z"))],
    )]);
    assert!(e.plan_project(&inside).is_ok());
}
