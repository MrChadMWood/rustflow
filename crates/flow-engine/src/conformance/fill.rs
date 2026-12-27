//! Automatic backfill (AU-10) on every backend: a policy fills only the
//! gaps of its schedule inside its lookback (fixed or rolling), never a
//! failed tick, offers each tick once, starts one backfill through lost
//! commits and a second evaluator, runs ordinary campaigns that exclude
//! `backfill: false` tasks and their dependants (`skipped: not_selected`)
//! and meet a held scope like any run (R32-W15), and is checked at plan
//! and applied as a project condition.

use super::backfills::{
    DAY, HOUR, code, key, lose, pass, recorded, requests, row_of, run_tasks, schedule_row, start,
};
use super::runs::FLOW;
use super::*;
use crate::automation::backfill::{self, Reprocess};
use crate::automation::fill::{self, BACKFILL_POLICY_INVALID, Cursor};
use crate::project::canonical;
use flow_core::tick;
use serde_json::{Value as Json, json};

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "an_automatic_backfill_fills_only_gaps_inside_its_lookback_and_never_a_failed_tick",
            gaps,
        ),
        (
            "a_rolling_lookback_follows_the_clock_and_stops_at_an_outstanding_tick",
            rolling,
        ),
        (
            "a_policy_starts_one_backfill_through_lost_commits_and_a_second_evaluator",
            once,
        ),
        (
            "a_policy_backfill_skips_excluded_tasks_and_their_dependants_as_not_selected",
            excluded,
        ),
        ("a_policy_backfill_waits_on_a_held_scope_like_any_run", held),
        (
            "backfill_policies_are_checked_at_plan_and_applied_as_project_conditions",
            planned,
        ),
    ]
}

const SCHEDULE: &str = "nightly";
const POLICY: &str = "nightly.fill";

/// The policy of schedule `nightly` with `extra` values, due now.
fn policy_row(now_ms: i64, extra: &[(&str, Json)]) -> AutomationRow {
    let mut values = vec![
        ("flow", json!(FLOW)),
        ("policy", json!(fill::POLICY)),
        ("schedule", json!(SCHEDULE)),
    ];
    values.extend(extra.iter().cloned());
    values.sort_by(|a, b| a.0.cmp(b.0));
    let document = canonical(&Json::Array(
        values
            .into_iter()
            .map(|(path, value)| {
                json!({"path": path, "value": value, "origin": "explicit",
                       "source": "rflow_project.yml:4"})
            })
            .collect(),
    ));
    AutomationRow {
        name: POLICY.into(),
        kind: AutomationKind::Condition,
        flow: Some(FLOW.into()),
        state: AutomationState::Active,
        digest: blob_digest(document.as_bytes()),
        document,
        managed_by: "project:sales".into(),
        changed_generation: 1,
        pinned_revision: None,
        cursor: Some(now_ms.to_string()),
        revision: 0,
        evaluation: 0,
        evaluation_run: None,
        due_at_ms: Some(now_ms),
        paused_at_ms: None,
        last_evaluated_at_ms: None,
        last_result: None,
        changed_at_ms: now_ms,
    }
}

fn insert<S: Store>(e: &mut Engine<S>, mutations: Vec<Mutation>) {
    let mut tx = e.store_mut().begin(Intent::Write).unwrap();
    tx.apply(mutations).unwrap();
    assert_eq!(tx.commit().unwrap(), CommitOutcome::Committed);
}

/// A schedule request at `at_ms`: `None` is a request that ran to
/// `outcome`; a reason is a skip.
fn tick_row(at_ms: i64, outcome: Option<RunOutcome>, skipped: Option<RequestReason>) -> Mutation {
    let mut row = match skipped {
        Some(_) => recorded(SCHEDULE, at_ms, RequestState::Skipped, None),
        None => recorded(SCHEDULE, at_ms, RequestState::Dispatched, outcome),
    };
    row.reason = skipped;
    Mutation::InsertRequest(row)
}

/// The schedule has evaluated through `cursor_ms`.
fn evaluated_through<S: Store>(e: &mut Engine<S>, cursor_ms: i64) {
    let row = row_of(e, SCHEDULE);
    let mut next = row.clone();
    next.cursor = Some(cursor_ms.to_string());
    next.revision += 1;
    insert(
        e,
        vec![Mutation::UpdateAutomation {
            expect_revision: row.revision,
            expect_evaluation: row.evaluation,
            row: next,
        }],
    );
}

fn policy_cursor<S: Store>(e: &mut Engine<S>) -> Cursor {
    Cursor::parse(row_of(e, POLICY).cursor.as_deref()).unwrap()
}

/// The backfills of the flow, by name.
fn backfills<S: Store>(e: &mut Engine<S>) -> Vec<AutomationRow> {
    let mut tx = e.store_mut().begin(Intent::Read).unwrap();
    tx.load_automations(None, 256)
        .unwrap()
        .into_iter()
        .filter(|row| row.kind == AutomationKind::Backfill)
        .collect()
}

fn keys(rows: &[AutomationRequestRow]) -> Vec<String> {
    rows.iter().map(|row| row.key.clone()).collect()
}

/// Run each dispatched, unfinished member of `name`, failing those whose
/// key `fails` names; then wait out a retry, evaluate and dispatch.
fn drive<B: Backend>(h: &Harness<B>, e: &mut E<B>, worker: &str, name: &str, fails: &[String]) {
    for _ in 0..16 {
        let open: Vec<(String, String)> = requests(e, name)
            .into_iter()
            .filter(|row| row.state == RequestState::Dispatched && row.outcome.is_none())
            .filter_map(|row| row.run.map(|run| (row.key, run)))
            .collect();
        for (key, run) in &open {
            run_tasks(e, worker, run, !fails.contains(key));
        }
        pass(h, e);
        if row_of(e, name).state.ended() {
            return;
        }
    }
    panic!("backfill {name} did not complete");
}

fn gaps<B: Backend>(h: &mut Harness<B>) {
    let (mut e, t0, pinned) = start(h, vec![task("a")]);
    let worker = e.register_worker("worker", "host").unwrap();
    let at = |hours: i64| t0 - hours * HOUR;
    // Hourly ticks through t0. Inside the lookback (from t0-6h): a success,
    // a coalesced tick, a failure, skips for the run limit and the
    // operator, another coalesced tick, and t0's success. Before it, two
    // coalesced ticks and a run-limit skip.
    insert(
        &mut e,
        vec![
            Mutation::InsertAutomation(schedule_row(SCHEDULE, t0)),
            tick_row(at(8), None, Some(RequestReason::RunLimit)),
            tick_row(at(6), Some(RunOutcome::Succeeded), None),
            tick_row(at(4), Some(RunOutcome::Failed), None),
            tick_row(at(3), None, Some(RequestReason::RunLimit)),
            tick_row(at(2), None, Some(RequestReason::Operator)),
            tick_row(at(0), Some(RunOutcome::Succeeded), None),
            Mutation::InsertAutomation(policy_row(
                t0,
                &[("lookback", json!(tick::rfc3339(at(6) / 1000)))],
            )),
        ],
    );
    let evaluated = e.evaluate_automations(16).unwrap();
    assert!(
        evaluated
            .automations
            .contains(&(POLICY.to_owned(), EvaluationResult::Requested)),
        "{evaluated:?}"
    );
    // One ordinary backfill from the first to the last gap, started by the
    // policy, missing-only, of the flow's current revision.
    let name = format!("{POLICY}-{}", key(at(5)));
    let started = backfills(&mut e);
    assert_eq!(
        started
            .iter()
            .map(|row| row.name.clone())
            .collect::<Vec<_>>(),
        vec![name.clone()]
    );
    assert_eq!(started[0].pinned_revision.as_deref(), Some(pinned.as_str()));
    let definition = backfill::definition(&started[0].document).unwrap();
    assert_eq!(definition.started_by, format!("policy {POLICY}"));
    assert_eq!(definition.reprocess, Reprocess::Missing);
    let cursor = policy_cursor(&mut e);
    assert_eq!(cursor.through, Some(t0 / 1000));
    assert_eq!(cursor.open.as_deref(), Some(name.as_str()));
    assert_eq!(cursor.started, 1);
    // The campaign runs the gaps; the failed tick is passed over.
    drive(h, &mut e, &worker, &name, &[]);
    let members = requests(&mut e, &name);
    assert_eq!(
        keys(&members),
        vec![key(at(5)), key(at(3)), key(at(2)), key(at(1))]
    );
    assert!(
        members
            .iter()
            .all(|row| row.outcome == Some(RunOutcome::Succeeded))
    );
    assert!(
        e.run_summary(&format!("{name}:{}", key(at(4))))
            .unwrap()
            .is_none(),
        "a failed tick is never run again automatically"
    );
    // Nothing before the lookback ran.
    for hours in [7, 8] {
        assert!(
            e.run_summary(&format!("{name}:{}", key(at(hours))))
                .unwrap()
                .is_none()
        );
    }
    // The campaign ended: the policy considers each tick once.
    pass(h, &mut e);
    assert_eq!(policy_cursor(&mut e).open, None);
    assert_eq!(backfills(&mut e).len(), 1);
    // The schedule evaluates two more ticks, coalescing the first: the
    // next evaluation starts a backfill of that one tick alone.
    insert(
        &mut e,
        vec![tick_row(t0 + 2 * HOUR, Some(RunOutcome::Succeeded), None)],
    );
    evaluated_through(&mut e, t0 + 2 * HOUR);
    h.controls.advance(2 * HOUR);
    e.evaluate_automations(16).unwrap();
    let next = format!("{POLICY}-{}", key(t0 + HOUR));
    assert_eq!(backfills(&mut e).len(), 2);
    drive(h, &mut e, &worker, &next, &[]);
    assert_eq!(keys(&requests(&mut e, &next)), vec![key(t0 + HOUR)]);
    let cursor = policy_cursor(&mut e);
    assert_eq!(
        (cursor.through, cursor.started),
        (Some((t0 + 2 * HOUR) / 1000), 2)
    );
    // A paused schedule pauses its policy: nothing is examined.
    let row = row_of(&mut e, SCHEDULE);
    let mut paused = row.clone();
    paused.state = AutomationState::Paused;
    paused.revision += 1;
    insert(
        &mut e,
        vec![Mutation::UpdateAutomation {
            expect_revision: row.revision,
            expect_evaluation: row.evaluation,
            row: paused,
        }],
    );
    evaluated_through(&mut e, t0 + 4 * HOUR);
    h.controls.advance(2 * HOUR);
    e.evaluate_automations(16).unwrap();
    assert_eq!(policy_cursor(&mut e).through, Some((t0 + 2 * HOUR) / 1000));
    assert_eq!(backfills(&mut e).len(), 2);
}

fn rolling<B: Backend>(h: &mut Harness<B>) {
    let (mut e, t0, _) = start(h, vec![task("a")]);
    let worker = e.register_worker("worker", "host").unwrap();
    let at = |hours: i64| t0 - hours * HOUR;
    // Nothing recorded for a day, then t0 still pending dispatch; a
    // three-hour window, two ticks per evaluation.
    let mut pending = recorded(SCHEDULE, t0, RequestState::Pending, None);
    pending.reason = None;
    insert(
        &mut e,
        vec![
            Mutation::InsertAutomation(schedule_row(SCHEDULE, t0)),
            Mutation::InsertRequest(pending),
            Mutation::InsertAutomation(policy_row(
                t0,
                &[("lookback", json!("3h")), ("max-members", json!(2))],
            )),
        ],
    );
    e.evaluate_automations(16).unwrap();
    let first = format!("{POLICY}-{}", key(at(3)));
    let row = row_of(&mut e, &first);
    let definition = backfill::definition(&row.document).unwrap();
    assert_eq!(definition.max_active, backfill::DEFAULT_MAX_ACTIVE);
    assert_eq!(policy_cursor(&mut e).through, Some(at(2) / 1000));
    drive(h, &mut e, &worker, &first, &[]);
    assert_eq!(
        keys(&requests(&mut e, &first)),
        vec![key(at(3)), key(at(2))]
    );
    // The next evaluation goes on from its cursor and stops before the
    // pending tick: the schedule may still run it.
    pass(h, &mut e);
    let second = format!("{POLICY}-{}", key(at(1)));
    drive(h, &mut e, &worker, &second, &[]);
    assert_eq!(keys(&requests(&mut e, &second)), vec![key(at(1))]);
    pass(h, &mut e);
    assert_eq!(policy_cursor(&mut e).through, Some(at(1) / 1000));
    let explained = {
        let mut tx = e.store_mut().begin(Intent::Read).unwrap();
        tx.load_evaluations(POLICY, None, 64).unwrap()
    };
    assert!(
        explained.iter().any(|row| row
            .explanation
            .contains(&format!("\"outstanding\":\"{}\"", key(t0)))),
        "{explained:?}"
    );
    // The ticks before the window were never offered.
    assert_eq!(backfills(&mut e).len(), 2);
    // Long after, the window has moved past every unexamined tick: the
    // schedule's later coalesced ticks older than three hours are not
    // filled, the recent ones are.
    // The schedule's dispatch ran t0 meanwhile; it finishes now.
    let scheduled = requests(&mut e, SCHEDULE)
        .into_iter()
        .find(|row| row.key == key(t0))
        .unwrap();
    assert_eq!(scheduled.state, RequestState::Dispatched);
    run_tasks(&mut e, &worker, scheduled.run.as_deref().unwrap(), true);
    h.controls.advance(DAY);
    let now = e.now_ms().unwrap();
    evaluated_through(&mut e, now);
    pass(h, &mut e);
    let window = (now + backfill::RETRY_MS - 3 * HOUR).div_euclid(1000);
    let recent = backfills(&mut e)
        .into_iter()
        .find(|row| row.name != first && row.name != second)
        .expect("a third backfill");
    let range = backfill::definition(&recent.document).unwrap();
    let backfill::Pinned::Ticks { from_s, .. } = range.pinned else {
        panic!("a schedule range");
    };
    assert!(from_s >= window, "{from_s} before {window}");
}

fn once<B: Backend>(h: &mut Harness<B>) {
    let (mut e, t0, _) = start(h, vec![task("a")]);
    insert(
        &mut e,
        vec![
            Mutation::InsertAutomation(schedule_row(SCHEDULE, t0)),
            tick_row(t0, Some(RunOutcome::Succeeded), None),
            Mutation::InsertAutomation(policy_row(t0, &[("lookback", json!("1d"))])),
        ],
    );
    // A lost commit stores nothing: no backfill, the cursor unmoved.
    h.controls.fail_next_commit(CommitFault::CommitLost);
    assert_eq!(e.evaluate_automations(16).unwrap(), Evaluated::default());
    assert!(backfills(&mut e).is_empty());
    assert_eq!(policy_cursor(&mut e), Cursor::default());
    // A lost acknowledgement: the backfill and the cursor are stored.
    h.controls
        .fail_next_commit(CommitFault::AcknowledgementLost);
    assert_eq!(e.evaluate_automations(16).unwrap(), Evaluated::default());
    let started = backfills(&mut e);
    assert_eq!(started.len(), 1);
    let name = started[0].name.clone();
    assert_eq!(policy_cursor(&mut e).open.as_deref(), Some(name.as_str()));
    // A replacement process and a second evaluator: the open campaign
    // makes the policy wait, and nothing is started twice.
    drop(e);
    let mut e = h.engine();
    let mut other = h.engine();
    h.controls.advance(fill::RETRY_MS);
    let evaluated = e.evaluate_automations(16).unwrap();
    assert!(
        evaluated
            .automations
            .contains(&(POLICY.to_owned(), EvaluationResult::BacklogFull)),
        "{evaluated:?}"
    );
    h.controls.advance(fill::RETRY_MS);
    other.evaluate_automations(16).unwrap();
    e.evaluate_automations(16).unwrap();
    assert_eq!(
        backfills(&mut e)
            .into_iter()
            .map(|row| row.name)
            .collect::<Vec<_>>(),
        vec![name]
    );
    assert_eq!(policy_cursor(&mut e).started, 1);
}

fn excluded<B: Backend>(h: &mut Harness<B>) {
    let (mut e, t0, _) = start(
        h,
        vec![
            task("a"),
            after("b", TriggerRule::AllSuccess, &["a"]),
            after("c", TriggerRule::AllSuccess, &["b"]),
            task("d"),
        ],
    );
    let worker = e.register_worker("worker", "host").unwrap();
    insert(
        &mut e,
        vec![
            Mutation::InsertAutomation(schedule_row(SCHEDULE, t0)),
            tick_row(t0, Some(RunOutcome::Succeeded), None),
            Mutation::InsertAutomation(policy_row(
                t0,
                &[("lookback", json!("2h")), ("exclude", json!(["b"]))],
            )),
        ],
    );
    e.evaluate_automations(16).unwrap();
    let name = format!("{POLICY}-{}", key(t0 - 2 * HOUR));
    // The first member fails its `a`; the second succeeds.
    let failing = key(t0 - 2 * HOUR);
    drive(h, &mut e, &worker, &name, std::slice::from_ref(&failing));
    let members = requests(&mut e, &name);
    assert_eq!(members.len(), 2);
    let ok = members[1].run.clone().unwrap();
    let context: Json = serde_json::from_str(
        e.run_summary(&ok)
            .unwrap()
            .unwrap()
            .run
            .context
            .as_deref()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(context["exclude"], json!(["b"]));
    let page = e.run_page(&ok, None, 16).unwrap();
    let outcome: Vec<(String, InvocationState, Option<String>)> = page
        .tasks
        .iter()
        .map(|(row, _)| (row.id.task.clone(), row.state, row.failure.clone()))
        .collect();
    let skipped = Some(crate::link::NOT_SELECTED.to_owned());
    assert_eq!(
        outcome,
        vec![
            ("a".into(), InvocationState::Succeeded, None),
            ("b".into(), InvocationState::Skipped, skipped.clone()),
            ("c".into(), InvocationState::Skipped, skipped.clone()),
            ("d".into(), InvocationState::Succeeded, None),
        ]
    );
    assert_eq!(members[1].outcome, Some(RunOutcome::Succeeded));
    assert_eq!(members[0].outcome, Some(RunOutcome::Failed));
    // A repair of the failed member runs `a` again and keeps the
    // excluded tasks skipped.
    let repaired = e.repair_backfill(&name, &failing).unwrap();
    run_tasks(&mut e, &worker, &repaired.run, true);
    let page = e.run_page(&repaired.run, None, 16).unwrap();
    for (row, _) in &page.tasks {
        match row.id.task.as_str() {
            "b" | "c" => {
                assert_eq!(row.state, InvocationState::Skipped);
                assert_eq!(row.failure, skipped);
            }
            _ => assert_eq!(row.state, InvocationState::Succeeded, "{}", row.id.task),
        }
    }
}

fn held<B: Backend>(h: &mut Harness<B>) {
    let writer =
        super::protected::scoped("a", vec![super::protected::asset("wh:orders", None)], false);
    let (mut e, t0, _) = start(h, vec![writer]);
    let lost = e.register_worker("lost", "host").unwrap();
    // A manual run loses its worker: its scope is held.
    let manual = e.submit_flow(FLOW, &request("manual")).unwrap();
    lose(h, &mut e, &lost, &id(&manual, "a"));
    let replacement = e.register_worker("replacement", "host").unwrap();
    let now = e.now_ms().unwrap();
    insert(
        &mut e,
        vec![
            Mutation::InsertAutomation(schedule_row(SCHEDULE, t0)),
            tick_row(t0, Some(RunOutcome::Succeeded), None),
            Mutation::InsertAutomation(policy_row(now, &[("lookback", json!("2h"))])),
        ],
    );
    e.evaluate_automations(16).unwrap();
    pass(h, &mut e);
    let name = format!("{POLICY}-{}", key(t0 - HOUR));
    let member = requests(&mut e, &name);
    assert_eq!(keys(&member), vec![key(t0 - HOUR)]);
    let run = e
        .run_summary(member[0].run.as_deref().unwrap())
        .unwrap()
        .unwrap()
        .run;
    let blocked = InvocationId {
        run: run.run,
        revision: run.revision,
        task: "a".into(),
    };
    assert!(claim(&mut e, &replacement, &blocked).is_none());
    assert!(matches!(
        verdict(&mut e, &blocked, &replacement),
        Verdict::Wait(Wait::ScopeReserved { held: true, .. })
    ));
    // Only a resolution releases it.
    let held = id(&manual, "a");
    e.resolve(&super::protected::resolution(&held, 1, Resolve::Abandon))
        .unwrap();
    e.resolve(&super::protected::resolution(
        &held,
        1,
        Resolve::ReleaseExclusion,
    ))
    .unwrap();
    drain(&mut e);
    let admission = admit(&mut e, &replacement, &blocked);
    e.complete(&succeed(&admission, "member-1")).unwrap();
}

fn planned<B: Backend>(h: &mut Harness<B>) {
    use super::project_schedules::{NOW, desired, schedule, value};
    use crate::project::DesiredAutomation;
    h.controls.freeze_clock(NOW);
    let mut e = h.engine();
    let policy = |extra: Vec<(&str, Json)>| {
        let mut values = vec![
            value("flow", json!("orders")),
            value("policy", json!(fill::POLICY)),
            value("schedule", json!("hourly")),
            value("lookback", json!("1d")),
        ];
        for (path, v) in extra {
            values.retain(|existing| existing.path != path);
            values.push(value(path, v));
        }
        DesiredAutomation {
            kind: AutomationKind::Condition,
            name: "hourly.fill".into(),
            flow: "orders".into(),
            values,
            calendar: schedule("x", "orders", "UTC", vec![]).calendar,
        }
    };
    let want = |automations: Vec<DesiredAutomation>| {
        let mut want = desired("sales", &["orders"], automations);
        want.flows[0].plan = plan_of(vec![task("a"), after("b", TriggerRule::AllSuccess, &["a"])]);
        want
    };
    let hourly = || {
        schedule(
            "hourly",
            "orders",
            "UTC",
            vec![value("cron", json!("0 * * * *"))],
        )
    };
    for (extra, why) in [
        (vec![("lookback", json!("soon"))], "lookback"),
        (vec![("lookback", json!("forever"))], "lookback"),
        (vec![("schedule", json!("daily"))], "schedule"),
        (vec![("exclude", json!(["zzz"]))], "zzz"),
        (vec![("exclude", json!(["a"]))], "exclude"),
        (vec![("max-members", json!(0))], "max-members"),
        (vec![("order", json!("random"))], "order"),
    ] {
        let refused = e.plan_project(&want(vec![hourly(), policy(extra)]));
        let Err(Error::Invalid(found)) = &refused else {
            panic!("expected a refusal for {why}, got {refused:?}");
        };
        assert_eq!(found[0].code, BACKFILL_POLICY_INVALID, "{why}");
        assert!(
            found[0].message.contains(why),
            "{why}: {}",
            found[0].message
        );
    }
    let mut misnamed = policy(vec![]);
    misnamed.name = "hourly.auto".into();
    assert_eq!(
        code(e.plan_project(&want(vec![hourly(), misnamed]))),
        BACKFILL_POLICY_INVALID
    );
    // Applied, it is a project condition evaluated like any automation.
    let planned = e
        .plan_project(&want(vec![
            hourly(),
            policy(vec![("exclude", json!(["b"]))]),
        ]))
        .unwrap();
    e.apply_project(&planned.document, None, None).unwrap();
    let row = row_of(&mut e, "hourly.fill");
    assert_eq!(row.kind, AutomationKind::Condition);
    assert_eq!(row.managed_by, "project:sales");
    assert!(fill::is_policy(&row));
    let definition = fill::definition(&row.document).unwrap();
    assert_eq!(definition.exclude, vec!["b".to_owned()]);
    assert_eq!(definition.lookback, fill::Lookback::Within(DAY));
    // Removed from the project, it is retired.
    let planned = e.plan_project(&want(vec![hourly()])).unwrap();
    e.apply_project(&planned.document, None, None).unwrap();
    assert_eq!(
        row_of(&mut e, "hourly.fill").state,
        AutomationState::Retired
    );
}
