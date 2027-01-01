//! Schedule ticks and dispatch on every backend: a tick becomes
//! exactly one run across evaluators and dispatchers, survives a crash or
//! a lost commit at every point of the failure table (R32-P10, R32-P11,
//! the schedule half of R32-E), and `catchup`, `start-deadline`,
//! `max-backlog`, the civil gap and fold rules and the dispatch refusals
//! behave as the project configuration's schedules say (R32-S16 at
//! engine level). Schedule rows are
//! written through the store, as project apply writes them.

use super::runs::{FLOW, apply};
use super::*;
use crate::automation::request_run;
use crate::eligibility::PolicySpec;
use crate::project::{Desired, OnMissing, canonical};
use flow_core::tick;
use serde_json::{Value as Json, json};

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "a_due_tick_becomes_exactly_one_run_across_two_evaluators_and_dispatchers",
            one_run,
        ),
        (
            "a_tick_committed_before_dispatch_stops_is_dispatched_by_a_later_pass",
            committed_before_dispatch,
        ),
        (
            "a_run_created_before_its_request_is_marked_is_found_by_its_stable_id",
            created_before_mark,
        ),
        (
            "catchup_latest_runs_the_latest_missed_tick_once_and_coalesces_the_rest",
            catchup_latest,
        ),
        (
            "catchup_all_pages_missed_ticks_oldest_first_within_max_backlog",
            catchup_all,
        ),
        (
            "catchup_none_and_start_deadline_run_no_missed_tick",
            catchup_none_and_deadline,
        ),
        (
            "a_daily_schedule_fires_once_per_civil_day_across_a_gap_and_a_fold",
            civil_gap_and_fold,
        ),
        (
            "dispatch_skips_a_live_tick_at_the_run_limit_and_keeps_a_catch_up_tick",
            run_limit,
        ),
        (
            "dispatch_refusals_and_a_retired_target_skip_ticks_without_runs",
            refusals,
        ),
        (
            "a_pass_with_nothing_due_writes_nothing_and_a_clock_moved_back_recomputes_nothing",
            nothing_due,
        ),
        (
            "a_schedule_applied_from_the_project_is_evaluated_from_its_pinned_calendar",
            applied,
        ),
    ]
}

const HOUR: i64 = 3_600_000;
const DAY: i64 = 24 * HOUR;

fn document(values: &[(&str, Json)]) -> String {
    let mut values: Vec<_> = values.iter().collect();
    values.sort_by_key(|(path, _)| *path);
    canonical(&Json::Array(
        values
            .into_iter()
            .map(|(path, value)| {
                json!({"path": path, "value": value, "origin": "explicit", "source": "rflow_project.yml:1"})
            })
            .collect(),
    ))
}

fn hourly(extra: &[(&'static str, Json)]) -> Vec<(&'static str, Json)> {
    let mut values = vec![("flow", json!(FLOW)), ("every", json!("1h"))];
    values.extend(extra.iter().cloned());
    values
}

/// A schedule as project apply writes it: due at once, evaluated through
/// `cursor_ms`.
fn schedule(name: &str, values: &[(&str, Json)], cursor_ms: i64) -> AutomationRow {
    let document = document(values);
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

fn key(at_ms: i64) -> String {
    tick::key(at_ms / 1000)
}

fn keys(rows: &[AutomationRequestRow]) -> Vec<(String, RequestState)> {
    rows.iter()
        .map(|row| (row.key.clone(), row.state))
        .collect()
}

/// A registered one-task flow and a frozen clock at an hour boundary at
/// least a day ahead: the start of every case's tick arithmetic.
fn start<B: Backend>(h: &mut Harness<B>, limit: Option<(i64, &str)>) -> (E<B>, i64) {
    let mut e = h.engine();
    apply(&mut e, &plan_of(vec![task("a")]), limit);
    let now = e.now_ms().unwrap();
    let t0 = (now / DAY + 2) * DAY;
    h.controls.freeze_clock(t0);
    (e, t0)
}

fn evaluate<S: Store>(e: &mut Engine<S>) -> Evaluated {
    e.evaluate_automations(16).unwrap()
}

fn dispatch<S: Store>(e: &mut Engine<S>) -> Dispatched {
    e.dispatch_requests(16).unwrap()
}

/// Run the one task of `run` to success.
fn finish_run<S: Store>(e: &mut Engine<S>, worker: &str, run: &str) {
    let revision = e.run_summary(run).unwrap().unwrap().run.revision;
    let id = InvocationId {
        run: run.into(),
        revision,
        task: "a".into(),
    };
    let admission = admit(e, worker, &id);
    e.complete(&succeed(&admission, &format!("{run}-a")))
        .unwrap();
    drain(e);
}

fn one_run<B: Backend>(h: &mut Harness<B>) {
    let (mut e, t0) = start(h, None);
    insert(&mut e, schedule("hourly", &hourly(&[]), t0 - 1));
    h.controls.advance(HOUR / 2);
    let mut other = h.engine();
    let first = evaluate(&mut e);
    assert_eq!(
        first.automations,
        vec![("hourly".to_owned(), EvaluationResult::Requested)]
    );
    assert_eq!(first.requested, 1);
    // The second node finds the cursor advanced and writes nothing.
    assert_eq!(evaluate(&mut other), Evaluated::default());
    let row = row_of(&mut e, "hourly");
    assert_eq!(row.cursor, Some((t0 + HOUR / 2).to_string()));
    assert_eq!((row.revision, row.evaluation), (1, 1));
    assert_eq!(row.due_at_ms, Some(t0 + HOUR), "due at the next tick");
    let pending = requests(&mut e, "hourly");
    assert_eq!(keys(&pending), vec![(key(t0), RequestState::Pending)]);
    let context: Json = serde_json::from_str(&pending[0].context).unwrap();
    assert_eq!(context["automation"], "hourly");
    assert_eq!(context["kind"], "schedule");
    assert_eq!(context["scheduled_at"], tick::rfc3339(t0 / 1000));
    assert_eq!(
        context["interval"]["start"],
        tick::rfc3339((t0 - HOUR) / 1000)
    );
    assert_eq!(
        pending[0].payload_digest,
        crate::context_digest(&pending[0].context)
    );
    // Dispatch: one run named by automation and key; a second dispatcher
    // finds nothing pending.
    let done = dispatch(&mut e);
    assert_eq!((done.dispatched, done.replayed), (1, 0));
    assert_eq!(dispatch(&mut other), Dispatched::default());
    let run = format!("hourly:{}", key(t0));
    let marked = &requests(&mut e, "hourly")[0];
    assert_eq!(marked.state, RequestState::Dispatched);
    assert_eq!(marked.run.as_deref(), Some(run.as_str()));
    let summary = e.run_summary(&run).unwrap().unwrap();
    assert_eq!(summary.run.flow.as_deref(), Some(FLOW));
    assert_eq!(summary.run.parameters, marked.payload_digest);
    // The run carries the tick's context (its run.context).
    assert_eq!(
        summary.run.context.as_deref(),
        Some(marked.context.as_str())
    );
    assert_eq!(
        marked.revision.as_deref(),
        Some(summary.run.revision.as_str())
    );
    // Its outcome is recorded when the schedule is next evaluated.
    let worker = e.register_worker("worker", "host").unwrap();
    finish_run(&mut e, &worker, &run);
    h.controls.advance(HOUR);
    assert_eq!(evaluate(&mut e).requested, 1);
    let first = &requests(&mut e, "hourly")[0];
    assert_eq!(first.outcome, Some(RunOutcome::Succeeded));
    assert!(first.finished_at_ms.is_some());
    assert_eq!(e.runs(None, 256).unwrap().len(), 1, "one run per tick");
}

fn committed_before_dispatch<B: Backend>(h: &mut Harness<B>) {
    let (mut e, t0) = start(h, None);
    insert(&mut e, schedule("hourly", &hourly(&[]), t0 - 1));
    h.controls.advance(HOUR / 2);
    // A lost commit: nothing is stored, and the next pass computes the
    // same tick from the same cursor.
    h.controls.fail_next_commit(CommitFault::CommitLost);
    assert_eq!(evaluate(&mut e), Evaluated::default());
    assert!(requests(&mut e, "hourly").is_empty());
    assert_eq!(row_of(&mut e, "hourly").revision, 0);
    assert_eq!(evaluate(&mut e).requested, 1);
    // A lost acknowledgement: all of it is stored; the cursor says so.
    h.controls.advance(HOUR);
    h.controls
        .fail_next_commit(CommitFault::AcknowledgementLost);
    assert_eq!(evaluate(&mut e), Evaluated::default());
    assert_eq!(evaluate(&mut e), Evaluated::default());
    assert_eq!(
        keys(&requests(&mut e, "hourly")),
        vec![
            (key(t0), RequestState::Pending),
            (key(t0 + HOUR), RequestState::Pending)
        ]
    );
    // The evaluator stops before dispatch (P10): the requests stay
    // reachable, and another node dispatches them.
    drop(e);
    let mut other = h.engine();
    assert!(other.automation_work().unwrap().due());
    assert_eq!(dispatch(&mut other).dispatched, 2);
    for at in [t0, t0 + HOUR] {
        let run = format!("hourly:{}", key(at));
        assert!(other.run_summary(&run).unwrap().unwrap().run.sealed);
    }
}

fn created_before_mark<B: Backend>(h: &mut Harness<B>) {
    let (mut e, t0) = start(h, None);
    insert(&mut e, schedule("hourly", &hourly(&[]), t0 - 1));
    h.controls.advance(HOUR / 2);
    evaluate(&mut e);
    // The run is created and sealed, then the dispatcher dies before the
    // request is marked (P11): the stable id finds the same run.
    let request = requests(&mut e, "hourly").remove(0);
    let created = e.submit_flow(FLOW, &request_run(&request)).unwrap();
    assert!(!created.replayed);
    let done = dispatch(&mut e);
    assert_eq!((done.dispatched, done.replayed), (0, 1));
    let marked = requests(&mut e, "hourly").remove(0);
    assert_eq!(marked.run, Some(created.run.clone()));

    // The run's commit is lost: the next dispatch creates it.
    h.controls.advance(HOUR);
    evaluate(&mut e);
    h.controls.fail_next_commit(CommitFault::CommitLost);
    assert_eq!(dispatch(&mut e).deferred, 1);
    let second = format!("hourly:{}", key(t0 + HOUR));
    assert!(e.run_summary(&second).unwrap().is_none());
    assert_eq!(dispatch(&mut e).dispatched, 1);

    // The run's acknowledgement is lost: the next dispatch replays it.
    h.controls.advance(HOUR);
    evaluate(&mut e);
    h.controls
        .fail_next_commit(CommitFault::AcknowledgementLost);
    assert_eq!(dispatch(&mut e).deferred, 1);
    assert_eq!(dispatch(&mut e).replayed, 1);

    // The mark's commit is lost, then its acknowledgement: the request
    // ends dispatched once, to the same run.
    for fault in [CommitFault::CommitLost, CommitFault::AcknowledgementLost] {
        h.controls.advance(HOUR);
        evaluate(&mut e);
        let request = requests(&mut e, "hourly").pop().unwrap();
        e.submit_flow(FLOW, &request_run(&request)).unwrap();
        h.controls.fail_next_commit(fault);
        assert_eq!(dispatch(&mut e).deferred, 1);
        dispatch(&mut e);
        let marked = requests(&mut e, "hourly").pop().unwrap();
        assert_eq!(marked.state, RequestState::Dispatched);
        assert_eq!(marked.run, request_run(&request).run);
    }
    assert_eq!(e.runs(None, 256).unwrap().len(), 5, "one run per tick");
    assert!(
        requests(&mut e, "hourly")
            .iter()
            .all(|row| row.state == RequestState::Dispatched)
    );
}

fn catchup_latest<B: Backend>(h: &mut Harness<B>) {
    let (mut e, t0) = start(h, None);
    insert(&mut e, schedule("hourly", &hourly(&[]), t0 - 1));
    // Downtime: five ticks are due, t0 to t0 + 4h.
    h.controls.advance(4 * HOUR + HOUR / 2);
    assert_eq!(evaluate(&mut e).requested, 1);
    assert_eq!(
        keys(&requests(&mut e, "hourly")),
        vec![(key(t0 + 4 * HOUR), RequestState::Pending)]
    );
    let evaluation = evaluations(&mut e, "hourly").remove(0);
    assert_eq!(evaluation.result, EvaluationResult::Requested);
    assert_eq!(evaluation.requests, 1);
    assert_eq!(
        explanation(&evaluation)["coalesced"],
        json!({"from": tick::rfc3339(t0 / 1000), "to": tick::rfc3339((t0 + 3 * HOUR) / 1000)})
    );
    let context: Json = serde_json::from_str(&requests(&mut e, "hourly")[0].context).unwrap();
    assert_eq!(
        context["interval"]["start"],
        tick::rfc3339((t0 + 3 * HOUR) / 1000)
    );
    // Nothing more until the next tick, then exactly it.
    assert_eq!(evaluate(&mut e), Evaluated::default());
    h.controls.advance(HOUR);
    assert_eq!(evaluate(&mut e).requested, 1);
    assert_eq!(requests(&mut e, "hourly").len(), 2);
    assert_eq!(evaluations(&mut e, "hourly").len(), 2);
    // A tick skipped ahead of its time (an operator's `skip`) keeps its row
    // and runs nothing.
    let at = t0 + 6 * HOUR;
    let now = e.now_ms().unwrap();
    let mut tx = e.store_mut().begin(Intent::Write).unwrap();
    tx.apply(vec![Mutation::InsertRequest(AutomationRequestRow {
        automation: "hourly".into(),
        key: key(at),
        flow: FLOW.into(),
        context: "{}".into(),
        payload_digest: crate::context_digest("{}"),
        evaluation: 2,
        member: None,
        created_at_ms: now,
        state: RequestState::Skipped,
        reason: Some(RequestReason::Operator),
        not_before_ms: now,
        run: None,
        revision: None,
        dispatched_at_ms: None,
        outcome: None,
        finished_at_ms: None,
    })])
    .unwrap();
    assert_eq!(tx.commit().unwrap(), CommitOutcome::Committed);
    h.controls.advance(HOUR);
    assert_eq!(evaluate(&mut e).requested, 0);
    let rows = requests(&mut e, "hourly");
    assert_eq!(rows.len(), 3);
    assert_eq!(
        (rows[2].key.as_str(), rows[2].reason),
        (key(at).as_str(), Some(RequestReason::Operator))
    );
    let last = evaluations(&mut e, "hourly").pop().unwrap();
    assert_eq!(explanation(&last)["recorded"], json!([key(at)]));
    assert_eq!(
        row_of(&mut e, "hourly").cursor,
        Some(e.now_ms().unwrap().to_string())
    );
}

fn catchup_all<B: Backend>(h: &mut Harness<B>) {
    let (mut e, t0) = start(h, None);
    let values = hourly(&[
        ("catchup.mode", json!("all")),
        ("catchup.batch", json!(2)),
        ("max-backlog", json!(3)),
    ]);
    insert(&mut e, schedule("hourly", &values, t0 - 1));
    h.controls.advance(4 * HOUR + HOUR / 2);
    let tick_key = |n: i64| key(t0 + n * HOUR);
    // A batch of two, due again at once.
    assert_eq!(evaluate(&mut e).requested, 2);
    let row = row_of(&mut e, "hourly");
    assert_eq!(row.cursor, Some((t0 + HOUR).to_string()));
    assert_eq!(row.due_at_ms, Some(t0 + 4 * HOUR + HOUR / 2));
    // One more fills the backlog of three; the cursor holds there.
    assert_eq!(evaluate(&mut e).requested, 1);
    assert_eq!(
        row_of(&mut e, "hourly").cursor,
        Some((t0 + 2 * HOUR).to_string())
    );
    h.controls
        .advance(crate::automation::schedule::BACKLOG_RETRY_MS);
    let full = evaluate(&mut e);
    assert_eq!(
        full.automations,
        vec![("hourly".to_owned(), EvaluationResult::BacklogFull)]
    );
    assert_eq!(
        evaluations(&mut e, "hourly").len(),
        2,
        "a full backlog decides nothing"
    );
    // Oldest first, each interval starting at the tick before it.
    let pending = requests(&mut e, "hourly");
    assert_eq!(
        keys(&pending),
        (0..3)
            .map(|n| (tick_key(n), RequestState::Pending))
            .collect::<Vec<_>>()
    );
    let context: Json = serde_json::from_str(&pending[2].context).unwrap();
    assert_eq!(
        context["interval"]["start"],
        tick::rfc3339((t0 + HOUR) / 1000)
    );
    // A run that finishes frees room for the next tick, nothing dropped.
    assert_eq!(dispatch(&mut e).dispatched, 3);
    let worker = e.register_worker("worker", "host").unwrap();
    finish_run(&mut e, &worker, &format!("hourly:{}", tick_key(0)));
    h.controls
        .advance(crate::automation::schedule::BACKLOG_RETRY_MS);
    assert_eq!(evaluate(&mut e).requested, 1);
    let rows = requests(&mut e, "hourly");
    assert_eq!(rows[0].outcome, Some(RunOutcome::Succeeded));
    assert_eq!(rows.last().unwrap().key, tick_key(3));
    // The last tick follows once another run finishes.
    dispatch(&mut e);
    finish_run(&mut e, &worker, &format!("hourly:{}", tick_key(1)));
    h.controls
        .advance(crate::automation::schedule::BACKLOG_RETRY_MS);
    assert_eq!(evaluate(&mut e).requested, 1);
    assert_eq!(requests(&mut e, "hourly").len(), 5);
}

fn catchup_none_and_deadline<B: Backend>(h: &mut Harness<B>) {
    let (mut e, t0) = start(h, None);
    insert(
        &mut e,
        schedule("none", &hourly(&[("catchup.mode", json!("none"))]), t0 - 1),
    );
    insert(
        &mut e,
        schedule("late", &hourly(&[("start-deadline", json!("10m"))]), t0 - 1),
    );
    let values = hourly(&[
        ("catchup.mode", json!("all")),
        ("start-deadline", json!("90m")),
    ]);
    insert(&mut e, schedule("window", &values, t0 - 1));
    h.controls.advance(4 * HOUR + HOUR / 2);
    evaluate(&mut e);
    // `none`: five ticks were missed; none runs.
    assert!(requests(&mut e, "none").is_empty());
    let missed = evaluations(&mut e, "none").remove(0);
    assert_eq!(missed.result, EvaluationResult::Advanced);
    assert_eq!(
        explanation(&missed)["missed"],
        json!({"from": tick::rfc3339(t0 / 1000), "to": tick::rfc3339((t0 + 4 * HOUR) / 1000)})
    );
    // `latest` past its start deadline: recorded, not run.
    let late = requests(&mut e, "late");
    assert_eq!(
        keys(&late),
        vec![(key(t0 + 4 * HOUR), RequestState::Skipped)]
    );
    assert_eq!(late[0].reason, Some(RequestReason::MissedDeadline));
    // `all` with a 90 minute deadline: only the ticks within it run; the
    // earlier ones are one range, not rows.
    assert_eq!(
        keys(&requests(&mut e, "window")),
        vec![
            (key(t0 + 3 * HOUR), RequestState::Pending),
            (key(t0 + 4 * HOUR), RequestState::Pending)
        ]
    );
    let window = evaluations(&mut e, "window").remove(0);
    assert_eq!(
        explanation(&window)["missed_deadline"],
        json!({"from": tick::rfc3339(t0 / 1000), "to": tick::rfc3339((t0 + 2 * HOUR) / 1000)})
    );
    // The next tick, evaluated in time, runs under `none` too.
    h.controls.advance(HOUR / 2 + 1000);
    evaluate(&mut e);
    assert_eq!(
        keys(&requests(&mut e, "none")),
        vec![(key(t0 + 5 * HOUR), RequestState::Pending)]
    );
    assert_eq!(dispatch(&mut e).skipped, 0);
}

fn civil_gap_and_fold<B: Backend>(h: &mut Harness<B>) {
    let (mut e, t0) = start(h, None);
    // A zone at +1h that springs to +2h at day 1 01:00Z and falls back to
    // +1h at day 2 01:00Z: 02:00 does not exist on day 1 and occurs twice
    // on day 2.
    let s = |ms: i64| ms / 1000;
    let gap = t0 + DAY + HOUR;
    let fold = t0 + 2 * DAY + HOUR;
    let calendar = json!({
        "zone": "Test/Shift",
        "start_utc": s(t0 - 10 * DAY),
        "end_utc": s(t0 + 30 * DAY),
        "intervals": [
            [s(t0 - 10 * DAY), s(gap), 3600],
            [s(gap), s(fold), 7200],
            [s(fold), s(t0 + 30 * DAY), 3600],
        ],
    });
    let values = [
        ("flow", json!(FLOW)),
        ("cron", json!("0 2 * * *")),
        ("timezone", json!("Test/Shift")),
        ("calendar", calendar),
        ("catchup.mode", json!("all")),
    ];
    insert(&mut e, schedule("daily", &values, t0 - 1));
    // Downtime across both changes.
    h.controls.advance(3 * DAY + 2 * HOUR);
    assert_eq!(evaluate(&mut e).requested, 4);
    let rows = requests(&mut e, "daily");
    let expect = [
        (t0 + HOUR, "exact", 3600),
        (gap, "civil_gap", 7200),
        (t0 + 2 * DAY, "civil_fold", 7200),
        (t0 + 3 * DAY + HOUR, "exact", 3600),
    ];
    assert_eq!(rows.len(), expect.len());
    for (row, (at, rule, offset)) in rows.iter().zip(expect) {
        assert_eq!(row.key, key(at));
        let context: Json = serde_json::from_str(&row.context).unwrap();
        assert_eq!(context["civil"]["rule"], rule, "{}", row.key);
        assert_eq!(context["civil"]["offset_s"], offset);
    }
    let evaluation = evaluations(&mut e, "daily").remove(0);
    assert_eq!(
        explanation(&evaluation)["civil"],
        json!([
            {"key": key(gap), "rule": "civil_gap"},
            {"key": key(t0 + 2 * DAY), "rule": "civil_fold"},
        ])
    );
    // A calendar that ends is a failure, not a guess, and is recorded once.
    let short = [
        ("flow", json!(FLOW)),
        ("cron", json!("0 2 * * *")),
        ("timezone", json!("Test/Shift")),
        (
            "calendar",
            json!({"zone": "Test/Shift", "start_utc": s(t0), "end_utc": s(t0 + DAY),
                   "intervals": [[s(t0), s(t0 + DAY), 3600]]}),
        ),
    ];
    insert(&mut e, schedule("short", &short, t0 + 2 * DAY));
    evaluate(&mut e);
    let row = row_of(&mut e, "short");
    assert_eq!(row.last_result, Some(EvaluationResult::Failed));
    assert_eq!(
        row.cursor,
        Some((t0 + 2 * DAY).to_string()),
        "the cursor holds"
    );
    h.controls
        .advance(crate::automation::schedule::FAILURE_RETRY_MS);
    evaluate(&mut e);
    assert_eq!(evaluations(&mut e, "short").len(), 1);
}

fn run_limit<B: Backend>(h: &mut Harness<B>) {
    let (mut e, t0) = start(h, Some((1, "skip")));
    let manual = e.submit_flow(FLOW, &request("manual")).unwrap();
    insert(&mut e, schedule("live", &hourly(&[]), t0 - 1));
    let all = hourly(&[("catchup.mode", json!("all"))]);
    insert(&mut e, schedule("catch", &all, t0 - 1));
    h.controls.advance(HOUR / 2);
    assert_eq!(evaluate(&mut e).requested, 2);
    let now = e.now_ms().unwrap();
    let done = dispatch(&mut e);
    assert_eq!((done.dispatched, done.skipped, done.deferred), (0, 1, 1));
    let live = requests(&mut e, "live").remove(0);
    assert_eq!(
        (live.state, live.reason),
        (RequestState::Skipped, Some(RequestReason::RunLimit))
    );
    let kept = requests(&mut e, "catch").remove(0);
    assert_eq!(kept.state, RequestState::Pending);
    assert_eq!(
        kept.not_before_ms,
        now + crate::automation::DISPATCH_RETRY_MS
    );
    // Passed over until its time, then dispatched once the limit frees.
    assert_eq!(dispatch(&mut e), Dispatched::default());
    let worker = e.register_worker("worker", "host").unwrap();
    finish_run(&mut e, &worker, &manual.run);
    h.controls.advance(crate::automation::DISPATCH_RETRY_MS);
    assert_eq!(dispatch(&mut e).dispatched, 1);
    assert_eq!(requests(&mut e, "catch")[0].state, RequestState::Dispatched);
}

fn refusals<B: Backend>(h: &mut Harness<B>) {
    let (mut e, t0) = start(h, None);
    insert(&mut e, schedule("dup", &hourly(&[]), t0 - 1));
    insert(&mut e, schedule("gone", &hourly(&[]), t0 - 1));
    h.controls.advance(HOUR / 2);
    evaluate(&mut e);
    // A run of that id with other content exists.
    e.submit_flow(FLOW, &request(&format!("dup:{}", key(t0))))
        .unwrap();
    // The target flow is retired before dispatch.
    let desired = Desired {
        project: "sales".into(),
        target: "prod".into(),
        namespace: "deployment".into(),
        flows: Vec::new(),
        policy: PolicySpec::parse(b"{}").unwrap(),
        policy_values: Vec::new(),
        resources: Vec::new(),
        warnings: Vec::new(),
        on_missing: OnMissing::Retire,
        take_ownership: false,
        automations: Vec::new(),
        automation_on_missing: OnMissing::Warn,
        partitions: Default::default(),
    };
    let planned = e.plan_project(&desired).unwrap();
    e.apply_project(&planned.document, None, None).unwrap();
    let done = dispatch(&mut e);
    assert_eq!((done.dispatched, done.skipped), (0, 2));
    let reason = |e: &mut E<B>, name: &str| requests(e, name)[0].reason;
    assert_eq!(reason(&mut e, "dup"), Some(RequestReason::RunConflict));
    assert_eq!(reason(&mut e, "gone"), Some(RequestReason::FlowRetired));
    // A retired target passes its ticks over: recorded once, the cursor
    // moving with the clock so a reactivation does not catch up.
    h.controls.advance(HOUR);
    evaluate(&mut e);
    let row = row_of(&mut e, "gone");
    assert_eq!(row.last_result, Some(EvaluationResult::TargetRetired));
    assert_eq!(row.cursor, Some(e.now_ms().unwrap().to_string()));
    assert_eq!(requests(&mut e, "gone").len(), 1);
    h.controls
        .advance(crate::automation::schedule::TARGET_RETRY_MS);
    evaluate(&mut e);
    assert_eq!(
        evaluations(&mut e, "gone").len(),
        2,
        "one per change of result"
    );
    assert_eq!(
        row_of(&mut e, "gone").cursor,
        Some(e.now_ms().unwrap().to_string())
    );
}

fn nothing_due<B: Backend>(h: &mut Harness<B>) {
    let (mut e, t0) = start(h, None);
    // No automation at all.
    let pass = e.automation_pass(16).unwrap();
    assert!(!pass.ran && pass.next_ms.is_none());
    // A schedule due later: the probe says when, and a pass writes nothing.
    let mut later = schedule("later", &hourly(&[]), t0);
    later.due_at_ms = Some(t0 + HOUR);
    insert(&mut e, later.clone());
    let pass = e.automation_pass(16).unwrap();
    assert!(!pass.ran);
    assert_eq!(pass.next_ms, Some(t0 + HOUR));
    assert_eq!(row_of(&mut e, "later"), later);
    // A cursor ahead of the clock (the host clock moved back): nothing is
    // due and no tick is recomputed; only the due time moves.
    let ahead = schedule("ahead", &hourly(&[]), t0 + 3 * HOUR);
    let mut ahead = ahead;
    ahead.due_at_ms = Some(t0);
    insert(&mut e, ahead);
    let pass = e.automation_pass(16).unwrap();
    assert!(pass.ran);
    assert_eq!(pass.evaluated, Evaluated::default());
    let row = row_of(&mut e, "ahead");
    assert_eq!((row.revision, row.evaluation), (0, 0));
    assert_eq!(row.due_at_ms, Some(t0 + 4 * HOUR));
    assert!(requests(&mut e, "ahead").is_empty());
    assert!(evaluations(&mut e, "ahead").is_empty());
    assert_eq!(e.automation_pass(16).unwrap().next_ms, Some(t0 + HOUR));
}

const NEW_YORK: &[u8] =
    include_bytes!("../../../../tests/fixtures/calendar/monthly/America_New_York.tzif");

/// The row project apply writes is the row the evaluator reads: a
/// daily `cron` in America/New_York over the pinned TZif calendar fires at
/// 02:00 local time each day.
fn applied<B: Backend>(h: &mut Harness<B>) {
    use crate::project::{CalendarSource, DesiredAutomation, DesiredFlow, Value};
    let mut e = h.engine();
    let now = e.now_ms().unwrap();
    let t0 = (now / DAY + 2) * DAY;
    h.controls.freeze_clock(t0);
    let value = |path: &str, value: Json| Value {
        path: path.into(),
        value,
        origin: "explicit".into(),
        source: "rflow_project.yml:1".into(),
    };
    let year = |ms: i64| tick::civil_from_days(ms.div_euclid(DAY)).0;
    let horizon_start = tick::days_from_civil(year(t0) - year(t0).rem_euclid(5), 1, 1) * 86_400;
    let desired = Desired {
        project: "sales".into(),
        target: "prod".into(),
        namespace: "deployment".into(),
        flows: vec![DesiredFlow {
            name: FLOW.into(),
            plan: plan_of(vec![task("a")]),
            values: vec![value("file", json!("flows/etl/orders.py"))],
        }],
        policy: PolicySpec::parse(b"{}").unwrap(),
        policy_values: Vec::new(),
        resources: Vec::new(),
        warnings: Vec::new(),
        on_missing: OnMissing::Warn,
        take_ownership: false,
        automations: vec![DesiredAutomation {
            kind: AutomationKind::Schedule,
            name: "nightly".into(),
            flow: FLOW.into(),
            values: vec![
                value("flow", json!(FLOW)),
                value("cron", json!("0 2 * * *")),
                value("timezone", json!("America/New_York")),
                value("catchup.mode", json!("all")),
                value("max-backlog", json!(16)),
            ],
            calendar: CalendarSource {
                zone: "America/New_York".into(),
                tzif: Some(NEW_YORK.to_vec()),
                start_utc: horizon_start,
                end_utc: horizon_start + 15 * 366 * 86_400,
            },
        }],
        automation_on_missing: OnMissing::Retire,
        partitions: Default::default(),
    };
    let planned = e.plan_project(&desired).unwrap();
    e.apply_project(&planned.document, None, None).unwrap();
    assert_eq!(row_of(&mut e, "nightly").cursor, Some(t0.to_string()));
    h.controls.advance(3 * DAY);
    assert_eq!(evaluate(&mut e).requested, 3);
    for row in requests(&mut e, "nightly") {
        let context: Json = serde_json::from_str(&row.context).unwrap();
        let civil = &context["civil"];
        assert!(
            civil["local"].as_str().unwrap().ends_with("T02:00:00") || civil["rule"] == "civil_gap",
            "{civil}"
        );
        let offset = civil["offset_s"].as_i64().unwrap();
        assert!(offset == -18_000 || offset == -14_400, "{civil}");
    }
    assert_eq!(dispatch(&mut e).dispatched, 3);
}
