//! Backfills on every backend: a campaign pins its flow revision
//! and membership, admits members lazily within `max-active` and `batch`,
//! resumes after a kill or a lost commit without regenerating its
//! membership (the backfill half of R32-E), follows the reprocess rule,
//! `order` and `on-failure` inside one campaign with a repair that reopens
//! only the failed member (R32-W21 and R32-W24 inside one campaign), stops
//! on pause and cancel keeping what it admitted, and its runs meet a held
//! scope like any run (R32-W15).

use super::runs::{FLOW, apply};
use super::*;
use crate::automation::admit::{OnFailure, Order};
use crate::automation::backfill::{
    self, BACKFILL_CONFLICT, BACKFILL_ENDED, BACKFILL_INVALID, BACKFILL_NOT_REPAIRABLE,
    BACKFILL_SCHEDULE_NOT_FOUND, BACKFILL_UNSEALED, BackfillSpec, Cursor, MEMBER_PAGE, Membership,
    Reprocess, StartedBy,
};
use crate::eligibility::PolicySpec;
use crate::project::{Desired, OnMissing, canonical};
use flow_core::tick;
use serde_json::{Value as Json, json};

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "a_backfill_pins_its_revision_and_admits_a_range_lazily_within_max_active_and_batch",
            lazy_range,
        ),
        (
            "a_listed_backfill_is_written_in_sealed_pages_and_a_repeated_create_continues_it",
            sealed_pages,
        ),
        (
            "a_large_range_resumes_after_a_kill_and_lost_commits_without_regenerating_members",
            large_resume,
        ),
        (
            "reprocess_missing_failed_and_all_compare_keys_with_the_schedule_and_earlier_backfills",
            reprocess,
        ),
        (
            "a_failed_member_makes_later_members_wait_skip_or_fail_and_a_repair_reopens_only_it",
            sequential,
        ),
        (
            "a_member_run_end_makes_a_sequential_campaign_due_in_the_same_commit",
            woken,
        ),
        (
            "a_campaign_reports_running_waiting_succeeded_failed_and_cancelled_outcomes",
            outcomes,
        ),
        (
            "pause_resume_and_cancel_stop_admission_and_keep_the_admitted_members",
            pause_and_cancel,
        ),
        (
            "a_backfill_run_and_a_new_run_wait_on_a_held_scope_until_it_is_resolved",
            held_scope,
        ),
        (
            "create_refuses_unknown_targets_and_a_retired_flow_stops_admission",
            refusals,
        ),
    ]
}

pub(super) const HOUR: i64 = 3_600_000;
pub(super) const DAY: i64 = 24 * HOUR;

pub(super) fn key(at_ms: i64) -> String {
    tick::key(at_ms / 1000)
}

/// A registered one-task flow and a frozen clock at a day boundary.
pub(super) fn start<B: Backend>(h: &mut Harness<B>, tasks: Vec<TaskSpec>) -> (E<B>, i64, String) {
    let mut e = h.engine();
    apply(&mut e, &plan_of(tasks), None);
    let now = e.now_ms().unwrap();
    let t0 = (now / DAY + 2) * DAY;
    h.controls.freeze_clock(t0);
    let revision = flow_revision(&mut e);
    (e, t0, revision)
}

pub(super) fn flow_revision<S: Store>(e: &mut Engine<S>) -> String {
    let mut tx = e.store_mut().begin(Intent::Read).unwrap();
    tx.load_flow(FLOW).unwrap().unwrap().revision
}

fn hourly(from_ms: i64, count: i64) -> Membership {
    Membership::Every {
        every_ms: HOUR,
        from_ms,
        to_ms: from_ms + count * HOUR,
    }
}

fn spec(name: &str, membership: Membership) -> BackfillSpec {
    BackfillSpec {
        name: Some(name.into()),
        ..BackfillSpec::operator(FLOW, membership)
    }
}

pub(super) fn row_of<S: Store>(e: &mut Engine<S>, name: &str) -> AutomationRow {
    let mut tx = e.store_mut().begin(Intent::Read).unwrap();
    tx.load_automation(name).unwrap().unwrap()
}

fn cursor<S: Store>(e: &mut Engine<S>, name: &str) -> Cursor {
    Cursor::parse(row_of(e, name).cursor.as_deref().unwrap()).unwrap()
}

pub(super) fn requests<S: Store>(e: &mut Engine<S>, name: &str) -> Vec<AutomationRequestRow> {
    let mut tx = e.store_mut().begin(Intent::Read).unwrap();
    let mut out = Vec::new();
    let mut after: Option<String> = None;
    loop {
        let page = tx.load_requests(name, after.as_deref(), 256).unwrap();
        after = page.last().map(|row| row.key.clone());
        let full = page.len() == 256;
        out.extend(page);
        if !full {
            return out;
        }
    }
}

pub(super) fn states(
    rows: &[AutomationRequestRow],
) -> Vec<(String, RequestState, Option<RequestReason>)> {
    rows.iter()
        .map(|row| (row.key.clone(), row.state, row.reason))
        .collect()
}

fn members<S: Store>(e: &mut Engine<S>, name: &str) -> usize {
    let mut tx = e.store_mut().begin(Intent::Read).unwrap();
    let mut count = 0;
    let mut after = None;
    loop {
        let page = tx.load_members(name, after, 256).unwrap();
        count += page.len();
        after = page.last().map(|member| member.ordinal);
        if page.len() < 256 {
            return count;
        }
    }
}

pub(super) fn code<T: std::fmt::Debug>(result: Result<T>) -> &'static str {
    match result {
        Err(Error::Invalid(found)) => found[0].code,
        other => panic!("expected a refusal, got {other:?}"),
    }
}

/// Wait out a backlog retry, then evaluate and dispatch.
pub(super) fn pass<B: Backend>(h: &Harness<B>, e: &mut E<B>) -> (Evaluated, Dispatched) {
    h.controls.advance(backfill::RETRY_MS);
    let evaluated = e.evaluate_automations(16).unwrap();
    let dispatched = e.dispatch_requests(16).unwrap();
    (evaluated, dispatched)
}

/// Run every task of `run` that is ready, to success or failure.
pub(super) fn run_tasks<S: Store>(e: &mut Engine<S>, worker: &str, run: &str, ok: bool) {
    loop {
        let page = e.run_page(run, None, 256).unwrap();
        let ready: Vec<_> = page
            .tasks
            .iter()
            .filter(|(row, _)| row.state == InvocationState::Ready)
            .map(|(row, _)| row.id.clone())
            .collect();
        if ready.is_empty() {
            return;
        }
        for id in ready {
            let admission = admit(e, worker, &id);
            let commit = format!("{}-{}-{}", id.run, id.task, admission.fence.epoch);
            let envelope = if ok {
                succeed(&admission, &commit)
            } else {
                fail(&admission, &commit, "data")
            };
            e.complete(&envelope).unwrap();
        }
        drain(e);
    }
}

/// Run every dispatched, unfinished run of backfill `name`.
pub(super) fn run_open<S: Store>(
    e: &mut Engine<S>,
    worker: &str,
    name: &str,
    ok: bool,
) -> Vec<String> {
    let runs: Vec<String> = requests(e, name)
        .into_iter()
        .filter(|row| row.state == RequestState::Dispatched && row.outcome.is_none())
        .filter_map(|row| row.run)
        .collect();
    for run in &runs {
        run_tasks(e, worker, run, ok);
    }
    runs
}

fn lazy_range<B: Backend>(h: &mut Harness<B>) {
    let (mut e, t0, pinned) = start(h, vec![task("a")]);
    let worker = e.register_worker("worker", "host").unwrap();
    let mut created = spec("orders-dec", hourly(t0, 5));
    created.max_active = Some(2);
    let first = e.create_backfill(&created).unwrap();
    assert_eq!((first.name.as_str(), first.replayed), ("orders-dec", false));
    assert_eq!(first.revision, pinned);
    // A range is a few values: no member rows, and a repeat replays.
    let row = row_of(&mut e, "orders-dec");
    assert_eq!(row.kind, AutomationKind::Backfill);
    assert_eq!(row.pinned_revision.as_deref(), Some(pinned.as_str()));
    assert_eq!(row.state, AutomationState::Active);
    assert_eq!(members(&mut e, "orders-dec"), 0);
    assert_eq!(cursor(&mut e, "orders-dec").after, t0 / 1000 - 1);
    assert!(e.create_backfill(&created).unwrap().replayed);
    // A later apply of the flow does not change the campaign.
    apply(&mut e, &plan_of(vec![task("a"), task("b")]), None);
    assert_ne!(flow_revision(&mut e), pinned);

    let evaluated = e.evaluate_automations(16).unwrap();
    assert_eq!(evaluated.requested, 2, "batch defaults to max-active");
    assert_eq!(
        states(&requests(&mut e, "orders-dec")),
        vec![
            (key(t0), RequestState::Pending, None),
            (key(t0 + HOUR), RequestState::Pending, None),
        ]
    );
    assert_eq!(e.dispatch_requests(16).unwrap().dispatched, 2);
    let run = format!("orders-dec:{}", key(t0));
    let summary = e.run_summary(&run).unwrap().unwrap();
    assert_eq!(summary.run.revision, pinned, "the pinned revision runs");
    assert_eq!(summary.run.flow.as_deref(), Some(FLOW));
    let context: Json = serde_json::from_str(summary.run.context.as_deref().unwrap()).unwrap();
    assert_eq!(context["automation"], "orders-dec");
    assert_eq!(context["kind"], "backfill");
    assert_eq!(context["key"], json!(key(t0)));
    assert_eq!(context["scheduled_at"], json!(tick::rfc3339(t0 / 1000)));
    // Two outstanding: nothing more until they finish.
    let (evaluated, _) = pass(h, &mut e);
    assert_eq!(evaluated.requested, 0);
    run_open(&mut e, &worker, "orders-dec", true);
    let (evaluated, dispatched) = pass(h, &mut e);
    assert_eq!((evaluated.requested, dispatched.dispatched), (2, 2));
    run_open(&mut e, &worker, "orders-dec", true);
    pass(h, &mut e);
    run_open(&mut e, &worker, "orders-dec", true);
    pass(h, &mut e);
    let row = row_of(&mut e, "orders-dec");
    assert_eq!(row.state, AutomationState::Completed);
    assert_eq!(row.due_at_ms, None);
    let view = e.show_backfill("orders-dec", None, 20).unwrap().unwrap();
    assert_eq!(view.cursor.as_ref().unwrap().consumed, 5);
    assert_eq!(view.coverage.requests, 5);
    assert_eq!(view.coverage.succeeded, 5);
    assert_eq!(view.coverage.admitted(), 5);
    for row in requests(&mut e, "orders-dec") {
        assert_eq!(row.revision.as_deref(), Some(pinned.as_str()));
        assert_eq!(row.outcome, Some(RunOutcome::Succeeded));
    }
    assert_eq!(e.runs(None, 256).unwrap().len(), 5, "one run per member");
    // A default name is derived from the spec, so the same command
    // replays; the origin is in the document.
    let mut unnamed = BackfillSpec::operator(FLOW, hourly(t0, 2));
    unnamed.started_by = StartedBy::Policy("nightly.fill".into());
    let derived = e.create_backfill(&unnamed).unwrap();
    assert!(
        derived.name.starts_with("etl.orders.bf-"),
        "{}",
        derived.name
    );
    assert!(e.create_backfill(&unnamed).unwrap().replayed);
    let definition = backfill::definition(&row_of(&mut e, &derived.name).document).unwrap();
    assert_eq!(definition.started_by, "policy nightly.fill");
    assert_eq!(definition.prior, vec!["orders-dec".to_owned()]);
    assert_eq!(definition.max_active, backfill::DEFAULT_MAX_ACTIVE);
}

fn sealed_pages<B: Backend>(h: &mut Harness<B>) {
    let (mut e, _, _) = start(h, vec![task("a")]);
    let keys: Vec<String> = (0..600).map(|n| format!("k{n:04}")).collect();
    let listed = spec("listed", Membership::Keys(keys.clone()));
    // The row commits, its acknowledgement is lost: an unsealed campaign
    // is never due and refuses operator commands.
    h.controls
        .fail_next_commit(CommitFault::AcknowledgementLost);
    assert!(matches!(
        e.create_backfill(&listed),
        Err(Error::CommitUnknown)
    ));
    let row = row_of(&mut e, "listed");
    assert_eq!((row.cursor.as_deref(), row.due_at_ms), (None, None));
    assert_eq!(e.evaluate_automations(16).unwrap(), Evaluated::default());
    assert_eq!(code(e.pause_backfill("listed")), BACKFILL_UNSEALED);
    // The first page commits, its acknowledgement is lost.
    h.controls
        .fail_next_commit(CommitFault::AcknowledgementLost);
    assert!(e.create_backfill(&listed).is_err());
    assert_eq!(members(&mut e, "listed"), MEMBER_PAGE);
    // A lost commit of the next page writes nothing.
    h.controls.fail_next_commit(CommitFault::CommitLost);
    assert!(e.create_backfill(&listed).is_err());
    assert_eq!(members(&mut e, "listed"), MEMBER_PAGE);
    // The repeat writes only the pages left and seals.
    let done = e.create_backfill(&listed).unwrap();
    assert_eq!(done.members_written, (600 - MEMBER_PAGE) as u64);
    assert!(!done.replayed);
    assert_eq!(members(&mut e, "listed"), 600);
    assert!(row_of(&mut e, "listed").due_at_ms.is_some());
    assert!(e.create_backfill(&listed).unwrap().replayed);
    // Another spec under the name is a conflict.
    let mut other = spec("listed", Membership::Keys(keys[..10].to_vec()));
    assert_eq!(code(e.create_backfill(&other)), BACKFILL_CONFLICT);
    other.name = Some("bad name".into());
    assert_eq!(code(e.create_backfill(&other)), BACKFILL_INVALID);
    // Admission follows the listed order and records each ordinal.
    e.evaluate_automations(16).unwrap();
    let admitted = requests(&mut e, "listed");
    assert_eq!(
        admitted
            .iter()
            .map(|row| (row.key.as_str(), row.member))
            .collect::<Vec<_>>(),
        (0..4)
            .map(|n| (keys[n].as_str(), Some(n as i64)))
            .collect::<Vec<_>>()
    );
    let context: Json = serde_json::from_str(&admitted[0].context).unwrap();
    assert_eq!(
        context,
        json!({"automation": "listed", "kind": "backfill", "key": "k0000"})
    );
}

fn large_resume<B: Backend>(h: &mut Harness<B>) {
    let (mut e, t0, _) = start(h, vec![task("a")]);
    let worker = e.register_worker("worker", "host").unwrap();
    // A hundred thousand one-minute members: three values and a cursor.
    let mut large = spec(
        "large",
        Membership::Every {
            every_ms: 60_000,
            from_ms: t0 - 100_000 * 60_000,
            to_ms: t0,
        },
    );
    large.max_active = Some(3);
    large.order = Some(Order::Any);
    e.create_backfill(&large).unwrap();
    let start_after = cursor(&mut e, "large").after;
    let minute = |n: i64| key(t0 - 100_000 * 60_000 + n * 60_000);
    // A lost evaluation commit: nothing stored, the same members next.
    h.controls.fail_next_commit(CommitFault::CommitLost);
    assert_eq!(e.evaluate_automations(16).unwrap(), Evaluated::default());
    assert!(requests(&mut e, "large").is_empty());
    assert_eq!(cursor(&mut e, "large").after, start_after);
    // A lost acknowledgement: stored, and the cursor says so.
    h.controls
        .fail_next_commit(CommitFault::AcknowledgementLost);
    assert_eq!(e.evaluate_automations(16).unwrap(), Evaluated::default());
    // The next pass sees the stored members outstanding and admits none.
    let again = e.evaluate_automations(16).unwrap();
    assert_eq!(again.requested, 0);
    assert_eq!(
        again.automations,
        vec![("large".to_owned(), EvaluationResult::BacklogFull)]
    );
    assert_eq!(
        requests(&mut e, "large")
            .iter()
            .map(|row| row.key.clone())
            .collect::<Vec<_>>(),
        (0..3).map(minute).collect::<Vec<_>>()
    );
    // The process is killed before dispatch: another one dispatches and
    // runs them, and the campaign goes on from its cursor.
    drop(e);
    let mut e = h.engine();
    assert_eq!(e.dispatch_requests(16).unwrap().dispatched, 3);
    for _ in 0..3 {
        run_open(&mut e, &worker, "large", true);
        drop(e);
        e = h.engine();
        pass(h, &mut e);
    }
    let admitted = requests(&mut e, "large");
    assert_eq!(admitted.len(), 12);
    assert_eq!(
        admitted
            .iter()
            .map(|row| row.key.clone())
            .collect::<Vec<_>>(),
        (0..12).map(minute).collect::<Vec<_>>(),
        "oldest first, none twice"
    );
    let at = cursor(&mut e, "large");
    assert_eq!(at.consumed, 12);
    assert_eq!(at.last, Some(minute(11)));
    // Nothing was expanded: no member row, no request beyond the admitted.
    assert_eq!(members(&mut e, "large"), 0);
    assert_eq!(e.runs(None, 256).unwrap().len(), 12);
    // Cancelling keeps every admitted member, its run and its history.
    let cancelled = e.cancel_backfill("large", false, "enough").unwrap();
    assert_eq!(cancelled.skipped, 0);
    let kept = requests(&mut e, "large");
    assert_eq!(kept, admitted);
    assert_eq!(row_of(&mut e, "large").state, AutomationState::Cancelled);
    assert_eq!(e.runs(None, 256).unwrap().len(), 12);
}

pub(super) fn schedule_row(name: &str, cursor_ms: i64) -> AutomationRow {
    let document = canonical(&json!([
        {"path": "every", "value": "1h", "origin": "explicit", "source": "rflow_project.yml:1"},
        {"path": "flow", "value": FLOW, "origin": "explicit", "source": "rflow_project.yml:1"},
    ]));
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
        due_at_ms: None,
        paused_at_ms: None,
        last_evaluated_at_ms: None,
        last_result: None,
        changed_at_ms: cursor_ms,
    }
}

/// A request of the schedule, recorded as its evaluation and dispatch
/// would leave it.
pub(super) fn recorded(
    automation: &str,
    at_ms: i64,
    state: RequestState,
    outcome: Option<RunOutcome>,
) -> AutomationRequestRow {
    let context = canonical(&json!({"automation": automation, "key": key(at_ms)}));
    let dispatched = state == RequestState::Dispatched;
    AutomationRequestRow {
        automation: automation.into(),
        key: key(at_ms),
        flow: FLOW.into(),
        payload_digest: crate::context_digest(&context),
        context,
        evaluation: 1,
        member: None,
        created_at_ms: at_ms,
        state,
        reason: (state == RequestState::Skipped).then_some(RequestReason::RunLimit),
        not_before_ms: at_ms,
        run: dispatched.then(|| format!("{automation}:{}", key(at_ms))),
        revision: dispatched.then(|| "unused".to_owned()),
        dispatched_at_ms: dispatched.then_some(at_ms),
        outcome,
        finished_at_ms: outcome.map(|_| at_ms),
    }
}

fn reprocess<B: Backend>(h: &mut Harness<B>) {
    let (mut e, t0, _) = start(h, vec![task("a")]);
    let day = t0 - DAY;
    {
        let mut tx = e.store_mut().begin(Intent::Write).unwrap();
        tx.apply(vec![
            Mutation::InsertAutomation(schedule_row("nightly", t0)),
            Mutation::InsertRequest(recorded(
                "nightly",
                day,
                RequestState::Dispatched,
                Some(RunOutcome::Succeeded),
            )),
            Mutation::InsertRequest(recorded(
                "nightly",
                day + HOUR,
                RequestState::Dispatched,
                Some(RunOutcome::Failed),
            )),
            // Its run is still open.
            Mutation::InsertRequest(recorded(
                "nightly",
                day + 2 * HOUR,
                RequestState::Dispatched,
                None,
            )),
            Mutation::InsertRequest(recorded(
                "nightly",
                day + 3 * HOUR,
                RequestState::Skipped,
                None,
            )),
            // day + 4h: coalesced, no row.
        ])
        .unwrap();
        assert_eq!(tx.commit().unwrap(), CommitOutcome::Committed);
    }
    let over = |name: &str, rule: Option<Reprocess>| BackfillSpec {
        reprocess: rule,
        max_active: Some(8),
        ..spec(
            name,
            Membership::Schedule {
                schedule: "nightly".into(),
                from_ms: day,
                to_ms: day + 5 * HOUR,
            },
        )
    };
    let decided = |e: &mut E<B>, name: &str| {
        e.evaluate_automations(16).unwrap();
        let rows = states(&requests(e, name));
        (rows, cursor(e, name).consumed)
    };
    use RequestState::{Pending, Skipped};
    let succeeded = Some(RequestReason::AlreadySucceeded);
    e.create_backfill(&over("missing", None)).unwrap();
    assert_eq!(
        decided(&mut e, "missing"),
        (
            vec![
                (key(day), Skipped, succeeded),
                (key(day + 3 * HOUR), Pending, None),
                (key(day + 4 * HOUR), Pending, None),
            ],
            5
        ),
        "a failed and an open tick are passed over"
    );
    let explained = {
        let mut tx = e.store_mut().begin(Intent::Read).unwrap();
        tx.load_evaluations("missing", None, 8).unwrap()
    };
    let explanation: Json = serde_json::from_str(&explained[0].explanation).unwrap();
    assert_eq!(
        explanation["passed_over"],
        json!([
            {"key": key(day + HOUR), "prior": "failed"},
            {"key": key(day + 2 * HOUR), "prior": "in_progress"},
        ])
    );
    // `failed` reruns the failed tick; the earlier backfill's pending
    // members are open, so they are not started twice.
    e.create_backfill(&over("failed", Some(Reprocess::Failed)))
        .unwrap();
    assert_eq!(
        decided(&mut e, "failed"),
        (
            vec![
                (key(day), Skipped, succeeded),
                (key(day + HOUR), Pending, None),
            ],
            5
        )
    );
    e.create_backfill(&over("all", Some(Reprocess::All)))
        .unwrap();
    let (all, consumed) = decided(&mut e, "all");
    assert_eq!(consumed, 5);
    assert!(all.iter().all(|(_, state, _)| *state == Pending));
    assert_eq!(all.len(), 5);
    // The members' context names the schedule they follow.
    let context: Json = serde_json::from_str(&requests(&mut e, "all")[0].context).unwrap();
    assert_eq!(context["schedule"], "nightly");
    assert_eq!(context["scheduled_at"], json!(tick::rfc3339(day / 1000)));
    let coverage = e
        .show_backfill("missing", None, 10)
        .unwrap()
        .unwrap()
        .coverage;
    assert_eq!(coverage.requests, 3);
    assert_eq!(coverage.pending, 2);
    assert_eq!(coverage.skipped.get("already_succeeded"), Some(&1));
}

fn sequential<B: Backend>(h: &mut Harness<B>) {
    let (mut e, _, _) = start(h, vec![task("a")]);
    let worker = e.register_worker("worker", "host").unwrap();
    let days: Vec<String> = (1..=4).map(|n| format!("d{n}")).collect();
    let campaign = |name: &str, on_failure: OnFailure| BackfillSpec {
        reprocess: Some(Reprocess::All),
        order: Some(Order::Sequential),
        on_failure: Some(on_failure),
        ..spec(name, Membership::Keys(days.clone()))
    };
    // Day 1 succeeds, day 2 fails.
    let fail_day_two = |h: &Harness<B>, e: &mut E<B>, name: &str| {
        e.evaluate_automations(16).unwrap();
        e.dispatch_requests(16).unwrap();
        assert_eq!(requests(e, name).len(), 1, "one member at a time");
        run_open(e, &worker, name, true);
        pass(h, e);
        run_open(e, &worker, name, false);
        pass(h, e);
    };
    for (name, on_failure) in [
        ("wait", OnFailure::Wait),
        ("skip", OnFailure::Skip),
        ("fail", OnFailure::Fail),
    ] {
        e.create_backfill(&campaign(name, on_failure)).unwrap();
        fail_day_two(h, &mut e, name);
    }
    use RequestState::{Dispatched, Skipped};
    let outcomes = |e: &mut E<B>, name: &str| {
        requests(e, name)
            .into_iter()
            .map(|row| (row.key, row.state, row.reason, row.outcome))
            .collect::<Vec<_>>()
    };
    let ok = Some(RunOutcome::Succeeded);
    let failed = Some(RunOutcome::Failed);
    // wait: nothing after the failed day is admitted.
    assert_eq!(
        outcomes(&mut e, "wait"),
        vec![
            ("d1".into(), Dispatched, None, ok),
            ("d2".into(), Dispatched, None, failed),
        ]
    );
    assert_eq!(
        row_of(&mut e, "wait").last_result,
        Some(EvaluationResult::BacklogFull)
    );
    // skip: day 3 goes on.
    assert_eq!(outcomes(&mut e, "skip")[2].0, "d3");
    // fail: the rest are recorded behind the failure, never run.
    let predecessor = Some(RequestReason::PredecessorFailed);
    assert_eq!(
        outcomes(&mut e, "fail")[2..],
        [
            ("d3".into(), Skipped, predecessor, None),
            ("d4".into(), Skipped, predecessor, None),
        ]
    );
    assert_eq!(row_of(&mut e, "fail").state, AutomationState::Completed);
    assert!(e.run_summary("fail:d3").unwrap().is_none());

    // Repair reopens only the failed day: a linked rerun of its run.
    assert_eq!(
        code(e.repair_backfill("wait", "d1")),
        BACKFILL_NOT_REPAIRABLE
    );
    assert_eq!(
        code(e.repair_backfill("wait", "d3")),
        BACKFILL_NOT_REPAIRABLE
    );
    let repaired = e.repair_backfill("wait", "d2").unwrap();
    assert_eq!(
        (repaired.parent.as_str(), repaired.run.as_str()),
        ("wait:d2", "wait:d2.r1")
    );
    assert!(e.repair_backfill("wait", "d2").unwrap().replayed);
    let (link, _) = e.run_link("wait:d2.r1").unwrap().unwrap();
    assert_eq!(link.parent, "wait:d2");
    // The failed run and day 1 are untouched; day 3 still waits.
    let summary = e.run_summary("wait:d2").unwrap().unwrap();
    assert_eq!(
        RunOutcome::of(true, false, &summary.states),
        Some(RunOutcome::Failed)
    );
    pass(h, &mut e);
    assert_eq!(requests(&mut e, "wait").len(), 2);
    run_tasks(&mut e, &worker, "wait:d2.r1", true);
    pass(h, &mut e);
    let after_repair = outcomes(&mut e, "wait");
    assert_eq!(after_repair[0], ("d1".into(), Dispatched, None, ok));
    assert_eq!(after_repair[1], ("d2".into(), Dispatched, None, ok));
    assert_eq!(after_repair[2].0, "d3");
    assert_eq!(
        requests(&mut e, "wait")[1].run.as_deref(),
        Some("wait:d2.r1")
    );
    for _ in 0..2 {
        run_open(&mut e, &worker, "wait", true);
        pass(h, &mut e);
    }
    pass(h, &mut e);
    assert_eq!(row_of(&mut e, "wait").state, AutomationState::Completed);
    assert_eq!(
        e.show_backfill("wait", None, 10)
            .unwrap()
            .unwrap()
            .coverage
            .succeeded,
        4
    );
}

/// The run-end wake: the transaction that ends a member run makes its campaign due, so
/// the next pass requests the next member with the clock unmoved: five
/// sequential members drain in five passes without a fallback wait.
fn woken<B: Backend>(h: &mut Harness<B>) {
    let (mut e, _, _) = start(
        h,
        vec![task("a"), after("b", TriggerRule::AllSuccess, &["a"])],
    );
    let worker = e.register_worker("worker", "host").unwrap();
    let days: Vec<String> = (1..=5).map(|n| format!("d{n}")).collect();
    e.create_backfill(&BackfillSpec {
        order: Some(Order::Sequential),
        ..spec("seq", Membership::Keys(days.clone()))
    })
    .unwrap();
    let frozen = e.now_ms().unwrap();
    for (n, day) in days.iter().enumerate() {
        let evaluated = e.evaluate_automations(16).unwrap();
        assert_eq!(evaluated.requested, 1, "member {day} is requested at once");
        assert_eq!(e.dispatch_requests(16).unwrap().dispatched, 1);
        let open = requests(&mut e, "seq");
        assert_eq!(open.len(), n + 1);
        assert_eq!(open[n].key, *day, "in order");
        // Outstanding: the campaign is not due before the run ends, and a
        // pass in between evaluates nothing.
        let row = row_of(&mut e, "seq");
        assert!(row.due_at_ms.is_none_or(|due| due > frozen), "{row:?}");
        assert_eq!(e.evaluate_automations(16).unwrap(), Evaluated::default());
        let run = format!("seq:{day}");
        // Ending one of two tasks does not end the run.
        let page = e.run_page(&run, None, 16).unwrap();
        let first = page.tasks[0].0.id.clone();
        let admission = admit(&mut e, &worker, &first);
        e.complete(&succeed(&admission, &format!("{run}-a")))
            .unwrap();
        drain(&mut e);
        assert!(
            row_of(&mut e, "seq")
                .due_at_ms
                .is_none_or(|due| due > frozen)
        );
        run_tasks(&mut e, &worker, &run, true);
        // The run's end committed the campaign's due time: now.
        assert_eq!(row_of(&mut e, "seq").due_at_ms, Some(frozen));
        assert_eq!(e.now_ms().unwrap(), frozen, "the clock never moved");
    }
    assert!(e.evaluate_automations(16).unwrap().automations.len() == 1);
    let row = row_of(&mut e, "seq");
    assert_eq!(row.state, AutomationState::Completed);
    let view = e.show_backfill("seq", None, 10).unwrap().unwrap();
    assert_eq!(view.coverage.succeeded, 5);
    assert_eq!(view.outcome, backfill::Outcome::Succeeded);
    // A failed member's end wakes it too; a cancelled run's as well.
    e.create_backfill(&BackfillSpec {
        order: Some(Order::Sequential),
        on_failure: Some(OnFailure::Skip),
        ..spec(
            "skip",
            Membership::Keys(vec!["e1".into(), "e2".into(), "e3".into()]),
        )
    })
    .unwrap();
    e.evaluate_automations(16).unwrap();
    e.dispatch_requests(16).unwrap();
    run_tasks(&mut e, &worker, "skip:e1", false);
    assert_eq!(row_of(&mut e, "skip").due_at_ms, Some(frozen));
    assert_eq!(e.evaluate_automations(16).unwrap().requested, 1);
    e.dispatch_requests(16).unwrap();
    e.cancel_run("skip:e2").unwrap();
    drain(&mut e);
    assert_eq!(row_of(&mut e, "skip").due_at_ms, Some(frozen));
    assert_eq!(e.evaluate_automations(16).unwrap().requested, 1);
}

/// `rflow backfills show` `outcome` and what `rflow backfills wait` reads.
fn outcomes<B: Backend>(h: &mut Harness<B>) {
    use backfill::Outcome;
    let (mut e, _, _) = start(h, vec![task("a")]);
    let worker = e.register_worker("worker", "host").unwrap();
    let days: Vec<String> = (1..=3).map(|n| format!("d{n}")).collect();
    let campaign = |name: &str, on_failure: OnFailure| BackfillSpec {
        reprocess: Some(Reprocess::All),
        order: Some(Order::Sequential),
        on_failure: Some(on_failure),
        ..spec(name, Membership::Keys(days.clone()))
    };
    let outcome =
        |e: &mut E<B>, name: &str| e.show_backfill(name, None, 10).unwrap().unwrap().outcome;
    for (name, on_failure) in [("wait", OnFailure::Wait), ("fail", OnFailure::Fail)] {
        e.create_backfill(&campaign(name, on_failure)).unwrap();
        assert_eq!(outcome(&mut e, name), Outcome::Running);
        let due = e.backfill_due(name).unwrap().unwrap();
        assert_eq!(due.outcome, Outcome::Running);
        assert_eq!(due.due_ms, Some(due.now_ms), "due now: its first member");
        e.evaluate_automations(16).unwrap();
        let due = e.backfill_due(name).unwrap().unwrap();
        assert_eq!(due.due_ms, Some(due.now_ms), "a pending member");
        e.dispatch_requests(16).unwrap();
        // A ready member run waits for no stored time: a worker takes it.
        let due = e.backfill_due(name).unwrap().unwrap();
        assert_eq!((due.outcome, due.due_ms), (Outcome::Running, None));
        let run = format!("{name}:d1");
        let page = e.run_page(&run, None, 16).unwrap();
        let admission = admit(&mut e, &worker, &page.tasks[0].0.id);
        // A running attempt: its lease end.
        let due = e.backfill_due(name).unwrap().unwrap();
        assert_eq!(due.due_ms, Some(admission.lease_until_ms));
        e.complete(&fail(&admission, &format!("{run}-1"), "data"))
            .unwrap();
        drain(&mut e);
        e.evaluate_automations(16).unwrap();
    }
    assert_eq!(
        outcome(&mut e, "wait"),
        Outcome::Waiting { key: "d1".into() }
    );
    let due = e.backfill_due("wait").unwrap().unwrap();
    assert_eq!(
        (due.outcome, due.due_ms),
        (Outcome::Waiting { key: "d1".into() }, None)
    );
    assert_eq!(outcome(&mut e, "fail"), Outcome::Failed);
    assert_eq!(e.backfill_due("fail").unwrap().unwrap().due_ms, None);
    // A repair moves the waiting campaign on.
    e.repair_backfill("wait", "d1").unwrap();
    assert_eq!(outcome(&mut e, "wait"), Outcome::Running);
    e.pause_backfill("wait").unwrap();
    assert_eq!(outcome(&mut e, "wait"), Outcome::Paused);
    e.cancel_backfill("wait", false, "done").unwrap();
    assert_eq!(outcome(&mut e, "wait"), Outcome::Cancelled);
    assert_eq!(e.backfill_due("missing").unwrap(), None);
}

fn pause_and_cancel<B: Backend>(h: &mut Harness<B>) {
    let (mut e, t0, _) = start(h, vec![task("a")]);
    let worker = e.register_worker("worker", "host").unwrap();
    let mut created = spec("paced", hourly(t0, 6));
    created.max_active = Some(2);
    e.create_backfill(&created).unwrap();
    e.evaluate_automations(16).unwrap();
    e.dispatch_requests(16).unwrap();
    let paused = e.pause_backfill("paced").unwrap();
    assert_eq!(paused.state, AutomationState::Paused);
    assert_eq!(paused.due_at_ms, None);
    assert_eq!(
        e.pause_backfill("paced").unwrap(),
        paused,
        "a repeat changes nothing"
    );
    // Outstanding runs continue; nothing is admitted.
    run_tasks(&mut e, &worker, &format!("paced:{}", key(t0)), true);
    assert_eq!(pass(h, &mut e).0, Evaluated::default());
    assert_eq!(requests(&mut e, "paced").len(), 2);
    let resumed = e.resume_backfill("paced").unwrap();
    assert_eq!(resumed.state, AutomationState::Active);
    e.evaluate_automations(16).unwrap();
    assert_eq!(requests(&mut e, "paced").len(), 3, "one slot was free");
    // Cancel: the pending member is recorded cancelled; the running one
    // continues; the history stays.
    let cancelled = e.cancel_backfill("paced", false, "wrong range").unwrap();
    assert_eq!((cancelled.skipped, cancelled.replayed), (1, false));
    assert_eq!(cancelled.row.state, AutomationState::Cancelled);
    let note = Cursor::parse(cancelled.row.cursor.as_deref().unwrap())
        .unwrap()
        .cancel
        .unwrap();
    assert_eq!(note["reason"], "wrong range");
    assert_eq!(e.dispatch_requests(16).unwrap(), Dispatched::default());
    assert!(e.cancel_backfill("paced", false, "again").unwrap().replayed);
    assert_eq!(code(e.pause_backfill("paced")), BACKFILL_ENDED);
    assert_eq!(code(e.resume_backfill("paced")), BACKFILL_ENDED);
    assert_eq!(code(e.repair_backfill("paced", &key(t0))), BACKFILL_ENDED);
    assert_eq!(
        code(e.cancel_backfill("paced", false, " ")),
        BACKFILL_INVALID
    );
    assert_eq!(requests(&mut e, "paced").len(), 3);
    // With `runs`, the outstanding runs are asked to cancel.
    let mut second = spec("second", hourly(t0, 3));
    second.max_active = Some(2);
    // `all`: the first campaign's members do not count as done here.
    second.reprocess = Some(Reprocess::All);
    e.create_backfill(&second).unwrap();
    e.evaluate_automations(16).unwrap();
    e.dispatch_requests(16).unwrap();
    let cancelled = e.cancel_backfill("second", true, "stop").unwrap();
    assert_eq!(cancelled.runs.len(), 2);
    for (run, _) in &cancelled.runs {
        let summary = e.run_summary(run).unwrap().unwrap();
        assert!(summary.run.cancel_requested_at_ms.is_some());
    }
    let coverage = e
        .show_backfill("second", None, 10)
        .unwrap()
        .unwrap()
        .coverage;
    assert_eq!(coverage.cancelled, 2);
}

pub(super) fn lose<B: Backend>(h: &Harness<B>, e: &mut E<B>, worker: &str, id: &InvocationId) {
    admit(e, worker, id);
    h.controls.advance(i64::from(LEASE) + SLACK);
    assert_eq!(e.recover_expired(id).unwrap(), Recovery::Held);
}

fn held_scope<B: Backend>(h: &mut Harness<B>) {
    let writer =
        super::protected::scoped("a", vec![super::protected::asset("wh:orders", None)], false);
    let (mut e, t0, _) = start(h, vec![writer]);
    let worker = e.register_worker("lost", "host").unwrap();
    // A manual run of the flow loses its worker: its scope is held.
    let manual = e.submit_flow(FLOW, &request("manual")).unwrap();
    lose(h, &mut e, &worker, &id(&manual, "a"));
    let replacement = e.register_worker("replacement", "host").unwrap();
    e.create_backfill(&spec("over-hold", hourly(t0, 2)))
        .unwrap();
    e.evaluate_automations(16).unwrap();
    assert_eq!(e.dispatch_requests(16).unwrap().dispatched, 2);
    let fresh = e.submit_flow(FLOW, &request("fresh")).unwrap();
    let blocked: Vec<InvocationId> = [key(t0), key(t0 + HOUR)]
        .iter()
        .map(|k| {
            let run = e
                .run_summary(&format!("over-hold:{k}"))
                .unwrap()
                .unwrap()
                .run;
            InvocationId {
                run: run.run,
                revision: run.revision,
                task: "a".into(),
            }
        })
        .chain([id(&fresh, "a")])
        .collect();
    for id in &blocked {
        assert!(claim(&mut e, &replacement, id).is_none());
        assert!(matches!(
            verdict(&mut e, id, &replacement),
            Verdict::Wait(Wait::ScopeReserved { held: true, .. })
        ));
    }
    // No backfill command resolves it: pause, resume and a pass leave it.
    e.pause_backfill("over-hold").unwrap();
    e.resume_backfill("over-hold").unwrap();
    pass(h, &mut e);
    assert!(claim(&mut e, &replacement, &blocked[0]).is_none());
    // Only a resolution releases the scope.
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
    let admission = admit(&mut e, &replacement, &blocked[0]);
    e.complete(&succeed(&admission, "member-1")).unwrap();
}

fn refusals<B: Backend>(h: &mut Harness<B>) {
    let (mut e, t0, _) = start(h, vec![task("a")]);
    let missing = BackfillSpec::operator("etl.unknown", hourly(t0, 2));
    assert_eq!(code(e.create_backfill(&missing)), "FLOW_NOT_REGISTERED");
    let unknown = spec(
        "s",
        Membership::Schedule {
            schedule: "nope".into(),
            from_ms: t0,
            to_ms: t0 + HOUR,
        },
    );
    assert_eq!(
        code(e.create_backfill(&unknown)),
        BACKFILL_SCHEDULE_NOT_FOUND
    );
    let mut other = schedule_row("elsewhere", t0);
    other.flow = Some("etl.other".into());
    {
        let mut tx = e.store_mut().begin(Intent::Write).unwrap();
        tx.apply(vec![Mutation::InsertAutomation(other)]).unwrap();
        assert_eq!(tx.commit().unwrap(), CommitOutcome::Committed);
    }
    let crossed = spec(
        "s",
        Membership::Schedule {
            schedule: "elsewhere".into(),
            from_ms: t0,
            to_ms: t0 + HOUR,
        },
    );
    assert_eq!(code(e.create_backfill(&crossed)), BACKFILL_INVALID);
    let backwards = spec(
        "s",
        Membership::Every {
            every_ms: HOUR,
            from_ms: t0,
            to_ms: t0,
        },
    );
    assert_eq!(code(e.create_backfill(&backwards)), BACKFILL_INVALID);
    // A retired flow: admitted members are skipped at dispatch and the
    // campaign admits nothing more, recorded once.
    let mut created = spec("stopped", hourly(t0, 4));
    created.max_active = Some(1);
    e.create_backfill(&created).unwrap();
    e.evaluate_automations(16).unwrap();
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
    assert_eq!(e.dispatch_requests(16).unwrap().skipped, 1);
    assert_eq!(
        requests(&mut e, "stopped")[0].reason,
        Some(RequestReason::FlowRetired)
    );
    assert_eq!(
        code(e.create_backfill(&spec("late", hourly(t0, 1)))),
        crate::project::FLOW_RETIRED
    );
    pass(h, &mut e);
    h.controls.advance(backfill::TARGET_RETRY_MS);
    pass(h, &mut e);
    let row = row_of(&mut e, "stopped");
    assert_eq!(row.last_result, Some(EvaluationResult::TargetRetired));
    assert_eq!(requests(&mut e, "stopped").len(), 1);
    assert_eq!(cursor(&mut e, "stopped").consumed, 1, "the members wait");
}
