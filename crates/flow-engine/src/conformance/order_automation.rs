//! Ordered admission meets automation on every backend: guard 9 holds a
//! run whoever started it, and the automation's own reads say why.
//!
//! - W21 and W24 across starts: a failed hour makes the next hour wait
//!   whether a schedule, a backfill or a manual run started it; a repair of
//!   the failed hour lets each go on. `schedules show` and `backfills show`
//!   list each waiting run with its reason.
//! - W15: a backfill cannot pass an order or a hold; its member waits like
//!   any run until the hold is resolved.
//! - A listed backfill of an ordered flow admits its keys by position and
//!   refuses a key with no position (`BACKFILL_KEY_UNORDERED`).
//! - `ORDER_WAIT_WITH_RUN_LIMIT` at run time: a run of the flow that waits
//!   for `max-active-runs` behind a run waiting on its order is named so.
//! - Section 6 of the ordering design: a recovery evaluator's resolution of
//!   a held position moves its successor exactly as an operator's would,
//!   and the evaluation's hold context carries the order it blocks.
//!
//! Replaces, for these clauses: the prior-day and stage-repair parts of the
//! old `flow-store` daily backfill campaign tests.

use super::backfills::{self, DAY, HOUR, lose};
use super::recovery_evaluators as evaluators;
use super::runs::{FLOW, apply};
use super::*;
use crate::automation::backfill::{BACKFILL_KEY_UNORDERED, BackfillSpec, Membership};
use crate::order::ORDER_WAIT_WITH_RUN_LIMIT;
use crate::project::RequestWait;
use flow_core::tick;
use flow_store_api::orders::OrderDecisionKind;
use serde_json::{Value as Json, json};
use std::collections::BTreeMap;

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "a_failed_hour_holds_the_next_whether_a_schedule_a_backfill_or_a_manual_run_started_it",
            across_starts,
        ),
        (
            "a_backfill_member_cannot_pass_a_held_hour_and_shows_it_waiting",
            held_hour,
        ),
        (
            "a_listed_backfill_of_an_ordered_flow_admits_its_keys_by_position",
            listed_keys,
        ),
        (
            "a_run_queued_at_the_run_limit_behind_an_ordered_wait_is_named_as_the_hazard",
            run_limit_hazard,
        ),
        (
            "an_evaluators_resolution_of_a_held_position_moves_its_successor_as_an_operators_would",
            evaluator_resolutions,
        ),
    ]
}

fn key(at_ms: i64) -> String {
    tick::key(at_ms / 1000)
}

fn instant(at_ms: i64) -> String {
    tick::rfc3339(at_ms / 1000)
}

/// An hourly interval order on `stream` from `start_ms`.
fn hourly_order(stream: &str, otherwise: &str, start_ms: i64) -> Json {
    json!({"by": "interval", "after": "previous", "requires": "succeeded",
        "otherwise": otherwise, "unit": "strict", "stream": stream, "start": key(start_ms)})
}

fn ordered(tasks: Vec<(TaskSpec, Json)>) -> PlanSpec {
    let mut order = BTreeMap::new();
    let mut specs = Vec::new();
    for (spec, declared) in tasks {
        order.insert(spec.task.clone(), declared);
        specs.push(spec);
    }
    let mut plan = plan_of(specs);
    plan.order = order;
    plan
}

/// The registered flow, its one task `a` ordered hourly on `hours` from
/// `t0` (a day boundary at least a day ahead), and the clock frozen at
/// `t0`.
fn start<B: Backend>(
    h: &mut Harness<B>,
    otherwise: &str,
    limit: Option<(i64, &str)>,
) -> (E<B>, i64, PlanSpec) {
    let mut e = h.engine();
    let now = e.now_ms().unwrap();
    let t0 = (now / DAY + 2) * DAY;
    let plan = ordered(vec![(task("a"), hourly_order("hours", otherwise, t0))]);
    apply(&mut e, &plan, limit);
    h.controls.freeze_clock(t0);
    (e, t0, plan)
}

/// A run of the flow at the hourly tick `at_ms`, started by hand: the
/// context a schedule's run of that tick has.
fn manual(run: &str, at_ms: i64) -> RunRequest {
    let context = json!({
        "kind": "manual",
        "key": key(at_ms),
        "scheduled_at": instant(at_ms),
        "interval": {"start": instant(at_ms - HOUR), "end": instant(at_ms)},
    });
    RunRequest::with_context(Some(run.into()), crate::context_document(&context).unwrap())
}

/// An hourly schedule of the flow, evaluated through `cursor_ms`, due now.
fn hourly_schedule<S: Store>(e: &mut Engine<S>, name: &str, cursor_ms: i64) {
    let mut row = backfills::schedule_row(name, cursor_ms);
    row.due_at_ms = Some(cursor_ms);
    let mut tx = e.store_mut().begin(Intent::Write).unwrap();
    tx.apply(vec![Mutation::InsertAutomation(row)]).unwrap();
    assert_eq!(tx.commit().unwrap(), CommitOutcome::Committed);
}

fn evaluate_and_dispatch<S: Store>(e: &mut Engine<S>) {
    e.evaluate_automations(16).unwrap();
    e.dispatch_requests(16).unwrap();
}

fn task_of<S: Store>(e: &mut Engine<S>, run: &str, task: &str) -> InvocationId {
    InvocationId {
        run: run.into(),
        revision: e.run_summary(run).unwrap().unwrap().run.revision,
        task: task.into(),
    }
}

fn every(name: &str, from_ms: i64, count: i64) -> BackfillSpec {
    BackfillSpec {
        name: Some(name.into()),
        ..BackfillSpec::operator(
            FLOW,
            Membership::Every {
                every_ms: HOUR,
                from_ms,
                to_ms: from_ms + count * HOUR,
            },
        )
    }
}

fn listed(name: &str, keys: &[&str]) -> BackfillSpec {
    BackfillSpec {
        name: Some(name.into()),
        ..BackfillSpec::operator(
            FLOW,
            Membership::Keys(keys.iter().map(|key| (*key).to_owned()).collect()),
        )
    }
}

fn gate(subject: &str, reason: &'static str, held: bool) -> Wait {
    Wait::Gate {
        subject: format!("previous:{subject}"),
        reason,
        held,
    }
}

/// The waiting runs `rflow schedules show` (or `backfills show`) lists:
/// `(key, run, task, wait, hazard)`.
fn waiting<S: Store>(
    e: &mut Engine<S>,
    name: &str,
) -> Vec<(String, String, String, Wait, Option<&'static str>)> {
    let view = e.show_automation(name, None, 20).unwrap().unwrap();
    view.waiting
        .into_iter()
        .map(|RequestWait { key, run, wait }| (key, run, wait.task, wait.wait, wait.hazard))
        .collect()
}

fn admitted_commit<B: Backend>(h: &mut Harness<B>, at: &InvocationId) -> Json {
    let mut store = h.connect();
    let mut tx = store.begin(Intent::Read).unwrap();
    let kept = tx.load_order_decisions(&at.run, Some(&at.task)).unwrap();
    let last = kept.last().expect("an admission keeps its decision");
    assert_eq!(last.kind, OrderDecisionKind::Admitted);
    serde_json::from_str::<Json>(&last.gates).unwrap()["commit"].clone()
}

fn across_starts<B: Backend>(h: &mut Harness<B>) {
    let (mut e, t0, plan) = start(h, "wait", None);
    let worker = e.register_worker("worker", "host").unwrap();
    hourly_schedule(&mut e, "hourly", t0 - 1);
    // The schedule's first hour runs and fails.
    h.controls.advance(HOUR / 2);
    evaluate_and_dispatch(&mut e);
    let first = format!("hourly:{}", key(t0));
    let at = task_of(&mut e, &first, "a");
    let admission = admit(&mut e, &worker, &at);
    e.complete(&fail(&admission, "hour-1", "boom")).unwrap();
    drain(&mut e);
    // Its next hour waits for a repair, and the schedule says why.
    h.controls.advance(HOUR);
    evaluate_and_dispatch(&mut e);
    let second = format!("hourly:{}", key(t0 + HOUR));
    let scheduled = task_of(&mut e, &second, "a");
    let unsatisfied = gate("hours", "unsatisfied", false);
    assert_eq!(
        verdict(&mut e, &scheduled, &worker),
        Verdict::Wait(unsatisfied.clone())
    );
    assert_eq!(
        waiting(&mut e, "hourly"),
        vec![(
            key(t0 + HOUR),
            second.clone(),
            "a".to_owned(),
            unsatisfied.clone(),
            None
        )]
    );
    // A manual run of the same hour waits the same way.
    let by_hand = e.submit_flow(FLOW, &manual("by-hand", t0 + HOUR)).unwrap();
    let by_hand = id(&by_hand, "a");
    assert_eq!(
        verdict(&mut e, &by_hand, &worker),
        Verdict::Wait(unsatisfied.clone())
    );
    // A backfill of the hour after that cannot pass either: its
    // predecessor is still to come.
    e.create_backfill(&every("later", t0 + 2 * HOUR, 1))
        .unwrap();
    evaluate_and_dispatch(&mut e);
    let member = format!("later:{}", key(t0 + 2 * HOUR));
    let backfilled = task_of(&mut e, &member, "a");
    let pending = gate("hours", "pending", false);
    assert_eq!(
        verdict(&mut e, &backfilled, &worker),
        Verdict::Wait(pending.clone())
    );
    assert!(claim(&mut e, &worker, &backfilled).is_none());
    assert_eq!(
        waiting(&mut e, "later"),
        vec![(
            key(t0 + 2 * HOUR),
            member.clone(),
            "a".to_owned(),
            pending,
            None
        )]
    );
    // A repair of the failed hour satisfies the next one, whoever started
    // it; the backfill member then follows the hour it waited on.
    let (repair, _) = e
        .rerun(
            &plan,
            &request("hour-1-repair"),
            &Rerun {
                parent: first.clone(),
                seeds: vec!["a".into()],
                downstream: false,
                upstream: false,
                partitions: None,
            },
        )
        .unwrap();
    let admission = admit(&mut e, &worker, &id(&repair, "a"));
    e.complete(&succeed(&admission, "hour-1-repair")).unwrap();
    drain(&mut e);
    let admission = admit(&mut e, &worker, &scheduled);
    assert_eq!(admitted_commit(h, &scheduled), json!("hour-1-repair"));
    let manual_admission = admit(&mut e, &worker, &by_hand);
    assert_eq!(admitted_commit(h, &by_hand), json!("hour-1-repair"));
    assert!(waiting(&mut e, "hourly").is_empty());
    e.complete(&succeed(&admission, "hour-2")).unwrap();
    e.complete(&succeed(&manual_admission, "hour-2-by-hand"))
        .unwrap();
    drain(&mut e);
    admit(&mut e, &worker, &backfilled);
    // The latest acceptance of hour 2 owns its facts.
    assert_eq!(admitted_commit(h, &backfilled), json!("hour-2-by-hand"));
    assert!(waiting(&mut e, "later").is_empty());
}

fn held_hour<B: Backend>(h: &mut Harness<B>) {
    // Even under `otherwise: skip`, a held predecessor is pending.
    let (mut e, t0, _) = start(h, "skip", None);
    let lost = e.register_worker("lost", "host").unwrap();
    e.create_backfill(&every("days", t0, 2)).unwrap();
    evaluate_and_dispatch(&mut e);
    let first = task_of(&mut e, &format!("days:{}", key(t0)), "a");
    let second_run = format!("days:{}", key(t0 + HOUR));
    let second = task_of(&mut e, &second_run, "a");
    lose(h, &mut e, &lost, &first);
    let worker = e.register_worker("worker", "host").unwrap();
    let held = gate("hours", "pending", true);
    assert_eq!(
        verdict(&mut e, &second, &worker),
        Verdict::Wait(held.clone())
    );
    assert!(claim(&mut e, &worker, &second).is_none());
    assert_eq!(
        waiting(&mut e, "days"),
        vec![(
            key(t0 + HOUR),
            second_run.clone(),
            "a".to_owned(),
            held.clone(),
            None
        )]
    );
    // No backfill command passes it.
    e.pause_backfill("days").unwrap();
    e.resume_backfill("days").unwrap();
    backfills::pass(h, &mut e);
    assert_eq!(state(&mut e, &second), InvocationState::Ready);
    assert_eq!(verdict(&mut e, &second, &worker), Verdict::Wait(held));
    // Only the hold's resolution moves it: released, the first hour is to
    // come again; its success admits the second.
    e.resolve(&super::protected::resolution(
        &first,
        1,
        Resolve::EstablishedNonStart,
    ))
    .unwrap();
    h.controls.advance(i64::from(RECHECK));
    assert_eq!(
        verdict(&mut e, &second, &worker),
        Verdict::Wait(gate("hours", "pending", false))
    );
    let admission = admit(&mut e, &worker, &first);
    e.complete(&succeed(&admission, "first-again")).unwrap();
    drain(&mut e);
    admit(&mut e, &worker, &second);
    assert_eq!(admitted_commit(h, &second), json!("first-again"));
}

/// Longer than any park of the default limits.
const RECHECK: u32 = 60_000;

fn members<S: Store>(e: &mut Engine<S>, name: &str) -> Vec<String> {
    let mut tx = e.store_mut().begin(Intent::Read).unwrap();
    tx.load_members(name, None, 256)
        .unwrap()
        .into_iter()
        .map(|member| member.key)
        .collect()
}

fn listed_keys<B: Backend>(h: &mut Harness<B>) {
    let (mut e, t0, _) = start(h, "skip", None);
    let worker = e.register_worker("worker", "host").unwrap();
    // Explicit positions: the keys are admitted in position order, so each
    // member waits only on an earlier admitted one.
    let batches = ordered(vec![(
        task("a"),
        json!({"by": "explicit", "after": "recorded", "requires": "succeeded",
            "otherwise": "skip", "unit": "strict", "stream": "batches", "start": "b001"}),
    )]);
    apply(&mut e, &batches, None);
    e.create_backfill(&listed("batches", &["b003", "b001", "b002"]))
        .unwrap();
    assert_eq!(members(&mut e, "batches"), ["b001", "b002", "b003"]);
    // The same list in another order is the same campaign.
    assert!(
        e.create_backfill(&listed("batches", &["b002", "b003", "b001"]))
            .unwrap()
            .replayed
    );
    evaluate_and_dispatch(&mut e);
    let runs: Vec<InvocationId> = ["b001", "b002", "b003"]
        .iter()
        .map(|k| task_of(&mut e, &format!("batches:{k}"), "a"))
        .collect();
    let pending = gate("batches", "pending", false);
    assert_eq!(
        waiting(&mut e, "batches")
            .into_iter()
            .map(|(key, _, _, wait, _)| (key, wait))
            .collect::<Vec<_>>(),
        vec![
            ("b002".to_owned(), pending.clone()),
            ("b003".to_owned(), pending.clone())
        ]
    );
    for (at, commit) in runs.iter().zip(["b001", "b002", "b003"]) {
        let admission = admit(&mut e, &worker, at);
        e.complete(&succeed(&admission, commit)).unwrap();
        drain(&mut e);
    }
    assert_eq!(admitted_commit(h, &runs[2]), json!("b002"));

    // Interval positions after the nearest recorded one: every key is a
    // tick, and its member's context carries the tick's instant.
    let ticks = ordered(vec![(
        task("a"),
        json!({"by": "interval", "after": "recorded", "requires": "succeeded",
            "otherwise": "skip", "unit": "strict", "stream": "ticks", "start": key(t0)}),
    )]);
    apply(&mut e, &ticks, None);
    assert_eq!(
        backfills::code(e.create_backfill(&listed("ticks", &["b001"]))),
        BACKFILL_KEY_UNORDERED
    );
    let (one, two) = (key(t0), key(t0 + HOUR));
    e.create_backfill(&listed("ticks", &[&two, &one])).unwrap();
    assert_eq!(members(&mut e, "ticks"), [one.clone(), two.clone()]);
    evaluate_and_dispatch(&mut e);
    let later = format!("ticks:{two}");
    let context: Json = serde_json::from_str(
        e.run_summary(&later)
            .unwrap()
            .unwrap()
            .run
            .context
            .as_deref()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(context["scheduled_at"], json!(instant(t0 + HOUR)));
    let later_task = task_of(&mut e, &later, "a");
    assert_eq!(
        verdict(&mut e, &later_task, &worker),
        Verdict::Wait(gate("ticks", "pending", false))
    );

    // A dense interval order needs a calendar for each key's previous
    // position, which a list does not give.
    let dense = ordered(vec![(task("a"), hourly_order("dense", "skip", t0))]);
    apply(&mut e, &dense, None);
    assert_eq!(
        backfills::code(e.create_backfill(&listed("dense", &[&one]))),
        BACKFILL_KEY_UNORDERED
    );
    assert!(e.show_backfill("dense", None, 1).unwrap().is_none());

    // An unordered flow keeps the listed order.
    apply(&mut e, &plan_of(vec![task("a")]), None);
    e.create_backfill(&listed("plain", &["z", "a"])).unwrap();
    assert_eq!(members(&mut e, "plain"), ["z", "a"]);
}

fn run_limit_hazard<B: Backend>(h: &mut Harness<B>) {
    let (mut e, t0, plan) = start(h, "wait", Some((1, "wait")));
    let worker = e.register_worker("worker", "host").unwrap();
    // Hour 1 fails; hour 2 waits for it and holds the flow's one slot.
    let one = e.submit_flow(FLOW, &manual("hour-1", t0)).unwrap();
    let admission = admit(&mut e, &worker, &id(&one, "a"));
    e.complete(&fail(&admission, "hour-1", "boom")).unwrap();
    drain(&mut e);
    let two = e.submit_flow(FLOW, &manual("hour-2", t0 + HOUR)).unwrap();
    let two = id(&two, "a");
    assert_eq!(
        verdict(&mut e, &two, &worker),
        Verdict::Wait(gate("hours", "unsatisfied", false))
    );
    assert_eq!(e.explain(&two, &worker).unwrap().unwrap().hazard, None);
    // A backfill of hour 1 is a new run of the flow: it queues behind
    // hour 2, which waits for it. Both reads name the hazard.
    e.create_backfill(&every("refill", t0, 1)).unwrap();
    evaluate_and_dispatch(&mut e);
    let member = format!("refill:{}", key(t0));
    let refill = task_of(&mut e, &member, "a");
    let explained = e.explain(&refill, &worker).unwrap().unwrap();
    assert!(matches!(
        explained.verdict(),
        Verdict::Wait(Wait::RunLimit { limit: 1, .. })
    ));
    assert_eq!(explained.hazard, Some(ORDER_WAIT_WITH_RUN_LIMIT));
    let shown = waiting(&mut e, "refill");
    assert_eq!(shown.len(), 1);
    assert!(matches!(&shown[0].3, Wait::RunLimit { flow, active: 1, limit: 1 } if flow == FLOW));
    assert_eq!(
        (shown[0].0.as_str(), shown[0].1.as_str(), shown[0].4),
        (
            key(t0).as_str(),
            member.as_str(),
            Some(ORDER_WAIT_WITH_RUN_LIMIT)
        )
    );
    // A linked rerun is not limited: it repairs hour 1 and hour 2 goes on.
    let (repair, _) = e
        .rerun(
            &plan,
            &request("hour-1-repair"),
            &Rerun {
                parent: one.run.clone(),
                seeds: vec!["a".into()],
                downstream: false,
                upstream: false,
                partitions: None,
            },
        )
        .unwrap();
    let admission = admit(&mut e, &worker, &id(&repair, "a"));
    e.complete(&succeed(&admission, "hour-1-repair")).unwrap();
    drain(&mut e);
    admit(&mut e, &worker, &two);
    assert_eq!(admitted_commit(h, &two), json!("hour-1-repair"));
}

/// The tasks of the held flow, one per resolution an evaluator can take,
/// each ordered on its own stream from day 1 and skipping a definitively
/// unsatisfied predecessor. `release` writes a scope, so its exclusion can
/// be released.
const ACTIONS: [&str; 5] = ["release", "established", "repeat", "abandon", "declined"];

fn day(day: u32) -> String {
    format!("2026-01-{day:02}T00:00:00Z")
}

fn day_key(day: u32) -> String {
    format!("202601{day:02}T000000Z")
}

fn day_run(run: &str, n: u32) -> RunRequest {
    let context = json!({
        "kind": "manual",
        "key": day_key(n),
        "scheduled_at": day(n),
        "interval": {"start": if n == 1 { "2025-12-31T00:00:00Z".to_owned() } else { day(n - 1) },
            "end": day(n)},
    });
    RunRequest::with_context(Some(run.into()), crate::context_document(&context).unwrap())
}

fn held_flow() -> PlanSpec {
    ordered(
        ACTIONS
            .iter()
            .map(|name| {
                let spec = if *name == "release" {
                    super::protected::scoped(
                        name,
                        vec![super::protected::asset("wh:orders", None)],
                        false,
                    )
                } else {
                    task(name)
                };
                (
                    spec,
                    json!({"by": "interval", "after": "previous", "requires": "succeeded",
                        "otherwise": "skip", "unit": "strict", "stream": format!("s.{name}"),
                        "start": day_key(1)}),
                )
            })
            .collect(),
    )
}

fn evaluator_resolutions<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let mut values = evaluators::settings(
        &[
            "established_non_start",
            "release_exclusion",
            "authorise_repeat",
            "abandon",
        ],
        &[],
    );
    values.retain(|value| value.path != "select.task");
    let planned = e
        .plan_project(&evaluators::desired_with(values, held_flow()))
        .unwrap();
    e.apply_project(&planned.document, None, None).unwrap();
    let now = e.now_ms().unwrap();
    h.controls.freeze_clock(now + evaluators::MINUTE);
    let lost = e.register_worker("lost", "host").unwrap();
    // Day 1 loses every task: each is held. Day 2 waits on each.
    let one = e
        .submit_flow(evaluators::HELD_FLOW, &day_run("day-1", 1))
        .unwrap();
    for name in ACTIONS {
        admit(&mut e, &lost, &id(&one, name));
    }
    h.controls.advance(i64::from(LEASE) + SLACK);
    for name in ACTIONS {
        assert_eq!(e.recover_expired(&id(&one, name)).unwrap(), Recovery::Held);
    }
    let two = e
        .submit_flow(evaluators::HELD_FLOW, &day_run("day-2", 2))
        .unwrap();
    let worker = e.register_worker("worker", "host").unwrap();
    for name in ACTIONS {
        assert_eq!(
            verdict(&mut e, &id(&two, name), &worker),
            Verdict::Wait(gate(&format!("s.{name}"), "pending", true)),
            "{name}"
        );
    }
    // One evaluation per hold; each context names the order it blocks.
    let runs = evaluators::scan(h, &mut e);
    assert_eq!(runs.len(), ACTIONS.len());
    let mut by_task = BTreeMap::new();
    for run in &runs {
        let context: Json = serde_json::from_str(
            e.run_summary(run)
                .unwrap()
                .unwrap()
                .run
                .context
                .as_deref()
                .unwrap(),
        )
        .unwrap();
        let task = context["hold"]["task"].as_str().unwrap().to_owned();
        assert_eq!(
            context["order"],
            json!({"stream": format!("s.{task}"), "position": day_key(1), "waiting": 1}),
            "{task}"
        );
        by_task.insert(task, run.clone());
    }
    let actions = [
        ("release", Some(ResolutionAction::ReleaseExclusion)),
        ("established", Some(ResolutionAction::EstablishedNonStart)),
        ("repeat", Some(ResolutionAction::AuthoriseRepeat)),
        ("abandon", Some(ResolutionAction::Abandon)),
        ("declined", None),
    ];
    for (name, action) in actions {
        evaluators::answer(
            &mut e,
            &worker,
            &by_task[name],
            evaluators::decision(action, true),
        );
    }
    // Each successor reads only the state the resolution left.
    let after = |e: &mut E<B>, name: &str| verdict(e, &id(&two, name), &worker);
    assert_eq!(
        after(&mut e, "release"),
        Verdict::Wait(gate("s.release", "pending", true))
    );
    assert_eq!(
        after(&mut e, "declined"),
        Verdict::Wait(gate("s.declined", "pending", true))
    );
    for name in ["established", "repeat"] {
        assert_eq!(state(&mut e, &id(&one, name)), InvocationState::Ready);
        assert_eq!(
            after(&mut e, name),
            Verdict::Wait(gate(&format!("s.{name}"), "pending", false))
        );
    }
    assert_eq!(
        state(&mut e, &id(&one, "abandon")),
        InvocationState::Cancelled
    );
    assert_eq!(
        after(&mut e, "abandon"),
        Verdict::Settle(Settlement::GateSkipped)
    );
    let resolved = evaluators::resolutions(&mut e, &id(&one, "abandon"), 1);
    assert_eq!(
        resolved[0].actor,
        format!(
            "{}{}",
            crate::automation::recovery::ACTOR_PREFIX,
            evaluators::EVALUATOR
        )
    );
    // The released and repeated predecessors run again; their successes
    // admit the successors, citing the new commits.
    for name in ["established", "repeat"] {
        let admission = admit(&mut e, &worker, &id(&one, name));
        e.complete(&succeed(&admission, &format!("{name}-again")))
            .unwrap();
        drain(&mut e);
        let next = id(&two, name);
        admit(&mut e, &worker, &next);
        assert_eq!(admitted_commit(h, &next), json!(format!("{name}-again")));
    }
}
