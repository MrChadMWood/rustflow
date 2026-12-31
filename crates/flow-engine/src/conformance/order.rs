//! Ordered admission on every backend: guard 9 over the previous unit of
//! an ordered task's stream, across runs, engine handles and reruns.
//!
//! - W21 and P27: a failed prior day makes the next day wait, skip or fail
//!   before execution as its `otherwise` says, whoever submitted it.
//! - W22 and P28: an empty prior day satisfies `succeeded` and not
//!   `materialized`.
//! - W24: a selection cannot bypass a failed earlier day; a repair of that
//!   day satisfies it and wakes the waiter; settled decisions are kept, and
//!   a skipped day needs its own rerun.
//! - W03 (order clause): one day's success answers for the next day only.
//! - W23 (kernel): the dense predecessor of a never-requested day always
//!   waits; the sparse one is the nearest recorded unit.
//! - WP08 (cross-run): a policy generation between two days changes no
//!   fact and no start.
//! - Facts from a reconciled completion; streams and starts from a project
//!   apply; refusals of what no run can position.
//!
//! Replaces, for these clauses: the old `flow-store` daily predecessor,
//! backfill campaign predecessor and `capture_order` kernel tests.

use super::protected::{asset, lose, resolution, scoped};
use super::*;
use crate::assets::TaskAssets;
use crate::eligibility::PolicySpec;
use crate::order::{
    FAILURE_GATE_FAILED, FAILURE_GATE_UNSATISFIED, ORDER_INVALID, ORDER_POSITION_MISSING,
    ORDER_START_DIFFERS, ORDER_STREAM_REQUIRED,
};
use crate::project::{Desired, DesiredFlow, Value};
use flow_store_api::orders::{OrderDecisionKind, OrderDecisionRow, OrderFact};
use serde_json::{Value as Json, json};
use std::collections::BTreeMap;

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "a_failed_prior_day_makes_the_next_wait_skip_or_fail_across_runs_and_engines",
            failed_prior_day,
        ),
        (
            "an_empty_prior_day_satisfies_succeeded_but_not_materialized",
            empty_prior_day,
        ),
        (
            "a_selection_cannot_bypass_a_failed_day_and_a_repair_of_it_wakes_the_next",
            selection_and_repair,
        ),
        (
            "one_days_success_answers_only_for_the_next_day_from_the_start_boundary",
            next_day_only,
        ),
        (
            "a_dense_predecessor_never_requested_waits_and_a_sparse_one_is_the_nearest_recorded",
            dense_and_sparse,
        ),
        (
            "a_policy_generation_between_two_days_changes_no_fact_or_start",
            policy_generation,
        ),
        (
            "a_reconciled_completion_writes_its_unit_facts",
            reconciled_facts,
        ),
        (
            "a_project_apply_creates_each_ordered_streams_start_once",
            project_streams,
        ),
        ("runs_that_position_no_unit_are_refused", refused_orders),
    ]
}

/// Far beyond any real elapsed time of a case (see `SLACK`).
const RECHECK: u32 = 600_000;

pub(super) fn limits() -> Limits {
    Limits {
        gate_recheck_ms: RECHECK,
        ..Limits::default()
    }
}

pub(super) fn key(day: u32) -> String {
    format!("202601{day:02}T000000Z")
}

pub(super) fn at(day: u32) -> String {
    format!("2026-01-{day:02}T00:00:00Z")
}

/// The tick before day `day`'s: day 1's is the last of December.
pub(super) fn before(day: u32) -> String {
    if day == 1 {
        "2025-12-31T00:00:00Z".into()
    } else {
        at(day - 1)
    }
}

/// A daily schedule's run for `day`: its interval starts at the previous
/// day's tick.
pub(super) fn day(run: &str, day: u32) -> RunRequest {
    let context = json!({
        "automation": "daily",
        "kind": "schedule",
        "key": key(day),
        "scheduled_at": at(day),
        "interval": {"start": before(day), "end": at(day)},
    });
    RunRequest::with_context(Some(run.into()), crate::context_document(&context).unwrap())
}

/// An interval order on `stream` starting at day 1.
pub(super) fn order(stream: &str, requires: &str, otherwise: &str) -> Json {
    json!({"by": "interval", "after": "previous", "requires": requires,
        "otherwise": otherwise, "unit": "strict", "stream": stream, "start": key(1)})
}

pub(super) fn ordered(tasks: Vec<(TaskSpec, Json)>) -> PlanSpec {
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

pub(super) fn decisions<B: Backend>(
    h: &mut Harness<B>,
    run: &str,
    task: &str,
) -> Vec<OrderDecisionRow> {
    let mut store = h.connect();
    let mut tx = store.begin(Intent::Read).unwrap();
    tx.load_order_decisions(run, Some(task)).unwrap()
}

pub(super) fn tree(row: &OrderDecisionRow) -> Json {
    serde_json::from_str(&row.gates).unwrap()
}

pub(super) fn stream<B: Backend>(
    h: &mut Harness<B>,
    name: &str,
) -> Option<flow_store_api::orders::OrderStreamRow> {
    let mut store = h.connect();
    let mut tx = store.begin(Intent::Read).unwrap();
    tx.load_order_stream(name).unwrap()
}

pub(super) fn unit<B: Backend>(
    h: &mut Harness<B>,
    stream: &str,
    position: &str,
) -> Option<flow_store_api::orders::OrderUnitRow> {
    let mut store = h.connect();
    let mut tx = store.begin(Intent::Read).unwrap();
    tx.load_order_units(stream, None, 100)
        .unwrap()
        .into_iter()
        .find(|row| row.position == position)
}

pub(super) fn waits(subject: &str, reason: &'static str) -> Verdict {
    Verdict::Wait(Wait::Gate {
        subject: format!("previous:{subject}"),
        reason,
        held: false,
    })
}

pub(super) fn invalid<T: std::fmt::Debug>(result: Result<T>) -> Vec<&'static str> {
    match result {
        Err(Error::Invalid(found)) => found.iter().map(|d| d.code).collect(),
        other => panic!("expected a refusal, got {other:?}"),
    }
}

/// The admission of `at` and its one retained decision, which must admit.
pub(super) fn admitted<B: Backend>(
    h: &mut Harness<B>,
    e: &mut E<B>,
    worker: &str,
    at: &InvocationId,
) -> (Admission, Json) {
    let admission = admit(e, worker, at);
    let kept = decisions(h, &at.run, &at.task);
    let last = kept.last().expect("an admission keeps its decision");
    assert_eq!(
        (last.kind, last.epoch),
        (OrderDecisionKind::Admitted, admission.fence.epoch)
    );
    (admission, tree(last))
}

fn failed_prior_day<B: Backend>(h: &mut Harness<B>) {
    let plan = ordered(vec![
        (task("w"), order("waits", "succeeded", "wait")),
        (task("s"), order("skips", "succeeded", "skip")),
        (task("f"), order("fails", "succeeded", "fail")),
    ]);
    // Day 1 runs on one engine handle; day 2 is submitted and decided on
    // another, as another node would.
    let mut first = h.engine_with(limits());
    let one = first.register_worker("east", "host").unwrap();
    let day1 = first.submit(&plan, &day("day1", 1)).unwrap();
    assert_eq!(
        row(&mut first, &id(&day1, "w")).gate,
        format!(
            r#"{{"order":{{"after":"previous","is":"succeeded","otherwise":"wait","position":"{}","previous":"{}","stream":"waits","unit":"strict"}}}}"#,
            key(1),
            "20251231T000000Z"
        )
    );
    for name in ["w", "s", "f"] {
        let (admission, decided) = admitted(h, &mut first, &one, &id(&day1, name));
        assert_eq!(decided["reason"], "start_boundary", "{name}");
        first
            .complete(&fail(&admission, &format!("day1-{name}"), "boom"))
            .unwrap();
        assert_eq!(state(&mut first, &id(&day1, name)), InvocationState::Failed);
    }

    let mut second = h.engine_with(limits());
    let two = second.register_worker("west", "host").unwrap();
    let day2 = second.submit(&plan, &day("day2", 2)).unwrap();
    // `wait` waits for a repair, parked, without a decision.
    let w = id(&day2, "w");
    assert_eq!(
        verdict(&mut second, &w, &two),
        waits("waits", "unsatisfied")
    );
    assert!(claim(&mut second, &two, &w).is_none());
    assert_eq!(row(&mut second, &w).state, InvocationState::Ready);
    assert!(decisions(h, &day2.run, "w").is_empty());
    // `skip` and `fail` settle before any dispatch, each with its decision.
    for (name, settlement, settled, failure, kind) in [
        (
            "s",
            Settlement::GateSkipped,
            InvocationState::Skipped,
            FAILURE_GATE_UNSATISFIED,
            OrderDecisionKind::Skipped,
        ),
        (
            "f",
            Settlement::GateFailed,
            InvocationState::UpstreamFailed,
            FAILURE_GATE_FAILED,
            OrderDecisionKind::Failed,
        ),
    ] {
        let at = id(&day2, name);
        assert_eq!(verdict(&mut second, &at, &two), Verdict::Settle(settlement));
        assert!(claim(&mut second, &two, &at).is_none());
        let stored = row(&mut second, &at);
        assert_eq!(
            (stored.state, stored.failure.as_deref(), stored.epoch),
            (settled, Some(failure), 0),
            "{name}"
        );
        let kept = decisions(h, &day2.run, name);
        assert_eq!(kept.len(), 1, "{name}");
        assert_eq!(kept[0].kind, kind);
        let decided = tree(&kept[0]);
        assert_eq!(decided["reason"], "unsatisfied");
        assert_eq!(decided["lacking"], "succeeded");
        assert_eq!(decided["predecessor"], key(1));
    }
    // A settled day has no facts either: day 3 settles the same way.
    let day3 = first.submit(&plan, &day("day3", 3)).unwrap();
    assert_eq!(
        verdict(&mut first, &id(&day3, "s"), &one),
        Verdict::Settle(Settlement::GateSkipped)
    );
    assert_eq!(
        verdict(&mut first, &id(&day3, "f"), &one),
        Verdict::Settle(Settlement::GateFailed)
    );
    // Day 3 waits on day 2, which itself waits: pending, not unsatisfied.
    assert_eq!(
        verdict(&mut first, &id(&day3, "w"), &one),
        waits("waits", "pending")
    );
}

/// `name` may record `asset` (an optional slot).
fn poll(name: &str) -> TaskSpec {
    let mut poll = task(name);
    poll.outputs = vec![SlotContract {
        slot: "asset.0".into(),
        codec_contract: codec(),
        required: false,
        keyed: false,
    }];
    poll
}

fn empty_prior_day<B: Backend>(h: &mut Harness<B>) {
    let mut plan = ordered(vec![
        (poll("counts"), order("counts", "succeeded", "skip")),
        (poll("loads"), order("loads", "materialized", "skip")),
        (poll("full"), order("full", "materialized", "skip")),
    ]);
    for (name, asset) in [
        ("counts", "sales:counts"),
        ("loads", "sales:loads"),
        ("full", "sales:full"),
    ] {
        plan.assets.insert(
            name.into(),
            TaskAssets {
                outputs: BTreeMap::from([(asset.into(), "asset.0".into())]),
                checks: BTreeMap::new(),
                partitions: None,
                expands: None,
            },
        );
    }
    let mut e = h.engine_with(limits());
    let worker = e.register_worker("worker", "host").unwrap();
    let day1 = e.submit(&plan, &day("day1", 1)).unwrap();
    for name in ["counts", "loads", "full"] {
        let (admission, _) = admitted(h, &mut e, &worker, &id(&day1, name));
        let mut done = succeed(&admission, &format!("day1-{name}"));
        // Only `full` wrote rows on day 1.
        done.outputs = if name == "full" {
            vec![Output::inline("asset.0", &codec(), *b"[1]")]
        } else {
            Vec::new()
        };
        e.complete(&done).unwrap();
    }
    let facts = |h: &mut Harness<B>, stream: &str| unit(h, stream, &key(1)).unwrap().facts;
    assert_eq!(facts(h, "counts"), [OrderFact::Succeeded]);
    assert_eq!(facts(h, "loads"), [OrderFact::Succeeded]);
    assert_eq!(
        facts(h, "full"),
        [
            OrderFact::Checked,
            OrderFact::Materialized,
            OrderFact::Succeeded
        ]
    );
    let owner = unit(h, "counts", &key(1)).unwrap();
    assert_eq!(
        (owner.commit.as_deref(), owner.run.as_deref()),
        (Some("day1-counts"), Some(day1.run.as_str()))
    );

    let day2 = e.submit(&plan, &day("day2", 2)).unwrap();
    let (_, decided) = admitted(h, &mut e, &worker, &id(&day2, "counts"));
    assert_eq!(decided["reason"], "satisfied");
    assert_eq!(decided["commit"], "day1-counts");
    let (_, decided) = admitted(h, &mut e, &worker, &id(&day2, "full"));
    assert_eq!(
        decided["facts"],
        json!(["checked", "materialized", "succeeded"])
    );
    let loads = id(&day2, "loads");
    assert_eq!(
        verdict(&mut e, &loads, &worker),
        Verdict::Settle(Settlement::GateSkipped)
    );
    assert!(claim(&mut e, &worker, &loads).is_none());
    let kept = decisions(h, &day2.run, "loads");
    assert_eq!(kept[0].kind, OrderDecisionKind::Skipped);
    assert_eq!(tree(&kept[0])["lacking"], "materialized");
    assert_eq!(state(&mut e, &loads), InvocationState::Skipped);
}

pub(super) fn rerun(parent: &Submitted, seeds: &[&str]) -> Rerun {
    Rerun {
        parent: parent.run.clone(),
        seeds: seeds.iter().map(|seed| (*seed).into()).collect(),
        downstream: false,
        upstream: false,
        partitions: None,
    }
}

fn selection_and_repair<B: Backend>(h: &mut Harness<B>) {
    let loads = ordered(vec![(task("load"), order("loads", "succeeded", "wait"))]);
    let skips = ordered(vec![(task("skip"), order("skips", "succeeded", "skip"))]);
    let mut e = h.engine_with(limits());
    let worker = e.register_worker("worker", "host").unwrap();
    let mut day1 = Vec::new();
    for (plan, name) in [(&loads, "load"), (&skips, "skip")] {
        let run = e.submit(plan, &day(&format!("{name}-day1"), 1)).unwrap();
        let admission = admit(&mut e, &worker, &id(&run, name));
        e.complete(&fail(&admission, &format!("{name}-day1"), "boom"))
            .unwrap();
        day1.push(run);
    }
    let load2 = e.submit(&loads, &day("load-day2", 2)).unwrap();
    let skip2 = e.submit(&skips, &day("skip-day2", 2)).unwrap();
    assert_eq!(
        verdict(&mut e, &id(&load2, "load"), &worker),
        waits("loads", "unsatisfied")
    );
    assert!(claim(&mut e, &worker, &id(&load2, "load")).is_none());
    assert!(claim(&mut e, &worker, &id(&skip2, "skip")).is_none());
    assert_eq!(state(&mut e, &id(&skip2, "skip")), InvocationState::Skipped);

    // Selecting day 2 again cannot bypass day 1: a rerun of the waiting
    // day is refused, and another run of day 2 occupies its unit and
    // decides the same way.
    assert_eq!(
        invalid(e.rerun(
            &loads,
            &request("load-day2-rerun"),
            &rerun(&load2, &["load"])
        )),
        ["RERUN_UNCERTAIN"]
    );
    let again = e.submit(&loads, &day("load-day2-again", 2)).unwrap();
    let again = id(&again, "load");
    assert_eq!(
        row(&mut e, &again).gate,
        row(&mut e, &id(&load2, "load")).gate
    );
    assert_eq!(
        verdict(&mut e, &again, &worker),
        waits("loads", "unsatisfied")
    );

    // A repair of day 1 occupies day 1: while it runs, day 2 is pending
    // (the parked day 2 run shows its recheck time instead).
    let (repair, _) = e
        .rerun(
            &loads,
            &request("load-day1-repair"),
            &rerun(&day1[0], &["load"]),
        )
        .unwrap();
    let repair = id(&repair, "load");
    assert_eq!(verdict(&mut e, &again, &worker), waits("loads", "pending"));
    assert!(matches!(
        verdict(&mut e, &id(&load2, "load"), &worker),
        Verdict::Wait(Wait::NotBefore(_))
    ));
    let (admission, decided) = admitted(h, &mut e, &worker, &repair);
    assert_eq!(decided["reason"], "start_boundary");
    assert_eq!(verdict(&mut e, &again, &worker), waits("loads", "pending"));
    e.complete(&succeed(&admission, "load-day1-repair"))
        .unwrap();
    // Its facts landed and woke the parked waiters: no recheck needed.
    for waiter in [id(&load2, "load"), again] {
        let (_, decided) = admitted(h, &mut e, &worker, &waiter);
        assert_eq!(decided["commit"], "load-day1-repair");
    }
    // The original failure and its decision are history, kept.
    assert_eq!(
        state(&mut e, &id(&day1[0], "load")),
        InvocationState::Failed
    );
    assert_eq!(decisions(h, &day1[0].run, "load").len(), 1);

    // A skipped day stays skipped after its predecessor's repair, decision
    // kept; it needs its own rerun.
    let (repair, _) = e
        .rerun(
            &skips,
            &request("skip-day1-repair"),
            &rerun(&day1[1], &["skip"]),
        )
        .unwrap();
    let admission = admit(&mut e, &worker, &id(&repair, "skip"));
    e.complete(&succeed(&admission, "skip-day1-repair"))
        .unwrap();
    assert_eq!(state(&mut e, &id(&skip2, "skip")), InvocationState::Skipped);
    let kept = decisions(h, &skip2.run, "skip");
    assert_eq!(kept.len(), 1);
    assert_eq!(kept[0].kind, OrderDecisionKind::Skipped);
    let (rerun2, _) = e
        .rerun(
            &skips,
            &request("skip-day2-rerun"),
            &rerun(&skip2, &["skip"]),
        )
        .unwrap();
    let (_, decided) = admitted(h, &mut e, &worker, &id(&rerun2, "skip"));
    assert_eq!(decided["commit"], "skip-day1-repair");
}

fn next_day_only<B: Backend>(h: &mut Harness<B>) {
    let plan = ordered(vec![(task("poll"), order("polls", "succeeded", "skip"))]);
    let mut e = h.engine_with(limits());
    let worker = e.register_worker("worker", "host").unwrap();
    let day1 = e.submit(&plan, &day("day1", 1)).unwrap();
    let day2 = e.submit(&plan, &day("day2", 2)).unwrap();
    // Day 1 not yet attempted: day 2 waits, whatever `otherwise` says.
    let poll2 = id(&day2, "poll");
    assert_eq!(verdict(&mut e, &poll2, &worker), waits("polls", "pending"));
    assert!(claim(&mut e, &worker, &poll2).is_none());
    let (admission, decided) = admitted(h, &mut e, &worker, &id(&day1, "poll"));
    assert_eq!(decided["reason"], "start_boundary");
    assert_eq!(decided["start"], key(1));
    e.complete(&succeed(&admission, "day1-poll")).unwrap();
    // Day 1's success answers for day 2 (woken) and never for day 3.
    let day3 = e.submit(&plan, &day("day3", 3)).unwrap();
    let (running, decided) = admitted(h, &mut e, &worker, &poll2);
    assert_eq!(decided["commit"], "day1-poll");
    assert_eq!(decided["predecessor"], key(1));
    let poll3 = id(&day3, "poll");
    assert_eq!(verdict(&mut e, &poll3, &worker), waits("polls", "pending"));
    e.complete(&succeed(&running, "day2-poll")).unwrap();
    let (_, decided) = admitted(h, &mut e, &worker, &poll3);
    assert_eq!(decided["commit"], "day2-poll");

    // A stream without a start waits for one.
    let mut unstarted = order("unstarted", "succeeded", "skip");
    unstarted.as_object_mut().unwrap().remove("start");
    let plan = ordered(vec![(task("idle"), unstarted)]);
    let run = e.submit(&plan, &day("idle-day1", 1)).unwrap();
    assert!(stream(h, "unstarted").is_none());
    let idle = id(&run, "idle");
    assert_eq!(
        verdict(&mut e, &idle, &worker),
        waits("unstarted", "no_start_boundary")
    );
    assert!(claim(&mut e, &worker, &idle).is_none());
}

fn dense_and_sparse<B: Backend>(h: &mut Harness<B>) {
    let mut sparse = order("sparse", "succeeded", "skip");
    sparse["after"] = json!("recorded");
    let plan = ordered(vec![
        (task("dense"), order("dense", "succeeded", "skip")),
        (task("sparse"), sparse),
    ]);
    let mut e = h.engine_with(limits());
    let worker = e.register_worker("worker", "host").unwrap();
    let day1 = e.submit(&plan, &day("day1", 1)).unwrap();
    for name in ["dense", "sparse"] {
        let admission = admit(&mut e, &worker, &id(&day1, name));
        e.complete(&succeed(&admission, &format!("day1-{name}")))
            .unwrap();
    }
    // Day 2 is never requested.
    let day3 = e.submit(&plan, &day("day3", 3)).unwrap();
    assert!(unit(h, "dense", &key(2)).is_none());
    let dense = id(&day3, "dense");
    assert_eq!(verdict(&mut e, &dense, &worker), waits("dense", "missing"));
    assert!(claim(&mut e, &worker, &dense).is_none());
    assert_eq!(state(&mut e, &dense), InvocationState::Ready);
    let (_, decided) = admitted(h, &mut e, &worker, &id(&day3, "sparse"));
    assert_eq!(decided["predecessor"], key(1));
    assert_eq!(decided["commit"], "day1-sparse");

    // Explicit positions order only by what was recorded.
    let batches = ordered(vec![(
        task("batch"),
        json!({"by": "explicit", "after": "recorded", "requires": "succeeded",
            "otherwise": "skip", "unit": "strict", "stream": "batches", "start": "b001"}),
    )]);
    let explicit = |run: &str, key: &str| {
        RunRequest::with_context(
            Some(run.into()),
            crate::context_document(&json!({"kind": "manual", "key": key})).unwrap(),
        )
    };
    let first = e.submit(&batches, &explicit("b1", "b001")).unwrap();
    let third = e.submit(&batches, &explicit("b3", "b003")).unwrap();
    let batch3 = id(&third, "batch");
    assert_eq!(
        verdict(&mut e, &batch3, &worker),
        waits("batches", "pending")
    );
    let (admission, decided) = admitted(h, &mut e, &worker, &id(&first, "batch"));
    assert_eq!(decided["reason"], "start_boundary");
    assert_eq!(decided["predecessor"], Json::Null);
    e.complete(&succeed(&admission, "b001")).unwrap();
    let (_, decided) = admitted(h, &mut e, &worker, &batch3);
    assert_eq!(
        (decided["predecessor"].clone(), decided["commit"].clone()),
        (json!("b001"), json!("b001"))
    );
}

fn policy_generation<B: Backend>(h: &mut Harness<B>) {
    let plan = ordered(vec![(task("o_a"), order("chain", "succeeded", "fail"))]);
    let routed = |pool: &str| {
        PolicySpec::parse(
            json!({"task_routes": {"o_a": {"pools": [pool]}}})
                .to_string()
                .as_bytes(),
        )
        .unwrap()
    };
    let mut e = h.engine_with(limits());
    let east = e
        .register_worker_with("east", "h", r#"{"pools":["east"]}"#)
        .unwrap();
    let west = e
        .register_worker_with("west", "h", r#"{"pools":["west"]}"#)
        .unwrap();
    e.publish_policy(&routed("east"), None).unwrap();
    let day1 = e.submit(&plan, &day("day1", 1)).unwrap();
    let admission = admit(&mut e, &east, &id(&day1, "o_a"));
    e.complete(&succeed(&admission, "day1-o_a")).unwrap();
    let before = (
        stream(h, "chain").unwrap(),
        unit(h, "chain", &key(1)).unwrap(),
    );

    // A new generation moves the task to another pool.
    e.publish_policy(&routed("west"), Some(1)).unwrap();
    assert_eq!(
        (
            stream(h, "chain").unwrap(),
            unit(h, "chain", &key(1)).unwrap()
        ),
        before
    );
    let day2 = e.submit(&plan, &day("day2", 2)).unwrap();
    assert!(matches!(
        e.claim(&east, &Selector::only(&id(&day2, "o_a")), LEASE),
        Err(Error::Refused(_))
    ));
    let (_, decided) = admitted(h, &mut e, &west, &id(&day2, "o_a"));
    assert_eq!(decided["commit"], "day1-o_a");
    assert_eq!(decided["start"], key(1));
}

fn reconciled_facts<B: Backend>(h: &mut Harness<B>) {
    let plan = ordered(vec![(
        scoped("export", vec![asset("wh:orders", Some("d1"))], true),
        order("exports", "succeeded", "skip"),
    )]);
    let next = ordered(vec![(
        task("export"),
        order("exports", "succeeded", "skip"),
    )]);
    let mut e = h.engine_with(limits());
    let worker = e.register_worker("worker", "host").unwrap();
    let day1 = e.submit(&plan, &day("day1", 1)).unwrap();
    let export = id(&day1, "export");
    let lost = lose(h, &mut e, &worker, &export);
    let day2 = e.submit(&next, &day("day2", 2)).unwrap();
    let held = Verdict::Wait(Wait::Gate {
        subject: "previous:exports".into(),
        reason: "pending",
        held: true,
    });
    assert_eq!(verdict(&mut e, &id(&day2, "export"), &worker), held);
    e.resolve(&resolution(
        &export,
        1,
        Resolve::ReconcileCompletion(Box::new(succeed(&lost, "export-1"))),
    ))
    .unwrap();
    let owner = unit(h, "exports", &key(1)).unwrap();
    assert_eq!(
        (owner.facts, owner.commit.as_deref()),
        (vec![OrderFact::Succeeded], Some("export-1"))
    );
    let (_, decided) = admitted(h, &mut e, &worker, &id(&day2, "export"));
    assert_eq!(decided["commit"], "export-1");
}

fn value(path: &str, value: Json) -> Value {
    Value {
        path: path.into(),
        value,
        origin: "derived".into(),
        source: "rflow.yaml:3".into(),
    }
}

fn project(start: Option<&str>) -> Desired {
    let mut declared = json!({"by": "interval", "after": "previous", "requires": "succeeded",
        "otherwise": "wait", "unit": "strict"});
    if let Some(start) = start {
        declared["start"] = json!(start);
    }
    let mut undated = declared.clone();
    undated.as_object_mut().unwrap().remove("start");
    Desired {
        project: "sales".into(),
        target: "prod".into(),
        namespace: "deployment".into(),
        flows: vec![DesiredFlow {
            name: "etl.daily".into(),
            plan: ordered(vec![(task("load"), declared), (task("later"), undated)]),
            values: vec![
                value("file", json!("flows/daily.py")),
                value("tasks.load.order.start", json!(key(3))),
            ],
        }],
        policy: PolicySpec::parse(b"{}").unwrap(),
        policy_values: Vec::new(),
        resources: Vec::new(),
        warnings: Vec::new(),
        on_missing: Default::default(),
        take_ownership: false,
        automations: Vec::new(),
        automation_on_missing: crate::project::OnMissing::Retire,
        partitions: Default::default(),
    }
}

fn project_streams<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine_with(limits());
    let planned = e.plan_project(&project(None)).unwrap();
    e.apply_project(&planned.document, None, None).unwrap();
    // The derived start of the flow's values; a task with none starts at
    // the creating apply's time.
    let load = stream(h, "task:etl.daily.load").unwrap();
    assert_eq!(load.start, Some(key(3)));
    let later = stream(h, "task:etl.daily.later").unwrap();
    assert_eq!(
        later.start,
        Some(crate::order::position_at(later.created_at_ms))
    );
    // A declared start that differs warns and changes nothing.
    let moved = e.plan_project(&project(Some(&key(5)))).unwrap();
    let parsed: Json = serde_json::from_slice(&moved.document).unwrap();
    let warned: Vec<&Json> = parsed["warnings"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|w| w["code"] == ORDER_START_DIFFERS)
        .collect();
    assert_eq!(warned.len(), 1);
    assert_eq!(
        (warned[0]["stream"].clone(), warned[0]["stored"].clone()),
        (json!("task:etl.daily.load"), json!(key(3)))
    );
    e.apply_project(&moved.document, None, None).unwrap();
    assert_eq!(stream(h, "task:etl.daily.load").unwrap(), load);

    // A run of the flow occupies the derived stream.
    let worker = e.register_worker("worker", "host").unwrap();
    let day3 = e.submit_flow("etl.daily", &day("day3", 3)).unwrap();
    assert!(unit(h, "task:etl.daily.load", &key(3)).is_some());
    let (_, decided) = admitted(h, &mut e, &worker, &id(&day3, "load"));
    assert_eq!(decided["reason"], "start_boundary");
    let day4 = e.submit_flow("etl.daily", &day("day4", 4)).unwrap();
    assert_eq!(
        verdict(&mut e, &id(&day4, "load"), &worker),
        waits("task:etl.daily.load", "pending")
    );
}

fn refused_orders<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine_with(limits());
    let plan = ordered(vec![(task("load"), order("loads", "succeeded", "wait"))]);
    // No tick context: no position.
    assert_eq!(
        invalid(e.submit(&plan, &request("plain"))),
        [ORDER_POSITION_MISSING]
    );
    // A derived stream needs a registered flow.
    let mut derived = order("loads", "succeeded", "wait");
    derived.as_object_mut().unwrap().remove("stream");
    let plan = ordered(vec![(task("load"), derived)]);
    assert_eq!(
        invalid(e.submit(&plan, &day("day1", 1))),
        [ORDER_STREAM_REQUIRED]
    );
    // Malformed declarations and unknown tasks.
    for declared in [
        json!({"by": "explicit", "after": "previous"}),
        json!({"unit": "batch"}),
        json!({"by": "region"}),
        json!({"group": ["region"]}),
        json!({"otherwise": "later"}),
        json!({"start": "tomorrow"}),
    ] {
        let plan = ordered(vec![(task("load"), declared.clone())]);
        assert_eq!(
            invalid(e.submit(&plan, &day("day1", 1))),
            [ORDER_INVALID],
            "{declared}"
        );
    }
    let mut plan = plan_of(vec![task("load")]);
    plan.order
        .insert("ghost".into(), order("loads", "succeeded", "wait"));
    assert_eq!(invalid(e.submit(&plan, &day("day1", 1))), [ORDER_INVALID]);
    // Nothing was written for any refused run.
    assert!(stream(h, "loads").is_none());
}
