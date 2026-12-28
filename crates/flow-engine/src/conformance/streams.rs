//! The operator surface of ordered streams on every backend: the start
//! and pass marks, their replay and conflict rules, the stream reads, a
//! run's retained decisions and the run context of a manual tick.
//!
//! - W24 (seed and pass): a stream with no start admits nothing until an
//!   operator starts it; a passed failed day lets the next day through
//!   while the failure and its decisions stay; a pass of a day nobody
//!   requested fills a gap; a later success keeps the mark.
//! - A mark cannot bypass guards 10 and 12: a passed predecessor still
//!   leaves the successor behind another run's write scope reservation and
//!   behind a once admission another run consumed.
//!
//! Replaces, for these clauses: the old `flow-cli` ordered status operator
//! and `schedule_orders` seed tests.

use super::order::{
    admitted, at, day, decisions, invalid, key, limits, order, ordered, stream, tree, unit, waits,
};
use super::protected::{asset, scoped};
use super::*;
use crate::automation::schedule::SCHEDULE_NOT_A_TICK;
use crate::automation::started::StartedBy;
use crate::order::{
    MarkAction, MarkRequest, ORDER_MARK_SUPERSEDED, ORDER_STREAM_UNKNOWN, ORDER_UNIT_PASSED,
};
use crate::project::canonical;
use crate::streams::{SCHEDULE_FLOW_MISMATCH, SCHEDULE_NOT_FOUND};
use flow_core::tick;
use flow_store_api::orders::{OrderDecisionKind, OrderFact, OrderMarkAction};
use serde_json::{Value as Json, json};
use std::collections::BTreeMap;

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "an_operator_start_seeds_a_stream_and_a_pass_lets_the_next_day_through",
            seed_and_pass,
        ),
        (
            "marks_replay_conflict_and_refuse_evaluator_actors",
            mark_rules,
        ),
        (
            "a_passed_predecessor_cannot_bypass_write_scopes_or_once_admissions",
            marks_keep_guards,
        ),
        (
            "streams_list_and_show_units_marks_and_waiting_occupants",
            stream_reads,
        ),
        (
            "a_manual_run_at_a_schedule_tick_occupies_that_ticks_unit",
            manual_tick,
        ),
    ]
}

fn mark(stream: &str, action: MarkAction, reason: &str) -> MarkRequest {
    MarkRequest {
        stream: stream.into(),
        action,
        actor: "operator".into(),
        explanation: reason.into(),
    }
}

fn start(stream: &str, day: u32, reason: &str) -> MarkRequest {
    mark(stream, MarkAction::Start { at: key(day) }, reason)
}

fn pass(stream: &str, day: u32, reason: &str) -> MarkRequest {
    mark(stream, MarkAction::Pass { position: key(day) }, reason)
}

fn unstarted(stream: &str, requires: &str, otherwise: &str) -> Json {
    let mut declared = order(stream, requires, otherwise);
    declared.as_object_mut().unwrap().remove("start");
    declared
}

fn code<T: std::fmt::Debug>(result: Result<T>) -> &'static str {
    invalid(result)[0]
}

fn seed_and_pass<B: Backend>(h: &mut Harness<B>) {
    let plan = ordered(vec![(
        task("load"),
        unstarted("loads", "succeeded", "wait"),
    )]);
    let mut e = h.engine_with(limits());
    let worker = e.register_worker("worker", "host").unwrap();
    let day1 = e.submit(&plan, &day("day1", 1)).unwrap();
    let load1 = id(&day1, "load");
    // No start: nothing is admitted, and the claim parks the waiter.
    assert_eq!(
        verdict(&mut e, &load1, &worker),
        waits("loads", "no_start_boundary")
    );
    assert!(claim(&mut e, &worker, &load1).is_none());
    assert!(stream(h, "loads").is_none());

    // The explicit seed creates the stream and wakes the parked day.
    let seeded = e.mark_stream(&start("loads", 1, "first day")).unwrap();
    assert!(!seeded.replayed);
    assert_eq!(seeded.mark.action, OrderMarkAction::Start);
    let row = stream(h, "loads").unwrap();
    assert_eq!(row.start, Some(key(1)));
    assert_eq!(seeded.stream, Some(row));
    let (admission, decided) = admitted(h, &mut e, &worker, &load1);
    assert_eq!(decided["reason"], "start_boundary");
    e.complete(&fail(&admission, "day1-load", "boom")).unwrap();

    // Day 2 waits on the failed day 1 until an operator passes it.
    let day2 = e.submit(&plan, &day("day2", 2)).unwrap();
    let load2 = id(&day2, "load");
    assert_eq!(
        verdict(&mut e, &load2, &worker),
        waits("loads", "unsatisfied")
    );
    assert!(claim(&mut e, &worker, &load2).is_none());
    let passed = e
        .mark_stream(&pass("loads", 1, "restated by hand"))
        .unwrap();
    let passed_unit = passed.unit.clone().unwrap();
    assert_eq!(passed_unit.facts, vec![OrderFact::Passed]);
    assert_eq!(unit(h, "loads", &key(1)).unwrap(), passed_unit);
    // Woken by the pass: no recheck needed.
    let (admission, decided) = admitted(h, &mut e, &worker, &load2);
    assert_eq!(decided["facts"], json!(["passed"]));
    e.complete(&succeed(&admission, "day2-load")).unwrap();
    // The failure and its decision are history, kept.
    assert_eq!(state(&mut e, &load1), InvocationState::Failed);
    assert_eq!(decisions(h, &day1.run, "load").len(), 1);

    // A gap: day 3 was never requested, so day 4 waits whatever it says;
    // a pass of day 3 creates its unit and lets day 4 through.
    let day4 = e.submit(&plan, &day("day4", 4)).unwrap();
    let load4 = id(&day4, "load");
    assert_eq!(verdict(&mut e, &load4, &worker), waits("loads", "missing"));
    assert!(unit(h, "loads", &key(3)).is_none());
    e.mark_stream(&pass("loads", 3, "no data that day"))
        .unwrap();
    let gap = unit(h, "loads", &key(3)).unwrap();
    assert_eq!((gap.facts, gap.commit), (vec![OrderFact::Passed], None));
    let (_, decided) = admitted(h, &mut e, &worker, &load4);
    assert_eq!(decided["predecessor"], key(3));

    // A later success of a passed day keeps the mark beside its facts.
    let (repair, _) = e
        .rerun(
            &plan,
            &request("day1-repair"),
            &Rerun {
                parent: day1.run.clone(),
                seeds: vec!["load".into()],
                downstream: false,
                upstream: false,
                partitions: None,
            },
        )
        .unwrap();
    let admission = admit(&mut e, &worker, &id(&repair, "load"));
    e.complete(&succeed(&admission, "day1-repair")).unwrap();
    let repaired = unit(h, "loads", &key(1)).unwrap();
    assert_eq!(
        (repaired.facts, repaired.commit.as_deref()),
        (
            vec![OrderFact::Passed, OrderFact::Succeeded],
            Some("day1-repair")
        )
    );

    // The run's retained decision, on the pass.
    let retained = decisions(h, &day2.run, "load");
    assert_eq!(retained.len(), 1);
    assert_eq!(retained[0].kind, OrderDecisionKind::Admitted);
    assert_eq!(tree(&retained[0])["facts"], json!(["passed"]));
}

fn mark_rules<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine_with(limits());
    // A pass needs a stream.
    assert_eq!(
        code(e.mark_stream(&pass("ghost", 1, "nothing"))),
        ORDER_STREAM_UNKNOWN
    );
    // Starts: the one in effect replays; a later start moves the boundary;
    // repeating the superseded one is refused.
    let first = e.mark_stream(&start("s", 1, "seed")).unwrap();
    let again = e.mark_stream(&start("s", 1, "seed")).unwrap();
    assert!(again.replayed);
    assert_eq!(again.mark, first.mark);
    let moved = e.mark_stream(&start("s", 3, "skip the gap")).unwrap();
    assert!(!moved.replayed);
    assert_eq!(stream(h, "s").unwrap().start, Some(key(3)));
    assert_eq!(
        code(e.mark_stream(&start("s", 1, "seed"))),
        ORDER_MARK_SUPERSEDED
    );
    e.mark_stream(&start("s", 1, "back to the first day"))
        .unwrap();
    assert_eq!(stream(h, "s").unwrap().start, Some(key(1)));
    // Passes: one per unit; the identical one replays.
    let passed = e.mark_stream(&pass("s", 2, "checked by hand")).unwrap();
    let replayed = e.mark_stream(&pass("s", 2, "checked by hand")).unwrap();
    assert!(replayed.replayed);
    assert_eq!(replayed.mark, passed.mark);
    assert_eq!(
        code(e.mark_stream(&pass("s", 2, "another reason"))),
        ORDER_UNIT_PASSED
    );
    // A recovery evaluator cannot mark, and the audit text is checked.
    let mut automatic = pass("s", 4, "evaluated");
    automatic.actor = "evaluator:fix".into();
    assert_eq!(
        code(e.mark_stream(&automatic)),
        crate::automation::recovery::RESOLUTION_ACTOR_RESERVED
    );
    for bad in [
        MarkRequest {
            actor: "two words".into(),
            ..pass("s", 4, "x")
        },
        pass("s", 4, " "),
        mark(
            "s",
            MarkAction::Pass {
                position: "".into(),
            },
            "x",
        ),
        mark("Not valid!", MarkAction::Start { at: key(1) }, "x"),
    ] {
        rejected(e.mark_stream(&bad), Rejection::Invalid);
    }
    // Every recorded mark, oldest first; the unit keeps one pass.
    let marks = e.show_stream("s", None, None, 10).unwrap().unwrap().marks;
    assert_eq!(
        marks
            .iter()
            .map(|m| (m.action, m.value.clone(), m.position.clone()))
            .collect::<Vec<_>>(),
        [
            (OrderMarkAction::Start, Some(key(1)), String::new()),
            (OrderMarkAction::Start, Some(key(3)), String::new()),
            (OrderMarkAction::Start, Some(key(1)), String::new()),
            (OrderMarkAction::Pass, None, key(2)),
        ]
    );
    assert_eq!(
        unit(h, "s", &key(2)).unwrap().facts,
        vec![OrderFact::Passed]
    );
}

/// The first answer that is not `Admit`, and which guard gave it.
fn blocking<S: Store>(
    e: &mut Engine<S>,
    id: &InvocationId,
    worker: &str,
) -> (&'static str, Verdict) {
    let explained = e.explain(id, worker).unwrap().unwrap();
    explained
        .guards
        .into_iter()
        .find(|(_, verdict)| *verdict != Verdict::Admit)
        .expect("a blocked task")
}

fn marks_keep_guards<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine_with(limits());
    let worker = e.register_worker("worker", "host").unwrap();
    // Another run holds the write scope of the ordered loader, and another
    // consumed the once admission of the ordered exporter.
    let holder = plan_of(vec![scoped("hold", vec![asset("wh:y", None)], false)]);
    let holder = e.submit(&holder, &request("holder")).unwrap();
    let holding = admit(&mut e, &worker, &id(&holder, "hold"));
    let once = plan_of(vec![scoped("seed", vec![asset("wh:x", None)], true)]);
    let once = e.submit(&once, &request("once")).unwrap();
    let seeding = admit(&mut e, &worker, &id(&once, "seed"));
    e.complete(&succeed(&seeding, "seed-1")).unwrap();

    let plan = ordered(vec![
        (
            scoped("load", vec![asset("wh:y", None)], false),
            order("loads", "succeeded", "wait"),
        ),
        (
            scoped("export", vec![asset("wh:x", None)], true),
            order("exports", "succeeded", "wait"),
        ),
    ]);
    // Day 2 of both, with day 1 never requested: guard 9 waits.
    let day2 = e.submit(&plan, &day("day2", 2)).unwrap();
    let (load, export) = (id(&day2, "load"), id(&day2, "export"));
    assert_eq!(verdict(&mut e, &load, &worker), waits("loads", "missing"));
    assert_eq!(
        verdict(&mut e, &export, &worker),
        waits("exports", "missing")
    );
    e.mark_stream(&pass("loads", 1, "no data")).unwrap();
    e.mark_stream(&pass("exports", 1, "no data")).unwrap();
    // Past guard 9, guards 10 and 12 still decide.
    let (guard, held) = blocking(&mut e, &load, &worker);
    assert_eq!(guard, "10 write scopes");
    assert!(
        matches!(&held, Verdict::Wait(Wait::ScopeReserved { task, .. }) if task == "hold"),
        "{held:?}"
    );
    let (guard, refused) = blocking(&mut e, &export, &worker);
    assert_eq!(guard, "12 once admission");
    assert!(
        matches!(&refused, Verdict::Wait(Wait::OnceAdmitted { run, task, .. })
            if *run == once.run && task == "seed"),
        "{refused:?}"
    );
    assert!(claim(&mut e, &worker, &load).is_none());
    assert!(claim(&mut e, &worker, &export).is_none());
    // Neither guard wrote a decision; the marks reserved nothing.
    assert!(decisions(h, &day2.run, "load").is_empty());
    assert!(decisions(h, &day2.run, "export").is_empty());
    // Once the scope is released the loader runs on the pass; the
    // exporter's once admission stays consumed.
    e.complete(&succeed(&holding, "hold-1")).unwrap();
    h.controls.advance(i64::from(RECHECK_MS) + SLACK);
    let (_, decided) = admitted(h, &mut e, &worker, &load);
    assert_eq!(decided["facts"], json!(["passed"]));
    assert_eq!(blocking(&mut e, &export, &worker).0, "12 once admission");
}

/// `limits()`'s recheck.
const RECHECK_MS: u32 = 600_000;

fn stream_reads<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine_with(limits());
    let worker = e.register_worker("worker", "host").unwrap();
    let plan = ordered(vec![
        (task("load"), order("loads", "succeeded", "wait")),
        (task("idle"), unstarted("idles", "succeeded", "wait")),
    ]);
    let day1 = e.submit(&plan, &day("day1", 1)).unwrap();
    let day2 = e.submit(&plan, &day("day2", 2)).unwrap();
    let admission = admit(&mut e, &worker, &id(&day1, "load"));
    e.complete(&succeed(&admission, "day1-load")).unwrap();
    // A stream with a row and one that only units name (no start yet).
    let listed = e.list_streams(None, 10, false).unwrap();
    assert_eq!(
        listed
            .iter()
            .map(|s| (s.name.as_str(), s.row.is_some(), s.live, s.ready))
            .collect::<Vec<_>>(),
        [("idles", false, 2, 2), ("loads", true, 1, 1)]
    );
    let loads = &listed[1];
    assert_eq!(
        loads.latest.as_ref().map(|u| u.position.clone()),
        Some(key(1))
    );
    assert!(!loads.more);
    // Paging and the waiting filter.
    let page = e.list_streams(Some("idles"), 1, false).unwrap();
    assert_eq!(page.len(), 1);
    assert_eq!(page[0].name, "loads");
    let admission = admit(&mut e, &worker, &id(&day2, "load"));
    e.complete(&succeed(&admission, "day2-load")).unwrap();
    let waiting = e.list_streams(None, 10, true).unwrap();
    assert_eq!(
        waiting.iter().map(|s| s.name.as_str()).collect::<Vec<_>>(),
        ["idles"]
    );

    // Show: units with their evidence, live occupants with the order leaf
    // a claim would evaluate, and paging by position.
    let shown = e.show_stream("idles", None, None, 10).unwrap().unwrap();
    assert!(shown.row.is_none());
    assert_eq!(
        shown
            .units
            .iter()
            .map(|u| u.position.clone())
            .collect::<Vec<_>>(),
        [key(1), key(2)]
    );
    let reasons: Vec<(String, Json)> = shown
        .occupants
        .iter()
        .map(|o| {
            (
                o.row.member.run.clone(),
                o.gate.as_ref().unwrap().json["reason"].clone(),
            )
        })
        .collect();
    assert_eq!(
        reasons,
        [
            ("day1".to_owned(), json!("no_start_boundary")),
            ("day2".to_owned(), json!("no_start_boundary"))
        ]
    );
    let first = e.show_stream("idles", None, None, 1).unwrap().unwrap();
    assert_eq!(first.next_after, Some(key(1)));
    assert_eq!(first.occupants.len(), 1);
    let rest = e
        .show_stream("idles", first.next_after.as_deref(), None, 1)
        .unwrap()
        .unwrap();
    assert_eq!(rest.units[0].position, key(2));
    assert_eq!(rest.occupants[0].row.member.run, "day2");
    let bounded = e
        .show_stream("idles", None, Some(&key(1)), 10)
        .unwrap()
        .unwrap();
    assert_eq!(bounded.units.len(), 1);
    assert_eq!(bounded.next_after, None);
    let loads = e.show_stream("loads", None, None, 10).unwrap().unwrap();
    assert_eq!(loads.units[1].commit.as_deref(), Some("day2-load"));
    assert!(loads.occupants.is_empty());
    assert!(e.show_stream("ghost", None, None, 10).unwrap().is_none());
}

/// A daily schedule of `flow` at midnight UTC, as project apply writes it.
fn daily(name: &str, flow: &str) -> AutomationRow {
    let mut values = [
        ("cron", json!("0 0 * * *")),
        ("flow", json!(flow)),
        ("timezone", json!("UTC")),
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
        flow: Some(flow.into()),
        state: AutomationState::Active,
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

fn manual_tick<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine_with(limits());
    let mut tx = e.store_mut().begin(Intent::Write).unwrap();
    tx.apply(vec![Mutation::InsertAutomation(daily("nightly", "etl"))])
        .unwrap();
    assert_eq!(tx.commit().unwrap(), CommitOutcome::Committed);
    let at_s = |day: u32| tick::parse_rfc3339(&at(day)).unwrap();
    let params = BTreeMap::from([("region".to_owned(), "eu".to_owned())]);
    let context = e
        .schedule_tick_context("nightly", "etl", at_s(2), &params)
        .unwrap();
    let parsed: Json = serde_json::from_str(&context).unwrap();
    assert_eq!(parsed["scheduled_at"], at(2));
    assert_eq!(parsed["interval"]["start"], at(1));
    assert_eq!(parsed["key"], key(2));
    assert_eq!(parsed["schedule"], "nightly");
    assert_eq!(parsed["params"], json!({"region": "eu"}));
    // No automation started it.
    assert_eq!(StartedBy::of(Some(&context)), None);
    // An ordered run at that tick occupies day 2 and waits on day 1.
    let plan = ordered(vec![(task("load"), order("loads", "succeeded", "wait"))]);
    let worker = e.register_worker("worker", "host").unwrap();
    let run = e
        .submit(
            &plan,
            &RunRequest::with_context(Some("manual".into()), context),
        )
        .unwrap();
    assert!(unit(h, "loads", &key(2)).is_some());
    assert_eq!(
        verdict(&mut e, &id(&run, "load"), &worker),
        waits("loads", "missing")
    );
    // Refusals.
    assert_eq!(
        code(e.schedule_tick_context("nightly", "etl", at_s(2) + 60, &BTreeMap::new())),
        SCHEDULE_NOT_A_TICK
    );
    assert_eq!(
        code(e.schedule_tick_context("nightly", "other", at_s(2), &BTreeMap::new())),
        SCHEDULE_FLOW_MISMATCH
    );
    assert_eq!(
        code(e.schedule_tick_context("absent", "etl", at_s(2), &BTreeMap::new())),
        SCHEDULE_NOT_FOUND
    );
}
