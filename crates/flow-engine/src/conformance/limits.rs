//! Named limits (`limits:` of a project) on every
//! backend: definitions as project resources, slots taken at claim by
//! guard 7, waiters parked and woken in park order, and the reservation
//! rules of every way a dispatch ends.

use super::checkpoints::{deferral, resumable};
use super::protected::{asset, resolution, scoped};
use super::*;
use crate::decide::LimitHolder;
use crate::eligibility::{PolicySpec, TaskPlacement};
use crate::limits::{LIMIT_INVALID, LimitDetail};
use crate::project::{
    Desired, DesiredAutomation, DesiredFlow, DesiredResource, OnMissing, Value, canonical,
};
use flow_store_api::limits::LimitState;
use serde_json::{Value as Json, json};
use std::collections::BTreeSet;

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "n_plus_one_members_of_an_n_slot_limit_admit_n_and_park_one_until_a_slot_is_freed",
            n_plus_one,
        ),
        (
            "a_limit_spans_runs_flows_and_a_sensors_evaluator_task_and_wakes_in_park_order",
            spans,
        ),
        (
            "a_gate_wait_and_a_retained_once_admission_take_no_slot",
            no_slot_before_admission,
        ),
        (
            "a_deferral_keeps_its_slot_and_a_retry_wait_or_final_failure_releases_it",
            deferral_and_retry,
        ),
        (
            "a_lost_attempt_releases_its_slot_under_retry_safe_and_holds_it_until_resolved_otherwise",
            lost_attempts,
        ),
        (
            "lowering_slots_below_the_held_count_admits_nothing_and_stops_nothing",
            lowered,
        ),
        (
            "six_hundred_waiters_leave_the_claim_scan_to_unrelated_work",
            crowd,
        ),
        (
            "attaching_a_limit_changes_no_plan_revision_and_a_membership_edit_orders_with_claims",
            attached,
        ),
        (
            "group_members_are_the_placement_groups_and_a_retired_limit_bounds_nothing",
            groups_and_retirement,
        ),
        (
            "a_commit_unknown_on_the_admitting_transaction_takes_one_slot_or_none",
            unknown_commit,
        ),
    ]
}

pub(super) const ORDERS: &str = "etl.orders";
const ITEMS: &str = "etl.items";
const SENSOR: &str = "files.watch";
const MINUTE: i64 = 60_000;
/// Far beyond any real elapsed time of a case (see `SLACK`): a waiter is
/// admitted because it was woken, never because its recheck came.
const RECHECK: u32 = 6_000_000;

pub(super) fn limits() -> Limits {
    Limits {
        limit_recheck_ms: RECHECK,
        ..Limits::default()
    }
}

pub(super) fn value(path: &str, value: Json) -> Value {
    Value {
        path: path.into(),
        value,
        origin: "explicit".into(),
        source: "rflow_project.yml:9".into(),
    }
}

pub(super) fn limit(name: &str, slots: i64, groups: &[&str], tasks: &[&str]) -> DesiredResource {
    DesiredResource {
        kind: ResourceKind::Limit,
        name: name.into(),
        values: vec![
            value("groups", json!(groups)),
            value("slots", json!(slots)),
            value("tasks", json!(tasks)),
        ],
    }
}

fn desired(flows: &[(&str, &PlanSpec)], limits: Vec<DesiredResource>) -> Desired {
    Desired {
        project: "sales".into(),
        target: "prod".into(),
        namespace: "deployment".into(),
        flows: flows
            .iter()
            .map(|(name, plan)| DesiredFlow {
                name: (*name).into(),
                plan: (*plan).clone(),
                values: vec![value("file", json!(format!("flows/{name}.py")))],
            })
            .collect(),
        policy: PolicySpec::parse(b"{}").unwrap(),
        policy_values: Vec::new(),
        resources: limits,
        warnings: Vec::new(),
        on_missing: OnMissing::Warn,
        take_ownership: false,
        automations: Vec::new(),
        automation_on_missing: OnMissing::Retire,
        partitions: Default::default(),
    }
}

fn actions(document: &[u8]) -> Vec<(String, String, String)> {
    let document: Json = serde_json::from_slice(document).unwrap();
    document["actions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|action| {
            let text = |key: &str| action[key].as_str().unwrap().to_owned();
            (text("kind"), text("name"), text("action"))
        })
        .collect()
}

fn put<S: Store>(e: &mut Engine<S>, desired: &Desired) -> Vec<(String, String, String)> {
    let planned = e.plan_project(desired).unwrap();
    e.apply_project(&planned.document, None, None).unwrap();
    actions(&planned.document)
}

/// Apply one flow `etl.orders` of `tasks` and the limits.
pub(super) fn apply<S: Store>(
    e: &mut Engine<S>,
    tasks: Vec<TaskSpec>,
    limits: Vec<DesiredResource>,
) {
    put(e, &desired(&[(ORDERS, &plan_of(tasks))], limits));
}

pub(super) fn run<S: Store>(e: &mut Engine<S>, flow: &str, key: &str) -> Submitted {
    e.submit_flow(flow, &request(key)).unwrap()
}

pub(super) fn detail<S: Store>(e: &mut Engine<S>, name: &str) -> LimitDetail {
    e.named_limit(name).unwrap().expect("the limit is applied")
}

/// `(reserved, held, waiting)` of a limit.
pub(super) fn usage<S: Store>(e: &mut Engine<S>, name: &str) -> (i64, i64, i64) {
    let usage = detail(e, name).view.usage;
    (usage.reserved, usage.held, usage.waiting)
}

/// The waiters of a limit in wake order, as `RUN/TASK`.
fn waiting<S: Store>(e: &mut Engine<S>, name: &str) -> Vec<String> {
    detail(e, name)
        .waiters
        .iter()
        .map(|row| format!("{}/{}", row.waiter.run, row.waiter.task))
        .collect()
}

/// Guard 7's named-limit wait of `id`, whatever an earlier guard says: a
/// parked invocation also waits for its recheck time.
pub(super) fn limit_wait<S: Store>(
    e: &mut Engine<S>,
    id: &InvocationId,
) -> Option<(String, Vec<LimitHolder>)> {
    let explanation = e.explain(id, "observer").unwrap().unwrap();
    explanation
        .guards
        .into_iter()
        .find_map(|(_, verdict)| match verdict {
            Verdict::Wait(Wait::Limit { limit, holders, .. }) => Some((limit, holders)),
            _ => None,
        })
}

pub(super) fn any<S: Store>(e: &mut Engine<S>, worker: &str) -> Option<String> {
    e.claim(worker, &Selector::default(), LEASE)
        .unwrap()
        .map(|admission| {
            format!(
                "{}/{}",
                admission.invocation.id.run, admission.invocation.id.task
            )
        })
}

/// The limits an admission's attempt records (`null` for none).
pub(super) fn limits_of(admission: &Admission, e: &mut Engine<impl Store>) -> Json {
    let id = &admission.invocation.id;
    let page = e.run_page(&id.run, None, 100).unwrap();
    let (_, attempt) = page
        .tasks
        .into_iter()
        .find(|(row, _)| row.id.task == id.task)
        .expect("task in run");
    let record: Json = serde_json::from_str(&attempt.expect("attempt").placement).unwrap();
    record["limits"].clone()
}

fn n_plus_one<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine_with(limits());
    let worker = e.register_worker("worker", "host").unwrap();
    apply(
        &mut e,
        vec![task("a"), task("b"), task("c"), task("free")],
        vec![limit(
            "db",
            2,
            &[],
            &["etl.orders.a", "etl.orders.b", "etl.orders.c"],
        )],
    );
    let r = run(&mut e, ORDERS, "r1");
    let (a, b, c) = (id(&r, "a"), id(&r, "b"), id(&r, "c"));
    let first = admit(&mut e, &worker, &a);
    assert_eq!(limits_of(&first, &mut e), json!(["db"]));
    let second = admit(&mut e, &worker, &b);
    assert_eq!(usage(&mut e, "db"), (2, 0, 0));
    // The third member finds no slot: it is parked with a waiter row, and
    // its explanation names the limit and who holds it.
    assert!(claim(&mut e, &worker, &c).is_none());
    assert_eq!(state(&mut e, &c), InvocationState::Ready);
    assert_eq!(usage(&mut e, "db"), (2, 0, 1));
    assert_eq!(waiting(&mut e, "db"), ["r1/c"]);
    let (name, holders) = limit_wait(&mut e, &c).expect("c waits for the limit");
    assert_eq!(name, "db");
    let mut held: Vec<_> = holders.iter().map(|h| (h.task.as_str(), h.held)).collect();
    held.sort();
    assert_eq!(held, [("a", false), ("b", false)]);
    // A task outside the limit is admitted, with no limit in its record.
    let free = admit(&mut e, &worker, &id(&r, "free"));
    assert_eq!(limits_of(&free, &mut e), Json::Null);
    // Nothing else is claimable: the waiter is out of the scan.
    assert_eq!(any(&mut e, &worker), None);
    // The completion that frees a slot wakes the waiter in the same
    // transaction: it is admitted with no clock movement.
    e.complete(&succeed(&first, "a")).unwrap();
    assert_eq!(usage(&mut e, "db"), (1, 0, 1));
    assert_eq!(any(&mut e, &worker).as_deref(), Some("r1/c"));
    assert_eq!(usage(&mut e, "db"), (2, 0, 0));
    assert!(waiting(&mut e, "db").is_empty());
    e.complete(&succeed(&second, "b")).unwrap();
    assert_eq!(usage(&mut e, "db"), (1, 0, 0));
    let listed = e.named_limits().unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(
        (listed[0].row.name.as_str(), listed[0].row.slots),
        ("db", Some(2))
    );
    assert_eq!(listed[0].members.tasks.len(), 3);
    // The reports read a deployment that is not active (a restored copy
    // before its activation), where nothing claims and nothing waits.
    e.deactivate().unwrap();
    assert_eq!(e.named_limits().unwrap().len(), 1);
    assert_eq!(detail(&mut e, "db").holders.len(), 1);
    assert!(e.limit_waits(&r.run).unwrap().is_empty());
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

fn spans<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine_with(limits());
    let orders = plan_of(vec![task("a")]);
    let items = plan_of(vec![task("load")]);
    let sensor = evaluator_plan();
    let mut project = desired(
        &[(ORDERS, &orders), (ITEMS, &items), (SENSOR, &sensor)],
        vec![limit(
            "api",
            1,
            &[],
            &["etl.items.load", "etl.orders.a", "files.watch.watch"],
        )],
    );
    project.automations = vec![DesiredAutomation {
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
    }];
    put(&mut e, &project);
    let now = e.now_ms().unwrap();
    h.controls.freeze_clock(now + MINUTE);
    let worker = e.register_worker("worker", "host").unwrap();
    // One slot: the first run's task takes it.
    let r1 = run(&mut e, ORDERS, "r1");
    let holder = admit(&mut e, &worker, &id(&r1, "a"));
    // A second run of the flow, a run of another flow and the sensor's
    // evaluator run are parked, in this order.
    let r2 = run(&mut e, ORDERS, "r2");
    assert!(claim(&mut e, &worker, &id(&r2, "a")).is_none());
    h.controls.advance(1);
    assert_eq!(e.evaluate_automations(16).unwrap().requested, 1);
    assert!(e.dispatch_requests(16).unwrap().dispatched >= 1);
    let evaluation = format!("{SENSOR}:eval-1");
    let summary = e.run_summary(&evaluation).unwrap().expect("dispatched");
    let watch = InvocationId {
        run: evaluation.clone(),
        revision: summary.run.revision,
        task: "watch".into(),
    };
    assert!(claim(&mut e, &worker, &watch).is_none());
    h.controls.advance(1);
    let r3 = run(&mut e, ITEMS, "r3");
    assert!(claim(&mut e, &worker, &id(&r3, "load")).is_none());
    assert_eq!(
        waiting(&mut e, "api"),
        [
            "r2/a".to_owned(),
            format!("{evaluation}/watch"),
            "r3/load".to_owned()
        ]
    );
    assert_eq!(usage(&mut e, "api"), (1, 0, 3));
    assert_eq!(any(&mut e, &worker), None);
    // Each freed slot wakes exactly the oldest waiter.
    e.complete(&succeed(&holder, "r1")).unwrap();
    let next = e
        .claim(&worker, &Selector::default(), LEASE)
        .unwrap()
        .expect("the oldest waiter is woken");
    assert_eq!(next.invocation.id, id(&r2, "a"));
    assert_eq!(any(&mut e, &worker), None);
    e.complete(&succeed(&next, "r2")).unwrap();
    let next = e
        .claim(&worker, &Selector::default(), LEASE)
        .unwrap()
        .expect("the evaluator run is next");
    assert_eq!(next.invocation.id, watch);
    assert_eq!(limits_of(&next, &mut e), json!(["api"]));
    assert_eq!(any(&mut e, &worker), None);
    let mut answer = succeed(&next, "eval");
    answer.outputs.clear();
    answer.evaluation = Some(Evaluation {
        requests: Vec::new(),
        cursor: Some(canonical(&json!({"after": 1}))),
        more: false,
        recovery: None,
        discoveries: Default::default(),
        retirements: Default::default(),
    });
    e.complete(&answer).unwrap();
    assert_eq!(any(&mut e, &worker).as_deref(), Some("r3/load"));
    assert_eq!(usage(&mut e, "api"), (1, 0, 0));
}

fn no_slot_before_admission<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine_with(limits());
    let worker = e.register_worker("worker", "host").unwrap();
    let mut plan = plan_of(vec![
        task("waits"),
        scoped("export", vec![asset("wh:orders", Some("d1"))], true),
    ]);
    plan.requires.insert(
        "waits".into(),
        json!({"asset": "sales:inbox", "is": "materialized"}),
    );
    put(
        &mut e,
        &desired(
            &[(ORDERS, &plan)],
            vec![limit(
                "db",
                2,
                &[],
                &["etl.orders.export", "etl.orders.waits"],
            )],
        ),
    );
    // A member whose gate waits is parked by guard 9: no slot, no waiter.
    let r1 = run(&mut e, ORDERS, "r1");
    assert!(claim(&mut e, &worker, &id(&r1, "waits")).is_none());
    assert_eq!(usage(&mut e, "db"), (0, 0, 0));
    assert_eq!(limit_wait(&mut e, &id(&r1, "waits")), None);
    // The once-only export of the first run takes one of the two slots.
    let export = admit(&mut e, &worker, &id(&r1, "export"));
    assert_eq!(usage(&mut e, "db"), (1, 0, 0));
    // The second run's export waits for the first one's scope (guard 10)
    // while a slot is free: it takes none and parks nowhere.
    let r2 = run(&mut e, ORDERS, "r2");
    assert!(claim(&mut e, &worker, &id(&r2, "export")).is_none());
    assert!(matches!(
        verdict(&mut e, &id(&r2, "export"), &worker),
        Verdict::Wait(Wait::ScopeReserved { .. })
    ));
    assert_eq!(usage(&mut e, "db"), (1, 0, 0));
    assert!(waiting(&mut e, "db").is_empty());
    e.complete(&succeed(&export, "export")).unwrap();
    assert_eq!(usage(&mut e, "db"), (0, 0, 0));
    // Then for the retained once admission (guard 12), with every slot
    // free: still no slot and no waiter.
    assert!(claim(&mut e, &worker, &id(&r2, "export")).is_none());
    assert!(matches!(
        verdict(&mut e, &id(&r2, "export"), &worker),
        Verdict::Wait(Wait::OnceAdmitted { .. })
    ));
    assert_eq!(usage(&mut e, "db"), (0, 0, 0));
    assert!(waiting(&mut e, "db").is_empty());
}

fn deferral_and_retry<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine_with(limits());
    let worker = e.register_worker("worker", "host").unwrap();
    let mut flaky = task("flaky");
    flaky.retry = Some(RetryPolicy::fixed(3, DELAY as u64));
    let members = [
        "etl.orders.doomed",
        "etl.orders.flaky",
        "etl.orders.other",
        "etl.orders.poll",
        "etl.orders.stopped",
    ];
    apply(
        &mut e,
        vec![
            resumable("poll"),
            resumable("stopped"),
            flaky,
            task("other"),
            task("doomed"),
        ],
        vec![limit("db", 1, &[], &members)],
    );
    let r = run(&mut e, ORDERS, "r1");
    let (poll, flaky, other) = (id(&r, "poll"), id(&r, "flaky"), id(&r, "other"));
    // A deferral keeps its slot while it waits: another member is parked.
    let first = admit(&mut e, &worker, &poll);
    let deferred = e
        .defer(&deferral(&first, "defer-1", DELAY, br#"{"cursor":7}"#))
        .unwrap();
    assert_eq!(state(&mut e, &poll), InvocationState::Deferred);
    assert_eq!(usage(&mut e, "db"), (1, 0, 0));
    assert!(claim(&mut e, &worker, &other).is_none());
    assert_eq!(waiting(&mut e, "db"), ["r1/other"]);
    // Its re-entry runs on the slot it kept, at the next epoch.
    let now = e.now_ms().unwrap();
    h.controls.advance(deferred.wake_at_ms - now + 1);
    let second = admit(&mut e, &worker, &poll);
    assert_eq!(second.fence.epoch, 2);
    assert_eq!(usage(&mut e, "db"), (1, 0, 1));
    let holders = detail(&mut e, "db").holders;
    assert_eq!(holders.len(), 1);
    assert_eq!((holders[0].task.as_str(), holders[0].epoch), ("poll", 2));
    e.complete(&succeed(&second, "poll")).unwrap();
    // The success frees the slot and wakes the waiter.
    let running = admit(&mut e, &worker, &other);
    e.complete(&succeed(&running, "other")).unwrap();
    assert_eq!(usage(&mut e, "db"), (0, 0, 0));

    // A failure that waits to retry gives the slot back...
    let attempt = admit(&mut e, &worker, &flaky);
    e.complete(&fail(&attempt, "flaky-1", "Boom")).unwrap();
    assert_eq!(state(&mut e, &flaky), InvocationState::RetryWait);
    assert_eq!(usage(&mut e, "db"), (0, 0, 0));
    // ...so another member runs meanwhile, and the due retry is parked
    // behind it without leaving `retry_wait`.
    let doomed = admit(&mut e, &worker, &id(&r, "doomed"));
    for _ in 0..3 {
        h.controls.advance(SLACK);
        e.renew(&doomed.fence, LEASE).unwrap();
    }
    assert!(claim(&mut e, &worker, &flaky).is_none());
    assert_eq!(state(&mut e, &flaky), InvocationState::RetryWait);
    assert_eq!(waiting(&mut e, "db"), ["r1/flaky"]);
    // A final failure releases too, and wakes the parked retry.
    e.complete(&fail(&doomed, "doomed", "Boom")).unwrap();
    assert_eq!(state(&mut e, &id(&r, "doomed")), InvocationState::Failed);
    assert_eq!(usage(&mut e, "db"), (0, 0, 1));
    // (Claimed by name: a woken waiter is due now, a parked one is not.)
    let retried = admit(&mut e, &worker, &flaky);
    assert_eq!(retried.retries_used, 1);
    e.complete(&succeed(&retried, "flaky-2")).unwrap();

    // A cancelled deferral gives back the slot it kept for a re-entry
    // that never runs.
    let stopped = id(&r, "stopped");
    let segment = admit(&mut e, &worker, &stopped);
    e.defer(&deferral(&segment, "defer-2", DELAY, b"{}"))
        .unwrap();
    assert_eq!(usage(&mut e, "db"), (1, 0, 0));
    assert_eq!(e.cancel(&stopped).unwrap(), C::CancelledBeforeDispatch);
    assert_eq!(usage(&mut e, "db"), (0, 0, 0));
}

/// `(reserved, held)` of a limit.
fn held_slots<S: Store>(e: &mut Engine<S>, name: &str) -> (i64, i64) {
    let (reserved, held, _) = usage(e, name);
    (reserved, held)
}

fn lost_attempts<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine_with(limits());
    let worker = e.register_worker("worker", "host").unwrap();
    let mut safe = task("safe");
    safe.loss_policy = LossPolicy::RetrySafe;
    let members = [
        "etl.orders.again",
        "etl.orders.held",
        "etl.orders.next",
        "etl.orders.safe",
        "etl.orders.stopped",
    ];
    apply(
        &mut e,
        vec![
            safe,
            task("held"),
            task("next"),
            task("again"),
            task("stopped"),
        ],
        vec![limit("db", 1, &[], &members)],
    );
    let r = run(&mut e, ORDERS, "r1");
    let (safe, held, next) = (id(&r, "safe"), id(&r, "held"), id(&r, "next"));
    // retry_safe: the lost attempt's slot is released with its recovery.
    let first = admit(&mut e, &worker, &safe);
    assert_eq!(usage(&mut e, "db"), (1, 0, 0));
    // A worker that awaits the run waits for the running attempt's lease
    // end, when a lost attempt is recovered.
    let waits = e.run_due(&r.run).unwrap().expect("the run exists");
    assert_eq!(waits.due_ms, Some(first.lease_until_ms));
    h.controls.advance(i64::from(LEASE) + 1);
    // Once the lease has ended there is no later time to wait for: the
    // next control step recovers the attempt.
    let waits = e.run_due(&r.run).unwrap().expect("the run exists");
    assert_eq!(waits.due_ms, None);
    assert_eq!(e.recover_expired(&safe).unwrap(), Recovery::Ready);
    assert_eq!(usage(&mut e, "db"), (0, 0, 0));
    let again = admit(&mut e, &worker, &safe);
    e.complete(&succeed(&again, "safe")).unwrap();

    // The default policy holds the invocation, and its slot with it.
    let lost = admit(&mut e, &worker, &held);
    h.controls.advance(i64::from(LEASE) + 1);
    assert_eq!(e.recover_expired(&held).unwrap(), Recovery::Held);
    assert_eq!(usage(&mut e, "db"), (0, 1, 0));
    assert!(claim(&mut e, &worker, &next).is_none());
    h.controls.advance(1);
    let (name, holders) = limit_wait(&mut e, &next).expect("next waits for the held slot");
    assert_eq!(name, "db");
    // No time ends this wait: a worker that awaits the run is told the
    // limit whose slots recovery holds retain, not a time to sleep until.
    let waits = e.run_due(&r.run).unwrap().expect("the run exists");
    assert_eq!((waits.due_ms, waits.paused.len()), (None, 0));
    assert_eq!(waits.held, ["db"]);
    assert_eq!(
        holders,
        [LimitHolder {
            run: "r1".into(),
            task: "held".into(),
            epoch: 1,
            held: true,
        }]
    );
    // Abandoning the invocation does not prove its body stopped: the slot
    // stays held and the hold stays listed.
    e.resolve(&resolution(&held, lost.fence.epoch, Resolve::Abandon))
        .unwrap();
    assert_eq!(state(&mut e, &held), InvocationState::Cancelled);
    assert_eq!(usage(&mut e, "db"), (0, 1, 1));
    assert_eq!(e.holds(None, 10).unwrap().len(), 1);
    // Every other ready member is parked behind it, in claim order.
    assert_eq!(any(&mut e, &worker), None);
    assert_eq!(waiting(&mut e, "db"), ["r1/next", "r1/again", "r1/stopped"]);
    // Releasing the exclusion ends it and wakes the waiter.
    e.resolve(&resolution(
        &held,
        lost.fence.epoch,
        Resolve::ReleaseExclusion,
    ))
    .unwrap();
    assert_eq!(held_slots(&mut e, "db"), (0, 0));
    assert!(e.holds(None, 10).unwrap().is_empty());
    let running = e
        .claim(&worker, &Selector::default(), LEASE)
        .unwrap()
        .expect("the waiter takes the released slot");
    assert_eq!(running.invocation.id, next);
    // The same resolution replays its record and releases nothing more.
    let replay = e
        .resolve(&resolution(
            &held,
            lost.fence.epoch,
            Resolve::ReleaseExclusion,
        ))
        .unwrap();
    assert!(replay.replayed);
    assert_eq!(held_slots(&mut e, "db"), (1, 0));
    e.complete(&succeed(&running, "next")).unwrap();

    // An established non-start releases the held slot with the hold, and
    // the invocation itself takes a slot again at its next dispatch.
    let again = id(&r, "again");
    let lost = admit(&mut e, &worker, &again);
    h.controls.advance(i64::from(LEASE) + 1);
    assert_eq!(e.recover_expired(&again).unwrap(), Recovery::Held);
    assert_eq!(held_slots(&mut e, "db"), (0, 1));
    e.resolve(&resolution(
        &again,
        lost.fence.epoch,
        Resolve::EstablishedNonStart,
    ))
    .unwrap();
    assert_eq!(held_slots(&mut e, "db"), (0, 0));
    let repeated = admit(&mut e, &worker, &again);
    assert_eq!(repeated.fence.epoch, 3);
    assert_eq!(held_slots(&mut e, "db"), (1, 0));
    e.complete(&succeed(&repeated, "again")).unwrap();

    // A dispatch cancelled after its admission may still be executing:
    // its slot is held with it.
    let stopped = id(&r, "stopped");
    let running = admit(&mut e, &worker, &stopped);
    assert_eq!(e.cancel(&stopped).unwrap(), C::HeldForRecovery);
    assert_eq!(held_slots(&mut e, "db"), (0, 1));
    e.resolve(&resolution(
        &stopped,
        running.fence.epoch,
        Resolve::EstablishedNonStart,
    ))
    .unwrap();
    assert_eq!(held_slots(&mut e, "db"), (0, 0));
}

fn lowered<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine_with(limits());
    let worker = e.register_worker("worker", "host").unwrap();
    let tasks = || vec![task("a"), task("b"), task("c"), task("d")];
    let members = [
        "etl.orders.a",
        "etl.orders.b",
        "etl.orders.c",
        "etl.orders.d",
    ];
    apply(&mut e, tasks(), vec![limit("db", 2, &[], &members)]);
    let r = run(&mut e, ORDERS, "r1");
    let a = admit(&mut e, &worker, &id(&r, "a"));
    let b = admit(&mut e, &worker, &id(&r, "b"));
    // One slot now, two held: nothing running is stopped.
    apply(&mut e, tasks(), vec![limit("db", 1, &[], &members)]);
    assert_eq!(detail(&mut e, "db").view.row.slots, Some(1));
    assert_eq!(usage(&mut e, "db"), (2, 0, 0));
    e.renew(&a.fence, LEASE).unwrap();
    e.renew(&b.fence, LEASE).unwrap();
    assert!(claim(&mut e, &worker, &id(&r, "c")).is_none());
    // One completes: one is still held, so nothing is admitted or woken.
    e.complete(&succeed(&a, "a")).unwrap();
    assert_eq!(usage(&mut e, "db"), (1, 0, 1));
    assert_eq!(any(&mut e, &worker), None);
    assert!(claim(&mut e, &worker, &id(&r, "c")).is_none());
    assert!(claim(&mut e, &worker, &id(&r, "d")).is_none());
    assert_eq!(waiting(&mut e, "db"), ["r1/c", "r1/d"]);
    // The second completes: one waiter is woken, the oldest.
    e.complete(&succeed(&b, "b")).unwrap();
    assert_eq!(any(&mut e, &worker).as_deref(), Some("r1/c"));
    assert_eq!(any(&mut e, &worker), None);
    // More slots: the apply that raises them wakes the waiter.
    apply(&mut e, tasks(), vec![limit("db", 2, &[], &members)]);
    assert_eq!(any(&mut e, &worker).as_deref(), Some("r1/d"));
    assert_eq!(usage(&mut e, "db"), (2, 0, 0));
}

fn crowd<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine_with(limits());
    let worker = e.register_worker("worker", "host").unwrap();
    // 601 members come first in claim order, then one plain task.
    let names: Vec<String> = (0..601).map(|at| format!("m{at:03}")).collect();
    let mut tasks: Vec<TaskSpec> = names.iter().map(|name| task(name)).collect();
    tasks.push(task("plain"));
    let members: Vec<String> = names
        .iter()
        .map(|name| format!("etl.orders.{name}"))
        .collect();
    let members: Vec<&str> = members.iter().map(String::as_str).collect();
    apply(&mut e, tasks, vec![limit("db", 1, &[], &members)]);
    let r = run(&mut e, ORDERS, "crowd");
    assert_eq!(any(&mut e, &worker).as_deref(), Some("crowd/m000"));
    // One claim parks at most `eligibility_scan` waiters and they do not
    // count toward `claim_scan`: the plain task behind 600 of them is
    // admitted by the second claim at the latest.
    let mut admitted = None;
    for _ in 0..2 {
        admitted = any(&mut e, &worker);
        if admitted.is_some() {
            break;
        }
    }
    assert_eq!(admitted.as_deref(), Some("crowd/plain"));
    assert_eq!(usage(&mut e, "db"), (1, 0, 600));
    // Parked, they are out of every later scan.
    assert_eq!(any(&mut e, &worker), None);
    let first = id(&r, "m000");
    let holder = e.explain(&first, "observer").unwrap().unwrap().invocation;
    assert_eq!(holder.state, InvocationState::Running);
    let listed = detail(&mut e, "db");
    assert_eq!(listed.waiters.len(), crate::limits::REPORT_PAGE as usize);
    assert_eq!(listed.waiters[0].waiter.task, "m001");
}

fn attached<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine_with(limits());
    let worker = e.register_worker("worker", "host").unwrap();
    let plan = plan_of(vec![task("a"), task("b"), task("c")]);
    // No limit yet: the flow is applied and a task of it is running.
    put(&mut e, &desired(&[(ORDERS, &plan)], Vec::new()));
    assert!(e.named_limits().unwrap().is_empty());
    let revision = |e: &mut E<B>| {
        let status = e.project_status().unwrap();
        status.state.flows[0].revision.clone()
    };
    let before = revision(&mut e);
    let r = run(&mut e, ORDERS, "r1");
    let early = admit(&mut e, &worker, &id(&r, "a"));
    assert_eq!(limits_of(&early, &mut e), Json::Null);
    // Attaching a limit is one `create` of a `limit`; the flow's action is
    // `none` and its plan revision is the same.
    let limited = desired(
        &[(ORDERS, &plan)],
        vec![limit(
            "db",
            1,
            &[],
            &["etl.orders.a", "etl.orders.b", "etl.orders.c"],
        )],
    );
    let planned = put(&mut e, &limited);
    assert!(planned.contains(&("limit".into(), "db".into(), "create".into())));
    assert!(planned.contains(&("flow".into(), ORDERS.into(), "none".into())));
    assert_eq!(revision(&mut e), before);
    assert_eq!(plan.revision(), before);
    // Applying it again plans nothing.
    let again = e.plan_project(&limited).unwrap();
    assert_eq!(again.changes, 0);
    // The edit is ordered after the admission that came before it: that
    // dispatch holds no slot, and the first claim after it takes the one.
    assert_eq!(usage(&mut e, "db"), (0, 0, 0));
    let b = admit(&mut e, &worker, &id(&r, "b"));
    assert_eq!(limits_of(&b, &mut e), json!(["db"]));
    assert!(claim(&mut e, &worker, &id(&r, "c")).is_none());
    assert_eq!(usage(&mut e, "db"), (1, 0, 1));
    // A membership edit that removes the waiter's task wakes it; it is
    // then admitted as a task outside the limit.
    put(
        &mut e,
        &desired(
            &[(ORDERS, &plan)],
            vec![limit("db", 1, &[], &["etl.orders.a", "etl.orders.b"])],
        ),
    );
    assert_eq!(revision(&mut e), before);
    let c = admit(&mut e, &worker, &id(&r, "c"));
    assert_eq!(limits_of(&c, &mut e), Json::Null);
    assert_eq!(usage(&mut e, "db"), (1, 0, 0));
    for (admission, commit) in [(&early, "a"), (&b, "b"), (&c, "c")] {
        e.complete(&succeed(admission, commit)).unwrap();
    }
    assert_eq!(usage(&mut e, "db"), (0, 0, 0));
    // What the engine refuses of a definition.
    for (resource, what) in [
        (limit("db", 0, &[], &[]), "slots"),
        (limit("db", 1, &[], &["orders"]), "FLOW.TASK"),
        (
            DesiredResource {
                kind: ResourceKind::Limit,
                name: "db".into(),
                values: vec![
                    value("rate", json!("10 per second")),
                    value("slots", json!(1)),
                ],
            },
            "rate is COUNT/PERIOD",
        ),
        (
            DesiredResource {
                kind: ResourceKind::Limit,
                name: "db".into(),
                values: vec![value("rate", json!("0/s"))],
            },
            "rate is COUNT/PERIOD",
        ),
        (
            DesiredResource {
                kind: ResourceKind::Limit,
                name: "db".into(),
                values: vec![value("burst", json!(2)), value("slots", json!(1))],
            },
            "only with rate",
        ),
        (
            DesiredResource {
                kind: ResourceKind::Limit,
                name: "db".into(),
                values: vec![value("jitter", json!("101%")), value("rate", json!("1/s"))],
            },
            "jitter is a percentage",
        ),
        (
            DesiredResource {
                kind: ResourceKind::Limit,
                name: "db".into(),
                values: vec![
                    value("on-throttle", json!("wait")),
                    value("slots", json!(1)),
                ],
            },
            "on-throttle is not a limit setting",
        ),
        (
            DesiredResource {
                kind: ResourceKind::Limit,
                name: "db".into(),
                values: vec![value("groups", json!(["etl"]))],
            },
            "one of slots and rate is required",
        ),
    ] {
        match e.plan_project(&desired(&[(ORDERS, &plan)], vec![resource])) {
            Err(Error::Invalid(found)) => {
                assert_eq!(found[0].code, LIMIT_INVALID);
                assert!(found[0].message.contains(what), "{}", found[0].message);
            }
            other => panic!("expected {LIMIT_INVALID} for {what}, got {other:?}"),
        }
    }
}

fn groups_and_retirement<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine_with(limits());
    let worker = e.register_worker("worker", "host").unwrap();
    // `a` is in policy group `loads`, a child of `warehouse`; `b` declares
    // `warehouse` in its plan; `c` is in neither.
    let mut plan = plan_of(vec![task("a"), task("b"), task("c")]);
    plan.placement.insert(
        "b".into(),
        TaskPlacement {
            requires: Default::default(),
            groups: BTreeSet::from(["warehouse".to_owned()]),
        },
    );
    let project = |limits: Vec<DesiredResource>| {
        let mut project = desired(&[(ORDERS, &plan)], limits);
        project.policy = PolicySpec::parse(
            br#"{"groups":{"warehouse":{"children":["loads"]},"loads":{"tasks":["a"]}}}"#,
        )
        .unwrap();
        project
    };
    put(&mut e, &project(vec![limit("wh", 1, &["warehouse"], &[])]));
    let r = run(&mut e, ORDERS, "r1");
    let a = admit(&mut e, &worker, &id(&r, "a"));
    assert_eq!(limits_of(&a, &mut e), json!(["wh"]));
    assert!(claim(&mut e, &worker, &id(&r, "b")).is_none());
    assert_eq!(waiting(&mut e, "wh"), ["r1/b"]);
    let c = admit(&mut e, &worker, &id(&r, "c"));
    assert_eq!(limits_of(&c, &mut e), Json::Null);
    // The project no longer declares the limit: the plan retires it and
    // says what it held; applied, it bounds nothing and its waiter runs.
    let planned = e.plan_project(&project(Vec::new())).unwrap();
    let document: Json = serde_json::from_slice(&planned.document).unwrap();
    let retire = document["actions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|action| action["kind"] == "limit")
        .expect("the limit has an action");
    assert_eq!(
        (&retire["action"], &retire["holders"], &retire["waiting"]),
        (&json!("retire"), &json!(1), &json!(1))
    );
    e.apply_project(&planned.document, None, None).unwrap();
    let retired = detail(&mut e, "wh");
    assert_eq!(retired.view.row.state, LimitState::Retired);
    let b = admit(&mut e, &worker, &id(&r, "b"));
    assert_eq!(limits_of(&b, &mut e), Json::Null);
    // A retired limit is not planned again, and the slot it still records
    // is released by its holder's completion as any other.
    assert_eq!(e.plan_project(&project(Vec::new())).unwrap().changes, 0);
    assert_eq!(usage(&mut e, "wh"), (1, 0, 0));
    e.complete(&succeed(&a, "a")).unwrap();
    assert_eq!(usage(&mut e, "wh"), (0, 0, 0));
    // Declared again, it is reactivated and bounds again.
    let planned = put(&mut e, &project(vec![limit("wh", 1, &["warehouse"], &[])]));
    assert!(planned.contains(&("limit".into(), "wh".into(), "reactivate".into())));
    assert_eq!(detail(&mut e, "wh").view.row.state, LimitState::Active);
    let r2 = run(&mut e, ORDERS, "r2");
    let a2 = admit(&mut e, &worker, &id(&r2, "a"));
    assert!(claim(&mut e, &worker, &id(&r2, "b")).is_none());
    for (admission, commit) in [(&b, "b"), (&c, "c"), (&a2, "a2")] {
        e.complete(&succeed(admission, commit)).unwrap();
    }
    // The freed slot woke the waiter: it is due now.
    let woken = admit(&mut e, &worker, &id(&r2, "b"));
    assert_eq!(limits_of(&woken, &mut e), json!(["wh"]));
}

fn unknown_commit<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine_with(limits());
    let worker = e.register_worker("worker", "host").unwrap();
    let mut a = task("a");
    a.loss_policy = LossPolicy::RetrySafe;
    apply(
        &mut e,
        vec![a, task("b")],
        vec![limit("db", 1, &[], &["etl.orders.a", "etl.orders.b"])],
    );
    let r = run(&mut e, ORDERS, "r1");
    let (a, b) = (id(&r, "a"), id(&r, "b"));
    // The admitting transaction is lost whole: no slot is taken, and the
    // next claim admits and takes the one.
    h.controls.fail_next_commit(CommitFault::CommitLost);
    assert!(matches!(
        e.claim(&worker, &Selector::only(&a), LEASE),
        Err(Error::CommitUnknown)
    ));
    assert_eq!(state(&mut e, &a), InvocationState::Ready);
    assert_eq!(usage(&mut e, "db"), (0, 0, 0));
    // It commits but the worker never learns its fence: the slot is taken
    // exactly once, and nobody else is admitted on it.
    h.controls
        .fail_next_commit(CommitFault::AcknowledgementLost);
    assert!(matches!(
        e.claim(&worker, &Selector::only(&a), LEASE),
        Err(Error::CommitUnknown)
    ));
    assert_eq!(state(&mut e, &a), InvocationState::Running);
    assert_eq!(usage(&mut e, "db"), (1, 0, 0));
    assert!(claim(&mut e, &worker, &a).is_none());
    assert!(claim(&mut e, &worker, &b).is_none());
    assert_eq!(usage(&mut e, "db"), (1, 0, 1));
    // The attempt nobody holds a fence for is lost with its lease; its
    // recovery releases the slot once and wakes the waiter.
    h.controls.advance(i64::from(LEASE) + 1);
    assert_eq!(e.recover_expired(&a).unwrap(), Recovery::Ready);
    assert_eq!(usage(&mut e, "db"), (0, 0, 1));
    // A parking transaction that is lost parks again; one that commits
    // unacknowledged is already parked.
    let first = admit(&mut e, &worker, &a);
    assert_eq!(first.fence.epoch, 2);
    h.controls
        .fail_next_commit(CommitFault::AcknowledgementLost);
    assert!(matches!(
        e.claim(&worker, &Selector::only(&b), LEASE),
        Err(Error::CommitUnknown)
    ));
    assert_eq!(waiting(&mut e, "db"), ["r1/b"]);
    assert_eq!(usage(&mut e, "db"), (1, 0, 1));
    e.complete(&succeed(&first, "a")).unwrap();
    assert_eq!(any(&mut e, &worker).as_deref(), Some("r1/b"));
    assert_eq!(usage(&mut e, "db"), (1, 0, 0));
}
