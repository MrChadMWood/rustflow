//! Named limits, the rate and the pause (R32-M4-02 item L3) on every
//! backend, on the controlled clock: units spent at claim from the one
//! stored time, `burst`, seeded jitter, waiters parked at their due time,
//! and the operator's pause. Every case freezes the clock, so each time
//! below is exact.

use super::checkpoints::{deferral, resumable};
use super::limits::{
    ORDERS, any, apply, detail, limit, limit_wait, limits, limits_of, run, usage, value,
};
use super::*;
use crate::limits::LimitView;
use crate::project::DesiredResource;
use serde_json::{Value as Json, json};

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "a_rate_admits_one_unit_each_interval_and_parks_each_waiter_at_its_own_due_time",
            spacing,
        ),
        (
            "an_idle_limit_admits_its_burst_at_once_and_never_more_however_long_it_idled",
            burst,
        ),
        (
            "a_clock_that_steps_back_never_shortens_a_rate_wait",
            step_back,
        ),
        (
            "a_task_that_finds_no_slot_spends_no_unit_of_the_rate",
            no_slot_no_unit,
        ),
        (
            "the_rate_holds_across_a_restart_between_two_admissions",
            restart,
        ),
        (
            "jitter_lengthens_each_interval_by_a_share_fixed_by_the_dispatch",
            jitter,
        ),
        (
            "in_every_window_the_admitted_units_are_at_most_burst_plus_window_over_interval",
            windows,
        ),
        (
            "a_pause_admits_nothing_survives_a_restart_and_an_apply_and_a_resume_wakes_the_waiters",
            pause,
        ),
        (
            "a_deployment_without_limits_reads_no_limit_row_in_claim_completion_or_recovery",
            no_limits_no_reads,
        ),
    ]
}

const SECOND: i64 = 1_000;

/// A limit `name` over the tasks `names` of the flow `etl.orders`.
pub(super) fn rated(
    name: &str,
    slots: Option<i64>,
    rate: &str,
    burst: Option<i64>,
    jitter: Option<&str>,
    names: &[&str],
) -> DesiredResource {
    let members: Vec<String> = names
        .iter()
        .map(|task| format!("etl.orders.{task}"))
        .collect();
    DesiredResource {
        kind: ResourceKind::Limit,
        name: name.into(),
        values: vec![
            value("burst", json!(burst.unwrap_or(1))),
            value("groups", json!([])),
            value("jitter", json!(jitter.unwrap_or("0%"))),
            value("rate", json!(rate)),
            value("slots", json!(slots)),
            value("tasks", json!(members)),
        ],
    }
}

/// An engine on a frozen clock with the flow `etl.orders` of `names`
/// applied under `limit`, a worker, and the frozen time.
pub(super) fn start<B: Backend>(
    h: &mut Harness<B>,
    names: &[&str],
    limit: DesiredResource,
) -> (E<B>, String, i64) {
    let mut e = h.engine_with(limits());
    let t0 = e.now_ms().unwrap() + 60 * SECOND;
    h.controls.freeze_clock(t0);
    let worker = e.register_worker("worker", "host").unwrap();
    apply(
        &mut e,
        names.iter().map(|name| task(name)).collect(),
        vec![limit],
    );
    (e, worker, t0)
}

fn view<S: Store>(e: &mut Engine<S>, name: &str) -> LimitView {
    detail(e, name).view
}

/// `next_unit_ms` of a limit: the rate's one stored time.
pub(super) fn next_unit<S: Store>(e: &mut Engine<S>, name: &str) -> Option<i64> {
    view(e, name).row.next_unit_ms
}

/// The waiters of a limit in wake order, as `(TASK, not_before_ms)`.
fn parked<S: Store>(e: &mut Engine<S>, name: &str) -> Vec<(String, i64)> {
    detail(e, name)
        .waiters
        .into_iter()
        .map(|row| (row.waiter.task, row.not_before_ms))
        .collect()
}

/// Guard 7's rate wait of `id`: the time the rate admits it.
pub(super) fn rate_wait<S: Store>(e: &mut Engine<S>, id: &InvocationId) -> Option<i64> {
    let explanation = e.explain(id, "observer").unwrap().unwrap();
    explanation
        .guards
        .into_iter()
        .find_map(|(_, verdict)| match verdict {
            Verdict::Wait(Wait::LimitRate { due_ms, .. }) => Some(due_ms),
            _ => None,
        })
}

/// The time the store recorded for the admission of `task`: its
/// reservation's.
pub(super) fn admitted_at<S: Store>(e: &mut Engine<S>, name: &str, task: &str) -> i64 {
    detail(e, name)
        .holders
        .iter()
        .filter(|row| row.task == task)
        .map(|row| row.reserved_at_ms)
        .max()
        .unwrap_or_else(|| panic!("{task} holds no reservation of {name}"))
}

/// The acceptance bound: any `n` admissions in a row span at least
/// `(n - burst)` intervals, so a window holds at most `burst + window /
/// interval` of them.
fn assert_windows(times: &[i64], burst: i64, interval_ms: i64) {
    for (first, start) in times.iter().enumerate() {
        for (last, end) in times.iter().enumerate().skip(first) {
            let units = (last - first + 1) as i64;
            let window = end - start;
            assert!(
                units <= burst + window / interval_ms,
                "{units} units in a window of {window} ms with burst {burst} and interval \
                 {interval_ms} ms: {times:?}"
            );
        }
    }
}

fn spacing<B: Backend>(h: &mut Harness<B>) {
    let names = ["a", "b", "c", "d", "e"];
    let (mut e, worker, t0) = start(h, &names, rated("api", None, "1/2s", None, None, &names));
    let r = run(&mut e, ORDERS, "r1");
    let listed = view(&mut e, "api");
    assert_eq!(
        (
            listed.row.slots,
            listed.row.rate.map(|rate| rate.interval_ms())
        ),
        (None, Some(2 * SECOND))
    );
    assert_eq!((listed.row.burst, listed.row.jitter_pct), (1, 0));
    assert_eq!(
        listed.next_unit_ms(),
        Some(t0),
        "an unused limit admits now"
    );
    // The first dispatch spends the one unit: it is named in its attempt
    // and the stored time moves one interval on.
    let first = e
        .claim(&worker, &Selector::default(), LEASE)
        .unwrap()
        .expect("the first unit");
    assert_eq!(first.invocation.id.task, "a");
    assert_eq!(limits_of(&first, &mut e), json!(["api"]));
    assert_eq!(admitted_at(&mut e, "api", "a"), t0);
    assert_eq!(next_unit(&mut e, "api"), Some(t0 + 2 * SECOND));
    // Nothing else is due. Each waiter is parked at the time its own
    // unit comes: one interval after the waiter ahead of it.
    assert_eq!(any(&mut e, &worker), None);
    assert_eq!(usage(&mut e, "api"), (1, 0, 4));
    assert_eq!(
        parked(&mut e, "api"),
        [
            ("b".to_owned(), t0 + 2 * SECOND),
            ("c".to_owned(), t0 + 4 * SECOND),
            ("d".to_owned(), t0 + 6 * SECOND),
            ("e".to_owned(), t0 + 8 * SECOND),
        ]
    );
    // Parking spent nothing, and the explanation names the time.
    assert_eq!(next_unit(&mut e, "api"), Some(t0 + 2 * SECOND));
    assert_eq!(rate_wait(&mut e, &id(&r, "b")), Some(t0 + 2 * SECOND));
    assert_eq!(limit_wait(&mut e, &id(&r, "b")), None);
    assert_eq!(view(&mut e, "api").next_unit_ms(), Some(t0 + 2 * SECOND));
    // Nothing polls: a claim before the due time reads no limit.
    let reads = h.controls.limit_reads();
    h.controls.advance(2 * SECOND - 1);
    for _ in 0..3 {
        assert_eq!(any(&mut e, &worker), None);
    }
    assert_eq!(h.controls.limit_reads(), reads);
    // At the due time exactly one more is admitted, and the others stay
    // where they were parked.
    h.controls.advance(1);
    assert_eq!(any(&mut e, &worker).as_deref(), Some("r1/b"));
    assert_eq!(admitted_at(&mut e, "api", "b"), t0 + 2 * SECOND);
    assert_eq!(any(&mut e, &worker), None);
    assert_eq!(
        parked(&mut e, "api"),
        [
            ("c".to_owned(), t0 + 4 * SECOND),
            ("d".to_owned(), t0 + 6 * SECOND),
            ("e".to_owned(), t0 + 8 * SECOND),
        ]
    );
    h.controls.advance(2 * SECOND);
    assert_eq!(any(&mut e, &worker).as_deref(), Some("r1/c"));
    assert_eq!(next_unit(&mut e, "api"), Some(t0 + 6 * SECOND));
    // A changed rate wakes the waiters; the stored time is kept, so the
    // next unit still comes when the old rate promised, and the ones
    // after it at the new interval.
    apply(
        &mut e,
        names.iter().map(|name| task(name)).collect(),
        vec![rated("api", None, "1/1s", None, None, &names)],
    );
    assert_eq!(next_unit(&mut e, "api"), Some(t0 + 6 * SECOND));
    assert_eq!(any(&mut e, &worker), None);
    assert_eq!(
        parked(&mut e, "api"),
        [
            ("d".to_owned(), t0 + 6 * SECOND),
            ("e".to_owned(), t0 + 7 * SECOND),
        ]
    );
    h.controls.advance(2 * SECOND);
    assert_eq!(any(&mut e, &worker).as_deref(), Some("r1/d"));
    assert_eq!(any(&mut e, &worker), None);
    h.controls.advance(SECOND);
    assert_eq!(any(&mut e, &worker).as_deref(), Some("r1/e"));
    assert_eq!(admitted_at(&mut e, "api", "e"), t0 + 7 * SECOND);
    assert_eq!(usage(&mut e, "api"), (5, 0, 0));
    // A completion frees no slot of a limit without slots and wakes
    // nobody; the reservation is released.
    e.complete(&succeed(&first, "a")).unwrap();
    assert_eq!(usage(&mut e, "api"), (4, 0, 0));
}

fn burst<B: Backend>(h: &mut Harness<B>) {
    let names = ["a", "b", "c", "d", "e", "f", "g", "h"];
    let (mut e, worker, t0) = start(h, &names, rated("api", None, "1/2s", Some(3), None, &names));
    run(&mut e, ORDERS, "r1");
    let mut times = Vec::new();
    // The burst at once, then spacing.
    for task in ["a", "b", "c"] {
        assert_eq!(any(&mut e, &worker), Some(format!("r1/{task}")));
        times.push(admitted_at(&mut e, "api", task));
    }
    assert_eq!(times, [t0, t0, t0]);
    assert_eq!(any(&mut e, &worker), None);
    assert_eq!(next_unit(&mut e, "api"), Some(t0 + 6 * SECOND));
    assert_eq!(
        parked(&mut e, "api")[..2],
        [
            ("d".to_owned(), t0 + 2 * SECOND),
            ("e".to_owned(), t0 + 4 * SECOND)
        ]
    );
    h.controls.advance(2 * SECOND - 1);
    assert_eq!(any(&mut e, &worker), None);
    h.controls.advance(1);
    assert_eq!(any(&mut e, &worker).as_deref(), Some("r1/d"));
    times.push(admitted_at(&mut e, "api", "d"));
    assert_eq!(any(&mut e, &worker), None);
    // An hour idle restores the burst and no more: three at once, and the
    // fourth one interval later.
    h.controls.advance(3_600 * SECOND);
    let idle = t0 + 2 * SECOND + 3_600 * SECOND;
    for task in ["e", "f", "g"] {
        assert_eq!(any(&mut e, &worker), Some(format!("r1/{task}")));
        times.push(admitted_at(&mut e, "api", task));
    }
    assert_eq!(times[4..], [idle, idle, idle]);
    assert_eq!(any(&mut e, &worker), None);
    assert_eq!(parked(&mut e, "api"), [("h".to_owned(), idle + 2 * SECOND)]);
    h.controls.advance(2 * SECOND - 1);
    assert_eq!(any(&mut e, &worker), None);
    h.controls.advance(1);
    assert_eq!(any(&mut e, &worker).as_deref(), Some("r1/h"));
    times.push(admitted_at(&mut e, "api", "h"));
    assert_windows(&times, 3, 2 * SECOND);
}

fn step_back<B: Backend>(h: &mut Harness<B>) {
    let names = ["a", "b", "c"];
    let (mut e, worker, t0) = start(h, &names, rated("api", None, "1/2s", None, None, &names));
    let r = run(&mut e, ORDERS, "r1");
    let (b, c) = (id(&r, "b"), id(&r, "c"));
    // The tasks became ready well before the clock steps, so only the
    // rate decides below.
    h.controls.advance(100 * SECOND);
    let t0 = t0 + 100 * SECOND;
    admit(&mut e, &worker, &id(&r, "a"));
    // The clock steps back five seconds: the wait is to the stored time,
    // which did not move.
    h.controls.advance(-5 * SECOND);
    assert_eq!(e.now_ms().unwrap(), t0 - 5 * SECOND);
    assert!(claim(&mut e, &worker, &b).is_none());
    assert_eq!(rate_wait(&mut e, &b), Some(t0 + 2 * SECOND));
    assert_eq!(parked(&mut e, "api"), [("b".to_owned(), t0 + 2 * SECOND)]);
    assert_eq!(next_unit(&mut e, "api"), Some(t0 + 2 * SECOND));
    h.controls.advance(7 * SECOND - 1);
    assert!(claim(&mut e, &worker, &b).is_none());
    h.controls.advance(1);
    admit(&mut e, &worker, &b);
    assert_eq!(admitted_at(&mut e, "api", "b"), t0 + 2 * SECOND);
    assert_eq!(next_unit(&mut e, "api"), Some(t0 + 4 * SECOND));
    // A minute back, and an admission attempt there: nothing is admitted
    // and the stored time is not pulled back with the clock.
    h.controls.advance(-60 * SECOND);
    assert!(claim(&mut e, &worker, &c).is_none());
    assert_eq!(rate_wait(&mut e, &c), Some(t0 + 4 * SECOND));
    assert_eq!(parked(&mut e, "api"), [("c".to_owned(), t0 + 4 * SECOND)]);
    assert_eq!(next_unit(&mut e, "api"), Some(t0 + 4 * SECOND));
    h.controls.advance(62 * SECOND - 1);
    assert!(claim(&mut e, &worker, &c).is_none());
    h.controls.advance(1);
    admit(&mut e, &worker, &c);
    assert_eq!(admitted_at(&mut e, "api", "c"), t0 + 4 * SECOND);
}

fn no_slot_no_unit<B: Backend>(h: &mut Harness<B>) {
    let names = ["a", "b", "c"];
    let (mut e, worker, t0) = start(h, &names, rated("api", Some(1), "1/2s", None, None, &names));
    let r = run(&mut e, ORDERS, "r1");
    let (b, c) = (id(&r, "b"), id(&r, "c"));
    let first = admit(&mut e, &worker, &id(&r, "a"));
    assert_eq!(next_unit(&mut e, "api"), Some(t0 + 2 * SECOND));
    // Long after the rate would admit, the one slot is still held: the
    // task waits for the slot (not for the rate) and spends nothing.
    h.controls.advance(10 * SECOND);
    assert!(claim(&mut e, &worker, &b).is_none());
    assert_eq!(
        limit_wait(&mut e, &b).map(|(name, _)| name).as_deref(),
        Some("api")
    );
    assert_eq!(rate_wait(&mut e, &b), None);
    assert_eq!(next_unit(&mut e, "api"), Some(t0 + 2 * SECOND));
    assert_eq!(usage(&mut e, "api"), (1, 0, 1));
    // The freed slot wakes it; its unit is spent at its own admission.
    e.complete(&succeed(&first, "a")).unwrap();
    let second = admit(&mut e, &worker, &b);
    assert_eq!(admitted_at(&mut e, "api", "b"), t0 + 10 * SECOND);
    assert_eq!(next_unit(&mut e, "api"), Some(t0 + 12 * SECOND));
    // With the slot free again the next task waits for the rate alone.
    e.complete(&succeed(&second, "b")).unwrap();
    assert_eq!(usage(&mut e, "api"), (0, 0, 0));
    assert!(claim(&mut e, &worker, &c).is_none());
    assert_eq!(rate_wait(&mut e, &c), Some(t0 + 12 * SECOND));
    assert_eq!(limit_wait(&mut e, &c), None);
    assert_eq!(next_unit(&mut e, "api"), Some(t0 + 12 * SECOND));
    assert_eq!(usage(&mut e, "api"), (0, 0, 1));
    h.controls.advance(2 * SECOND);
    admit(&mut e, &worker, &c);
    assert_eq!(usage(&mut e, "api"), (1, 0, 0));
    // A member of two rates waits for the later unit and spends neither
    // until both admit it.
    let both = ["a", "b", "c"];
    apply(
        &mut e,
        both.iter().map(|name| task(name)).collect(),
        vec![
            rated("fast", None, "1/1s", None, None, &both),
            rated("slow", None, "1/10s", None, None, &both),
        ],
    );
    let r2 = run(&mut e, ORDERS, "r2");
    let now = e.now_ms().unwrap();
    admit(&mut e, &worker, &id(&r2, "a"));
    assert_eq!(next_unit(&mut e, "fast"), Some(now + SECOND));
    assert_eq!(next_unit(&mut e, "slow"), Some(now + 10 * SECOND));
    h.controls.advance(5 * SECOND);
    assert!(claim(&mut e, &worker, &id(&r2, "b")).is_none());
    assert_eq!(rate_wait(&mut e, &id(&r2, "b")), Some(now + 10 * SECOND));
    assert_eq!(
        parked(&mut e, "slow"),
        [("b".to_owned(), now + 10 * SECOND)]
    );
    assert!(parked(&mut e, "fast").is_empty());
    assert_eq!(next_unit(&mut e, "fast"), Some(now + SECOND));
    assert_eq!(next_unit(&mut e, "slow"), Some(now + 10 * SECOND));
    h.controls.advance(5 * SECOND);
    let admitted = admit(&mut e, &worker, &id(&r2, "b"));
    assert_eq!(limits_of(&admitted, &mut e), json!(["fast", "slow"]));
    assert_eq!(next_unit(&mut e, "fast"), Some(now + 11 * SECOND));
    assert_eq!(next_unit(&mut e, "slow"), Some(now + 20 * SECOND));
}

fn restart<B: Backend>(h: &mut Harness<B>) {
    let names = ["a", "b", "c"];
    let (mut e, worker, t0) = start(h, &names, rated("api", None, "1/2s", None, None, &names));
    let r = run(&mut e, ORDERS, "r1");
    admit(&mut e, &worker, &id(&r, "a"));
    drop(e);
    // Another process: a new handle on the store and a new worker. The
    // stored time is all the rate has, so it spaces across the restart.
    let mut e = h.engine_with(limits());
    let worker = e.register_worker("second", "host").unwrap();
    assert_eq!(next_unit(&mut e, "api"), Some(t0 + 2 * SECOND));
    assert!(claim(&mut e, &worker, &id(&r, "b")).is_none());
    assert_eq!(rate_wait(&mut e, &id(&r, "b")), Some(t0 + 2 * SECOND));
    h.controls.advance(2 * SECOND - 1);
    assert_eq!(any(&mut e, &worker), None);
    drop(e);
    // And once more while the waiter is parked.
    let mut e = h.engine_with(limits());
    let worker = e.register_worker("third", "host").unwrap();
    assert_eq!(any(&mut e, &worker), None);
    h.controls.advance(1);
    assert_eq!(any(&mut e, &worker).as_deref(), Some("r1/b"));
    assert_eq!(admitted_at(&mut e, "api", "b"), t0 + 2 * SECOND);
    assert_eq!(any(&mut e, &worker), None);
    h.controls.advance(2 * SECOND);
    assert_eq!(any(&mut e, &worker).as_deref(), Some("r1/c"));
}

fn jitter<B: Backend>(h: &mut Harness<B>) {
    let names = ["a", "b", "c", "d"];
    let (mut e, worker, t0) = start(
        h,
        &names,
        rated("api", None, "1/2s", None, Some("50%"), &names),
    );
    let r = run(&mut e, ORDERS, "r1");
    assert_eq!(view(&mut e, "api").row.jitter_pct, 50);
    let mut now = t0;
    let mut extras = Vec::new();
    for name in names {
        let before = view(&mut e, "api").row;
        let admission = admit(&mut e, &worker, &id(&r, name));
        assert_eq!(admitted_at(&mut e, "api", name), now);
        // The interval is lengthened by at most half of itself, never
        // shortened, by a share the limit and the dispatch fix.
        let next = next_unit(&mut e, "api").expect("a unit was spent");
        let extra = next - now - 2 * SECOND;
        assert!((0..=SECOND).contains(&extra), "jitter of {extra} ms");
        assert_eq!(
            crate::limits::spent(&before, &id(&r, name), admission.fence.epoch, now),
            Some(next)
        );
        extras.push(extra);
        // Not one millisecond before the lengthened interval is over.
        h.controls.advance(next - now - 1);
        assert_eq!(any(&mut e, &worker), None);
        h.controls.advance(1);
        now = next;
    }
    assert!(
        extras.iter().any(|extra| *extra != extras[0]),
        "each dispatch has its own share: {extras:?}"
    );
}

fn windows<B: Backend>(h: &mut Harness<B>) {
    let names: Vec<String> = (0..24).map(|at| format!("m{at:02}")).collect();
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    // Three each second is an interval of 334 ms, rounded up.
    let (mut e, worker, _) = start(h, &names, rated("api", None, "3/1s", Some(2), None, &names));
    run(&mut e, ORDERS, "r1");
    let interval = view(&mut e, "api").row.rate.unwrap().interval_ms();
    assert_eq!(interval, 334);
    let mut times = Vec::new();
    // Claims arrive at irregular moments (a fixed sequence of steps from
    // 1 to 500 ms): early, on time and late.
    let mut step: u64 = 7;
    for _ in 0..10_000 {
        match e.claim(&worker, &Selector::default(), LEASE).unwrap() {
            Some(admission) => {
                times.push(admitted_at(&mut e, "api", &admission.invocation.id.task));
            }
            None => {
                step = (step * 1_103_515_245 + 12_345) % 2_147_483_648;
                h.controls.advance(1 + (step % 500) as i64);
            }
        }
        if times.len() == names.len() {
            break;
        }
    }
    assert_eq!(times.len(), names.len(), "every task was admitted");
    assert_windows(&times, 2, interval);
    // The bound is tight at the start: the burst at once.
    assert_eq!(times[0], times[1]);
    assert!(times[2] - times[0] >= interval);
}

fn pause<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine_with(limits());
    let t0 = e.now_ms().unwrap() + 60 * SECOND;
    h.controls.freeze_clock(t0);
    let worker = e.register_worker("worker", "host").unwrap();
    let names = ["a", "b", "c", "d"];
    let members = [
        "etl.orders.a",
        "etl.orders.b",
        "etl.orders.c",
        "etl.orders.d",
    ];
    let tasks = || {
        let mut tasks: Vec<TaskSpec> = names.iter().map(|name| task(name)).collect();
        tasks.push(task("plain"));
        tasks
    };
    apply(&mut e, tasks(), vec![limit("db", 2, &[], &members)]);
    let r = run(&mut e, ORDERS, "r1");
    let (a, b) = (id(&r, "a"), id(&r, "b"));
    let holder = admit(&mut e, &worker, &a);
    // A pause with no end, and a reason.
    assert!(e.pause_limit("absent", None, None).unwrap().is_none());
    let paused = e
        .pause_limit("db", None, Some("quota spent"))
        .unwrap()
        .expect("the limit exists");
    assert!(paused.paused());
    assert_eq!(paused.paused_until_ms(), None);
    let record = paused.pause().expect("the pause is recorded");
    assert_eq!(
        (record.at_ms, record.reason.as_deref()),
        (t0, Some("quota spent"))
    );
    // Nothing is admitted, though a slot is free: the member is parked
    // and its explanation names the pause.
    assert!(claim(&mut e, &worker, &b).is_none());
    assert_eq!(state(&mut e, &b), InvocationState::Ready);
    let explanation = e.explain(&b, "observer").unwrap().unwrap();
    assert!(
        explanation.guards.iter().any(|(_, verdict)| matches!(
            verdict,
            Verdict::Wait(Wait::LimitPaused { limit, until_ms: None, paused_at_ms, reason })
                if limit == "db" && *paused_at_ms == Some(t0)
                    && reason.as_deref() == Some("quota spent")
        )),
        "{:?}",
        explanation.guards
    );
    // Work outside the limit goes on, and so does the dispatch that
    // holds a slot: a pause stops nothing that runs.
    assert_eq!(any(&mut e, &worker).as_deref(), Some("r1/plain"));
    assert_eq!(usage(&mut e, "db"), (1, 0, 3));
    e.complete(&succeed(&holder, "a")).unwrap();
    assert_eq!(usage(&mut e, "db"), (0, 0, 3));
    assert_eq!(any(&mut e, &worker), None);
    drop(e);
    // The pause is stored: a restarted process finds it.
    let mut e = h.engine_with(limits());
    let worker = e.register_worker("second", "host").unwrap();
    assert!(view(&mut e, "db").paused());
    assert!(claim(&mut e, &worker, &b).is_none());
    // An apply that changes the definition keeps it, though it wakes the
    // waiters to look again.
    apply(&mut e, tasks(), vec![limit("db", 3, &[], &members)]);
    let changed = view(&mut e, "db");
    assert_eq!((changed.row.slots, changed.paused()), (Some(3), true));
    assert_eq!(
        changed.pause().and_then(|record| record.reason).as_deref(),
        Some("quota spent")
    );
    assert_eq!(any(&mut e, &worker), None);
    assert_eq!(usage(&mut e, "db"), (0, 0, 3));
    // A resume clears it and wakes every waiter: they are admitted with
    // no clock movement (their recheck is far beyond the case).
    let resumed = e.resume_limit("db").unwrap().expect("the limit exists");
    assert!(!resumed.paused());
    assert_eq!(
        (resumed.row.paused_until_ms, &resumed.row.pause),
        (None, &None)
    );
    let mut admitted = Vec::new();
    while let Some(admission) = e.claim(&worker, &Selector::default(), LEASE).unwrap() {
        admitted.push(admission);
    }
    let mut woken: Vec<&str> = admitted
        .iter()
        .map(|admission| admission.invocation.id.task.as_str())
        .collect();
    woken.sort_unstable();
    assert_eq!(woken, ["b", "c", "d"]);
    assert_eq!(usage(&mut e, "db"), (3, 0, 0));
    // Resuming a limit that is not paused changes nothing.
    assert_eq!(
        e.resume_limit("db").unwrap().map(|view| view.row),
        Some(resumed.row)
    );
    for (at, admission) in admitted.iter().enumerate() {
        e.complete(&succeed(admission, &format!("done-{at}")))
            .unwrap();
    }
    // A pause with an end parks its waiters at that time and is over
    // then by itself.
    let timed = e
        .pause_limit("db", Some(30 * SECOND), None)
        .unwrap()
        .expect("the limit exists");
    assert_eq!(timed.paused_until_ms(), Some(t0 + 30 * SECOND));
    assert_eq!(timed.pause().map(|record| record.reason), Some(None));
    let r2 = run(&mut e, ORDERS, "r2");
    let again = id(&r2, "a");
    assert!(claim(&mut e, &worker, &again).is_none());
    assert_eq!(
        detail(&mut e, "db")
            .waiters
            .iter()
            .map(|row| (row.waiter.task.as_str(), row.not_before_ms))
            .collect::<Vec<_>>(),
        [("a", t0 + 30 * SECOND)]
    );
    assert!(
        e.explain(&again, "observer")
            .unwrap()
            .unwrap()
            .guards
            .iter()
            .any(|(_, verdict)| matches!(
                verdict,
                Verdict::Wait(Wait::LimitPaused { until_ms, reason: None, .. })
                    if *until_ms == Some(t0 + 30 * SECOND)
            ))
    );
    h.controls.advance(30 * SECOND - 1);
    assert!(claim(&mut e, &worker, &again).is_none());
    h.controls.advance(1);
    assert!(!view(&mut e, "db").paused());
    admit(&mut e, &worker, &again);
    // A pause is refused on a deployment that is not active.
    e.deactivate().unwrap();
    assert!(e.pause_limit("db", None, None).is_err());
    assert!(e.resume_limit("db").is_err());
}

/// Whether `deployment.limits` is set.
fn flagged<B: Backend>(h: &mut Harness<B>) -> bool {
    let mut store = h.connect();
    let mut tx = store.begin(Intent::Read).unwrap();
    tx.load_deployment().unwrap().0.limits
}

fn no_limits_no_reads<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine_with(limits());
    let worker = e.register_worker("worker", "host").unwrap();
    let mut flaky = task("flaky");
    flaky.retry = Some(RetryPolicy::fixed(2, DELAY as u64));
    let mut lost = task("lost");
    lost.loss_policy = LossPolicy::RetrySafe;
    let tasks = || {
        vec![
            task("a"),
            task("b"),
            flaky.clone(),
            lost.clone(),
            resumable("poll"),
        ]
    };
    apply(&mut e, tasks(), Vec::new());
    assert!(!flagged(h));
    let r = run(&mut e, ORDERS, "r1");
    let reads = h.controls.limit_reads();
    // Admissions, a success, a failure that retries, a deferral with its
    // re-entry, and a lost attempt that recovery makes ready again.
    let first = admit(&mut e, &worker, &id(&r, "a"));
    e.complete(&succeed(&first, "a")).unwrap();
    let failing = admit(&mut e, &worker, &id(&r, "flaky"));
    e.complete(&fail(&failing, "flaky-1", "error")).unwrap();
    assert_eq!(state(&mut e, &id(&r, "flaky")), InvocationState::RetryWait);
    let polling = admit(&mut e, &worker, &id(&r, "poll"));
    let deferred = e
        .defer(&deferral(&polling, "defer-1", DELAY, b"{}"))
        .unwrap();
    let dropped = admit(&mut e, &worker, &id(&r, "lost"));
    let now = e.now_ms().unwrap();
    h.controls
        .advance((deferred.wake_at_ms - now).max(i64::from(LEASE)) + 1);
    assert_eq!(e.recover_expired(&id(&r, "lost")).unwrap(), Recovery::Ready);
    assert_eq!(dropped.fence.epoch, 1);
    let mut again = Vec::new();
    while let Some(admission) = e.claim(&worker, &Selector::default(), LEASE).unwrap() {
        again.push(admission.invocation.id.task.clone());
        e.complete(&succeed(&admission, &format!("again-{}", again.len())))
            .unwrap();
    }
    again.sort_unstable();
    assert_eq!(again, ["b", "flaky", "lost", "poll"]);
    assert_eq!(any(&mut e, &worker), None);
    assert_eq!(
        h.controls.limit_reads(),
        reads,
        "no limit row is read on a deployment without limits"
    );
    // The first limit sets the flag, in the transaction that inserts it;
    // from then on a claim that would admit reads the limits, for a task
    // outside every limit too.
    apply(
        &mut e,
        tasks(),
        vec![limit("db", 1, &[], &["etl.orders.a"])],
    );
    assert!(flagged(h));
    let r2 = run(&mut e, ORDERS, "r2");
    let reads = h.controls.limit_reads();
    let outside = admit(&mut e, &worker, &id(&r2, "b"));
    assert_eq!(limits_of(&outside, &mut e), Json::Null);
    assert!(h.controls.limit_reads() > reads);
    // A retired limit bounds nothing; the flag stays.
    apply(&mut e, tasks(), Vec::new());
    assert!(flagged(h));
    admit(&mut e, &worker, &id(&r2, "a"));
}
