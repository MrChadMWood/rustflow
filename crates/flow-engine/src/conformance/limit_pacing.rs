//! Named limits, in-body pacing (R32-M4-02 item L5) on every backend, on
//! the controlled clock: an admission names the limits its dispatch holds
//! and how its body may pace itself by an exclusive one; what the body
//! reports of its last unit moves the limit's one stored time in the
//! transaction that ends the dispatch, so the next holder is spaced from
//! it; a dispatch that reports nothing counts the one unit of its claim;
//! and a dispatch that ended with nothing known of its body leaves the
//! limit one interval ahead. A reported age is whole milliseconds, so the
//! unit is taken as spent one millisecond later. Every case freezes the clock, so each time
//! below is exact.

use super::checkpoints::{deferral, resumable};
use super::limit_rates::{admitted_at, next_unit, rate_wait, rated, start};
use super::limits::{ORDERS, any, apply, limit, limits, run, usage};
use super::protected::resolution;
use super::*;
use crate::envelope::Paced;
use crate::limits::{Held, Pace};

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "two_successive_holders_of_an_exclusive_limit_are_spaced_across_the_hand_over",
            hand_over,
        ),
        (
            "a_dispatch_that_reports_no_unit_of_its_own_counts_the_one_unit_of_its_claim",
            one_unit,
        ),
        (
            "a_lost_retry_safe_dispatch_and_a_resolved_hold_leave_the_limit_one_interval_ahead",
            lost,
        ),
        (
            "a_failure_and_a_deferral_move_the_limits_time_like_a_success",
            failure_and_deferral,
        ),
        (
            "an_admission_names_a_shared_limit_without_a_pace_and_its_report_moves_nothing",
            shared,
        ),
        (
            "a_paced_report_never_moves_the_time_back_and_keeps_burst_and_jitter",
            burst_and_jitter,
        ),
    ]
}

const SECOND: i64 = 1_000;

/// The body's last unit of `limit` was spent `age_ms` before it ended.
fn spent(mut envelope: Envelope, limit: &str, age_ms: u64) -> Envelope {
    envelope.paced.push(Paced {
        limit: limit.into(),
        age_ms,
    });
    envelope
}

fn exclusive(interval_ms: i64, jitter_pct: i64, burst: i64) -> Vec<Held> {
    vec![Held {
        limit: "api".into(),
        pace: Some(Pace {
            interval_ms,
            jitter_pct,
            burst,
        }),
    }]
}

fn hand_over<B: Backend>(h: &mut Harness<B>) {
    let names = ["a", "b", "c"];
    let (mut e, worker, t0) = start(h, &names, rated("api", Some(1), "1/2s", None, None, &names));
    let r = run(&mut e, ORDERS, "r1");
    // The admission says how the one holder paces itself.
    let first = admit(&mut e, &worker, &id(&r, "a"));
    assert_eq!(first.limits, exclusive(2 * SECOND, 0, 1));
    assert_eq!(next_unit(&mut e, "api"), Some(t0 + 2 * SECOND));
    // Nothing reaches the store while the body spends its own units.
    let reads = h.controls.limit_reads();
    h.controls.advance(9 * SECOND);
    assert_eq!(h.controls.limit_reads(), reads);
    assert_eq!(next_unit(&mut e, "api"), Some(t0 + 2 * SECOND));
    // It ends 400 ms after its last unit: the next unit is due one
    // interval after that one, not after the claim's.
    let last = t0 + 9 * SECOND - 400 + 1;
    let done = spent(succeed(&first, "a"), "api", 400);
    e.complete(&done).unwrap();
    assert_eq!(next_unit(&mut e, "api"), Some(last + 2 * SECOND));
    assert_eq!(usage(&mut e, "api").0, 0, "the slot is free");
    assert_eq!(any(&mut e, &worker), None);
    assert_eq!(rate_wait(&mut e, &id(&r, "b")), Some(last + 2 * SECOND));
    h.controls.advance(2 * SECOND - 400);
    assert_eq!(any(&mut e, &worker), None);
    h.controls.advance(1);
    assert_eq!(any(&mut e, &worker).as_deref(), Some("r1/b"));
    assert_eq!(admitted_at(&mut e, "api", "b"), last + 2 * SECOND);
    // A replay of the completion moves nothing.
    let after = next_unit(&mut e, "api");
    assert_eq!(after, Some(last + 4 * SECOND));
    e.complete(&done).unwrap();
    assert_eq!(next_unit(&mut e, "api"), after);
}

fn one_unit<B: Backend>(h: &mut Harness<B>) {
    let names = ["a", "b"];
    let (mut e, worker, t0) = start(h, &names, rated("api", Some(1), "1/2s", None, None, &names));
    let r = run(&mut e, ORDERS, "r1");
    let first = admit(&mut e, &worker, &id(&r, "a"));
    // Its body never called `limit`: the completion says nothing of the
    // limit, the stored time is the claim's, and the next holder starts
    // as soon as the slot is free and that one unit's interval is over.
    h.controls.advance(5 * SECOND);
    e.complete(&succeed(&first, "a")).unwrap();
    assert_eq!(next_unit(&mut e, "api"), Some(t0 + 2 * SECOND));
    assert_eq!(any(&mut e, &worker).as_deref(), Some("r1/b"));
    assert_eq!(admitted_at(&mut e, "api", "b"), t0 + 5 * SECOND);

    // A limit without a rate has nothing to move, and a deployment
    // without limits names none and reads no limit row.
    let mut e = h.engine_with(limits());
    apply(
        &mut e,
        vec![task("a"), task("b")],
        vec![limit("db", 1, &[], &["etl.orders.a"])],
    );
    let r = run(&mut e, ORDERS, "r2");
    let holder = admit(&mut e, &worker, &id(&r, "a"));
    assert_eq!(
        holder.limits,
        [Held {
            limit: "db".into(),
            pace: Some(Pace {
                interval_ms: 0,
                jitter_pct: 0,
                burst: 1
            }),
        }]
    );
    e.complete(&spent(succeed(&holder, "r2-a"), "db", 0))
        .unwrap();
    assert_eq!(next_unit(&mut e, "db"), None);
    let free = admit(&mut e, &worker, &id(&r, "b"));
    assert_eq!(free.limits, []);
    apply(&mut e, vec![task("a"), task("b")], Vec::new());
    let r = run(&mut e, ORDERS, "r3");
    let plain = admit(&mut e, &worker, &id(&r, "a"));
    assert_eq!(plain.limits, []);
    let reads = h.controls.limit_reads();
    // A report of a limit the dispatch does not hold is ignored.
    e.complete(&spent(succeed(&plain, "r3-a"), "api", 0))
        .unwrap();
    assert_eq!(h.controls.limit_reads(), reads);
}

fn lost<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine_with(limits());
    let t0 = e.now_ms().unwrap() + 60 * SECOND;
    h.controls.freeze_clock(t0);
    let worker = e.register_worker("worker", "host").unwrap();
    let mut safe = task("safe");
    safe.loss_policy = LossPolicy::RetrySafe;
    let names = ["safe", "held", "next"];
    apply(
        &mut e,
        vec![safe, task("held"), task("next")],
        vec![rated("api", Some(1), "1/2s", None, None, &names)],
    );
    let r = run(&mut e, ORDERS, "r1");
    let (safe, held, next) = (id(&r, "safe"), id(&r, "held"), id(&r, "next"));
    // The body was killed in the middle of its loop: nothing says when it
    // spent its last unit, so the recovery that releases the slot takes
    // it as spent then.
    admit(&mut e, &worker, &safe);
    assert_eq!(next_unit(&mut e, "api"), Some(t0 + 2 * SECOND));
    h.controls.advance(i64::from(LEASE) + 1);
    let recovered = t0 + i64::from(LEASE) + 1;
    assert_eq!(e.recover_expired(&safe).unwrap(), Recovery::Ready);
    assert_eq!(usage(&mut e, "api").0, 0);
    assert_eq!(next_unit(&mut e, "api"), Some(recovered + 2 * SECOND));
    assert_eq!(any(&mut e, &worker), None);
    h.controls.advance(2 * SECOND - 1);
    assert_eq!(any(&mut e, &worker), None);
    h.controls.advance(1);
    let again = e
        .claim(&worker, &Selector::default(), LEASE)
        .unwrap()
        .expect("one interval after the recovery");
    assert_eq!(
        admitted_at(&mut e, "api", &again.invocation.id.task),
        recovered + 2 * SECOND
    );
    e.complete(&succeed(&again, "again")).unwrap();
    // Whatever was admitted, finish `safe` and leave `held` to be lost.
    while state(&mut e, &safe) != InvocationState::Succeeded {
        h.controls.advance(2 * SECOND);
        if let Some(admission) = claim(&mut e, &worker, &safe) {
            e.complete(&succeed(&admission, "safe")).unwrap();
        }
    }
    h.controls.advance(2 * SECOND);

    // The default policy holds the invocation and its slot; the
    // resolution that releases the slot moves the time the same way.
    let dropped = match claim(&mut e, &worker, &held) {
        Some(admission) => admission,
        // It was the member admitted after the recovery.
        None => return assert_eq!(again.invocation.id, held),
    };
    h.controls.advance(i64::from(LEASE) + 1);
    assert_eq!(e.recover_expired(&held).unwrap(), Recovery::Held);
    let before = next_unit(&mut e, "api");
    h.controls.advance(30 * SECOND);
    let resolved = e.now_ms().unwrap();
    e.resolve(&resolution(
        &held,
        dropped.fence.epoch,
        Resolve::ReleaseExclusion,
    ))
    .unwrap();
    assert_ne!(next_unit(&mut e, "api"), before);
    assert_eq!(next_unit(&mut e, "api"), Some(resolved + 2 * SECOND));
    assert!(claim(&mut e, &worker, &next).is_none());
    h.controls.advance(2 * SECOND);
    if state(&mut e, &next) == InvocationState::Ready {
        admit(&mut e, &worker, &next);
        assert_eq!(admitted_at(&mut e, "api", "next"), resolved + 2 * SECOND);
    }
}

fn failure_and_deferral<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine_with(limits());
    let t0 = e.now_ms().unwrap() + 60 * SECOND;
    h.controls.freeze_clock(t0);
    let worker = e.register_worker("worker", "host").unwrap();
    let names = ["a", "poll", "z"];
    apply(
        &mut e,
        vec![task("a"), resumable("poll"), task("z")],
        vec![rated("api", Some(1), "1/2s", None, None, &names)],
    );
    let r = run(&mut e, ORDERS, "r1");
    // A body its worker stopped reports its last unit as spent just now.
    let failing = admit(&mut e, &worker, &id(&r, "a"));
    h.controls.advance(7 * SECOND);
    e.complete(&spent(fail(&failing, "a", "timeout"), "api", 0))
        .unwrap();
    assert_eq!(state(&mut e, &id(&r, "a")), InvocationState::Failed);
    assert_eq!(next_unit(&mut e, "api"), Some(t0 + 9 * SECOND + 1));
    assert!(claim(&mut e, &worker, &id(&r, "poll")).is_none());
    h.controls.advance(2 * SECOND);
    assert!(claim(&mut e, &worker, &id(&r, "poll")).is_none());
    h.controls.advance(1);
    // A deferral keeps its slot and moves the time in its own commit.
    let polling = admit(&mut e, &worker, &id(&r, "poll"));
    assert_eq!(next_unit(&mut e, "api"), Some(t0 + 11 * SECOND + 1));
    h.controls.advance(6 * SECOND);
    let mut later = deferral(&polling, "poll-1", 10 * SECOND, b"cursor");
    later.paced.push(Paced {
        limit: "api".into(),
        age_ms: 500,
    });
    e.defer(&later).unwrap();
    assert_eq!(
        usage(&mut e, "api").0,
        1,
        "the deferred dispatch keeps its slot"
    );
    assert_eq!(
        next_unit(&mut e, "api"),
        Some(t0 + 15 * SECOND + 2 - 500 + 2 * SECOND)
    );
    // A replay moves nothing.
    e.defer(&later).unwrap();
    assert_eq!(
        next_unit(&mut e, "api"),
        Some(t0 + 15 * SECOND + 2 - 500 + 2 * SECOND)
    );
}

fn shared<B: Backend>(h: &mut Harness<B>) {
    let names = ["a", "b"];
    for slots in [Some(2), None] {
        let mut e = h.engine_with(limits());
        let t0 = e.now_ms().unwrap() + 60 * SECOND;
        h.controls.freeze_clock(t0);
        let worker = e.register_worker("worker", "host").unwrap();
        apply(
            &mut e,
            names.iter().map(|name| task(name)).collect(),
            vec![rated("api", slots, "1/2s", None, None, &names)],
        );
        let key = format!("r{}", slots.unwrap_or(0));
        let r = run(&mut e, ORDERS, &key);
        // Other dispatches may hold the limit too: no pace is given, and
        // what such a body reports moves nothing.
        let first = admit(&mut e, &worker, &id(&r, "a"));
        assert_eq!(
            first.limits,
            [Held {
                limit: "api".into(),
                pace: None
            }]
        );
        let stored = next_unit(&mut e, "api");
        h.controls.advance(SECOND);
        e.complete(&spent(succeed(&first, &format!("{key}-a")), "api", 0))
            .unwrap();
        assert_eq!(next_unit(&mut e, "api"), stored);
        apply(
            &mut e,
            names.iter().map(|name| task(name)).collect(),
            Vec::new(),
        );
    }
}

fn burst_and_jitter<B: Backend>(h: &mut Harness<B>) {
    let names = ["a", "b", "c", "d"];
    let (mut e, worker, t0) = start(
        h,
        &names,
        rated("api", Some(1), "1/2s", Some(3), None, &names),
    );
    let r = run(&mut e, ORDERS, "r1");
    let first = admit(&mut e, &worker, &id(&r, "a"));
    assert_eq!(first.limits, exclusive(2 * SECOND, 0, 3));
    // A unit long ago moves nothing back: the stored time stays.
    let stored = next_unit(&mut e, "api");
    h.controls.advance(SECOND);
    e.complete(&spent(succeed(&first, "a"), "api", 3_600_000))
        .unwrap();
    assert_eq!(next_unit(&mut e, "api"), stored);
    // Nothing says how much of its burst a body spent, so the next unit
    // after its last is due as if it spent all of it: `burst` intervals
    // later.
    let second = admit(&mut e, &worker, &id(&r, "b"));
    h.controls.advance(SECOND);
    let last = t0 + 2 * SECOND + 1;
    e.complete(&spent(succeed(&second, "b"), "api", 0)).unwrap();
    assert!(claim(&mut e, &worker, &id(&r, "c")).is_none());
    assert_eq!(rate_wait(&mut e, &id(&r, "c")), Some(last + 6 * SECOND));
    h.controls.advance(6 * SECOND + 1);
    let third = admit(&mut e, &worker, &id(&r, "c"));
    e.complete(&succeed(&third, "c")).unwrap();

    // Jitter lengthens the interval after the last unit by a share fixed
    // by the dispatch: at most the declared percentage.
    let names = ["a", "b"];
    apply(
        &mut e,
        names.iter().map(|name| task(name)).collect(),
        vec![rated("api", Some(1), "1/2s", None, Some("50%"), &names)],
    );
    let r = run(&mut e, ORDERS, "r2");
    h.controls.advance(3_600 * SECOND);
    let first = admit(&mut e, &worker, &id(&r, "a"));
    assert_eq!(first.limits, exclusive(2 * SECOND, 50, 1));
    h.controls.advance(10 * SECOND);
    let last = e.now_ms().unwrap() + 1;
    let done = spent(succeed(&first, "r2-a"), "api", 0);
    e.complete(&done).unwrap();
    let next = next_unit(&mut e, "api").unwrap();
    assert!(
        (last + 2 * SECOND..=last + 3 * SECOND).contains(&next),
        "{next} after {last}"
    );
    e.complete(&done).unwrap();
    assert_eq!(next_unit(&mut e, "api"), Some(next));
}
