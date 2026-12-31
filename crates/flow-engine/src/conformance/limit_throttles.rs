//! Named limits, `Throttled` (R32-M4-02 item L4) on every backend, on the
//! controlled clock: a member's `throttled` failure waits by the
//! `on-throttle` policy of the limits its dispatch held, is counted apart
//! from the task's own retries, pauses those limits until the wake, and
//! is final once the policy is used up or the wake would pass the
//! deadline. Every case freezes the clock, so each time below is exact.

use super::limits::{ORDERS, apply, detail, limits, run, usage, value};
use super::protected::{asset, scoped};
use super::*;
use crate::limits::{FAILURE_THROTTLED, RunDue};
use crate::project::DesiredResource;
use serde_json::{Value as Json, json};

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "five_throttles_of_a_limit_holder_spend_no_retry_and_the_task_keeps_its_one_retry",
            five_throttles,
        ),
        (
            "a_throttle_wait_is_the_larger_of_retry_after_and_the_policys_backoff",
            larger_of,
        ),
        (
            "a_throttle_pauses_the_limit_so_another_members_admission_waits_for_the_wake",
            delays_others,
        ),
        (
            "exhausting_on_throttle_is_final_with_failure_throttled_and_spends_no_retry",
            exhausted,
        ),
        (
            "no_throttle_wake_is_scheduled_at_or_past_the_deadline",
            deadline,
        ),
        (
            "a_throttled_once_task_whose_body_started_is_held",
            once_held,
        ),
        (
            "a_replay_of_a_throttled_commit_returns_the_stored_wake_and_writes_nothing",
            replay,
        ),
        (
            "a_throttle_outside_every_limit_spends_the_tasks_own_retry_no_earlier_than_retry_after",
            no_limit,
        ),
        (
            "a_throttle_never_shortens_a_pause_and_a_runs_waits_name_the_time_or_the_paused_limit",
            pauses_and_waits,
        ),
        (
            "a_run_page_carries_the_throttle_waits_of_its_own_tasks_from_its_snapshot",
            page_throttles,
        ),
    ]
}

const SECOND: i64 = 1_000;

/// A limit `name` of `slots` over the tasks `names` of the flow
/// `etl.orders`, with the `on-throttle` values given (`None`: the
/// default policy).
fn throttling(
    name: &str,
    slots: i64,
    names: &[&str],
    on_throttle: Option<(i64, i64, &str, Json, f64)>,
) -> DesiredResource {
    let members: Vec<String> = names
        .iter()
        .map(|task| format!("etl.orders.{task}"))
        .collect();
    let mut values = vec![
        value("groups", json!([])),
        value("slots", json!(slots)),
        value("tasks", json!(members)),
    ];
    if let Some((max_retries, delay_ms, backoff, max_delay_ms, jitter)) = on_throttle {
        values.extend([
            value("on-throttle.backoff", json!(backoff)),
            value("on-throttle.delay_ms", json!(delay_ms)),
            value("on-throttle.jitter", json!(jitter)),
            value("on-throttle.max_delay_ms", max_delay_ms),
            value("on-throttle.max_retries", json!(max_retries)),
        ]);
    }
    values.sort_by(|a, b| a.path.cmp(&b.path));
    DesiredResource {
        kind: ResourceKind::Limit,
        name: name.into(),
        values,
    }
}

/// `fixed` waits of `delay_ms`, `max_retries` of them, no jitter.
fn fixed(max_retries: i64, delay_ms: i64) -> Option<(i64, i64, &'static str, Json, f64)> {
    Some((max_retries, delay_ms, "fixed", Json::Null, 0.0))
}

/// An engine on a frozen clock with the flow `etl.orders` of `tasks`
/// applied under `limits`, a worker, and the frozen time.
fn start<B: Backend>(
    h: &mut Harness<B>,
    tasks: Vec<TaskSpec>,
    resources: Vec<DesiredResource>,
) -> (E<B>, String, i64) {
    let mut e = h.engine_with(limits());
    let t0 = e.now_ms().unwrap() + 60 * SECOND;
    h.controls.freeze_clock(t0);
    let worker = e.register_worker("worker", "host").unwrap();
    apply(&mut e, tasks, resources);
    (e, worker, t0)
}

/// A `throttled` failure of `admission`, asking for `retry_after_ms`.
fn throttled(admission: &Admission, commit: &str, retry_after_ms: Option<u64>) -> Envelope {
    let mut envelope = fail(admission, commit, FAILURE_THROTTLED);
    envelope.status = Status::Failed {
        class: FAILURE_THROTTLED.into(),
        body_started: BodyStarted::Yes,
        retry_after_ms,
    };
    envelope
}

/// `(throttles_used, latest wake)` of a task; `(0, None)` without one.
fn throttles<S: Store>(e: &mut Engine<S>, id: &InvocationId) -> (i64, Option<i64>) {
    e.run_throttles(&id.run)
        .unwrap()
        .into_iter()
        .find(|found| found.last.task == id.task)
        .map_or((0, None), |found| (found.used, Some(found.last.wake_at_ms)))
}

/// The end of the limit's pause: `None` when it is not paused or the
/// pause has no end.
fn paused_until<S: Store>(e: &mut Engine<S>, name: &str) -> Option<i64> {
    detail(e, name).view.paused_until_ms()
}

/// Guard 7's pause wait of `id`: the time the pause ends.
fn pause_wait<S: Store>(e: &mut Engine<S>, id: &InvocationId) -> Option<Option<i64>> {
    let explanation = e.explain(id, "observer").unwrap().unwrap();
    explanation
        .guards
        .into_iter()
        .find_map(|(_, verdict)| match verdict {
            Verdict::Wait(Wait::LimitPaused { until_ms, .. }) => Some(until_ms),
            _ => None,
        })
}

fn due<S: Store>(e: &mut Engine<S>, run: &Submitted) -> RunDue {
    e.run_due(&run.run).unwrap().expect("the run exists")
}

fn five_throttles<B: Backend>(h: &mut Harness<B>) {
    // The acceptance of L4: `retry={"max_retries": 1}` survives five
    // throttles and still has its one retry.
    let mut call = task("call");
    call.retry = Some(RetryPolicy::fixed(1, DELAY as u64));
    let (mut e, worker, t0) = start(
        h,
        vec![call],
        vec![throttling("api", 1, &["call"], fixed(20, 2 * SECOND))],
    );
    let r = run(&mut e, ORDERS, "r1");
    let call = id(&r, "call");
    let mut now = t0;
    for n in 1..=5 {
        let attempt = admit(&mut e, &worker, &call);
        assert_eq!(attempt.fence.epoch, n);
        assert_eq!(attempt.retries_used, 0);
        let (receipt, wake) = e
            .complete_wake(&throttled(&attempt, &format!("t{n}"), None))
            .unwrap();
        assert_eq!(wake, Some(now + 2 * SECOND));
        assert_eq!(receipt.completion.commit, format!("t{n}"));
        let stored = row(&mut e, &call);
        assert_eq!(
            (stored.state, stored.retries_used, stored.not_before_ms),
            (InvocationState::RetryWait, 0, now + 2 * SECOND)
        );
        assert_eq!(stored.failure.as_deref(), Some(FAILURE_THROTTLED));
        assert_eq!(throttles(&mut e, &call), (n, Some(now + 2 * SECOND)));
        // The slot is given back while it waits, and nothing is claimable
        // before the wake.
        assert_eq!(usage(&mut e, "api"), (0, 0, 0));
        h.controls.advance(2 * SECOND - 1);
        assert!(claim(&mut e, &worker, &call).is_none());
        h.controls.advance(1);
        now += 2 * SECOND;
    }
    // Its own retry is still whole: an ordinary failure uses it...
    let attempt = admit(&mut e, &worker, &call);
    e.complete(&fail(&attempt, "boom", "Boom")).unwrap();
    let stored = row(&mut e, &call);
    assert_eq!(
        (stored.state, stored.retries_used, stored.not_before_ms),
        (InvocationState::RetryWait, 1, now + DELAY)
    );
    assert_eq!(throttles(&mut e, &call).0, 5);
    // ...and the retry runs and succeeds.
    h.controls.advance(DELAY);
    let last = admit(&mut e, &worker, &call);
    assert_eq!((last.fence.epoch, last.retries_used), (7, 1));
    e.complete(&succeed(&last, "done")).unwrap();
    assert_eq!(state(&mut e, &call), InvocationState::Succeeded);
    assert_eq!(throttles(&mut e, &call).0, 5);
}

fn larger_of<B: Backend>(h: &mut Harness<B>) {
    // Exponential from 1 s, capped at 8 s; a second limit waits 3 s flat;
    // a third shortens its 40 s by up to half.
    let (mut e, worker, t0) = start(
        h,
        vec![task("one"), task("two"), task("wide")],
        vec![
            throttling(
                "api",
                4,
                &["one", "two"],
                Some((20, SECOND, "exponential", json!(8 * SECOND), 0.0)),
            ),
            throttling("db", 4, &["two"], fixed(20, 3 * SECOND)),
            throttling(
                "feed",
                4,
                &["wide"],
                Some((20, 40 * SECOND, "fixed", Json::Null, 0.5)),
            ),
        ],
    );
    let r = run(&mut e, ORDERS, "r1");
    let (one, two, wide) = (id(&r, "one"), id(&r, "two"), id(&r, "wide"));
    let mut now = t0;
    // (what the task asked for, the policy's backoff) by throttle.
    for (n, (asked, backoff)) in [
        (Some(300), SECOND),            // shorter than the backoff
        (Some(5 * SECOND), 2 * SECOND), // longer than the backoff
        (None, 4 * SECOND),
        (Some(0), 8 * SECOND),
        (None, 8 * SECOND), // capped
    ]
    .into_iter()
    .enumerate()
    {
        let attempt = admit(&mut e, &worker, &one);
        let (_, wake) = e
            .complete_wake(&throttled(
                &attempt,
                &format!("one-{n}"),
                asked.map(|ms| ms as u64),
            ))
            .unwrap();
        let wait = backoff.max(asked.unwrap_or(0));
        assert_eq!(wake, Some(now + wait), "throttle {}", n + 1);
        assert_eq!(row(&mut e, &one).not_before_ms, now + wait);
        h.controls.advance(wait);
        now += wait;
    }
    // A member of two limits waits the longest of their policies, and
    // both are paused until then.
    let attempt = admit(&mut e, &worker, &two);
    let (_, wake) = e
        .complete_wake(&throttled(&attempt, "two-1", Some(SECOND as u64)))
        .unwrap();
    assert_eq!(wake, Some(now + 3 * SECOND));
    assert_eq!(paused_until(&mut e, "api"), Some(now + 3 * SECOND));
    assert_eq!(paused_until(&mut e, "db"), Some(now + 3 * SECOND));
    // Jitter shortens the policy's wait by at most its share, and never
    // below what the task asked for.
    let attempt = admit(&mut e, &worker, &wide);
    let (_, wake) = e
        .complete_wake(&throttled(&attempt, "wide-1", None))
        .unwrap();
    let wake = wake.expect("a throttle wait");
    assert!(
        (now + 20 * SECOND..=now + 40 * SECOND).contains(&wake),
        "{}",
        wake - now
    );
    h.controls.advance(wake - now);
    now = wake;
    let attempt = admit(&mut e, &worker, &wide);
    let (_, wake) = e
        .complete_wake(&throttled(&attempt, "wide-2", Some(39_999)))
        .unwrap();
    let wake = wake.expect("a throttle wait");
    assert!(
        (now + 39_999..=now + 40 * SECOND).contains(&wake),
        "{}",
        wake - now
    );
}

fn delays_others<B: Backend>(h: &mut Harness<B>) {
    let (mut e, worker, t0) = start(
        h,
        vec![task("a"), task("b"), task("free")],
        vec![throttling("api", 2, &["a", "b"], fixed(20, 5 * SECOND))],
    );
    let r = run(&mut e, ORDERS, "r1");
    let r2 = run(&mut e, ORDERS, "r2");
    let (a, b, other) = (id(&r, "a"), id(&r, "b"), id(&r2, "a"));
    let attempt = admit(&mut e, &worker, &a);
    e.complete(&throttled(&attempt, "a-1", Some(30 * SECOND as u64)))
        .unwrap();
    let wake = t0 + 30 * SECOND;
    // The limit is paused until the wake, and the record names the task.
    let view = detail(&mut e, "api").view;
    assert!(view.paused());
    assert_eq!(view.paused_until_ms(), Some(wake));
    let record = view.pause().expect("the pause is recorded");
    assert_eq!((record.at_ms, record.reason), (t0, None));
    let by = record.throttled.expect("the throttled task");
    assert_eq!((by.run.as_str(), by.task.as_str()), ("r1", "a"));
    // Other members, of this run and of another, are not admitted though
    // slots are free: they are parked until the pause ends.
    for waiting in [&b, &other] {
        assert!(claim(&mut e, &worker, waiting).is_none());
        assert_eq!(pause_wait(&mut e, waiting), Some(Some(wake)));
        assert_eq!(row(&mut e, waiting).not_before_ms, wake);
    }
    assert_eq!(usage(&mut e, "api"), (0, 0, 2));
    // A task outside the limit is not delayed.
    assert!(claim(&mut e, &worker, &id(&r, "free")).is_some());
    h.controls.advance(30 * SECOND - 1);
    assert!(claim(&mut e, &worker, &b).is_none());
    assert!(claim(&mut e, &worker, &other).is_none());
    // At the wake the pause is over: the waiters and the throttled task
    // are admitted.
    h.controls.advance(1);
    assert!(!detail(&mut e, "api").view.paused());
    let first = admit(&mut e, &worker, &b);
    let second = admit(&mut e, &worker, &other);
    e.complete(&succeed(&first, "b")).unwrap();
    e.complete(&succeed(&second, "other")).unwrap();
    let again = admit(&mut e, &worker, &a);
    assert_eq!((again.fence.epoch, again.retries_used), (2, 0));
    e.complete(&succeed(&again, "a-2")).unwrap();
}

fn exhausted<B: Backend>(h: &mut Harness<B>) {
    // The task's own retry would admit any class: a throttle of a limit
    // holder never reaches it.
    let mut call = task("call");
    call.retry = Some(RetryPolicy::fixed(3, DELAY as u64));
    let mut quiet = task("quiet");
    quiet.retry = Some(RetryPolicy::fixed(3, DELAY as u64));
    let (mut e, worker, t0) = start(
        h,
        vec![
            call,
            quiet,
            after("next", TriggerRule::AllSuccess, &["call"]),
        ],
        vec![throttling("api", 2, &["call", "quiet"], fixed(2, SECOND))],
    );
    let r = run(&mut e, ORDERS, "r1");
    let (call, quiet) = (id(&r, "call"), id(&r, "quiet"));
    let mut now = t0;
    for n in 1..=2 {
        let attempt = admit(&mut e, &worker, &call);
        e.complete(&throttled(&attempt, &format!("t{n}"), None))
            .unwrap();
        assert_eq!(state(&mut e, &call), InvocationState::RetryWait);
        h.controls.advance(SECOND);
        now += SECOND;
    }
    // The third throttle is final: failure `throttled`, no wake, no retry
    // spent, and the dependant settles.
    let attempt = admit(&mut e, &worker, &call);
    let (_, wake) = e
        .complete_wake(&throttled(&attempt, "t3", Some(7 * SECOND as u64)))
        .unwrap();
    assert_eq!(wake, None);
    let stored = row(&mut e, &call);
    assert_eq!(
        (stored.state, stored.retries_used, stored.failure.as_deref()),
        (InvocationState::Failed, 0, Some(FAILURE_THROTTLED))
    );
    assert_eq!(throttles(&mut e, &call).0, 2);
    assert_eq!(
        state(&mut e, &id(&r, "next")),
        InvocationState::UpstreamFailed
    );
    assert_eq!(usage(&mut e, "api"), (0, 0, 0));
    // The service still asked for seven seconds: the limit is paused for
    // them, so the other member waits.
    assert_eq!(paused_until(&mut e, "api"), Some(now + 7 * SECOND));
    assert!(claim(&mut e, &worker, &quiet).is_none());
    h.controls.advance(7 * SECOND);
    // A final throttle that asked for nothing pauses nothing.
    let attempt = admit(&mut e, &worker, &quiet);
    e.complete(&throttled(&attempt, "q1", None)).unwrap();
    h.controls.advance(SECOND);
    let attempt = admit(&mut e, &worker, &quiet);
    e.complete(&throttled(&attempt, "q2", None)).unwrap();
    h.controls.advance(SECOND);
    let attempt = admit(&mut e, &worker, &quiet);
    e.complete(&throttled(&attempt, "q3", None)).unwrap();
    assert_eq!(state(&mut e, &quiet), InvocationState::Failed);
    assert!(!detail(&mut e, "api").view.paused());
}

fn deadline<B: Backend>(h: &mut Harness<B>) {
    let (mut e, worker, t0) = start(
        h,
        vec![task("a"), task("b"), task("c")],
        vec![throttling(
            "api",
            3,
            &["a", "b", "c"],
            fixed(20, 10 * SECOND),
        )],
    );
    let mut request = request("r1");
    request.deadline_at_ms = Some(t0 + 60 * SECOND);
    let r = e.submit_flow(ORDERS, &request).unwrap();
    let (a, b, c) = (id(&r, "a"), id(&r, "b"), id(&r, "c"));
    let (first, second, third) = (
        admit(&mut e, &worker, &a),
        admit(&mut e, &worker, &b),
        admit(&mut e, &worker, &c),
    );
    // A wake before the deadline is scheduled.
    let (_, wake) = e
        .complete_wake(&throttled(&first, "a-1", Some(59_999)))
        .unwrap();
    assert_eq!(wake, Some(t0 + 59_999));
    assert_eq!(state(&mut e, &a), InvocationState::RetryWait);
    // One at the deadline, or past it, is not: the failure is final.
    for (attempt, id, asked) in [(&second, &b, 60_000), (&third, &c, 600_000)] {
        let (_, wake) = e
            .complete_wake(&throttled(attempt, &format!("{}-1", id.task), Some(asked)))
            .unwrap();
        assert_eq!(wake, None);
        let stored = row(&mut e, id);
        assert_eq!(
            (stored.state, stored.failure.as_deref()),
            (InvocationState::Failed, Some(FAILURE_THROTTLED))
        );
        assert_eq!(throttles(&mut e, id), (0, None));
    }
    assert_eq!(throttles(&mut e, &a), (1, Some(t0 + 59_999)));
}

fn once_held<B: Backend>(h: &mut Harness<B>) {
    let (mut e, worker, t0) = start(
        h,
        vec![
            scoped("charge", vec![asset("ledger", None)], true),
            task("other"),
        ],
        vec![throttling(
            "api",
            2,
            &["charge", "other"],
            fixed(20, SECOND),
        )],
    );
    let r = run(&mut e, ORDERS, "r1");
    let charge = id(&r, "charge");
    let attempt = admit(&mut e, &worker, &charge);
    let (_, wake) = e
        .complete_wake(&throttled(&attempt, "c-1", Some(4 * SECOND as u64)))
        .unwrap();
    // Its body may have had its effect: no policy repeats it.
    assert_eq!(wake, None);
    let stored = row(&mut e, &charge);
    assert_eq!(
        (stored.state, stored.retries_used),
        (InvocationState::Held, 0)
    );
    assert_eq!(throttles(&mut e, &charge), (0, None));
    // What the service asked for still holds the other members back.
    assert_eq!(paused_until(&mut e, "api"), Some(t0 + 4 * SECOND));
    assert!(claim(&mut e, &worker, &id(&r, "other")).is_none());
}

fn replay<B: Backend>(h: &mut Harness<B>) {
    let (mut e, worker, t0) = start(
        h,
        vec![task("a")],
        vec![throttling("api", 1, &["a"], fixed(20, 5 * SECOND))],
    );
    let r = run(&mut e, ORDERS, "r1");
    let a = id(&r, "a");
    let attempt = admit(&mut e, &worker, &a);
    let envelope = throttled(&attempt, "a-1", Some(9 * SECOND as u64));
    let accepted = e.complete_wake(&envelope).unwrap();
    assert_eq!(accepted.1, Some(t0 + 9 * SECOND));
    // The same commit again, later: the stored receipt and the stored
    // wake, and nothing moves.
    h.controls.advance(2 * SECOND);
    assert_eq!(e.complete_wake(&envelope).unwrap(), accepted);
    assert_eq!(throttles(&mut e, &a), (1, Some(t0 + 9 * SECOND)));
    assert_eq!(row(&mut e, &a).not_before_ms, t0 + 9 * SECOND);
    assert_eq!(paused_until(&mut e, "api"), Some(t0 + 9 * SECOND));
    // Different content under the same commit id is refused.
    let mut other = envelope.clone();
    other.status = Status::Failed {
        class: FAILURE_THROTTLED.into(),
        body_started: BodyStarted::Yes,
        retry_after_ms: Some(1),
    };
    assert!(e.complete_wake(&other).is_err());
    // After the task ran again and was throttled again, the first commit
    // still replays its own wake.
    h.controls.advance(7 * SECOND);
    let again = admit(&mut e, &worker, &a);
    let second = e.complete_wake(&throttled(&again, "a-2", None)).unwrap();
    assert_eq!(second.1, Some(t0 + 14 * SECOND));
    assert_eq!(e.complete_wake(&envelope).unwrap(), accepted);
    assert_eq!(throttles(&mut e, &a), (2, Some(t0 + 14 * SECOND)));
    h.controls.advance(5 * SECOND);
    let last = admit(&mut e, &worker, &a);
    e.complete(&succeed(&last, "a-3")).unwrap();
    assert_eq!(e.complete_wake(&envelope).unwrap(), accepted);
    drop(e);
    // The wake is stored: a restarted process replays it.
    let mut e = h.engine_with(limits());
    assert_eq!(e.complete_wake(&envelope).unwrap(), accepted);
}

fn no_limit<B: Backend>(h: &mut Harness<B>) {
    let mut call = task("call");
    call.retry = Some(RetryPolicy::fixed(2, DELAY as u64));
    let (mut e, worker, t0) = start(
        h,
        vec![call, task("bare"), task("member")],
        vec![throttling("api", 1, &["member"], fixed(20, SECOND))],
    );
    let r = run(&mut e, ORDERS, "r1");
    let (call, bare) = (id(&r, "call"), id(&r, "bare"));
    // The task's own retry, no earlier than what it asked for.
    let attempt = admit(&mut e, &worker, &call);
    let (_, wake) = e
        .complete_wake(&throttled(&attempt, "c-1", Some(3 * DELAY as u64)))
        .unwrap();
    assert_eq!(wake, None, "a retry wait is no throttle wait");
    let stored = row(&mut e, &call);
    assert_eq!(
        (stored.state, stored.retries_used, stored.not_before_ms),
        (InvocationState::RetryWait, 1, t0 + 3 * DELAY)
    );
    h.controls.advance(3 * DELAY);
    // Asking for less than the retry delay waits the retry delay.
    let attempt = admit(&mut e, &worker, &call);
    e.complete(&throttled(&attempt, "c-2", Some(1))).unwrap();
    let stored = row(&mut e, &call);
    assert_eq!(
        (stored.state, stored.retries_used, stored.not_before_ms),
        (InvocationState::RetryWait, 2, t0 + 4 * DELAY)
    );
    h.controls.advance(DELAY);
    let attempt = admit(&mut e, &worker, &call);
    e.complete(&throttled(&attempt, "c-3", None)).unwrap();
    assert_eq!(state(&mut e, &call), InvocationState::Failed);
    // Without a retry the failure is final at once.
    let attempt = admit(&mut e, &worker, &bare);
    e.complete(&throttled(&attempt, "b-1", Some(5))).unwrap();
    let stored = row(&mut e, &bare);
    assert_eq!(
        (stored.state, stored.failure.as_deref()),
        (InvocationState::Failed, Some(FAILURE_THROTTLED))
    );
    // Neither counted a throttle wait or paused the limit they are not in.
    assert!(e.run_throttles(&r.run).unwrap().is_empty());
    assert!(!detail(&mut e, "api").view.paused());
}

fn pauses_and_waits<B: Backend>(h: &mut Harness<B>) {
    let mut flaky = task("flaky");
    flaky.retry = Some(RetryPolicy::fixed(1, DELAY as u64));
    let (mut e, worker, t0) = start(
        h,
        vec![task("a"), task("b"), flaky],
        vec![throttling("api", 2, &["a", "b"], fixed(20, 5 * SECOND))],
    );
    let r = run(&mut e, ORDERS, "r1");
    let (a, b, flaky) = (id(&r, "a"), id(&r, "b"), id(&r, "flaky"));
    assert!(e.run_due("absent").unwrap().is_none());
    // Nothing waits for a time: everything is claimable now.
    assert_eq!(
        due(&mut e, &r),
        RunDue {
            now_ms: t0,
            ..RunDue::default()
        }
    );
    // A pause that ends later than the throttle's wake is kept.
    e.pause_limit("api", Some(60 * SECOND), Some("quota"))
        .unwrap();
    // (Admitted before the pause could park it: pause after admission.)
    e.resume_limit("api").unwrap();
    let attempt = admit(&mut e, &worker, &a);
    e.pause_limit("api", Some(60 * SECOND), Some("quota"))
        .unwrap();
    e.complete(&throttled(&attempt, "a-1", None)).unwrap();
    assert_eq!(row(&mut e, &a).not_before_ms, t0 + 5 * SECOND);
    let view = detail(&mut e, "api").view;
    assert_eq!(view.paused_until_ms(), Some(t0 + 60 * SECOND));
    assert_eq!(
        view.pause().and_then(|record| record.reason).as_deref(),
        Some("quota")
    );
    // The run waits for the throttled task's wake, the earliest time.
    assert_eq!(due(&mut e, &r).due_ms, Some(t0 + 5 * SECOND));
    // A retry wait of a task outside the limit is such a time too.
    let failing = admit(&mut e, &worker, &flaky);
    e.complete(&fail(&failing, "f-1", "Boom")).unwrap();
    h.controls.advance(5 * SECOND);
    // At its wake the throttled task meets the pause and is parked for it.
    assert!(claim(&mut e, &worker, &a).is_none());
    assert_eq!(due(&mut e, &r).due_ms, Some(t0 + 60 * SECOND));
    // A pause with no end is not shortened either, and its tasks are no
    // longer waited for by a time: the limit is named instead.
    e.pause_limit("api", None, Some("until the vendor answers"))
        .unwrap();
    assert!(claim(&mut e, &worker, &b).is_none());
    let waits = due(&mut e, &r);
    assert_eq!(waits.due_ms, Some(t0 + DELAY), "the retry wait only");
    assert_eq!(waits.paused, ["api"]);
    h.controls.advance(DELAY - 5 * SECOND);
    let retried = admit(&mut e, &worker, &flaky);
    e.complete(&succeed(&retried, "f-2")).unwrap();
    let waits = due(&mut e, &r);
    assert_eq!(
        (waits.due_ms, waits.paused.as_slice()),
        (None, &["api".to_owned()][..])
    );
    assert!(waits.held.is_empty());
    // A resume wakes them: nothing waits for a time or a pause.
    e.resume_limit("api").unwrap();
    let waits = due(&mut e, &r);
    assert_eq!((waits.due_ms, waits.paused.len()), (None, 0));
    let first = admit(&mut e, &worker, &a);
    let second = admit(&mut e, &worker, &b);
    // A throttle under an operator's open pause keeps the open pause.
    e.pause_limit("api", None, None).unwrap();
    e.complete(&throttled(&first, "a-2", Some(SECOND as u64)))
        .unwrap();
    let view = detail(&mut e, "api").view;
    assert!(view.paused());
    assert_eq!(view.paused_until_ms(), None);
    assert!(view.pause().expect("recorded").throttled.is_none());
    e.complete(&succeed(&second, "b")).unwrap();
}

fn page_throttles<B: Backend>(h: &mut Harness<B>) {
    // `rflow inspect` reads each page with its tasks' throttle waits in one
    // snapshot, so a task in `retry_wait` after a `Throttled` has its wait.
    let (mut e, worker, t0) = start(
        h,
        vec![task("a"), task("b"), task("c")],
        vec![throttling("api", 3, &["a", "b"], fixed(20, 2 * SECOND))],
    );
    let r = run(&mut e, ORDERS, "r1");
    let (a, b) = (id(&r, "a"), id(&r, "b"));
    // Both hold a slot before the first throttle pauses the limit.
    let first = admit(&mut e, &worker, &a);
    let second = admit(&mut e, &worker, &b);
    e.complete(&throttled(&first, "a-1", None)).unwrap();
    e.complete(&throttled(&second, "b-1", Some(3 * SECOND as u64)))
        .unwrap();
    let whole = e.run_throttles(&r.run).unwrap();
    assert_eq!(whole.len(), 2);
    // One task a page: each page has its own task's wait, and only that.
    let mut after: Option<String> = None;
    let mut seen = Vec::new();
    loop {
        let (page, throttles) = e.run_page_throttles(&r.run, after.as_deref(), 1).unwrap();
        let Some((invocation, _)) = page.tasks.first() else {
            assert!(throttles.is_empty());
            break;
        };
        let task = invocation.id.task.clone();
        let expected: Vec<_> = whole
            .iter()
            .filter(|found| found.last.task == task)
            .cloned()
            .collect();
        assert_eq!(throttles, expected, "page of {task}");
        if task != "c" {
            assert_eq!(invocation.state, InvocationState::RetryWait);
            assert_eq!(throttles[0].used, 1);
            assert_eq!(throttles[0].last.wake_at_ms, invocation.not_before_ms);
        }
        seen.push(task.clone());
        after = Some(task);
    }
    assert_eq!(seen, ["a", "b", "c"]);
    assert_eq!(whole[0].last.wake_at_ms, t0 + 2 * SECOND);
    assert_eq!(whole[1].last.wake_at_ms, t0 + 3 * SECOND);
    // A page of every task has both waits, in task order.
    let (_, throttles) = e
        .run_page_throttles(&r.run, None, MAX_DISCOVERY_PAGE)
        .unwrap();
    assert_eq!(throttles, whole);
}
