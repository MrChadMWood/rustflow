//! Checkpoints and deferral on every backend.
//!
//! A fenced dispatch may end cooperatively with a committed checkpoint; the
//! invocation then waits in `deferred` until the backend clock reaches the
//! wake time, and the next claim re-enters the body with that checkpoint.
//!
//! The cases are seeded from the route-based deferral tests
//! (`flow-store/tests/ordinary_deferral*.rs`, `ordinary_checkpoint_reentry.rs`,
//! `preview_recovery` checkpoint cuts and the PostgreSQL
//! `cooperative_deferral_closed_cut_and_competing_continuations`,
//! `checkpoint_root_reenters_after_lost_continuation` and
//! `checkpoint_reentry_holds_first_segment_and_last_epoch`).

use super::protected::{asset, resolution, scoped};
use super::*;
use flow_store_api::{ArtifactRef, AttemptState, HoldReason, Representation};

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "a_deferral_commits_its_checkpoint_and_the_re_entry_receives_it",
            defer_and_re_enter,
        ),
        (
            "a_deferral_needs_a_declaration_and_a_wake_before_the_deadline",
            deferral_refusals,
        ),
        (
            "a_committed_checkpoint_is_immutable_and_its_deferral_replays_exactly",
            checkpoint_immutability,
        ),
        (
            "deferred_work_wakes_in_order_of_database_time",
            wake_ordering,
        ),
        (
            "a_lost_re_entry_follows_the_loss_policy_and_never_starts_cold",
            lost_re_entry,
        ),
        (
            "cancelling_a_waiting_deferral_cancels_only_the_re_entry",
            cancel_while_waiting,
        ),
        (
            "a_waiting_checkpoint_cut_restores_and_re_enters_under_a_new_incarnation",
            restore_waiting_cut,
        ),
        (
            "an_external_checkpoint_is_a_reference_guarded_like_an_input",
            external_checkpoint,
        ),
        (
            "a_deferring_task_with_data_and_control_predecessors_re_enters_with_the_same_inputs",
            deferring_consumer,
        ),
        (
            "deferring_tasks_of_one_run_wait_at_once_and_each_re_enters_its_own_checkpoint",
            several_deferring,
        ),
        (
            "a_lost_continuation_re_enters_with_its_inputs_and_a_retry_keeps_the_checkpoint",
            consumer_loss_and_retry,
        ),
    ]
}

const STORE: &str = "store-a";

fn contract() -> String {
    blob_digest(b"checkpoint-codec")
}

/// A task that may defer.
pub(super) fn resumable(name: &str) -> TaskSpec {
    TaskSpec {
        checkpoint: Some(contract()),
        ..task(name)
    }
}

pub(super) fn deferral(
    admission: &Admission,
    commit: &str,
    delay_ms: i64,
    bytes: &[u8],
) -> Deferral {
    Deferral {
        fence: admission.fence.clone(),
        commit: commit.into(),
        delay_ms: u32::try_from(delay_ms).unwrap(),
        codec_contract: contract(),
        checkpoint: Value::Inline(bytes.to_vec()),
        report: Vec::new(),
        paced: Vec::new(),
    }
}

/// Admit and defer with `bytes`; returns the ended admission and the wake time.
fn defer<S: Store>(
    e: &mut Engine<S>,
    worker: &str,
    id: &InvocationId,
    commit: &str,
    bytes: &[u8],
) -> (Admission, i64) {
    let admission = admit(e, worker, id);
    let deferred = e
        .defer(&deferral(&admission, commit, DELAY, bytes))
        .unwrap();
    assert_eq!(deferred.writer, admission.fence);
    (admission, deferred.wake_at_ms)
}

fn bytes_of(admission: &Admission) -> Option<&[u8]> {
    admission
        .checkpoint
        .as_ref()
        .map(|checkpoint| checkpoint.bytes.as_slice())
}

fn kinds<S: Store>(e: &mut Engine<S>) -> Vec<(String, i64, EventKind)> {
    e.events(100)
        .unwrap()
        .into_iter()
        .map(|event| (event.task, event.epoch, event.kind))
        .collect()
}

// ordinary_deferral.rs `cooperative_end_is_atomic_and_the_continuation_is_fenced`.
fn defer_and_re_enter<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let plan = plan_of(vec![
        resumable("poll"),
        after("then", TriggerRule::AllSuccess, &["poll"]),
        task("independent"),
    ]);
    let run = e.submit(&plan, &request("run")).unwrap();
    let (poll, then) = (id(&run, "poll"), id(&run, "then"));
    let worker = e.register_worker("worker", "host").unwrap();

    let first = admit(&mut e, &worker, &poll);
    assert_eq!(first.checkpoint_contract, Some(contract()));
    assert_eq!(first.checkpoint, None);
    let now = e.now_ms().unwrap();
    let request = deferral(&first, "defer-1", DELAY, br#"{"cursor":7}"#);
    let deferred = e.defer(&request).unwrap();
    assert!((now + DELAY..now + DELAY + SLACK).contains(&deferred.wake_at_ms));
    let waiting = row(&mut e, &poll);
    assert_eq!(
        (
            waiting.state,
            waiting.epoch,
            waiting.not_before_ms,
            waiting.retries_used
        ),
        (InvocationState::Deferred, 1, deferred.wake_at_ms, 0)
    );
    // The ended fence can no longer renew, complete or defer again.
    rejected(e.renew(&first.fence, LEASE), Rejection::Stale);
    rejected(e.complete(&succeed(&first, "late")), Rejection::Stale);
    rejected(
        e.defer(&deferral(&first, "defer-again", DELAY, b"{}")),
        Rejection::Stale,
    );
    // A deferral is not an outcome: nothing is accepted and the commit id
    // can never name a completion.
    assert_eq!(e.lookup("defer-1").unwrap(), None);
    rejected(e.complete(&succeed(&first, "defer-1")), Rejection::Conflict);
    assert_eq!(state(&mut e, &then), InvocationState::Waiting);
    // Not due: neither a targeted nor an open claim admits it, and
    // independent work is not held up.
    assert!(claim(&mut e, &worker, &poll).is_none());
    assert!(matches!(
        verdict(&mut e, &poll, &worker),
        Verdict::Wait(Wait::NotBefore(at)) if at == deferred.wake_at_ms
    ));
    let other = e
        .claim(&worker, &Selector::default(), LEASE)
        .unwrap()
        .unwrap();
    assert_eq!(other.invocation.id.task, "independent");
    e.complete(&succeed(&other, "independent")).unwrap();
    assert!(
        e.claim(&worker, &Selector::default(), LEASE)
            .unwrap()
            .is_none()
    );
    drop(e);

    // The wake needs nothing but the clock, and survives a restart.
    h.controls.advance(DELAY + SLACK);
    let mut e = h.engine();
    let worker = e.register_worker("second", "host").unwrap();
    let second = e
        .claim(&worker, &Selector::default(), LEASE)
        .unwrap()
        .unwrap();
    assert_eq!(second.invocation.id, poll);
    assert_eq!(second.fence.epoch, 2);
    assert_ne!(second.fence.attempt, first.fence.attempt);
    assert_eq!(bytes_of(&second), Some(br#"{"cursor":7}"#.as_slice()));
    let committed = second.checkpoint.clone().unwrap();
    assert_eq!(
        (
            committed.epoch,
            committed.commit.as_str(),
            committed.codec_contract.clone(),
            committed.representation,
            committed.wake_at_ms,
            committed.delay_ms
        ),
        (
            1,
            "defer-1",
            contract(),
            Representation::Inline,
            deferred.wake_at_ms,
            DELAY
        )
    );
    // The exact original command still replays its acknowledgement and
    // grants nothing: the re-entry keeps its fence.
    assert_eq!(e.defer(&request).unwrap(), deferred);
    assert!(e.renew(&second.fence, LEASE).is_ok());
    e.complete(&succeed(&second, "done")).unwrap();
    assert_eq!(state(&mut e, &poll), InvocationState::Succeeded);
    assert_eq!(state(&mut e, &then), InvocationState::Ready);
    assert_eq!(row(&mut e, &poll).retries_used, 0);
    assert_eq!(
        kinds(&mut e),
        [
            ("poll".to_owned(), 1, EventKind::Deferred),
            ("independent".to_owned(), 1, EventKind::Succeeded),
            ("poll".to_owned(), 2, EventKind::Succeeded),
        ]
    );
}

// ordinary_deferral.rs `original_cutoff_bounds_every_segment`; wire rules
// DEFERRAL_* that remain meaningful on the single path.
fn deferral_refusals<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    for (code, change) in [
        (
            "INVALID_CHECKPOINT",
            (|spec| spec.checkpoint = Some("not-a-digest".into())) as fn(&mut TaskSpec),
        ),
        ("CHECKPOINT_WITH_ONCE", |spec| {
            spec.writes = vec![asset("target", None)];
            spec.once = true;
        }),
    ] {
        let mut spec = resumable("refused");
        change(&mut spec);
        match e.submit(&plan_of(vec![spec]), &request("refused")) {
            Err(Error::Invalid(found)) => {
                assert!(found.iter().any(|d| d.code == code), "{code}: {found:?}")
            }
            other => panic!("expected {code}, got {other:?}"),
        }
    }

    let now = e.now_ms().unwrap();
    let mut bounded = resumable("bounded");
    bounded.deadline_at_ms = Some(now + 3 * DELAY);
    let mut expires = resumable("expires");
    expires.deadline_at_ms = Some(now + 5 * DELAY);
    let plan = plan_of(vec![
        task("plain"),
        bounded,
        expires,
        after("after-expires", TriggerRule::AllDone, &["expires"]),
    ]);
    let run = e.submit(&plan, &request("run")).unwrap();
    let worker = e.register_worker("worker", "host").unwrap();

    // A task that declared no checkpoint cannot defer; its dispatch stays live.
    let plain = admit(&mut e, &worker, &id(&run, "plain"));
    rejected(
        e.defer(&deferral(&plain, "d-plain", DELAY, b"{}")),
        Rejection::Conflict,
    );
    e.complete(&succeed(&plain, "plain")).unwrap();

    let admitted = admit(&mut e, &worker, &id(&run, "bounded"));
    // Another codec contract than the declared one.
    let mut other_codec = deferral(&admitted, "d-codec", DELAY, b"{}");
    other_codec.codec_contract = codec();
    rejected(e.defer(&other_codec), Rejection::Conflict);
    // Shape: a positive delay within the limit, a bounded inline checkpoint.
    for malformed in [
        Deferral {
            delay_ms: 0,
            ..deferral(&admitted, "d-zero", DELAY, b"{}")
        },
        Deferral {
            delay_ms: Limits::default().defer_ms + 1,
            ..deferral(&admitted, "d-long", DELAY, b"{}")
        },
        deferral(
            &admitted,
            "d-big",
            DELAY,
            &vec![b'x'; Limits::default().inline_bytes + 1],
        ),
    ] {
        rejected(e.defer(&malformed), Rejection::Invalid);
    }
    // A wake at or after the absolute deadline could never be claimed.
    rejected(
        e.defer(&deferral(&admitted, "d-late", 3 * DELAY + SLACK, b"{}")),
        Rejection::Conflict,
    );
    assert_eq!(e.checkpoint(&id(&run, "bounded"), None).unwrap(), None);
    // Every refusal left the dispatch live under its fence; a wake before
    // the deadline is accepted and the deadline bounds the re-entry too.
    assert_eq!(
        state(&mut e, &id(&run, "bounded")),
        InvocationState::Running
    );
    e.defer(&deferral(&admitted, "d-ok", DELAY, b"{}")).unwrap();
    h.controls.advance(DELAY + SLACK);
    let again = admit(&mut e, &worker, &id(&run, "bounded"));
    assert_eq!(
        again.lease_until_ms.min(now + 3 * DELAY),
        again.lease_until_ms
    );
    assert_eq!(again.deadline_at_ms, Some(now + 3 * DELAY));
    e.complete(&succeed(&again, "bounded")).unwrap();

    // A deferral that is still waiting when the deadline passes fails there
    // without another dispatch.
    let expires = id(&run, "expires");
    defer(&mut e, &worker, &expires, "d-expires", b"{}");
    h.controls.advance(5 * DELAY);
    assert!(claim(&mut e, &worker, &expires).is_none());
    let failed = row(&mut e, &expires);
    assert_eq!(
        (failed.state, failed.failure.as_deref(), failed.epoch),
        (InvocationState::Failed, Some("deadline"), 1)
    );
    drain(&mut e);
    assert_eq!(
        state(&mut e, &id(&run, "after-expires")),
        InvocationState::Ready
    );
}

// ordinary_deferral.rs `exact_replay_returns_only_the_historical_acknowledgement`,
// `lost_reply_reads_the_exact_deferral_back`.
fn checkpoint_immutability<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let run = e
        .submit(&plan_of(vec![resumable("poll")]), &request("run"))
        .unwrap();
    let poll = id(&run, "poll");
    let worker = e.register_worker("worker", "host").unwrap();
    let first = admit(&mut e, &worker, &poll);
    let request = deferral(&first, "d-1", DELAY, b"first");

    // A commit that was lost wrote nothing; the same call then decides.
    h.controls.fail_next_commit(CommitFault::CommitLost);
    assert!(matches!(e.defer(&request), Err(Error::CommitUnknown)));
    assert_eq!(state(&mut e, &poll), InvocationState::Running);
    assert_eq!(e.checkpoint(&poll, None).unwrap(), None);
    // A lost acknowledgement committed; the same call reads it back, also
    // after the lease is long over.
    h.controls
        .fail_next_commit(CommitFault::AcknowledgementLost);
    assert!(matches!(e.defer(&request), Err(Error::CommitUnknown)));
    assert_eq!(state(&mut e, &poll), InvocationState::Deferred);
    let stored = e.checkpoint(&poll, None).unwrap().unwrap();
    h.controls.advance(i64::from(LEASE) + SLACK);
    drop(e);
    let mut e = h.engine();
    let deferred = e.defer(&request).unwrap();
    assert_eq!(deferred.wake_at_ms, stored.wake_at_ms);
    assert_eq!(deferred.wake_at_ms, row(&mut e, &poll).not_before_ms);
    assert_eq!(e.recover_expired(&poll).unwrap(), Recovery::NotExpired);

    // The same commit id with any difference is a conflict and changes nothing.
    for changed in [
        deferral(&first, "d-1", DELAY, b"other"),
        deferral(&first, "d-1", DELAY + 1, b"first"),
        Deferral {
            report: b"note".to_vec(),
            ..request.clone()
        },
    ] {
        rejected(e.defer(&changed), Rejection::Conflict);
    }
    assert_eq!(e.checkpoint(&poll, None).unwrap().unwrap(), stored);
    assert_eq!(kinds(&mut e), [("poll".to_owned(), 1, EventKind::Deferred)]);

    // A later segment may defer again. Its checkpoint is a new row; the
    // earlier one is never rewritten and every later dispatch receives the
    // latest.
    let worker = e.register_worker("second", "host").unwrap();
    let second = admit(&mut e, &worker, &poll);
    assert_eq!(bytes_of(&second), Some(b"first".as_slice()));
    // The first fence cannot take the second segment's place.
    rejected(
        e.defer(&deferral(&first, "d-stale", DELAY, b"stale")),
        Rejection::Stale,
    );
    e.defer(&deferral(&second, "d-2", DELAY, b"second"))
        .unwrap();
    assert_eq!(e.checkpoint(&poll, Some(1)).unwrap().unwrap(), stored);
    let latest = e.checkpoint(&poll, None).unwrap().unwrap();
    assert_eq!(
        (latest.epoch, latest.bytes.as_slice()),
        (2, b"second".as_slice())
    );
    assert_eq!(e.defer(&request).unwrap(), deferred);
    h.controls.advance(DELAY + SLACK);
    let third = admit(&mut e, &worker, &poll);
    assert_eq!(third.fence.epoch, 3);
    assert_eq!(bytes_of(&third), Some(b"second".as_slice()));
    // A classified retry after a deferral receives the same checkpoint.
    e.complete(&succeed(&third, "done")).unwrap();
    assert_eq!(e.checkpoint(&poll, Some(1)).unwrap().unwrap(), stored);
    assert_eq!(e.checkpoint(&poll, Some(3)).unwrap(), None);
}

// ordinary_deferral.rs `eligibility_is_the_store_clock_not_the_callers`.
fn wake_ordering<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let mut retried = resumable("d-retried");
    retried.retry = Some(RetryPolicy::fixed(2, 4 * DELAY as u64));
    let plan = plan_of(vec![
        resumable("a-last"),
        resumable("b-first"),
        resumable("c-middle"),
        retried,
    ]);
    let run = e.submit(&plan, &request("run")).unwrap();
    let worker = e.register_worker("worker", "host").unwrap();
    // Deferred in name order, with delays that are not in name order.
    let mut wakes = Vec::new();
    for (name, delay) in [
        ("a-last", 3 * DELAY),
        ("b-first", DELAY),
        ("c-middle", 2 * DELAY),
        ("d-retried", DELAY),
    ] {
        let admitted = admit(&mut e, &worker, &id(&run, name));
        let deferred = e
            .defer(&deferral(&admitted, name, delay, name.as_bytes()))
            .unwrap();
        wakes.push((name, deferred.wake_at_ms));
    }
    let open = |e: &mut E<B>| {
        e.claim(&worker, &Selector::default(), LEASE)
            .unwrap()
            .map(|admission| admission.invocation.id.task.clone())
    };
    assert_eq!(open(&mut e), None);
    // Only what the database clock has reached wakes, earliest first.
    h.controls.advance(DELAY + SLACK);
    let first = e
        .claim(&worker, &Selector::default(), LEASE)
        .unwrap()
        .unwrap();
    assert_eq!(first.invocation.id.task, "b-first");
    let retried = e
        .claim(&worker, &Selector::default(), LEASE)
        .unwrap()
        .unwrap();
    assert_eq!(retried.invocation.id.task, "d-retried");
    assert_eq!(open(&mut e), None);
    // A failed re-entry is scheduled by the retry policy from its own
    // failure, not from the original wake, and keeps the checkpoint.
    e.complete(&fail(&retried, "retried-failed", "boom"))
        .unwrap();
    let scheduled = row(&mut e, &id(&run, "d-retried"));
    assert_eq!(
        (scheduled.state, scheduled.retries_used),
        (InvocationState::RetryWait, 1)
    );
    assert!(scheduled.not_before_ms > wakes[0].1);
    h.controls.advance(2 * DELAY);
    assert_eq!(open(&mut e).as_deref(), Some("c-middle"));
    assert_eq!(open(&mut e).as_deref(), Some("a-last"));
    assert_eq!(open(&mut e), None);
    h.controls.advance(2 * DELAY);
    let again = e
        .claim(&worker, &Selector::default(), LEASE)
        .unwrap()
        .unwrap();
    assert_eq!(
        (again.invocation.id.task.as_str(), again.fence.epoch),
        ("d-retried", 3)
    );
    assert_eq!(bytes_of(&again), Some(b"d-retried".as_slice()));
    assert_eq!(bytes_of(&first), Some(b"b-first".as_slice()));
}

// ordinary_checkpoint_reentry.rs `lost_continuation_reenters_the_committed_checkpoint`,
// `default_hold_and_first_segment_stay_held`.
fn lost_re_entry<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let mut safe = resumable("safe");
    safe.loss_policy = LossPolicy::RetrySafe;
    let mut first_segment = resumable("first-segment");
    first_segment.loss_policy = LossPolicy::RetrySafe;
    let mut cold = task("cold");
    cold.loss_policy = LossPolicy::RetrySafe;
    let plan = plan_of(vec![resumable("default"), safe, first_segment, cold]);
    let run = e.submit(&plan, &request("run")).unwrap();
    let (default, safe, first_segment, cold) = (
        id(&run, "default"),
        id(&run, "safe"),
        id(&run, "first-segment"),
        id(&run, "cold"),
    );
    let worker = e.register_worker("worker", "host").unwrap();
    defer(&mut e, &worker, &default, "d-default", b"default");
    defer(&mut e, &worker, &safe, "d-safe", b"safe");
    h.controls.advance(DELAY + SLACK);
    // Both re-entries and two first segments are dispatched, then every
    // lease is lost.
    let lost_default = admit(&mut e, &worker, &default);
    let lost_safe = admit(&mut e, &worker, &safe);
    admit(&mut e, &worker, &first_segment);
    admit(&mut e, &worker, &cold);
    h.controls.advance(i64::from(LEASE) + SLACK);

    // `retry_safe` on a checkpoint task permits re-entry with the committed
    // checkpoint: the lost continuation is ready again and the next
    // dispatch receives the same checkpoint under a new fence.
    assert_eq!(e.recover_expired(&safe).unwrap(), Recovery::Ready);
    let replacement = admit(&mut e, &worker, &safe);
    assert_eq!(replacement.fence.epoch, 3);
    assert_eq!(bytes_of(&replacement), Some(b"safe".as_slice()));
    assert_eq!(replacement.checkpoint, lost_safe.checkpoint);
    rejected(
        e.complete(&succeed(&lost_safe, "stale-safe")),
        Rejection::Stale,
    );
    rejected(
        e.defer(&deferral(&lost_safe, "stale-defer", DELAY, b"x")),
        Rejection::Stale,
    );
    e.complete(&succeed(&replacement, "safe")).unwrap();

    // A first segment that was lost committed no checkpoint: there is
    // nothing to re-enter, and it is never started cold. A task without a
    // checkpoint declaration keeps the plain `retry_safe` rule.
    assert_eq!(e.recover_expired(&first_segment).unwrap(), Recovery::Held);
    assert!(claim(&mut e, &worker, &first_segment).is_none());
    assert_eq!(e.recover_expired(&cold).unwrap(), Recovery::Ready);

    // The default loss policy holds a lost re-entry like any dispatch, and
    // the hold follows the resolution rules: a recorded non-start returns
    // it to ready, and that dispatch is again a re-entry.
    assert_eq!(e.recover_expired(&default).unwrap(), Recovery::Held);
    let held = e.hold(&default, None).unwrap().unwrap();
    assert_eq!(
        (held.detail.hold.epoch, held.detail.hold.reason),
        (2, HoldReason::PriorDispatchUnresolved)
    );
    assert!(claim(&mut e, &worker, &default).is_none());
    rejected(
        e.complete(&succeed(&lost_default, "stale-default")),
        Rejection::Stale,
    );
    e.resolve(&resolution(&default, 2, Resolve::EstablishedNonStart))
        .unwrap();
    let resumed = admit(&mut e, &worker, &default);
    assert_eq!(bytes_of(&resumed), Some(b"default".as_slice()));
    assert_eq!(resumed.checkpoint, lost_default.checkpoint);
    e.complete(&succeed(&resumed, "default")).unwrap();
    let held_first = e.hold(&first_segment, None).unwrap().unwrap();
    assert_eq!(held_first.detail.hold.epoch, 1);
}

// ordinary_deferral.rs `waiting_cancellation_preserves_the_ended_fence`.
fn cancel_while_waiting<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let writer = TaskSpec {
        checkpoint: Some(contract()),
        ..scoped("writer", vec![asset("target", None)], false)
    };
    let plan = plan_of(vec![
        writer,
        scoped("next-writer", vec![asset("target", None)], false),
        after("then", TriggerRule::AllSuccess, &["writer"]),
        resumable("in-flight"),
        resumable("swept"),
    ]);
    let run = e.submit(&plan, &request("run")).unwrap();
    let (writer, next, then, in_flight, swept) = (
        id(&run, "writer"),
        id(&run, "next-writer"),
        id(&run, "then"),
        id(&run, "in-flight"),
        id(&run, "swept"),
    );
    let worker = e.register_worker("worker", "host").unwrap();
    let (ended, _) = defer(&mut e, &worker, &writer, "d-writer", b"writer");
    // A waiting deferral keeps its write scopes for its re-entry.
    assert!(matches!(
        verdict(&mut e, &next, &worker),
        Verdict::Wait(Wait::ScopeReserved { task, held: false, .. }) if task == "writer"
    ));
    assert!(claim(&mut e, &worker, &next).is_none());

    // The cancellation settles the invocation at once: the last dispatch
    // ended under its own fence, so nothing is held.
    assert_eq!(e.cancel(&writer).unwrap(), C::CancelledBeforeDispatch);
    let cancelled = row(&mut e, &writer);
    assert_eq!(
        (cancelled.state, cancelled.epoch, cancelled.cancel_requested),
        (InvocationState::Cancelled, 1, true)
    );
    assert_eq!(e.cancel(&writer).unwrap(), C::CancelledBeforeDispatch);
    assert!(e.holds(None, 10).unwrap().is_empty());
    assert_eq!(e.hold(&writer, None).unwrap().map(|_| ()), None);
    // The ended attempt and its checkpoint are not rewritten.
    let page = e.run_page(&run.run, None, 10).unwrap();
    let attempt = page
        .tasks
        .iter()
        .find(|(row, _)| row.id == writer)
        .and_then(|(_, attempt)| attempt.clone())
        .unwrap();
    assert_eq!(
        (attempt.state, attempt.commit.as_deref(), attempt.epoch),
        (AttemptState::Deferred, Some("d-writer"), 1)
    );
    assert_eq!(
        e.checkpoint(&writer, None).unwrap().unwrap().bytes,
        b"writer"
    );
    // Nothing wakes it, its scope is free and dependants settle.
    h.controls.advance(DELAY + SLACK);
    assert!(claim(&mut e, &worker, &writer).is_none());
    rejected(
        e.defer(&deferral(&ended, "d-after", DELAY, b"x")),
        Rejection::Stale,
    );
    drain(&mut e);
    assert_eq!(state(&mut e, &then), InvocationState::UpstreamFailed);
    let successor = admit(&mut e, &worker, &next);
    e.complete(&succeed(&successor, "next")).unwrap();

    // Cancelling during a re-entry is the ordinary rule for a live
    // dispatch: held for recovery.
    defer(&mut e, &worker, &in_flight, "d-in-flight", b"x");
    h.controls.advance(DELAY + SLACK);
    admit(&mut e, &worker, &in_flight);
    assert_eq!(e.cancel(&in_flight).unwrap(), C::HeldForRecovery);
    assert_eq!(state(&mut e, &in_flight), InvocationState::Held);

    // A run cancellation reports a waiting deferral the same way and no
    // later claim wakes it.
    defer(&mut e, &worker, &swept, "d-swept", b"x");
    let report = e.cancel_run(&run.run).unwrap();
    assert_eq!(report.tasks["swept"], C::CancelledBeforeDispatch);
    assert_eq!(report.tasks["writer"], C::CancelledBeforeDispatch);
    assert_eq!(report.tasks["in-flight"], C::HeldForRecovery);
    h.controls.advance(DELAY + SLACK);
    assert!(claim(&mut e, &worker, &swept).is_none());
    assert_eq!(state(&mut e, &swept), InvocationState::Cancelled);
}

fn diagnosed<T: std::fmt::Debug>(result: Result<T>, code: &str) {
    match result {
        Err(Error::Invalid(found)) if found.iter().any(|d| d.code == code) => {}
        other => panic!("expected {code}, got {other:?}"),
    }
}

// preview_recovery `checkpoint_cuts_restore_and_activate`,
// `reentered_checkpoint_histories_restore_and_activate`,
// `checkpoint_history::activatable`.
fn restore_waiting_cut<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let mut safe = resumable("re-entering-safe");
    safe.loss_policy = LossPolicy::RetrySafe;
    let plan = plan_of(vec![
        resumable("waiting"),
        after("then", TriggerRule::AllSuccess, &["waiting"]),
        resumable("re-entering"),
        safe,
    ]);
    let run = e.submit(&plan, &request("run")).unwrap();
    let (waiting, re_entering, safe) = (
        id(&run, "waiting"),
        id(&run, "re-entering"),
        id(&run, "re-entering-safe"),
    );
    let worker = e.register_worker("old-worker", "host").unwrap();
    defer(&mut e, &worker, &re_entering, "d-re-entering", b"hold");
    defer(&mut e, &worker, &safe, "d-safe", b"safe");
    h.controls.advance(DELAY + SLACK);
    // Two continuations are in flight when the copy is taken; one segment
    // has ended and waits.
    admit(&mut e, &worker, &re_entering);
    admit(&mut e, &worker, &safe);
    let (ended, wake_at_ms) = defer(&mut e, &worker, &waiting, "d-waiting", b"cut");
    let source_incarnation = e.deployment().incarnation.clone();
    e.deactivate().unwrap();

    let mut copy = h.restore_copy();
    let mut restored = copy.engine();
    let report = restored.validate_restore().unwrap();
    assert_eq!(
        (report.invocations, report.checkpoints, report.open_holds),
        (4, 1, 0)
    );
    assert!(report.problems.is_empty(), "{:?}", report.problems);
    assert!(report.cutoffs.is_empty());
    let activated = restored.activate_restored().unwrap();
    assert_ne!(activated.incarnation, source_incarnation);
    // A continuation that was in flight is settled by the loss policy: the
    // retry-safe one re-enters its checkpoint, the other is held.
    let mut recovered = activated.recovered.clone();
    recovered.sort_by(|a, b| a.0.task.cmp(&b.0.task));
    assert_eq!(
        recovered,
        [
            (re_entering.clone(), Recovery::Held),
            (safe.clone(), Recovery::Ready)
        ]
    );
    // The waiting cut is untouched: same state, same absolute wake time,
    // its ended attempt still attributed to the admitting incarnation.
    let cut = row(&mut restored, &waiting);
    assert_eq!(
        (cut.state, cut.epoch, cut.not_before_ms),
        (InvocationState::Deferred, 1, wake_at_ms)
    );
    let page = restored.run_page(&run.run, None, 10).unwrap();
    let attempt = page
        .tasks
        .iter()
        .find(|(row, _)| row.id == waiting)
        .and_then(|(_, attempt)| attempt.clone())
        .unwrap();
    assert_eq!(
        (attempt.state, attempt.deployment_incarnation.as_str()),
        (AttemptState::Deferred, source_incarnation.as_str())
    );
    // The old fence and the old worker are of an earlier incarnation.
    rejected(
        restored.defer(&deferral(&ended, "d-old", DELAY, b"x")),
        Rejection::Stale,
    );
    rejected(
        restored.claim(&worker, &Selector::only(&waiting), LEASE),
        Rejection::Stale,
    );
    let worker = restored.register_worker("new-worker", "host").unwrap();
    assert!(claim(&mut restored, &worker, &waiting).is_none());
    let resumed = admit(&mut restored, &worker, &safe);
    assert_eq!(
        (resumed.fence.epoch, bytes_of(&resumed)),
        (3, Some(b"safe".as_slice()))
    );
    restored.complete(&succeed(&resumed, "safe")).unwrap();
    // The copy's clock is the database's: the wake is the same absolute time.
    copy.controls.advance(2 * (DELAY + SLACK));
    let continued = admit(&mut restored, &worker, &waiting);
    assert_eq!(
        (
            continued.fence.epoch,
            continued.fence.deployment.incarnation.as_str(),
            bytes_of(&continued)
        ),
        (2, activated.incarnation.as_str(), Some(b"cut".as_slice()))
    );
    restored.complete(&succeed(&continued, "waiting")).unwrap();
    assert_eq!(
        state(&mut restored, &id(&run, "then")),
        InvocationState::Ready
    );

    // A cut with an absolute cutoff stays passive, and one whose
    // checkpoint is gone is refused as a broken reference.
    let mut source = h.engine();
    source.activate().unwrap();
    let now = source.now_ms().unwrap();
    let mut cutoff = resumable("cutoff");
    cutoff.deadline_at_ms = Some(now + 20 * DELAY);
    let second = source
        .submit(
            &plan_of(vec![cutoff, resumable("damaged")]),
            &request("second"),
        )
        .unwrap();
    let worker = source.register_worker("worker", "host").unwrap();
    defer(
        &mut source,
        &worker,
        &id(&second, "cutoff"),
        "d-cutoff",
        b"x",
    );
    defer(
        &mut source,
        &worker,
        &id(&second, "damaged"),
        "d-damaged",
        b"x",
    );
    source.deactivate().unwrap();
    let mut copy = h.restore_copy();
    copy.lose_checkpoints("second", "damaged");
    let mut restored = copy.engine();
    let report = restored.validate_restore().unwrap();
    assert!(report.cutoffs.contains(&id(&second, "cutoff")));
    assert!(
        report
            .problems
            .iter()
            .any(|problem| problem.contains("second/damaged")),
        "{:?}",
        report.problems
    );
    match restored.activate_restored() {
        Err(Error::Invalid(found)) => {
            let codes: Vec<_> = found.iter().map(|d| d.code).collect();
            assert!(codes.contains(&"RESTORE_ABSOLUTE_CUTOFF"), "{codes:?}");
            assert!(codes.contains(&"RESTORE_REFERENCE"), "{codes:?}");
        }
        other => panic!("expected refusal, got {other:?}"),
    }
    diagnosed(restored.activate_restored(), "RESTORE_REFERENCE");
}

fn capability(stores: &[&str]) -> String {
    serde_json::json!({ decide::CAPABILITY_ARTIFACT_STORES: stores }).to_string()
}

fn external_checkpoint<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let run = e
        .submit(&plan_of(vec![resumable("poll")]), &request("run"))
        .unwrap();
    let poll = id(&run, "poll");
    let reader = e
        .register_worker_with("reader", "host", &capability(&[STORE]))
        .unwrap();
    let elsewhere = e
        .register_worker_with("elsewhere", "host", &capability(&["store-b"]))
        .unwrap();
    let first = admit(&mut e, &reader, &poll);
    let large = b"a checkpoint too large for its row";
    let artifact = ArtifactRef {
        store: STORE.into(),
        digest: blob_digest(large),
        size: large.len() as i64,
    };
    let mut request = deferral(&first, "d-external", DELAY, b"");
    request.checkpoint = Value::External(artifact.clone());
    // A malformed reference is refused before anything is read.
    let mut oversized = request.clone();
    oversized.checkpoint = Value::External(ArtifactRef {
        size: Limits::default().object_bytes as i64 + 1,
        ..artifact.clone()
    });
    rejected(e.defer(&oversized), Rejection::Invalid);
    e.defer(&request).unwrap();
    // The row is a reference: store, size and digest, no bytes.
    let stored = e.checkpoint(&poll, None).unwrap().unwrap();
    assert_eq!(
        (stored.representation, stored.bytes.len(), stored.artifact()),
        (Representation::External, 0, Some(artifact.clone()))
    );
    // The same reference in another store is another deferral.
    let mut moved = request.clone();
    moved.checkpoint = Value::External(ArtifactRef {
        store: "store-b".into(),
        ..artifact.clone()
    });
    rejected(e.defer(&moved), Rejection::Conflict);

    h.controls.advance(DELAY + SLACK);
    // A worker that cannot read the checkpoint's store is not offered the
    // re-entry; the invocation stays claimable for one that can.
    assert_eq!(
        verdict(&mut e, &poll, &elsewhere),
        Verdict::Refuse(Refusal::InputUnreachable)
    );
    assert!(matches!(
        e.claim(&elsewhere, &Selector::only(&poll), LEASE),
        Err(Error::Refused(Refusal::InputUnreachable))
    ));
    assert!(
        e.claim(&elsewhere, &Selector::default(), LEASE)
            .unwrap()
            .is_none()
    );
    assert_eq!(state(&mut e, &poll), InvocationState::Deferred);
    let second = e
        .claim(&reader, &Selector::default(), LEASE)
        .unwrap()
        .unwrap();
    assert_eq!(
        second.checkpoint.as_ref().and_then(|row| row.artifact()),
        Some(artifact.clone())
    );
    // Deferred again, it is a waiting cut whose restore verifies the
    // checkpoint in its store, as it verifies an external output.
    let mut again = deferral(&second, "d-external-2", DELAY, b"");
    again.checkpoint = Value::External(artifact.clone());
    e.defer(&again).unwrap();
    e.deactivate().unwrap();
    let mut blind = h.engine();
    let report = blind.validate_restore().unwrap();
    assert_eq!(report.problems.len(), 1, "{:?}", report.problems);
    assert!(report.problems[0].contains("run/poll"));
    let mut checking = h.engine();
    let expected = artifact.clone();
    checking.verify_artifacts_with(std::sync::Arc::new(move |found: &ArtifactRef| {
        *found == expected
    }));
    let report = checking.validate_restore().unwrap();
    assert!(report.problems.is_empty(), "{:?}", report.problems);
    assert_eq!(report.checkpoints, 1);
}

/// A task that may defer and reads `parent`'s value as `x`, after the
/// control predecessors `after`.
fn deferring_consumer_of(name: &str, parent: &str, after: &[&str]) -> TaskSpec {
    let mut spec = resumable(name);
    spec.after = after.iter().map(|p| EdgeSpec::control(p)).collect();
    spec.after.push(EdgeSpec {
        predecessor: parent.into(),
        kind: EdgeKind::Data,
        slot: Some("return".into()),
        parameter: Some("x".into()),
        optional: false,
        binding: 0,
    });
    spec.after.sort_by(|a, b| a.predecessor.cmp(&b.predecessor));
    spec
}

/// The data inputs of a dispatch: (parameter, predecessor commit).
fn data_inputs(admission: &Admission) -> Vec<(String, String)> {
    admission
        .inputs
        .iter()
        .filter(|input| input.edge.kind == EdgeKind::Data)
        .map(|input| {
            (
                input.edge.parameter.clone().unwrap_or_default(),
                input
                    .evidence
                    .as_ref()
                    .map(|evidence| evidence.commit.clone())
                    .unwrap_or_default(),
            )
        })
        .collect()
}

// The deferral is a property of the task, not of a root: a task with a data
// predecessor and a control predecessor defers after both, and every
// dispatch of it (first segment and re-entry, in a fresh engine) receives the
// same pinned input beside the latest checkpoint.
fn deferring_consumer<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let plan = plan_of(vec![
        task("parent"),
        task("gate"),
        deferring_consumer_of("poll", "parent", &["gate"]),
        after("then", TriggerRule::AllSuccess, &["poll"]),
    ]);
    let run = e.submit(&plan, &request("run")).unwrap();
    let (parent, gate, poll, then) = (
        id(&run, "parent"),
        id(&run, "gate"),
        id(&run, "poll"),
        id(&run, "then"),
    );
    let worker = e.register_worker("worker", "host").unwrap();
    let produced = admit(&mut e, &worker, &parent);
    e.complete(&succeed(&produced, "parent-1")).unwrap();
    drain(&mut e);
    // The control predecessor still holds it back.
    assert!(claim(&mut e, &worker, &poll).is_none());
    let opened = admit(&mut e, &worker, &gate);
    e.complete(&succeed(&opened, "gate-1")).unwrap();
    drain(&mut e);

    let first = admit(&mut e, &worker, &poll);
    assert_eq!(first.checkpoint, None);
    assert_eq!(first.checkpoint_contract, Some(contract()));
    let pinned = data_inputs(&first);
    assert_eq!(pinned, [("x".to_owned(), "parent-1".to_owned())]);
    let deferred = e
        .defer(&deferral(&first, "defer-1", DELAY, b"receipt"))
        .unwrap();
    assert_eq!(state(&mut e, &poll), InvocationState::Deferred);
    assert_eq!(state(&mut e, &then), InvocationState::Waiting);
    drop(e);

    // A fresh engine (another process) re-enters with the same input.
    let now = h.engine().now_ms().unwrap();
    h.controls.advance(deferred.wake_at_ms - now + 1);
    let mut e = h.engine();
    let worker = e.register_worker("second", "host").unwrap();
    let second = admit(&mut e, &worker, &poll);
    assert_eq!(second.fence.epoch, 2);
    assert_eq!(bytes_of(&second), Some(b"receipt".as_slice()));
    assert_eq!(data_inputs(&second), pinned);
    assert_eq!(second.inputs, first.inputs);
    e.complete(&succeed(&second, "poll-done")).unwrap();
    drain(&mut e);
    assert_eq!(state(&mut e, &then), InvocationState::Ready);
}

// Several tasks of one run defer at once, each with its own checkpoint; a
// tolerant join after them, itself deferring, runs once both have ended.
fn several_deferring<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let mut join = resumable("join");
    join.trigger_rule = TriggerRule::AllDone;
    join.after = vec![EdgeSpec::control("left"), EdgeSpec::control("right")];
    let plan = plan_of(vec![resumable("left"), resumable("right"), join]);
    let run = e.submit(&plan, &request("run")).unwrap();
    let (left, right, join) = (id(&run, "left"), id(&run, "right"), id(&run, "join"));
    let worker = e.register_worker("worker", "host").unwrap();
    let (_, left_wake) = defer(&mut e, &worker, &left, "defer-left", b"left");
    let (_, right_wake) = defer(&mut e, &worker, &right, "defer-right", b"right");
    assert_eq!(state(&mut e, &left), InvocationState::Deferred);
    assert_eq!(state(&mut e, &right), InvocationState::Deferred);
    assert!(
        e.claim(&worker, &Selector::default(), LEASE)
            .unwrap()
            .is_none()
    );

    let now = e.now_ms().unwrap();
    h.controls.advance(left_wake.max(right_wake) - now + 1);
    let mut seen = Vec::new();
    for _ in 0..2 {
        let again = e
            .claim(&worker, &Selector::default(), LEASE)
            .unwrap()
            .unwrap();
        assert_eq!(again.fence.epoch, 2);
        let task = again.invocation.id.task.clone();
        assert_eq!(bytes_of(&again), Some(task.as_bytes()));
        if task == "left" {
            e.complete(&fail(&again, "left-failed", "error")).unwrap();
        } else {
            e.complete(&succeed(&again, "right-done")).unwrap();
        }
        seen.push(task);
    }
    seen.sort();
    assert_eq!(seen, ["left", "right"]);
    drain(&mut e);
    // The all_done join runs after a failure and may itself defer.
    let first = admit(&mut e, &worker, &join);
    let deferred = e
        .defer(&deferral(&first, "defer-join", DELAY, b"join"))
        .unwrap();
    let now = e.now_ms().unwrap();
    h.controls.advance(deferred.wake_at_ms - now + 1);
    let second = admit(&mut e, &worker, &join);
    assert_eq!(bytes_of(&second), Some(b"join".as_slice()));
    e.complete(&succeed(&second, "join-done")).unwrap();
    assert_eq!(state(&mut e, &join), InvocationState::Succeeded);
}

// A deferring consumer under `retry_safe` whose continuation is lost
// re-enters the committed checkpoint with the same input; a classified
// failure of a re-entry retries from that checkpoint too, and a deferral
// spends no retry.
fn consumer_loss_and_retry<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let mut poll = deferring_consumer_of("poll", "parent", &[]);
    poll.loss_policy = LossPolicy::RetrySafe;
    poll.retry = Some(RetryPolicy::fixed(1, DELAY as u64));
    let plan = plan_of(vec![task("parent"), poll]);
    let run = e.submit(&plan, &request("run")).unwrap();
    let (parent, poll) = (id(&run, "parent"), id(&run, "poll"));
    let worker = e.register_worker("worker", "host").unwrap();
    let produced = admit(&mut e, &worker, &parent);
    e.complete(&succeed(&produced, "parent-1")).unwrap();
    drain(&mut e);
    let (first, wake) = defer(&mut e, &worker, &poll, "defer-1", b"receipt");
    let pinned = data_inputs(&first);
    let now = e.now_ms().unwrap();
    h.controls.advance(wake - now + 1);
    let lost = admit(&mut e, &worker, &poll);
    assert_eq!(lost.retries_used, 0);
    h.controls.advance(i64::from(LEASE) + SLACK);
    assert_eq!(e.recover_expired(&poll).unwrap(), Recovery::Ready);
    let replacement = admit(&mut e, &worker, &poll);
    assert_eq!(replacement.fence.epoch, 3);
    assert_eq!(bytes_of(&replacement), Some(b"receipt".as_slice()));
    assert_eq!(data_inputs(&replacement), pinned);
    // A classified failure waits to retry, then re-enters the checkpoint.
    e.complete(&fail(&replacement, "poll-failed", "error"))
        .unwrap();
    assert_eq!(state(&mut e, &poll), InvocationState::RetryWait);
    h.controls.advance(DELAY + SLACK);
    let retried = admit(&mut e, &worker, &poll);
    assert_eq!(retried.retries_used, 1);
    assert_eq!(bytes_of(&retried), Some(b"receipt".as_slice()));
    assert_eq!(data_inputs(&retried), pinned);
    e.complete(&succeed(&retried, "poll-done")).unwrap();
    assert_eq!(state(&mut e, &poll), InvocationState::Succeeded);
}
