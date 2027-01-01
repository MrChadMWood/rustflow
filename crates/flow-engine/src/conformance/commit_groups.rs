//! Commit groups ([`Engine::group`]) on every backend.
//!
//! A worker groups the completions it settles in one pass with the claims
//! they make possible, so a store whose writers hold one lock (SQLite)
//! makes them durable with one commit. The cases prove that grouping
//! changes when commands become durable and nothing else:
//!
//! - each command of a group decides exactly what it would alone and sees
//!   what the commands before it wrote (a join made ready by two grouped
//!   completions, a limit slot one frees and a grouped claim takes);
//! - a command that fails keeps nothing and the group goes on;
//! - nothing of a group is visible to another handle before it commits;
//! - a stop before the group commits loses the whole group, and recovery
//!   then does what it does after a stop before the group's first command;
//! - a lost or unacknowledged group commit is resolved by identity, as an
//!   unknown commit of each command.
//!
//! A backend that does not group ([`Engine::group`] answers `false`)
//! commits each command on its own; every case asserts that too.
//! [`Controls::durable_commits`] counts what each durable commit carried.

use super::limits::{ORDERS, apply, limit, limits, run, usage};
use super::*;
use flow_store_api::testkit::DurableCommit;

pub(super) fn cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "a_commit_group_keeps_each_command_atomic_and_makes_them_durable_together",
            together,
        ),
        (
            "a_stop_before_a_group_commits_loses_the_whole_group_and_recovery_is_unchanged",
            stopped,
        ),
        (
            "a_lost_or_unacknowledged_group_commit_is_resolved_by_identity",
            unknown,
        ),
        (
            "a_grouped_completion_frees_a_limit_slot_that_a_grouped_claim_takes",
            limit_slot,
        ),
    ]
}

/// The durable commits made since `before` of them.
fn since(h: &Harness<impl Backend>, before: usize) -> Vec<DurableCommit> {
    h.controls.durable_commits()[before..].to_vec()
}

fn commit(transactions: u32, claims: u32, outcomes: u32) -> DurableCommit {
    DurableCommit {
        transactions,
        claims,
        outcomes,
    }
}

fn retry_safe(mut spec: TaskSpec) -> TaskSpec {
    spec.loss_policy = LossPolicy::RetrySafe;
    spec
}

fn together<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let run = e
        .submit(
            &plan_of(vec![
                task("a"),
                task("b"),
                after("join", TriggerRule::AllSuccess, &["a", "b"]),
            ]),
            &request("one-run"),
        )
        .unwrap();
    let worker = e.register_worker("worker", "host").unwrap();
    let (a, b, join) = (id(&run, "a"), id(&run, "b"), id(&run, "join"));
    let first = admit(&mut e, &worker, &a);
    let second = admit(&mut e, &worker, &b);
    let before = h.controls.durable_commits().len();
    let grouped = e.group().unwrap();
    e.complete(&succeed(&first, "commit-a")).unwrap();
    // A command that fails keeps nothing, and the group goes on.
    let mut stale = succeed(&second, "stale");
    stale.fence.epoch += 1;
    rejected(e.complete(&stale), Rejection::Stale);
    e.complete(&succeed(&second, "commit-b")).unwrap();
    // The join counts both grouped completions: it is claimable in the
    // same group, once.
    let joined = admit(&mut e, &worker, &join);
    assert_eq!(joined.fence.epoch, 1);
    assert!(claim(&mut e, &worker, &join).is_none());
    // Another handle sees nothing of an open group.
    let mut other = h.engine();
    let seen = |other: &mut E<B>| {
        (
            other.lookup("commit-a").unwrap().is_some(),
            other.lookup("commit-b").unwrap().is_some(),
            state(other, &join),
        )
    };
    if grouped {
        assert_eq!(seen(&mut other), (false, false, InvocationState::Waiting));
    } else {
        assert_eq!(seen(&mut other), (true, true, InvocationState::Running));
    }
    e.commit_group().unwrap();
    assert_eq!(seen(&mut other), (true, true, InvocationState::Running));
    let expected = if grouped {
        vec![commit(3, 1, 2)]
    } else {
        vec![commit(1, 0, 1), commit(1, 0, 1), commit(1, 1, 0)]
    };
    assert_eq!(since(h, before), expected);
    // A group with nothing written commits nothing.
    let before = h.controls.durable_commits().len();
    e.group().unwrap();
    assert!(claim(&mut e, &worker, &join).is_none());
    e.commit_group().unwrap();
    assert!(since(h, before).is_empty());
    // After the group, commands commit on their own again.
    e.complete(&succeed(&joined, "commit-join")).unwrap();
    assert_eq!(since(h, before), [commit(1, 0, 1)]);
    let kinds: Vec<_> = other
        .events(10)
        .unwrap()
        .into_iter()
        .map(|event| (event.task, event.kind))
        .collect();
    assert_eq!(
        kinds,
        [
            ("a".to_owned(), EventKind::Succeeded),
            ("b".to_owned(), EventKind::Succeeded),
            ("join".to_owned(), EventKind::Succeeded),
        ]
    );
}

fn stopped<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let run = e
        .submit(
            &plan_of(vec![
                retry_safe(task("a")),
                retry_safe(after("b", TriggerRule::AllSuccess, &["a"])),
            ]),
            &request("one-run"),
        )
        .unwrap();
    let worker = e.register_worker("worker", "host").unwrap();
    let (a, b) = (id(&run, "a"), id(&run, "b"));
    let first = admit(&mut e, &worker, &a);
    let grouped = e.group().unwrap();
    e.complete(&succeed(&first, "commit-a")).unwrap();
    let next = admit(&mut e, &worker, &b);
    // The process stops before the group commits.
    drop(e);

    let mut e = h.engine();
    let replacement = e.register_worker("replacement", "host").unwrap();
    h.controls.advance(i64::from(LEASE) + 1);
    if grouped {
        // Exactly the state before the group: `a` runs under its first
        // fence and `b` waits for it; the lost completion is not stored.
        assert_eq!(e.lookup("commit-a").unwrap(), None);
        let (running, waiting) = (row(&mut e, &a), row(&mut e, &b));
        assert_eq!(
            (running.state, running.epoch, waiting.state, waiting.epoch),
            (InvocationState::Running, 1, InvocationState::Waiting, 0)
        );
        // Recovery handles `a` as after any stop: its loss policy decides.
        assert_eq!(e.expired(10).unwrap(), std::slice::from_ref(&a));
        assert_eq!(e.recover_expired(&a).unwrap(), Recovery::Ready);
        rejected(e.complete(&succeed(&first, "commit-a")), Rejection::Stale);
        let again = admit(&mut e, &replacement, &a);
        assert_eq!(again.fence.epoch, 2);
        e.complete(&succeed(&again, "commit-a2")).unwrap();
        let after = admit(&mut e, &replacement, &b);
        assert_eq!(after.fence.epoch, 1);
        e.complete(&succeed(&after, "commit-b")).unwrap();
    } else {
        // Each command was durable on its own: `b`'s claim is what the
        // stop left, and recovery handles it.
        assert!(e.lookup("commit-a").unwrap().is_some());
        assert_eq!(e.expired(10).unwrap(), std::slice::from_ref(&b));
        assert_eq!(e.recover_expired(&b).unwrap(), Recovery::Ready);
        rejected(e.complete(&succeed(&next, "commit-b")), Rejection::Stale);
        let after = admit(&mut e, &replacement, &b);
        assert_eq!(after.fence.epoch, 2);
        e.complete(&succeed(&after, "commit-b")).unwrap();
    }
    assert_eq!(state(&mut e, &a), InvocationState::Succeeded);
    assert_eq!(state(&mut e, &b), InvocationState::Succeeded);
    assert!(e.expired(10).unwrap().is_empty());
}

fn unknown<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let plan = plan_of(vec![
        retry_safe(task("a")),
        retry_safe(after("b", TriggerRule::AllSuccess, &["a"])),
    ]);
    let worker = e.register_worker("worker", "host").unwrap();

    // Lost: nothing of the group is stored. The completion is decided by
    // lookup and sent again; the claim was never durable and its task is
    // claimable at the same epoch.
    let lost = e.submit(&plan, &request("lost")).unwrap();
    let (a, b) = (id(&lost, "a"), id(&lost, "b"));
    let first = admit(&mut e, &worker, &a);
    let envelope = succeed(&first, "lost-a");
    if e.group().unwrap() {
        e.complete(&envelope).unwrap();
        admit(&mut e, &worker, &b);
        h.controls.fail_next_commit(CommitFault::CommitLost);
        assert!(matches!(e.commit_group(), Err(Error::CommitUnknown)));
        assert_eq!(e.lookup("lost-a").unwrap(), None);
        assert_eq!(state(&mut e, &b), InvocationState::Waiting);
        assert_eq!(
            e.complete(&envelope).unwrap().completion,
            envelope.completion()
        );
    } else {
        e.complete(&envelope).unwrap();
        e.commit_group().unwrap();
    }
    let next = admit(&mut e, &worker, &b);
    assert_eq!(next.fence.epoch, 1);
    e.complete(&succeed(&next, "lost-b")).unwrap();

    // Unacknowledged: the group took effect. The completion's receipt is
    // found by lookup; the claim is durable but was never dispatched, so
    // its lease ends and its loss policy decides.
    let acked = e.submit(&plan, &request("unacknowledged")).unwrap();
    let (a, b) = (id(&acked, "a"), id(&acked, "b"));
    let first = admit(&mut e, &worker, &a);
    let envelope = succeed(&first, "acked-a");
    let grouped = e.group().unwrap();
    e.complete(&envelope).unwrap();
    let undispatched = admit(&mut e, &worker, &b);
    if grouped {
        h.controls
            .fail_next_commit(CommitFault::AcknowledgementLost);
        assert!(matches!(e.commit_group(), Err(Error::CommitUnknown)));
    } else {
        e.commit_group().unwrap();
    }
    let receipt = e.lookup("acked-a").unwrap().expect("the group took effect");
    assert_eq!(receipt.completion, envelope.completion());
    assert_eq!(e.complete(&envelope).unwrap(), receipt);
    assert_eq!(state(&mut e, &b), InvocationState::Running);
    h.controls.advance(i64::from(LEASE) + 1);
    assert_eq!(e.expired(10).unwrap(), std::slice::from_ref(&b));
    assert_eq!(e.recover_expired(&b).unwrap(), Recovery::Ready);
    rejected(
        e.complete(&succeed(&undispatched, "acked-b")),
        Rejection::Stale,
    );
    let worker = e.register_worker("replacement", "host").unwrap();
    let again = admit(&mut e, &worker, &b);
    assert_eq!(again.fence.epoch, 2);
    e.complete(&succeed(&again, "acked-b2")).unwrap();
    assert_eq!(state(&mut e, &b), InvocationState::Succeeded);
}

fn limit_slot<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine_with(limits());
    let worker = e.register_worker("worker", "host").unwrap();
    apply(
        &mut e,
        vec![task("a"), task("b")],
        vec![limit("db", 1, &[], &["etl.orders.a", "etl.orders.b"])],
    );
    let r = run(&mut e, ORDERS, "r1");
    let (a, b) = (id(&r, "a"), id(&r, "b"));
    let holder = admit(&mut e, &worker, &a);
    assert!(claim(&mut e, &worker, &b).is_none());
    assert_eq!(usage(&mut e, "db"), (1, 0, 1));

    // Stopped before the group commits: the slot is still `a`'s and `b`
    // still waits for it.
    let grouped = e.group().unwrap();
    e.complete(&succeed(&holder, "commit-a")).unwrap();
    admit(&mut e, &worker, &b);
    drop(e);
    let mut e = h.engine_with(limits());
    if grouped {
        assert_eq!(usage(&mut e, "db"), (1, 0, 1));
        assert_eq!(state(&mut e, &a), InvocationState::Running);
        assert_eq!(state(&mut e, &b), InvocationState::Ready);
        // The same group again, committed: `a`'s completion frees the slot
        // and wakes `b`, which the grouped claim admits at once.
        let worker = e.register_worker("again", "host").unwrap();
        assert!(e.group().unwrap());
        e.complete(&succeed(&holder, "commit-a")).unwrap();
        let next = admit(&mut e, &worker, &b);
        e.commit_group().unwrap();
        assert_eq!(usage(&mut e, "db"), (1, 0, 0));
        e.complete(&succeed(&next, "commit-b")).unwrap();
    } else {
        assert_eq!(usage(&mut e, "db"), (1, 0, 0));
        assert_eq!(state(&mut e, &a), InvocationState::Succeeded);
        assert_eq!(state(&mut e, &b), InvocationState::Running);
    }
}
