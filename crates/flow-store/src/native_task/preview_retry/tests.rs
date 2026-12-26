use super::*;
use crate::test_scratch::Scratch;
use flow_model::identity::blob_digest;
use flow_model::native_task::Cancellation;
use flow_model::result_bundle::{ProposedOutcome, ReturnValue};
use std::{
    sync::{
        Arc, Barrier,
        atomic::{AtomicI64, Ordering},
    },
    thread,
};

mod deadline;

/// Test-only store clock. The native store reads time only through SQLite's
/// `unixepoch('subsec')` (its `now`, the ready query and the lifecycle
/// triggers), so a test holds that function fixed on each connection it uses.
/// Retry delays, leases and cutoffs then never elapse because a loaded host
/// was slow; each one passes only where the test moves the clock past it.
#[derive(Clone)]
struct StoreClock(Arc<AtomicI64>);

impl StoreClock {
    /// Stop `store`'s clock at the time it reads now.
    fn freeze(store: &SqliteTaskStore) -> Self {
        let clock = Self(Arc::new(AtomicI64::new(now(&store.conn).unwrap())));
        clock.hold(store);
        clock
    }

    /// Give another connection (a reopened, restored or peer store) this clock.
    fn hold(&self, store: &SqliteTaskStore) {
        let at = self.0.clone();
        store
            .conn
            .create_scalar_function(
                "unixepoch",
                1,
                rusqlite::functions::FunctionFlags::SQLITE_UTF8
                    | rusqlite::functions::FunctionFlags::SQLITE_INNOCUOUS,
                move |ctx| match ctx.get::<String>(0)?.as_str() {
                    "subsec" => Ok(at.load(Ordering::SeqCst) as f64 / 1000.0),
                    other => Err(rusqlite::Error::UserFunctionError(
                        format!("unfrozen unixepoch({other:?})").into(),
                    )),
                },
            )
            .unwrap();
        assert_eq!(now(&store.conn).unwrap(), self.now());
    }

    fn now(&self) -> i64 {
        self.0.load(Ordering::SeqCst)
    }

    /// Move every holding connection's clock forward to `at_ms`.
    fn advance_to(&self, at_ms: i64) {
        assert!(at_ms >= self.now(), "the store clock only moves forward");
        self.0.store(at_ms, Ordering::SeqCst);
    }
}

fn invocation(task: &str) -> Invocation {
    let revision = blob_digest(b"preview test graph");
    Invocation {
        id: InvocationId {
            run: RUN.into(),
            revision: revision.clone(),
            task: task.into(),
        },
        definition: revision,
        inputs: blob_digest(task.as_bytes()),
        output_contract: output_contract(),
        loss_policy: LossPolicy::Hold,
    }
}

fn claim(store: &mut SqliteTaskStore, task: &Invocation, worker: &str) -> Admission {
    store
        .claim(&task.id, worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap()
}

fn failed(fence: &Fence) -> Completion {
    Completion {
        fence: fence.clone(),
        commit: format!("preview:{}", fence.attempt),
        status: OutcomeStatus::Failed,
        outcome: failed_outcome(),
    }
}

fn eligible(store: &SqliteTaskStore, name: &str) -> i64 {
    let row = store
        .local_preview_snapshot()
        .unwrap()
        .into_iter()
        .find(|r| r.name == name)
        .unwrap();
    let TaskState::RetryWaiting { eligible_at_ms } = row.state else {
        panic!("missing scheduled retry")
    };
    eligible_at_ms
}

#[test]
fn retry_safe_preview_requires_the_original_expired_prefix_and_fences_old_completions() {
    let scratch = Scratch::new("preview-loss-prefix");
    let path = scratch.path().join("run.db");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let mut task = invocation("repeatable");
    task.loss_policy = LossPolicy::RetrySafe;
    let mut committed = invocation("committed");
    committed.loss_policy = LossPolicy::RetrySafe;
    let hold = invocation("dependent");
    let predecessors = [task.id.task.clone()];
    let plan = [
        PreviewSubmission {
            invocation: &task,
            predecessors: &[],
            retry: None,
        },
        PreviewSubmission {
            invocation: &committed,
            predecessors: &[],
            retry: None,
        },
        PreviewSubmission {
            invocation: &hold,
            predecessors: &predecessors,
            retry: None,
        },
    ];
    assert!(store.submit(&task).is_err());
    assert!(store.submit_preview_retry(&task, &[], None).is_err());
    let mut artifact = task.clone();
    artifact.output_contract = artifact_output_contract();
    assert!(
        store
            .submit_local_preview_plan(&[PreviewSubmission {
                invocation: &artifact,
                ..plan[0]
            }])
            .is_err()
    );
    let mut mixed = plan;
    mixed[0].retry = Some(RetryPolicy::fixed(1));
    assert!(store.submit_local_preview_plan(&mixed).is_err());
    assert!(
        store
            .submit_local_preview_plan_with_control(
                &plan,
                None,
                std::slice::from_ref(&hold.id.task),
            )
            .is_err()
    );
    assert!(
        store
            .submit_local_preview_plan_with_deadlines(
                &plan,
                None,
                &[],
                &BTreeMap::from([(task.id.task.clone(), now(&store.conn).unwrap() + 60_000)]),
            )
            .is_err()
    );
    store.submit_local_preview_plan(&plan).unwrap();
    assert!(store.submit(&invocation("extra")).is_err());
    let mut mismatched = plan;
    let mut changed = task.clone();
    changed.loss_policy = LossPolicy::Hold;
    mismatched[0].invocation = &changed;
    assert!(store.verify_local_preview_plan(&mismatched).is_err());

    let worker = store.register_worker("original").unwrap();
    let settled = failed(&claim(&mut store, &committed, &worker).fence);
    let original_receipt = store.complete(&settled).unwrap();
    assert_eq!(
        store.recover_expired(&committed.id).unwrap(),
        Recovery::NotExpired
    );
    assert!(
        store
            .claim(&committed.id, &worker, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    assert_eq!(store.complete(&settled).unwrap(), original_receipt);

    let first = claim(&mut store, &task, &worker).fence;
    assert!(store.record_preview_retry(&first).is_err());
    assert_eq!(
        store.recover_expired(&task.id).unwrap(),
        Recovery::NotExpired
    );
    let expired_at = now(&store.conn).unwrap() - 10;
    store
        .conn
        .execute(
            "UPDATE attempt SET deadline = ?1 WHERE id = ?2",
            params![expired_at, first.attempt],
        )
        .unwrap();
    assert_eq!(store.recover_expired(&task.id).unwrap(), Recovery::Ready);
    let second = claim(&mut store, &task, &worker).fence;
    let expired_at = now(&store.conn).unwrap();
    store
        .conn
        .execute(
            "UPDATE attempt SET deadline = ?1 WHERE id = ?2",
            params![expired_at, second.attempt],
        )
        .unwrap();
    assert_eq!(store.recover_expired(&task.id).unwrap(), Recovery::Ready);
    store.verify_local_preview_plan(&plan).unwrap();
    drop(store);
    let mut reopened = SqliteTaskStore::open(&path).unwrap();
    let worker = reopened.register_worker("resumed").unwrap();
    let third = claim(&mut reopened, &task, &worker).fence;
    assert_eq!((first.epoch, second.epoch, third.epoch), (1, 2, 3));
    let latest = failed(&third);
    let receipt = reopened.complete(&latest).unwrap();
    for epoch in [first, second] {
        let old = failed(&epoch);
        assert!(matches!(
            reopened.complete(&old),
            Err(CommandError::Rejected(Rejection::Stale))
        ));
        assert!(reopened.lookup(&old.commit).unwrap().is_none());
    }
    assert_eq!(reopened.lookup(&latest.commit).unwrap(), Some(receipt));
    assert_eq!(
        reopened.lookup(&settled.commit).unwrap(),
        Some(original_receipt)
    );
    reopened.verify_local_preview_plan(&plan).unwrap();
    assert!(
        reopened
            .prepare_local_preview_rerun(&plan, &[task.id.task.clone()])
            .is_err()
    );

    for damage in [
        "DELETE FROM attempt WHERE task = 'repeatable' AND epoch = 1",
        "UPDATE attempt SET state = 'held' WHERE task = 'repeatable' AND epoch = 1",
        "UPDATE attempt SET deadline = deadline + 86400000 WHERE task = 'repeatable' AND epoch = 2",
        "UPDATE accepted SET epoch = 1 WHERE task = 'repeatable'",
    ] {
        reopened.conn.execute_batch("SAVEPOINT damage").unwrap();
        reopened.conn.execute(damage, []).unwrap();
        assert!(
            matches!(
                SqliteTaskStore::read_local_preview(&reopened.conn),
                Err(CommandError::Format)
            ),
            "{damage}"
        );
        reopened
            .conn
            .execute_batch("ROLLBACK TO damage; RELEASE damage")
            .unwrap();
    }
    reopened.verify_local_preview_plan(&plan).unwrap();
}

#[test]
fn all_done_pins_and_receipts_survive_restore_without_enabling_success_only_work() {
    let scratch = Scratch::new("preview-control-restore");
    let source = scratch.path().join("source.db");
    let copy = scratch.path().join("copy.db");
    let mut store = SqliteTaskStore::initialize(&source, NAMESPACE).unwrap();
    let (a, b, join, ordinary) = (
        invocation("a"),
        invocation("b"),
        invocation("join"),
        invocation("ordinary"),
    );
    let parents = [a.id.task.clone(), b.id.task.clone()];
    let names = [join.id.task.clone()];
    let mut plan = [
        PreviewSubmission {
            invocation: &a,
            predecessors: &[],
            retry: None,
        },
        PreviewSubmission {
            invocation: &b,
            predecessors: &[],
            retry: None,
        },
        PreviewSubmission {
            invocation: &join,
            predecessors: &parents,
            retry: None,
        },
        PreviewSubmission {
            invocation: &ordinary,
            predecessors: &parents,
            retry: None,
        },
    ];
    let report = PreviewEnvironment::parse(r#"{"version":1,"python":{"implementation":"CPython","version":"3.13.1"},"platform":{"system":"Linux","machine":"x86_64"},"distribution":{"name":"rflow","version":"unknown"}}"#).unwrap();
    for bad_names in [
        vec!["a".into()],
        vec!["missing".into()],
        vec!["join".into(), "join".into()],
    ] {
        assert!(
            store
                .submit_local_preview_plan_with_control(&plan, Some(&report), &bad_names)
                .is_err()
        );
    }
    plan[2].retry = Some(RetryPolicy::fixed(1));
    assert!(
        store
            .submit_local_preview_plan_with_control(&plan, Some(&report), &names)
            .is_err()
    );
    plan[2].retry = None;
    store
        .submit_local_preview_plan_with_control(&plan, Some(&report), &names)
        .unwrap();
    store
        .verify_local_preview_plan_with_control(&plan, &names)
        .unwrap();
    assert!(store.verify_local_preview_plan(&plan).is_err());
    assert!(
        store
            .verify_local_preview_plan_with_control(&plan, &["ordinary".into()])
            .is_err()
    );
    assert!(store.verify_preview_retry(&join, &parents, None).is_err());
    assert!(store.submit_after(&join, &parents).is_err());
    assert!(store.submit(&invocation("extra")).is_err());
    assert!(
        store
            .prepare_local_preview_rerun_with_selection(&plan, &["a".into()], false, false)
            .is_err()
    );

    let worker = store.register_worker("worker").unwrap();
    let a_failure = failed(&claim(&mut store, &a, &worker).fence);
    assert!(
        store
            .complete(&Completion {
                outcome: blob_digest(b"not the ordinary failure"),
                ..a_failure.clone()
            })
            .is_err()
    );
    assert!(store.complete(&a_failure).is_ok());
    assert!(
        store
            .claim(&join.id, &worker, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    let value = flow_model::result_bundle::ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Null),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    let b_success = Completion {
        fence: claim(&mut store, &b, &worker).fence,
        commit: "b-success".into(),
        status: OutcomeStatus::Succeeded,
        outcome: value.outcome_digest(),
    };
    store.complete_bundle(&b_success, &value).unwrap();
    assert_eq!(
        store.ready(None, READY_PAGE).unwrap().ready,
        std::slice::from_ref(&join.id)
    );
    assert!(store.local_preview_has_work().unwrap());
    let admission = claim(&mut store, &join, &worker);
    assert_eq!(
        admission.predecessors,
        [
            PredecessorEvidence {
                task: "a".into(),
                commit: a_failure.commit,
                outcome: a_failure.outcome
            },
            PredecessorEvidence {
                task: "b".into(),
                commit: b_success.commit,
                outcome: b_success.outcome
            },
        ]
    );
    let join_failure = failed(&admission.fence);
    store.complete(&join_failure).unwrap();
    assert!(!store.local_preview_has_work().unwrap());
    assert!(
        store
            .claim(&ordinary.id, &worker, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );

    let old = store.deployment().incarnation.clone();
    store.deactivate_local_preview(&old).unwrap();
    SqliteTaskStore::copy_local_preview(&source, &copy, &old, None).unwrap();
    let mut restored = SqliteTaskStore::open(&copy).unwrap();
    assert_eq!(restored.local_preview_environment().unwrap(), Some(report));
    let snapshot = restored.local_preview_snapshot().unwrap();
    assert!(
        snapshot[2].terminal_rule == Some(TerminalRule::AllDone)
            && matches!(snapshot[2].state, TaskState::Failed { .. })
    );
    assert!(snapshot[3].terminal_rule.is_none() && matches!(snapshot[3].state, TaskState::Queued));
    // A retained control pin cannot be attributed to a now-open graph.
    restored
        .conn
        .execute(
            "UPDATE invocation SET predecessors = '[\"missing\"]' WHERE task = 'join'",
            [],
        )
        .unwrap();
    assert!(restored.local_preview_environment().is_err());
    assert!(restored.activate_local_preview_restore(&old, None).is_err());
    restored
        .conn
        .execute(
            "UPDATE invocation SET predecessors = '[\"a\",\"b\"]' WHERE task = 'join'",
            [],
        )
        .unwrap();
    restored.activate_local_preview_restore(&old, None).unwrap();
    let resumed = SqliteTaskStore::open(&copy).unwrap();
    resumed
        .verify_local_preview_plan_with_control(&plan, &names)
        .unwrap();
    assert_eq!(
        resumed
            .lookup(&join_failure.commit)
            .unwrap()
            .unwrap()
            .completion,
        join_failure
    );
}

#[test]
fn all_done_does_not_admit_from_retry_wait_hold_cancel_or_blocked_work() {
    let scratch = Scratch::new("preview-control-barriers");
    for barrier in ["retry-wait", "held", "cancelled", "blocked"] {
        let path = scratch.path().join(barrier);
        let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
        let (root, parent, join) = (invocation("root"), invocation("parent"), invocation("join"));
        let after_root = if barrier == "blocked" {
            std::slice::from_ref(&root.id.task)
        } else {
            &[]
        };
        let plan = [
            PreviewSubmission {
                invocation: &root,
                predecessors: &[],
                retry: None,
            },
            PreviewSubmission {
                invocation: &parent,
                predecessors: after_root,
                retry: (barrier == "retry-wait").then_some(RetryPolicy::fixed(60_000)),
            },
            PreviewSubmission {
                invocation: &join,
                predecessors: std::slice::from_ref(&parent.id.task),
                retry: None,
            },
        ];
        store
            .submit_local_preview_plan_with_control(&plan, None, &["join".into()])
            .unwrap();
        let worker = store.register_worker("worker").unwrap();
        let root_failure = failed(&claim(&mut store, &root, &worker).fence);
        store.complete(&root_failure).unwrap();
        match barrier {
            "retry-wait" => {
                let fence = claim(&mut store, &parent, &worker).fence;
                assert!(store.record_preview_retry(&fence).unwrap());
                assert!(store.lookup(&failed(&fence).commit).unwrap().is_none());
            }
            "held" => {
                let fence = claim(&mut store, &parent, &worker).fence;
                store
                    .conn
                    .execute(
                        "UPDATE attempt SET deadline = 0 WHERE id = ?1",
                        [&fence.attempt],
                    )
                    .unwrap();
                assert_eq!(store.recover_expired(&parent.id).unwrap(), Recovery::Held);
            }
            "cancelled" => assert_eq!(
                store.cancel(&parent.id).unwrap(),
                Cancellation::CancelledBeforeDispatch
            ),
            "blocked" => assert!(
                store
                    .claim(&parent.id, &worker, MAX_LEASE_MS)
                    .unwrap()
                    .is_none()
            ),
            _ => unreachable!(),
        }
        assert!(
            !store
                .ready(None, READY_PAGE)
                .unwrap()
                .ready
                .contains(&join.id),
            "{barrier}"
        );
        assert!(
            store
                .claim(&join.id, &worker, MAX_LEASE_MS)
                .unwrap()
                .is_none(),
            "{barrier}"
        );
    }
}

#[test]
fn ordinary_hooks_wait_for_all_parents_and_pin_each_accepted_receipt() {
    let scratch = Scratch::new("preview-hooks");
    for succeeds in [false, true] {
        let path = scratch
            .path()
            .join(if succeeds { "success" } else { "failure" });
        let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
        let parent = invocation("parent");
        let sibling = invocation("sibling");
        let mut success = invocation("success");
        let mut failure = invocation("failure");
        success.inputs = input_bindings_digest(&BTreeMap::new()).unwrap();
        failure.inputs = success.inputs.clone();
        let parents = [parent.id.task.clone(), sibling.id.task.clone()];
        let plan = [
            PreviewSubmission {
                invocation: &parent,
                predecessors: &[],
                retry: None,
            },
            PreviewSubmission {
                invocation: &sibling,
                predecessors: &[],
                retry: None,
            },
            PreviewSubmission {
                invocation: &success,
                predecessors: &parents,
                retry: None,
            },
            PreviewSubmission {
                invocation: &failure,
                predecessors: &parents,
                retry: None,
            },
        ];
        let rules = TerminalRules::from([
            (success.id.task.clone(), TerminalRule::OnSuccess),
            (failure.id.task.clone(), TerminalRule::OnFailure),
        ]);
        let deadlines = BTreeMap::new();
        store
            .submit_local_preview_rules(&plan, None, &rules, &deadlines, None)
            .unwrap();
        let worker = store.register_worker("worker").unwrap();
        let fence = claim(&mut store, &parent, &worker).fence;
        let sibling_fence = claim(&mut store, &sibling, &worker).fence;
        let value = flow_model::result_bundle::ResultBundle::new(
            NAMESPACE,
            ProposedOutcome::Succeeded {
                returned: Some(ReturnValue::Null),
                outputs: vec![],
                checks: vec![],
            },
        )
        .unwrap();
        let mut parent_result = failed(&fence);
        if succeeds {
            parent_result.status = OutcomeStatus::Succeeded;
            parent_result.outcome = value.outcome_digest();
            store.complete_bundle(&parent_result, &value).unwrap();
        } else {
            store.complete(&parent_result).unwrap();
        }
        assert!(store.ready(None, READY_PAGE).unwrap().ready.is_empty());
        for hook in [&success, &failure] {
            assert!(
                store
                    .claim(&hook.id, &worker, MAX_LEASE_MS)
                    .unwrap()
                    .is_none()
            );
        }
        let sibling_result = Completion {
            status: OutcomeStatus::Succeeded,
            outcome: value.outcome_digest(),
            ..failed(&sibling_fence)
        };
        store.complete_bundle(&sibling_result, &value).unwrap();
        let (chosen, opposite) = if succeeds {
            (&success, &failure)
        } else {
            (&failure, &success)
        };
        assert_eq!(
            store.ready(None, READY_PAGE).unwrap().ready,
            std::slice::from_ref(&chosen.id)
        );
        assert!(
            store
                .claim(&opposite.id, &worker, MAX_LEASE_MS)
                .unwrap()
                .is_none()
        );
        let admission = claim(&mut store, chosen, &worker);
        assert_eq!(
            admission.predecessors,
            [&parent_result, &sibling_result].map(|result| PredecessorEvidence {
                task: result.fence.invocation.task.clone(),
                commit: result.commit.clone(),
                outcome: result.outcome.clone(),
            })
        );
        let hook_result = failed(&admission.fence);
        store.complete(&hook_result).unwrap();
        drop(store);

        let store = SqliteTaskStore::open(&path).unwrap();
        let mut changed = rules.clone();
        changed.insert(success.id.task.clone(), TerminalRule::OnFailure);
        assert!(
            store
                .verify_local_preview_rules(&plan, &changed, &deadlines, None)
                .is_err()
        );
        store
            .verify_local_preview_rules(&plan, &rules, &deadlines, None)
            .unwrap();
        assert!(store.ready(None, READY_PAGE).unwrap().ready.is_empty());
        for result in [parent_result, sibling_result, hook_result] {
            assert_eq!(
                store.lookup(&result.commit).unwrap().unwrap().completion,
                result
            );
        }
    }
}

#[test]
fn cancelling_a_scheduled_retry_retains_evidence_without_arming_it() {
    let scratch = Scratch::new("preview-cancelled-retry");
    let path = scratch.path().join("tasks.db");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let clock = StoreClock::freeze(&store);
    let task = invocation("task");
    store
        .submit_preview_retry(&task, &[], Some(RetryPolicy::fixed(600)))
        .unwrap();
    let worker = store.register_worker("worker").unwrap();
    let first = claim(&mut store, &task, &worker);
    assert!(store.record_preview_retry(&first.fence).unwrap());
    let deadline = eligible(&store, "task");
    assert_eq!(
        store.cancel(&task.id).unwrap(),
        Cancellation::HeldForRecovery
    );
    drop(store);

    let mut store = SqliteTaskStore::open(&path).unwrap();
    clock.hold(&store);
    assert!(store.record_preview_retry(&first.fence).unwrap());
    assert!(matches!(
        store.local_preview_snapshot().unwrap()[0].state,
        TaskState::Held
    ));
    let retained: i64 = store
        .conn
        .query_row(
            "SELECT eligible_at_ms FROM preview_retry_failure",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(retained, deadline);
    clock.advance_to(deadline);
    assert!(store.ready(None, READY_PAGE).unwrap().ready.is_empty());
    assert!(
        store
            .claim(&task.id, &worker, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .lookup(&failed(&first.fence).commit)
            .unwrap()
            .is_none()
    );
}

#[test]
fn delayed_retry_reopens_with_same_predecessor_and_fences_both_attempts() {
    let scratch = Scratch::new("preview-delayed-retry");
    let path = scratch.path().join("tasks.db");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let clock = StoreClock::freeze(&store);
    let parent = invocation("parent");
    let child = invocation("child");
    let downstream = invocation("downstream");
    let parent_keys = std::slice::from_ref(&parent.id.task);
    let policy = Some(RetryPolicy::fixed(1_200));
    store.submit_preview_retry(&parent, &[], None).unwrap();
    store
        .submit_preview_retry(&child, parent_keys, policy)
        .unwrap();
    store
        .submit_preview_retry(&downstream, std::slice::from_ref(&child.id.task), None)
        .unwrap();
    let worker = store.register_worker("first").unwrap();
    let parent_claim = claim(&mut store, &parent, &worker);
    assert!(!store.record_preview_retry(&parent_claim.fence).unwrap());
    let bundle = flow_model::result_bundle::ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Null),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    let parent_commit = Completion {
        fence: parent_claim.fence,
        commit: "parent-accepted".into(),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    store.complete_bundle(&parent_commit, &bundle).unwrap();
    let first = claim(&mut store, &child, &worker);
    assert_eq!(first.predecessors[0].commit, parent_commit.commit);
    assert!(store.record_preview_retry(&first.fence).unwrap());
    let deadline = eligible(&store, "child");
    assert!(
        store
            .lookup(&failed(&first.fence).commit)
            .unwrap()
            .is_none()
    );
    assert!(matches!(
        store.complete(&failed(&first.fence)),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    drop(store);

    let mut store = SqliteTaskStore::open(&path).unwrap();
    clock.hold(&store);
    store
        .verify_preview_retry(&child, parent_keys, policy)
        .unwrap();
    for error in [
        store.verify_preview_retry(&child, parent_keys, None),
        store.verify_preview_retry(&child, &[], policy),
        store.verify_preview_retry(
            &Invocation {
                inputs: blob_digest(b"changed"),
                ..child.clone()
            },
            parent_keys,
            policy,
        ),
        store.submit_after(&child, parent_keys),
    ] {
        assert!(matches!(
            error,
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
    }
    assert!(store.record_preview_retry(&first.fence).unwrap());
    let mut wrong = first.fence.clone();
    wrong.worker_incarnation = "another-worker".into();
    assert!(matches!(
        store.record_preview_retry(&wrong),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert_eq!(eligible(&store, "child"), deadline);
    // The clock stands one millisecond short of the delay: nothing is due.
    clock.advance_to(deadline - 1);
    assert!(!store.local_preview_has_work().unwrap());
    assert!(store.ready(None, READY_PAGE).unwrap().ready.is_empty());
    assert!(
        store
            .claim(&child.id, &worker, MAX_LEASE_MS)
            .unwrap()
            .is_none(),
        "the delay was not respected"
    );
    assert_eq!(
        store.recover_expired(&child.id).unwrap(),
        Recovery::NotExpired
    );

    clock.advance_to(deadline);
    assert_eq!(
        eligible(&store, "child"),
        deadline,
        "due does not mean claimed"
    );
    assert_eq!(
        store.ready(None, READY_PAGE).unwrap().ready,
        std::slice::from_ref(&child.id)
    );
    let mut peer = SqliteTaskStore::open(&path).unwrap();
    clock.hold(&peer);
    let peer_worker = peer.register_worker("second").unwrap();
    let start = Barrier::new(2);
    let id = &child.id;
    let (a, b) = thread::scope(|scope| {
        let claimant = scope.spawn(|| {
            start.wait();
            peer.claim(id, &peer_worker, MAX_LEASE_MS).unwrap()
        });
        start.wait();
        let a = store.claim(id, &worker, MAX_LEASE_MS).unwrap();
        (a, claimant.join().unwrap())
    });
    // Exactly one admission across both claimants.
    assert_eq!(usize::from(a.is_some()) + usize::from(b.is_some()), 1);
    let second = a.or(b).unwrap();
    assert_eq!(second.fence.epoch, 2);
    assert_eq!(second.predecessors, first.predecessors);
    assert!(store.record_preview_retry(&first.fence).unwrap());
    assert!(!store.record_preview_retry(&second.fence).unwrap());
    store.complete(&failed(&second.fence)).unwrap();
    assert!(store.record_preview_retry(&first.fence).unwrap());
    assert!(
        store
            .claim(&child.id, &worker, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    assert!(store.ready(None, READY_PAGE).unwrap().ready.is_empty());
    assert!(!store.local_preview_has_work().unwrap());
    assert!(
        store
            .local_preview_snapshot()
            .unwrap()
            .iter()
            .any(|r| r.name == "child" && matches!(r.state, TaskState::Failed { .. }))
    );
    let counts: (u32, u32, u32) = store.conn.query_row(
        "SELECT (SELECT count(*) FROM preview_retry_failure), (SELECT count(*) FROM accepted), (SELECT count(*) FROM outcome_outbox)",
        [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    ).unwrap();
    assert_eq!(counts, (1, 2, 2));
}

#[test]
fn failed_retry_transaction_leaves_live_claim_and_loss_cannot_classify() {
    let scratch = Scratch::new("preview-retry-rollback");
    let path = scratch.path().join("tasks.db");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let task = invocation("task");
    store
        .submit_preview_retry(&task, &[], Some(RetryPolicy::fixed(1)))
        .unwrap();
    let worker = store.register_worker("worker").unwrap();
    let first = claim(&mut store, &task, &worker);
    // Fail the last update, after both the evidence insert and the attempt update.
    store
        .conn
        .execute_batch(
            "CREATE TEMP TRIGGER abort_wait BEFORE UPDATE ON invocation
        WHEN NEW.state = 'ready' BEGIN SELECT RAISE(ABORT, 'rollback retry'); END;",
        )
        .unwrap();
    assert!(matches!(
        store.record_preview_retry(&first.fence),
        Err(CommandError::Sqlite(_))
    ));
    let (evidence, state): (u32, String) = store
        .conn
        .query_row(
            "SELECT (SELECT count(*) FROM preview_retry_failure), state FROM attempt",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!((evidence, state.as_str()), (0, "dispatch"));
    assert!(store.renew(&first.fence, MAX_LEASE_MS).is_ok());
    store
        .conn
        .execute_batch("DROP TRIGGER abort_wait; UPDATE attempt SET deadline = 1;")
        .unwrap();
    assert!(matches!(
        store.record_preview_retry(&first.fence),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert_eq!(store.recover_expired(&task.id).unwrap(), Recovery::Held);
    assert!(
        store
            .claim(&task.id, &worker, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    assert!(matches!(
        store.local_preview_snapshot().unwrap()[0].state,
        TaskState::Held
    ));
}

#[test]
fn inactive_restore_validates_schedule_and_activation_keeps_known_retry() {
    let scratch = Scratch::new("preview-retry-restore");
    let path = scratch.path().join("tasks.db");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    // The retry stays scheduled only because the held clock never reaches it.
    let clock = StoreClock::freeze(&store);
    let task = invocation("task");
    store
        .submit_preview_retry(&task, &[], Some(RetryPolicy::fixed(60_000)))
        .unwrap();
    let worker = store.register_worker("worker").unwrap();
    let first = claim(&mut store, &task, &worker);
    assert!(store.record_preview_retry(&first.fence).unwrap());
    let deadline = eligible(&store, "task");
    store.deactivate().unwrap();
    let restored_path = scratch.path().join("restored.db");
    let mut restored = SqliteTaskStore::restore_inactive(&path, &restored_path).unwrap();
    clock.hold(&restored);
    assert_eq!(eligible(&restored, "task"), deadline);
    let fresh = restored.activate_restored().unwrap();
    assert_ne!(fresh.incarnation, first.fence.deployment.incarnation);
    let mut restored = SqliteTaskStore::open(&restored_path).unwrap();
    clock.hold(&restored);
    assert_eq!(eligible(&restored, "task"), deadline);
    assert!(restored.record_preview_retry(&first.fence).unwrap());
    let worker = restored.register_worker("worker").unwrap();
    clock.advance_to(deadline - 1);
    assert!(
        restored
            .claim(&task.id, &worker, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );

    store
        .conn
        .execute(
            "UPDATE preview_retry_failure SET eligible_at_ms = eligible_at_ms + 1",
            [],
        )
        .unwrap();
    let rejected_path = scratch.path().join("bad.db");
    assert!(matches!(
        SqliteTaskStore::restore_inactive(&path, &rejected_path),
        Err(CommandError::Format)
    ));
    assert!(!rejected_path.exists());
}

#[test]
fn extended_retry_keeps_each_schedule_through_restore_and_exhaustion() {
    let scratch = Scratch::new("extended-retry");
    let source = scratch.path().join("source.db");
    let copy = scratch.path().join("copy.db");
    let mut store = SqliteTaskStore::initialize(&source, NAMESPACE).unwrap();
    // Every delay below elapses only where the clock is moved to it, so the
    // before-delay refusals are exact however slowly a loaded host runs.
    let clock = StoreClock::freeze(&store);
    let mut claimed_at = vec![clock.now()];
    let (task, join, ordinary) = (
        invocation("task"),
        invocation("join"),
        invocation("ordinary"),
    );
    let parents = [task.id.task.clone()];
    let joins = [join.id.task.clone()];
    let policy = RetryPolicy {
        delay_ms: 350,
        max_retries: 3,
        backoff: RetryBackoff::Exponential,
    };
    let plan = [
        PreviewSubmission {
            invocation: &task,
            predecessors: &[],
            retry: Some(policy),
        },
        PreviewSubmission {
            invocation: &join,
            predecessors: &parents,
            retry: None,
        },
        PreviewSubmission {
            invocation: &ordinary,
            predecessors: &parents,
            retry: None,
        },
    ];
    store
        .submit_local_preview_plan_with_control(&plan, None, &joins)
        .unwrap();
    let mut worker = store.register_worker("worker").unwrap();
    let mut fences = Vec::<Fence>::new();
    let retained = |store: &SqliteTaskStore| {
        let mut stmt = store.conn.prepare(
            "SELECT epoch, failed_at_ms, eligible_at_ms FROM preview_retry_failure ORDER BY epoch",
        ).unwrap();
        stmt.query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, i64>(2)?,
            ))
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap()
    };
    for (index, delay) in [350, 700, 1400].into_iter().enumerate() {
        let attempt = claim(&mut store, &task, &worker);
        assert_eq!(attempt.fence.epoch, index as i64 + 1);
        assert!(store.record_preview_retry(&attempt.fence).unwrap());
        assert!(matches!(
            store.complete(&failed(&attempt.fence)),
            Err(CommandError::Rejected(Rejection::Stale))
        ));
        fences.push(attempt.fence);
        let rows = retained(&store);
        assert_eq!(rows.len(), index + 1);
        let (epoch, failed_at, deadline) = rows[index];
        assert_eq!(epoch, index as i64 + 1);
        assert_eq!(deadline - failed_at, delay);
        // The schedule was read from the held clock, not the wall clock.
        assert_eq!(failed_at, clock.now());
        assert_eq!(eligible(&store, "task"), deadline);
        assert!(
            store
                .claim(&task.id, &worker, MAX_LEASE_MS)
                .unwrap()
                .is_none()
        );
        assert!(store.ready(None, READY_PAGE).unwrap().ready.is_empty());
        if index == 1 {
            store.deactivate().unwrap();
            // The second epoch must validate independently of the first.
            store.conn.execute("UPDATE preview_retry_failure SET eligible_at_ms = eligible_at_ms + 1 WHERE epoch = 2", []).unwrap();
            let rejected = scratch.path().join("bad.db");
            assert!(matches!(
                SqliteTaskStore::restore_inactive(&source, &rejected),
                Err(CommandError::Format)
            ));
            store.conn.execute("UPDATE preview_retry_failure SET eligible_at_ms = eligible_at_ms - 1 WHERE epoch = 2", []).unwrap();
            let mut restored = SqliteTaskStore::restore_inactive(&source, &copy).unwrap();
            clock.hold(&restored);
            assert_eq!(eligible(&restored, "task"), deadline);
            assert_ne!(
                restored.activate_restored().unwrap().incarnation,
                fences[1].deployment.incarnation
            );
            store = SqliteTaskStore::open(&copy).unwrap();
            clock.hold(&store);
            worker = store.register_worker("restored").unwrap();
        }
        store
            .verify_local_preview_plan_with_control(&plan, &joins)
            .unwrap();
        for changed in [
            RetryPolicy {
                max_retries: 2,
                ..policy
            },
            RetryPolicy {
                backoff: RetryBackoff::Fixed,
                ..policy
            },
        ] {
            let mut wrong = plan;
            wrong[0].retry = Some(changed);
            assert!(matches!(
                store.verify_local_preview_plan_with_control(&wrong, &joins),
                Err(CommandError::Rejected(Rejection::Conflict))
            ));
        }
        assert!(
            fences
                .iter()
                .all(|fence| store.record_preview_retry(fence).unwrap())
        );
        let mut wrong = fences[index].clone();
        wrong.epoch = 4;
        assert!(matches!(
            store.record_preview_retry(&wrong),
            Err(CommandError::Rejected(Rejection::Stale))
        ));
        assert_eq!(retained(&store), rows);
        // One millisecond short of the schedule the retry still waits.
        clock.advance_to(deadline - 1);
        assert!(store.ready(None, READY_PAGE).unwrap().ready.is_empty());
        clock.advance_to(deadline);
        claimed_at.push(deadline);
        assert_eq!(
            store.ready(None, READY_PAGE).unwrap().ready,
            std::slice::from_ref(&task.id)
        );
    }
    let last = claim(&mut store, &task, &worker);
    assert_eq!(last.fence.epoch, 4);
    assert!(!store.record_preview_retry(&last.fence).unwrap());
    assert!(store.ready(None, READY_PAGE).unwrap().ready.is_empty());
    store.complete(&failed(&last.fence)).unwrap();
    assert_eq!(store.ready(None, READY_PAGE).unwrap().ready, [join.id]);
    assert!(
        fences
            .iter()
            .all(|fence| store.record_preview_retry(fence).unwrap())
    );
    assert_eq!(retained(&store).len(), 3);
    // The lifecycle triggers read the same held clock: each epoch was claimed
    // exactly where the test moved it.
    let mut stmt = store
        .conn
        .prepare(
            "SELECT l.claimed_at_ms FROM attempt a JOIN attempt_lifecycle l ON l.attempt = a.id
             WHERE a.task = 'task' ORDER BY a.epoch",
        )
        .unwrap();
    let lifecycle = stmt
        .query_map([], |r| r.get::<_, i64>(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(lifecycle, claimed_at);
}

#[test]
fn extended_retry_refuses_incremental_artifact_and_rerun_routes() {
    let scratch = Scratch::new("extended-retry-exclusions");
    let source = scratch.path().join("source.db");
    let mut store = SqliteTaskStore::initialize(&source, NAMESPACE).unwrap();
    let task = invocation("task");
    let other = invocation("other");
    let artifact = Invocation {
        output_contract: artifact_output_contract(),
        ..task.clone()
    };
    let policy = RetryPolicy {
        max_retries: 2,
        ..RetryPolicy::fixed(20)
    };
    let submitted = PreviewSubmission {
        invocation: &task,
        predecessors: &[],
        retry: Some(policy),
    };
    assert!(
        store
            .submit_preview_retry(&task, &[], Some(policy))
            .is_err()
    );
    assert!(
        store
            .submit_local_preview_plan(&[PreviewSubmission {
                invocation: &artifact,
                ..submitted
            }])
            .is_err()
    );
    store.submit_local_preview_plan(&[submitted]).unwrap();
    assert!(store.submit_preview_retry(&other, &[], None).is_err());
    let mut omitted = submitted;
    omitted.retry = None;
    for requested in [submitted, omitted] {
        assert!(matches!(
            store.prepare_local_preview_rerun(&[requested], std::slice::from_ref(&task.id.task)),
            Err(PreviewRerunError::Mismatch)
        ));
    }
}
