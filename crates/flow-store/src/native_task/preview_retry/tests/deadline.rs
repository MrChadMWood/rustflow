use super::*;
use flow_model::result_bundle::ResultBundle;

#[test]
fn cutoff_plan_rejects_omission_and_other_native_routes() {
    let scratch = Scratch::new("preview-deadline-scope");
    let mut store = SqliteTaskStore::initialize(&scratch.path().join("run.db"), NAMESPACE).unwrap();
    let (root, child) = (invocation("root"), invocation("child"));
    let parents = ["root".into()];
    let tasks = [
        PreviewSubmission {
            invocation: &root,
            predecessors: &[],
            retry: None,
        },
        PreviewSubmission {
            invocation: &child,
            predecessors: &parents,
            retry: None,
        },
    ];
    let cutoff = BTreeMap::from([("root".into(), 1)]);
    for invalid in [
        BTreeMap::from([("root".into(), 0)]),
        BTreeMap::from([("missing".into(), i64::MAX)]),
    ] {
        assert!(
            store
                .submit_local_preview_plan_with_deadlines(&tasks, None, &[], &invalid)
                .is_err()
        );
    }
    assert!(
        store
            .submit_local_preview_plan_with_deadlines(&tasks, None, &["child".into()], &cutoff)
            .is_err()
    );
    let artifact = Invocation {
        output_contract: artifact_output_contract(),
        ..root.clone()
    };
    let artifact_tasks = [PreviewSubmission {
        invocation: &artifact,
        predecessors: &[],
        retry: None,
    }];
    assert!(
        store
            .submit_local_preview_plan_with_deadlines(&artifact_tasks, None, &[], &cutoff)
            .is_err()
    );

    store
        .submit_local_preview_plan_with_deadlines(&tasks, None, &[], &cutoff)
        .unwrap();
    store
        .verify_local_preview_plan_with_deadlines(&tasks, &[], &cutoff)
        .unwrap();
    assert!(store.verify_local_preview_plan(&tasks).is_err());
    assert!(
        store
            .verify_local_preview_plan_with_deadlines(
                &tasks,
                &[],
                &BTreeMap::from([("root".into(), 2)])
            )
            .is_err()
    );
    assert!(store.verify_preview_retry(&root, &[], None).is_err());
    assert!(store.submit(&root).is_err());
    assert!(
        store
            .submit_after(&invocation("extra"), None, &parents)
            .is_err()
    );
    assert!(matches!(
        store.activate_placement(None, &PolicySnapshot::default()),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(
        store
            .prepare_local_preview_rerun_with_selection(&tasks, &parents, false, false)
            .is_err()
    );
    let worker = store.register_worker("worker").unwrap();
    assert!(store.ready(None, READY_PAGE).unwrap().ready.is_empty());
    assert!(!store.local_preview_has_work().unwrap());
    for task in [&root, &child] {
        assert!(
            store
                .claim(&task.id, &worker, MAX_LEASE_MS)
                .unwrap()
                .is_none()
        );
    }
    let snapshots = store.local_preview_snapshot().unwrap();
    assert!(matches!(snapshots[0].state, TaskState::Queued));
    assert!(matches!(
        snapshots[1].state,
        TaskState::DeadlineExpired { deadline_at_ms: 1 }
    ));
    let (attempts, receipts): (i64, i64) = store
        .conn
        .query_row(
            "SELECT (SELECT count(*) FROM attempt), (SELECT count(*) FROM accepted)",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!((attempts, receipts), (0, 0));
}

#[test]
fn cutoff_caps_live_authority_and_preserves_retry_eligibility_and_receipts_through_restore() {
    let scratch = Scratch::new("preview-deadline-restore");
    let source = scratch.path().join("source.db");
    let copy = scratch.path().join("copy.db");
    let mut store = SqliteTaskStore::initialize(&source, NAMESPACE).unwrap();
    let (done, live, retry) = (invocation("done"), invocation("live"), invocation("retry"));
    let tasks = [
        PreviewSubmission {
            invocation: &done,
            predecessors: &[],
            retry: None,
        },
        PreviewSubmission {
            invocation: &live,
            predecessors: &[],
            retry: Some(RetryPolicy::fixed(1)),
        },
        PreviewSubmission {
            invocation: &retry,
            predecessors: &[],
            retry: Some(RetryPolicy::fixed(3_000)),
        },
    ];
    let cutoff = now(&store.conn).unwrap() + 2_000;
    let deadlines = tasks
        .iter()
        .map(|task| (task.invocation.id.task.clone(), cutoff))
        .collect();
    store
        .submit_local_preview_plan_with_deadlines(&tasks, None, &[], &deadlines)
        .unwrap();
    let worker = store.register_worker("worker").unwrap();
    assert_eq!(store.ready(None, READY_PAGE).unwrap().ready.len(), 3);
    let done_admission = claim(&mut store, &done, &worker);
    let live_admission = store.claim(&live.id, &worker, 1_000).unwrap().unwrap();
    let retry_admission = claim(&mut store, &retry, &worker);
    assert_eq!(done_admission.lease_until_ms, cutoff);
    assert_eq!(retry_admission.lease_until_ms, cutoff);
    assert!(live_admission.lease_until_ms < cutoff);
    assert_eq!(
        store.renew(&live_admission.fence, MAX_LEASE_MS).unwrap(),
        cutoff
    );
    let bundle = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Bool(false)),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    let completed = |fence: &Fence| Completion {
        fence: fence.clone(),
        commit: format!("preview:{}", fence.attempt),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    let done_result = completed(&done_admission.fence);
    let live_result = completed(&live_admission.fence);
    assert_eq!(
        store
            .complete_bundle(&done_result, &bundle)
            .unwrap()
            .completion,
        done_result
    );
    assert!(store.record_preview_retry(&retry_admission.fence).unwrap());
    let due = eligible(&store, "retry");
    assert!(due > cutoff);
    assert!(
        store
            .claim(&retry.id, &worker, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    assert!(store.local_preview_has_work().unwrap());

    let wait_until = Instant::now() + Duration::from_secs(8);
    while now(&store.conn).unwrap() < due {
        assert!(Instant::now() < wait_until);
        thread::sleep(Duration::from_millis(5));
    }
    let stale = |result: Result<_>| {
        assert!(matches!(
            result,
            Err(CommandError::Rejected(Rejection::Stale))
        ))
    };
    stale(store.renew(&live_admission.fence, 1).map(|_| ()));
    stale(store.complete_bundle(&live_result, &bundle).map(|_| ()));
    stale(store.complete(&failed(&live_admission.fence)).map(|_| ()));
    stale(
        store
            .record_preview_retry(&live_admission.fence)
            .map(|_| ()),
    );
    assert!(store.lookup(&live_result.commit).unwrap().is_none());
    assert_eq!(
        store
            .complete_bundle(&done_result, &bundle)
            .unwrap()
            .completion,
        done_result
    );
    assert!(store.record_preview_retry(&retry_admission.fence).unwrap());
    assert!(store.ready(None, READY_PAGE).unwrap().ready.is_empty());
    assert!(
        store
            .claim(&retry.id, &worker, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    let snapshots = store.local_preview_snapshot().unwrap();
    assert!(matches!(snapshots[0].state, TaskState::Succeeded { .. }));
    assert!(matches!(snapshots[1].state, TaskState::Held));
    assert!(
        matches!(snapshots[2].state, TaskState::DeadlineExpired { deadline_at_ms } if deadline_at_ms == cutoff)
    );
    assert!(store.local_preview_has_work().unwrap()); // expire this dispatch to a durable hold
    assert_eq!(store.expired(READY_PAGE).unwrap(), vec![live.id.clone()]);
    assert_eq!(store.recover_expired(&live.id).unwrap(), Recovery::Held);
    assert!(!store.local_preview_has_work().unwrap());

    let old = store.deployment().incarnation.clone();
    store.deactivate_local_preview(&old).unwrap();
    SqliteTaskStore::copy_local_preview(&source, &copy, &old, None).unwrap();
    let mut restored = SqliteTaskStore::open(&copy).unwrap();
    let accepted_at: i64 = restored
        .conn
        .query_row("SELECT cutoff_accepted_at_ms FROM accepted", [], |r| {
            r.get(0)
        })
        .unwrap();
    restored
        .conn
        .execute("UPDATE accepted SET cutoff_accepted_at_ms = ?1", [cutoff])
        .unwrap();
    assert!(matches!(
        restored.validate_local_preview_restore(&old, None),
        Err(CommandError::Format)
    ));
    restored
        .conn
        .execute(
            "UPDATE accepted SET cutoff_accepted_at_ms = ?1",
            [accepted_at],
        )
        .unwrap();
    restored.activate_local_preview_restore(&old, None).unwrap();
    let mut restored = SqliteTaskStore::open(&copy).unwrap();
    assert_ne!(restored.deployment().incarnation, old);
    restored
        .verify_local_preview_plan_with_deadlines(&tasks, &[], &deadlines)
        .unwrap();
    assert_eq!(
        restored
            .complete_bundle(&done_result, &bundle)
            .unwrap()
            .completion,
        done_result
    );
    assert!(
        restored
            .record_preview_retry(&retry_admission.fence)
            .unwrap()
    );
    let (stored_due, epochs): (i64, i64) = restored.conn.query_row(
        "SELECT eligible_at_ms, (SELECT count(*) FROM attempt WHERE task = 'retry') FROM preview_retry_failure", [], |r| Ok((r.get(0)?, r.get(1)?)),
    ).unwrap();
    assert_eq!((stored_due, epochs), (due, 1));
    assert!(!restored.local_preview_has_work().unwrap());
}
