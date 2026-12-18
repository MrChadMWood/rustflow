use super::*;
use crate::native_task::{
    RetainedPlacementStatus, RuntimeCompatibility, RuntimeMismatch, RuntimeObservation,
    RuntimeRequirement,
};
use flow_core::worker_policy::{
    DefinitionRevision, Ineligible, WorkerFacts, prebound::CompatibilityReason,
};
use std::collections::{BTreeMap, BTreeSet};

fn submission(invocation: &Invocation) -> PreviewSubmission<'_> {
    PreviewSubmission {
        invocation,
        predecessors: &[],
        retry: None,
    }
}

fn policy(tasks: &[PreviewSubmission<'_>]) -> (BTreeMap<String, TaskPlacement>, PolicySnapshot) {
    let bindings: BTreeMap<_, _> = tasks
        .iter()
        .map(|task| {
            let name = task.invocation.id.task.clone();
            (
                name.clone(),
                TaskPlacement {
                    runtime: None,
                    task: name,
                    capabilities: ["python".into()].into(),
                },
            )
        })
        .collect();
    let worker = WorkerFacts {
        slot: "runner".into(),
        capabilities: ["python".into()].into(),
        supported: tasks
            .iter()
            .map(|task| DefinitionRevision {
                task: task.invocation.id.task.clone(),
                revision: task.invocation.definition.clone(),
            })
            .collect(),
        ..WorkerFacts::default()
    };
    (
        bindings.clone(),
        PolicySnapshot {
            tasks: bindings.into_keys().collect(),
            workers: BTreeMap::from([(worker.slot.clone(), worker)]),
            ..PolicySnapshot::default()
        },
    )
}

fn worker_count(store: &SqliteTaskStore) -> u32 {
    store
        .conn
        .query_row("SELECT count(*) FROM worker", [], |r| r.get(0))
        .unwrap()
}

#[test]
fn configured_json_replacement_refuses_a_cut_changed_during_preflight() {
    use flow_model::ordinary_object::{CodecId, ObjectCodec, ObjectPlan};

    let scratch = Scratch::new("preview-placed-json-cut");
    let path = scratch.path().join("tasks.db");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let objects = ObjectPlan {
        outputs: BTreeMap::from([(
            "a".into(),
            ObjectCodec {
                id: CodecId::Json,
                version: 1,
                max_bytes: 1024,
                module: None,
            },
        )]),
    };
    let (mut a, mut b) = (task("a"), task("b"));
    a.output_contract = objects.digest();
    b.output_contract = a.output_contract.clone();
    let retry = RetryPolicy {
        delay_ms: 500,
        max_retries: 2,
        backoff: flow_model::ordinary_retry::RetryBackoff::Exponential,
    };
    let tasks = [
        PreviewSubmission {
            retry: Some(retry),
            ..submission(&a)
        },
        submission(&b),
    ];
    let (bindings, policy) = policy(&tasks);
    let (revision, original) = store
        .configure_local_object_placement(&tasks, &bindings, None, &policy, &objects, None)
        .unwrap();
    let mut old = SqliteTaskStore::open(&path).unwrap();
    let stale = store
        .verify_local_object_placement(&tasks, &bindings, revision, &objects)
        .unwrap();
    let active = old
        .claim(&a.id, &original["runner"], 60_000)
        .unwrap()
        .unwrap();
    assert!(matches!(
        store.configure_local_object_placement(
            &tasks,
            &bindings,
            Some((revision, &stale)),
            &policy,
            &objects,
            None,
        ),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert_eq!(worker_count(&store), 1);
    assert_eq!(
        store.local_preview_placement_revision().unwrap(),
        Some(revision)
    );

    let cut = store
        .verify_local_object_placement(&tasks, &bindings, revision, &objects)
        .unwrap();
    let (replacement, workers) = store
        .configure_local_object_placement(
            &tasks,
            &bindings,
            Some((revision, &cut)),
            &policy,
            &objects,
            None,
        )
        .unwrap();
    assert_eq!(replacement, revision + 1);
    assert_ne!(workers, original);
    old.renew(&active.fence, 60_000).unwrap();
    assert!(
        store
            .claim(&a.id, &workers["runner"], 60_000)
            .unwrap()
            .is_none()
    );
    assert!(old.record_preview_retry(&active.fence).unwrap());
    let TaskState::RetryWaiting { eligible_at_ms } = state(&store, "a") else {
        panic!("missing retry schedule");
    };
    assert!(
        store
            .claim(&a.id, &workers["runner"], 60_000)
            .unwrap()
            .is_none()
    );
    let until = std::time::Instant::now() + Duration::from_secs(2);
    while now(&store.conn).unwrap() < eligible_at_ms {
        assert!(std::time::Instant::now() < until);
        thread::sleep(Duration::from_millis(1));
    }
    let retried = store
        .claim(&a.id, &workers["runner"], 60_000)
        .unwrap()
        .unwrap();
    assert_eq!(retried.fence.epoch, 2);
    store
        .conn
        .execute(
            "UPDATE attempt SET deadline = 1 WHERE id = ?1",
            [&retried.fence.attempt],
        )
        .unwrap();
    assert!(matches!(
        store.record_preview_retry(&retried.fence),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert!(matches!(state(&store, "a"), TaskState::Held));
    assert!(
        store
            .claim(&a.id, &workers["runner"], 60_000)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        store
            .conn
            .query_row("SELECT count(*) FROM preview_retry_failure", [], |row| row
                .get::<_, i64>(
                0
            ))
            .unwrap(),
        1
    );
    assert!(matches!(
        old.claim(&b.id, &original["runner"], 60_000),
        Err(CommandError::PlacementDenied(
            PlacementDenial::WorkerNotAccepted
        ))
    ));
    assert!(
        store
            .claim(&b.id, &workers["runner"], 60_000)
            .unwrap()
            .is_some()
    );
}

#[test]
fn configured_json_ancestry_requires_the_retry_admission_history() {
    use flow_model::ordinary_object::{CodecId, ObjectCodec, ObjectPlan};

    let scratch = Scratch::new("preview-placed-json-ancestry");
    let path = scratch.path().join("tasks.db");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let objects = ObjectPlan {
        outputs: BTreeMap::from([(
            "retry".into(),
            ObjectCodec {
                id: CodecId::Json,
                version: 1,
                max_bytes: 1024,
                module: None,
            },
        )]),
    };
    let (mut root, mut retry) = (task("root"), task("retry"));
    let inputs = OrdinaryInputBindings::from([
        ("root".into(), BTreeMap::new()),
        (
            "retry".into(),
            BTreeMap::from([("value".into(), "root".into())]),
        ),
    ]);
    for invocation in [&mut root, &mut retry] {
        invocation.output_contract = objects.digest();
        invocation.inputs = input_bindings_digest(&inputs[&invocation.id.task]).unwrap();
    }
    let tasks = [
        submission(&root),
        PreviewSubmission {
            invocation: &retry,
            predecessors: &["root".into()],
            retry: Some(RetryPolicy::fixed(10)),
        },
    ];
    let (bindings, policy) = policy(&tasks);
    let (v1, workers) = store
        .configure_local_object_placement(&tasks, &bindings, None, &policy, &objects, Some(&inputs))
        .unwrap();
    let first = store
        .claim(&root.id, &workers["runner"], 60_000)
        .unwrap()
        .unwrap();
    let (mut receipt, bundle) = success(first.fence);
    receipt.commit = format!("local:{}", receipt.fence.attempt);
    store.complete_bundle(&receipt, &bundle).unwrap();
    let failed = store
        .claim(&retry.id, &workers["runner"], 60_000)
        .unwrap()
        .unwrap();
    assert!(store.record_preview_retry(&failed.fence).unwrap());
    let current = store
        .verify_local_object_placement(&tasks, &bindings, v1, &objects)
        .unwrap();
    let (v2, workers) = store
        .configure_local_object_placement(
            &tasks,
            &bindings,
            Some((v1, &current)),
            &policy,
            &objects,
            Some(&inputs),
        )
        .unwrap();
    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    assert!(
        reader
            .read_ordinary_ancestry("retry", &failed.fence.attempt)
            .is_err()
    );
    let until = std::time::Instant::now() + Duration::from_secs(2);
    let accepted = loop {
        if let Some(claim) = store.claim(&retry.id, &workers["runner"], 60_000).unwrap() {
            break claim.fence;
        }
        assert!(std::time::Instant::now() < until);
        thread::sleep(Duration::from_millis(1));
    };
    assert_eq!(accepted.epoch, 2);
    let cas =
        crate::native_artifacts::LocalArtifacts::initialize(scratch.path(), NAMESPACE).unwrap();
    let reference = cas.install(&b"null"[..], 4, until).unwrap();
    let bundle = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Artifact(reference)),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    let completion = Completion {
        commit: format!("local:{}", accepted.attempt),
        fence: accepted,
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    store
        .complete_local_bundle(&completion, &bundle, &cas, 4, until)
        .unwrap();
    let graph = serde_json::to_value(
        reader
            .read_ordinary_ancestry("retry", &completion.fence.attempt)
            .unwrap(),
    )
    .unwrap();
    assert_eq!(graph["nodes"][0]["commit"], completion.commit);
    assert_eq!(graph["nodes"][1]["commit"], receipt.commit);
    assert_eq!(graph["edges"][0]["input"], "value");
    assert!(
        reader
            .read_ordinary_ancestry("retry", &failed.fence.attempt)
            .is_err()
    );
    store
        .conn
        .execute(
            "UPDATE attempt SET placement_revision = ?1 WHERE id = ?2",
            params![v2, failed.fence.attempt],
        )
        .unwrap();
    assert!(
        reader
            .read_ordinary_ancestry("retry", &completion.fence.attempt)
            .is_err()
    );
}

#[test]
fn configured_preview_rolls_back_invalid_publication_and_requires_exact_cas_pins() {
    let scratch = Scratch::new("preview-configure-rollback");
    let mut store =
        SqliteTaskStore::initialize(&scratch.path().join("tasks.db"), NAMESPACE).unwrap();
    let a = task("a");
    let b = task("b");
    let predecessors = [a.id.task.clone()];
    let plan = [
        submission(&a),
        PreviewSubmission {
            predecessors: &predecessors,
            ..submission(&b)
        },
    ];
    let (bindings, policy) = policy(&plan);
    let mut invalid = policy.clone();
    invalid
        .workers
        .get_mut("runner")
        .unwrap()
        .capabilities
        .insert("bad label".into());
    assert!(matches!(
        store.configure_local_preview(&plan, &bindings, None, &invalid),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    assert_eq!(store.local_preview_placement_revision().unwrap(), None);
    assert_eq!(worker_count(&store), 0);
    assert_eq!(store.ready(None, READY_PAGE).unwrap().scanned, 0);

    let (v1, _) = store
        .configure_local_preview(&plan, &bindings, None, &policy)
        .unwrap();
    assert!(matches!(
        store.configure_local_preview(&plan, &bindings, Some(v1), &invalid),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    let mut different = bindings.clone();
    different.get_mut("a").unwrap().capabilities.clear();
    let different_graph = [submission(&a), submission(&b)];
    for (graph, bound, expected) in [
        (&plan, &different, Some(v1)),
        (&different_graph, &bindings, Some(v1)),
        (&plan, &bindings, Some(v1 + 1)),
        (&plan, &bindings, None),
    ] {
        assert!(matches!(
            store.configure_local_preview(graph, bound, expected, &policy),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
    }
    assert_eq!(store.local_preview_placement_revision().unwrap(), Some(v1));
    assert_eq!(worker_count(&store), 1);
    assert_eq!(
        store.local_preview_snapshot().unwrap()[1].predecessors,
        predecessors
    );
    assert!(store.verify_local_preview_plan(&plan).is_err());
    assert!(
        store
            .prepare_local_preview_rerun(&plan, &["a".into()])
            .is_err()
    );
    assert!(
        store
            .verify_local_preview_linked_resume(&a.id.revision)
            .is_err()
    );

    store.deactivate().unwrap();
    let copy = scratch.path().join("copy.db");
    assert!(SqliteTaskStore::restore_inactive(&scratch.path().join("tasks.db"), &copy).is_err());
    assert!(!copy.exists());
    assert!(store.activate_restored().is_err());
}

#[test]
fn configured_preview_denies_incompatible_claims_and_keeps_old_fences_and_retry() {
    let scratch = Scratch::new("preview-configure-claim");
    let path = scratch.path().join("tasks.db");
    let mut control = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let mut worker = SqliteTaskStore::open(&path).unwrap();
    let a = task("a");
    let b = task("b");
    let c = task("c");
    let plan = [
        submission(&a),
        PreviewSubmission {
            retry: Some(RetryPolicy::fixed(1)),
            ..submission(&b)
        },
        submission(&c),
    ];
    let (bindings, policy) = policy(&plan);
    let mut restricted = policy.clone();
    restricted
        .workers
        .get_mut("runner")
        .unwrap()
        .supported
        .retain(|pin| pin.task != "c");
    let (v1, old) = control
        .configure_local_preview(&plan, &bindings, None, &restricted)
        .unwrap();
    assert!(control.local_preview_has_work().unwrap());
    assert!(matches!(
        worker.claim(&c.id, &old["runner"], 60_000),
        Err(CommandError::PlacementDenied(
            PlacementDenial::Incompatible(_)
        ))
    ));
    assert!(matches!(state(&control, "c"), TaskState::Queued));
    let prior_a = worker
        .claim(&a.id, &old["runner"], 60_000)
        .unwrap()
        .unwrap();
    let prior_b = worker
        .claim(&b.id, &old["runner"], 60_000)
        .unwrap()
        .unwrap();

    let (v2, new) = control
        .configure_local_preview(&plan, &bindings, Some(v1), &policy)
        .unwrap();
    assert_eq!(v2, v1 + 1);
    assert_ne!(new, old);
    assert!(matches!(
        worker.claim(&c.id, &old["runner"], 60_000),
        Err(CommandError::PlacementDenied(
            PlacementDenial::WorkerNotAccepted
        ))
    ));
    assert_eq!(
        control.cancel_local_preview_task("c").unwrap(),
        Cancellation::CancelledBeforeDispatch
    );
    let (completion, bundle) = success(prior_a.fence);
    worker.complete_bundle(&completion, &bundle).unwrap();
    assert!(
        matches!(state(&control, "a"), TaskState::Succeeded { worker, .. } if worker == old["runner"])
    );
    assert!(worker.record_preview_retry(&prior_b.fence).unwrap());
    let TaskState::RetryWaiting { eligible_at_ms } = state(&control, "b") else {
        panic!("missing retry schedule")
    };
    // Explicitly wait for the store's wall-clock schedule, not an assumed fixed delay.
    let until = std::time::Instant::now() + Duration::from_secs(2);
    while now(&worker.conn).unwrap() < eligible_at_ms {
        assert!(std::time::Instant::now() < until);
        thread::sleep(Duration::from_millis(1));
    }
    assert!(matches!(
        worker.claim(&b.id, &old["runner"], 60_000),
        Err(CommandError::PlacementDenied(
            PlacementDenial::WorkerNotAccepted
        ))
    ));
    let next = worker
        .claim(&b.id, &new["runner"], 60_000)
        .unwrap()
        .unwrap();
    assert_eq!(next.fence.epoch, 2);
    let accepted: Vec<i64> = {
        let mut stmt = worker
            .conn
            .prepare("SELECT placement_revision FROM attempt ORDER BY task, epoch")
            .unwrap();
        stmt.query_map([], |r| r.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    };
    assert_eq!(accepted, [v1, v1, v2]);
}

#[test]
fn configured_preview_serializes_replacement_heads_and_winner_controls_claim() {
    let scratch = Scratch::new("preview-configure-head");
    let path = scratch.path().join("tasks.db");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let a = task("a");
    let plan = [submission(&a)];
    let (bindings, policy) = policy(&plan);
    let (v1, old) = store
        .configure_local_preview(&plan, &bindings, None, &policy)
        .unwrap();
    let started = Barrier::new(2);
    let mut peer = SqliteTaskStore::open(&path).unwrap();
    let (left, right) = thread::scope(|scope| {
        let a = scope.spawn(|| {
            started.wait();
            store.configure_local_preview(&plan, &bindings, Some(v1), &policy)
        });
        started.wait();
        let b = peer.configure_local_preview(&plan, &bindings, Some(v1), &policy);
        (a.join().unwrap(), b)
    });
    let ((v2, winner), loser) = match (left, right) {
        (Ok(result), bad) | (bad, Ok(result)) => (result, bad),
        _ => panic!("no placement replacement won"),
    };
    assert!(matches!(
        loser,
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert_eq!(peer.local_preview_placement_revision().unwrap(), Some(v2));
    assert_eq!(v2, v1 + 1);
    assert_eq!(worker_count(&peer), 2);
    assert!(matches!(
        peer.claim(&a.id, &old["runner"], 60_000),
        Err(CommandError::PlacementDenied(
            PlacementDenial::WorkerNotAccepted
        ))
    ));
    assert!(
        peer.claim(&a.id, &winner["runner"], 60_000)
            .unwrap()
            .is_some()
    );
}

#[test]
fn configured_preview_offline_replacement_preserves_an_existing_hold() {
    let scratch = Scratch::new("preview-configure-offline-hold");
    let path = scratch.path().join("tasks.db");
    let mut control = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let mut worker = SqliteTaskStore::open(&path).unwrap();
    let held = task("held");
    let queued = task("queued");
    let tasks = [submission(&held), submission(&queued)];
    let (bindings, online) = policy(&tasks);
    let (v1, workers) = control
        .configure_local_preview(&tasks, &bindings, None, &online)
        .unwrap();
    let (request, bundle) = success(
        worker
            .claim(&held.id, &workers["runner"], MAX_LEASE_MS)
            .unwrap()
            .unwrap()
            .fence,
    );
    assert_eq!(
        control.cancel_local_preview_task("held").unwrap(),
        Cancellation::HeldForRecovery
    );
    let read_hold = |store: &SqliteTaskStore| {
        store
            .conn
            .query_row(
                "SELECT id, epoch, worker, placement_revision, state FROM attempt WHERE task = 'held'",
                [],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, i64>(3)?,
                        row.get::<_, String>(4)?,
                    ))
                },
            )
            .unwrap()
    };
    let original = read_hold(&control);
    assert_eq!(original.4, "held");
    let mut offline = online.clone();
    offline.offline_profiles = std::mem::take(&mut offline.workers);
    let (v2, workers) = control
        .configure_local_preview(&tasks, &bindings, Some(v1), &offline)
        .unwrap();
    assert!(workers.is_empty());
    assert_eq!(read_hold(&control), original);
    assert_eq!(
        read_invocation(&control.conn, &queued.id)
            .unwrap()
            .unwrap()
            .epoch,
        0
    );
    let (_, workers) = control
        .configure_local_preview(&tasks, &bindings, Some(v2), &online)
        .unwrap();
    assert!(
        worker
            .claim(&held.id, &workers["runner"], MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    assert!(matches!(
        worker.complete_bundle(&request, &bundle),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert_eq!(read_hold(&control), original);
    let admitted = worker
        .claim(&queued.id, &workers["runner"], MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    assert_eq!(admitted.fence.epoch, 1);
}

#[test]
fn generic_activation_cannot_reapprove_an_installed_preview_worker() {
    let scratch = Scratch::new("preview-configure-no-generic-replacement");
    let path = scratch.path().join("tasks.db");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let mut peer = SqliteTaskStore::open(&path).unwrap();
    let a = task("a");
    let plan = [submission(&a)];
    let (bindings, policy) = policy(&plan);
    let (v1, old) = store
        .configure_local_preview(&plan, &bindings, None, &policy)
        .unwrap();
    let mut generic = policy.clone();
    let facts = generic.workers.remove("runner").unwrap();
    generic.workers.insert(old["runner"].clone(), facts);

    // A valid generic CAS with the correct head would retain the old process.
    assert!(matches!(
        peer.activate_placement(Some(v1), &generic),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert_eq!(peer.local_preview_placement_revision().unwrap(), Some(v1));
    assert_eq!(worker_count(&peer), 1);

    let (v2, worker) = store
        .configure_local_preview(&plan, &bindings, Some(v1), &policy)
        .unwrap();
    assert_ne!(worker, old);
    assert_eq!(v2, v1 + 1);
    assert!(matches!(
        peer.activate_placement(Some(v2), &generic),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert_eq!(peer.local_preview_placement_revision().unwrap(), Some(v2));
    assert!(matches!(
        peer.claim(&a.id, &old["runner"], 60_000),
        Err(CommandError::PlacementDenied(
            PlacementDenial::WorkerNotAccepted
        ))
    ));
    assert!(
        peer.claim(&a.id, &worker["runner"], 60_000)
            .unwrap()
            .is_some()
    );
}

#[test]
fn configured_preview_rejects_missing_or_mismatched_binding_for_retry() {
    let scratch = Scratch::new("preview-configure-retry-binding");
    let mut store =
        SqliteTaskStore::initialize(&scratch.path().join("tasks.db"), NAMESPACE).unwrap();
    let a = task("a");
    let plan = [PreviewSubmission {
        retry: Some(RetryPolicy::fixed(1)),
        ..submission(&a)
    }];
    let (bindings, policy) = policy(&plan);
    let (_, worker) = store
        .configure_local_preview(&plan, &bindings, None, &policy)
        .unwrap();
    let admission = store
        .claim(&a.id, &worker["runner"], 60_000)
        .unwrap()
        .unwrap();
    let wrong = TaskPlacement {
        runtime: None,
        task: "other".into(),
        ..bindings["a"].clone()
    };
    for placement in [None, Some(wrong.encode_for_submit().unwrap())] {
        let missing = placement.is_none();
        store
            .conn
            .execute("UPDATE invocation SET placement = ?1", [placement])
            .unwrap();
        assert!(matches!(
            store.local_preview_snapshot(),
            Err(CommandError::Format)
        ));
        assert!(matches!(
            (missing, store.record_preview_retry(&admission.fence)),
            (true, Err(CommandError::Rejected(Rejection::Conflict)))
                | (false, Err(CommandError::Format))
        ));
    }
    store
        .conn
        .execute(
            "UPDATE invocation SET placement = ?1",
            [bindings["a"].encode_for_submit().unwrap()],
        )
        .unwrap();
    assert!(matches!(state(&store, "a"), TaskState::InFlight));
    assert!(store.record_preview_retry(&admission.fence).unwrap());
}

#[test]
fn generic_native_placement_is_not_an_installed_preview() {
    let scratch = Scratch::new("preview-configure-generic");
    let mut store =
        SqliteTaskStore::initialize(&scratch.path().join("tasks.db"), NAMESPACE).unwrap();
    let a = task("a");
    let plan = [submission(&a)];
    let (bindings, policy) = policy(&plan);
    store.submit_placed(&a, &bindings["a"]).unwrap();
    let incarnation = store.register_worker("runner").unwrap();
    let mut native = policy.clone();
    let facts = native.workers.remove("runner").unwrap();
    native.workers.insert(incarnation.clone(), facts);
    let revision = store.activate_placement(None, &native).unwrap();
    let revision = store.activate_placement(Some(revision), &native).unwrap();
    assert!(
        store
            .configure_local_preview(&plan, &bindings, Some(revision), &policy)
            .is_err()
    );
    assert!(store.local_preview_snapshot().is_err());
    assert!(store.local_preview_has_work().is_err());
    assert!(store.cancel_local_preview_task("a").is_err());
    let admitted = store.claim(&a.id, &incarnation, 60_000).unwrap().unwrap();
    assert!(store.record_preview_retry(&admitted.fence).is_err());
}

#[test]
fn extended_retry_cannot_install_or_add_placement() {
    let scratch = Scratch::new("extended-retry-placement");
    let mut store =
        SqliteTaskStore::initialize(&scratch.path().join("tasks.db"), NAMESPACE).unwrap();
    let a = task("a");
    let plan = [PreviewSubmission {
        retry: Some(RetryPolicy {
            max_retries: 2,
            ..RetryPolicy::fixed(1)
        }),
        ..submission(&a)
    }];
    let (bindings, profile) = policy(&plan);
    assert!(matches!(
        store.configure_local_preview(&plan, &bindings, None, &profile),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    store.submit_local_preview_plan(&plan).unwrap();
    assert!(matches!(
        store.activate_placement(None, &profile),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    store.verify_local_preview_plan(&plan).unwrap();
}

fn measured(python: &str) -> RuntimeObservation {
    RuntimeObservation {
        implementation: "CPython".into(),
        python: python.into(),
        system: "Linux".into(),
        machine: "x86_64".into(),
        sdk: "0.1.0.dev0+gtest".into(),
    }
}

/// A launcher-measured runtime is retained with each fresh incarnation in the
/// registration transaction; a pinned task is refused at claim, before any
/// admission, by a worker whose retained runtime does not meet its pins, and
/// both query directions explain the mismatch from the same snapshot.
#[test]
fn configured_preview_retains_measured_runtimes_and_refuses_runtime_mismatch() {
    let scratch = Scratch::new("preview-runtime-pins");
    let path = scratch.path().join("tasks.db");
    let mut control = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let mut worker = SqliteTaskStore::open(&path).unwrap();
    let (a, b) = (task("a"), task("b"));
    let plan = [submission(&a), submission(&b)];
    let (mut bindings, mut policy) = policy(&plan);
    let required = RuntimeRequirement {
        python: Some("3.14".into()),
        ..RuntimeRequirement::default()
    };
    bindings.get_mut("b").unwrap().runtime = Some(required.clone());
    let facts = policy.workers.remove("runner").unwrap();
    for slot in ["py313", "py314"] {
        policy.workers.insert(
            slot.into(),
            WorkerFacts {
                slot: slot.into(),
                ..facts.clone()
            },
        );
    }

    // A malformed measurement registers nothing.
    let mut invalid = policy.clone();
    invalid
        .registration_runtimes
        .insert("py313".into(), measured("/opt/python"));
    assert!(matches!(
        control.configure_local_preview(&plan, &bindings, None, &invalid),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    assert_eq!(worker_count(&control), 0);

    policy.registration_runtimes = BTreeMap::from([
        ("py313".into(), measured("3.13.15")),
        ("py314".into(), measured("3.14.7")),
    ]);
    let (revision, workers) = control
        .configure_local_preview(&plan, &bindings, None, &policy)
        .unwrap();
    let (old, new) = (&workers["py313"], &workers["py314"]);
    // The accepted policy bytes carry no registration measurement.
    let retained: Vec<u8> = control
        .conn
        .query_row(
            "SELECT snapshot FROM placement_policy WHERE revision = ?1",
            [revision],
            |r| r.get(0),
        )
        .unwrap();
    assert!(!String::from_utf8(retained).unwrap().contains("3.13.15"));

    let mismatch = vec![Ineligible::Runtime(RuntimeMismatch::Interpreter {
        required: "3.14".into(),
        observed: "3.13.15".into(),
    })];
    assert!(matches!(
        worker.claim(&b.id, old, 60_000),
        Err(CommandError::PlacementDenied(PlacementDenial::Incompatible(reasons)))
            if reasons == mismatch
    ));
    assert!(matches!(state(&control, "b"), TaskState::Queued));
    let attempts: i64 = control
        .conn
        .query_row("SELECT count(*) FROM attempt", [], |r| r.get(0))
        .unwrap();
    assert_eq!(attempts, 0);

    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    let explain = |id: &InvocationId, incarnation: &str| {
        reader
            .explain_retained_placement(id, incarnation)
            .unwrap()
            .unwrap()
    };
    let denied = explain(&b.id, old);
    // Declarations and runtime are reported separately.
    assert_eq!(denied.policy, RetainedPlacementStatus::Compatible);
    assert_eq!(
        denied.runtime,
        RuntimeCompatibility::Mismatch(
            required.clone(),
            vec![RuntimeMismatch::Interpreter {
                required: "3.14".into(),
                observed: "3.13.15".into(),
            }]
        )
    );
    assert_eq!(denied.observed_runtime, Some(measured("3.13.15")));
    assert_eq!(
        explain(&b.id, new).runtime,
        RuntimeCompatibility::Match(required.clone())
    );
    let unpinned = explain(&a.id, old);
    assert_eq!(unpinned.runtime, RuntimeCompatibility::NotRequired);
    assert_eq!(unpinned.observed_runtime, Some(measured("3.13.15")));

    let discovered = reader.discover_local_preview_placements(None).unwrap();
    let rows = |task: &str| {
        discovered
            .iter()
            .find(|report| report.invocation.task == task)
            .unwrap()
            .compatibility
            .registered_workers
            .iter()
            .map(|row| (row.worker_incarnation.clone(), row))
            .collect::<BTreeMap<_, _>>()
    };
    let b_rows = rows("b");
    assert_eq!(
        b_rows[old].reasons,
        [CompatibilityReason::InterpreterMismatch {
            required: "3.14".into(),
            observed: "3.13.15".into(),
        }]
    );
    assert_eq!(b_rows[old].runtime, Some(measured("3.13.15")));
    assert!(b_rows[new].compatible);
    assert!(rows("a").values().all(|row| row.compatible));

    let admitted = worker.claim(&b.id, new, 60_000).unwrap().unwrap();
    assert_eq!(admitted.fence.epoch, 1);
    assert!(worker.claim(&a.id, old, 60_000).unwrap().is_some());
}

/// Without any accepted policy a bound runtime requirement still holds: an
/// unmeasured registration is refused as unobserved, never silently admitted.
#[test]
fn unconfigured_runtime_requirement_refuses_an_unmeasured_registration() {
    let scratch = Scratch::new("unconfigured-runtime-pin");
    let path = scratch.path().join("tasks.db");
    let mut store = SqliteTaskStore::initialize(&path, "deployment").unwrap();
    let invocation = Invocation {
        id: InvocationId {
            run: "run".into(),
            revision: "rev".into(),
            task: "load".into(),
        },
        ..task("load")
    };
    store
        .submit_placed(
            &invocation,
            &TaskPlacement {
                runtime: Some(RuntimeRequirement {
                    implementation: Some("CPython".into()),
                    ..RuntimeRequirement::default()
                }),
                task: "load".into(),
                capabilities: BTreeSet::new(),
            },
        )
        .unwrap();
    let unmeasured = store.register_worker("loader").unwrap();
    assert!(matches!(
        store.claim(&invocation.id, &unmeasured, 60_000),
        Err(CommandError::PlacementDenied(PlacementDenial::Incompatible(reasons)))
            if reasons == [Ineligible::Runtime(RuntimeMismatch::Unobserved)]
    ));
    let report = store
        .explain_retained_placement(&invocation.id, &unmeasured)
        .unwrap()
        .unwrap();
    assert_eq!(report.policy, RetainedPlacementStatus::Unconfigured);
    assert!(matches!(
        report.runtime,
        RuntimeCompatibility::Mismatch(_, ref reasons) if reasons == &[RuntimeMismatch::Unobserved]
    ));
    assert_eq!(report.observed_runtime, None);
}
