use super::*;
use crate::test_scratch::Scratch;
use flow_model::{
    identity::blob_digest,
    native_task::{Completion, OutcomeStatus, Recovery},
    protected_admission::StableKey,
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};

/// A lease that must outlive the work under test. Leases are database-clock
/// bounds; a lease meant to be lost is expired explicitly with
/// [`expire_lease`], never by sleeping past a short lease on a loaded host.
const LIVE_LEASE_MS: u32 = flow_model::native_task::MAX_LEASE_MS;

fn invocation(revision: &str, task: &str) -> Invocation {
    let revision = blob_digest(revision.as_bytes());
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

fn scope(asset: &str, partition: Option<&str>) -> WriteSet {
    WriteSet::new(
        StableKey::new(NAMESPACE).unwrap(),
        &[WriteScope::Asset {
            asset: StableKey::new(asset).unwrap(),
            partition: partition.map(|p| StableKey::new(p).unwrap()),
        }],
    )
    .unwrap()
}

fn success(store: &mut SqliteTaskStore, fence: &Fence) {
    let bundle = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Null),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    store
        .complete_bundle(
            &Completion {
                fence: fence.clone(),
                commit: format!("local:{}", fence.attempt),
                status: OutcomeStatus::Succeeded,
                outcome: bundle.outcome_digest(),
            },
            &bundle,
        )
        .unwrap();
}

/// Lose a live lease deterministically: move its database-clock deadline into
/// the past instead of sleeping past a short lease under load.
fn expire_lease(store: &SqliteTaskStore, fence: &Fence) {
    assert_eq!(
        store
            .conn
            .execute(
                "UPDATE attempt SET deadline = 0 WHERE id = ?1",
                [&fence.attempt]
            )
            .unwrap(),
        1
    );
}

fn state(store: &SqliteTaskStore, name: &str) -> String {
    let row = store
        .local_preview_snapshot()
        .unwrap()
        .into_iter()
        .find(|row| row.name == name)
        .unwrap();
    match row.state {
        TaskState::Queued => "queued",
        TaskState::Held => "held",
        TaskState::InFlight => "in_flight",
        TaskState::Succeeded { .. } => "succeeded",
        TaskState::Failed { .. } => "failed",
        TaskState::RetryWaiting { .. } => "retry_waiting",
        _ => "other",
    }
    .into()
}

#[test]
fn lost_once_scope_is_held_and_never_dispatched_again_while_independent_scopes_run() {
    let scratch = Scratch::new("preview-once-loss");
    let path = scratch.path().join("run.db");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let seed = invocation("once graph", "seed");
    let held = invocation("once graph", "protected");
    let other = invocation("once graph", "other_day");
    let child = invocation("once graph", "downstream");
    let seed_key = [seed.id.task.clone()];
    let held_key = [held.id.task.clone()];
    let plan = [
        PreviewSubmission {
            invocation: &seed,
            predecessors: &[],
            retry: None,
        },
        PreviewSubmission {
            invocation: &held,
            predecessors: &seed_key,
            retry: None,
        },
        PreviewSubmission {
            invocation: &child,
            predecessors: &held_key,
            retry: None,
        },
        PreviewSubmission {
            invocation: &other,
            predecessors: &[],
            retry: None,
        },
    ];
    let once: PreviewOnceScopes = [
        (
            "protected".to_owned(),
            scope("warehouse:orders", Some("day-1")),
        ),
        (
            "other_day".to_owned(),
            scope("warehouse:orders", Some("day-2")),
        ),
    ]
    .into();
    // Overlapping declarations in one plan can never both be admitted.
    let overlapping: PreviewOnceScopes = [
        ("protected".to_owned(), scope("warehouse:orders", None)),
        (
            "other_day".to_owned(),
            scope("warehouse:orders", Some("day-2")),
        ),
    ]
    .into();
    assert!(
        store
            .submit_local_preview_once_plan(&plan, None, None, &overlapping)
            .is_err()
    );
    // A once task cannot carry a native RetryPolicy.
    let retried = [
        plan[0],
        PreviewSubmission {
            retry: Some(flow_model::ordinary_retry::RetryPolicy::fixed(250)),
            ..plan[1]
        },
        plan[2],
        plan[3],
    ];
    assert!(
        store
            .submit_local_preview_once_plan(&retried, None, None, &once)
            .is_err()
    );
    store
        .submit_local_preview_once_plan(&plan, None, None, &once)
        .unwrap();
    store
        .verify_local_preview_once_plan(&plan, None, &once)
        .unwrap();
    // Removing or editing the declaration is a resume mismatch.
    assert!(store.verify_local_preview_plan(&plan).is_err());
    let edited: PreviewOnceScopes = [
        (
            "protected".to_owned(),
            scope("warehouse:orders", Some("day-9")),
        ),
        (
            "other_day".to_owned(),
            scope("warehouse:orders", Some("day-2")),
        ),
    ]
    .into();
    assert!(
        store
            .verify_local_preview_once_plan(&plan, None, &edited)
            .is_err()
    );

    let worker = store.register_worker("worker").unwrap();
    let ready = store.ready(None, READY_PAGE).unwrap().ready;
    assert!(ready.contains(&seed.id) && ready.contains(&other.id) && !ready.contains(&held.id));
    let first = store
        .claim(&seed.id, &worker, LIVE_LEASE_MS)
        .unwrap()
        .unwrap();
    success(&mut store, &first.fence);
    let admitted = store
        .claim(&held.id, &worker, LIVE_LEASE_MS)
        .unwrap()
        .unwrap();
    assert_eq!(admitted.fence.epoch, 1);
    // Lose the lease after admission; the hold outlives it.
    expire_lease(&store, &admitted.fence);
    assert_eq!(store.recover_expired(&held.id).unwrap(), Recovery::Held);
    assert_eq!(state(&store, "protected"), "held");
    assert!(
        !store
            .ready(None, READY_PAGE)
            .unwrap()
            .ready
            .contains(&held.id)
    );
    assert!(store.claim(&held.id, &worker, 50).unwrap().is_none());
    assert!(!matches!(
        store.record_preview_retry(&admitted.fence),
        Ok(true)
    ));
    let hold = store.inspect_hold(&held.id).unwrap().unwrap();
    assert_eq!(hold.summary.attempt, admitted.fence.attempt);
    assert_eq!(hold.writes, once["protected"]);
    // The independent partition still runs once, then keeps its admission.
    let independent = store
        .claim(&other.id, &worker, LIVE_LEASE_MS)
        .unwrap()
        .unwrap();
    success(&mut store, &independent.fence);
    assert_eq!(state(&store, "other_day"), "succeeded");
    assert_eq!(state(&store, "downstream"), "queued");
    assert!(store.claim(&child.id, &worker, 1_000).unwrap().is_none());

    // A rerun cannot execute either once task again, including by expansion;
    // the unrelated predecessor still can.
    for (selected, down, up) in [
        (vec!["other_day".to_owned()], false, false),
        (vec!["protected".to_owned()], false, false),
        (vec!["seed".to_owned()], true, false),
        (vec!["downstream".to_owned()], false, true),
    ] {
        assert!(
            store
                .prepare_local_preview_once_selection(&plan, &selected, down, up, &once)
                .is_err(),
            "{selected:?}"
        );
    }
    assert!(matches!(
        store.prepare_local_preview_once_selection(&plan, &["other_day".into()], false, false, &once),
        Err(PreviewRerunError::OnceOnly(task)) if task == "other_day"
    ));
    let link = store
        .prepare_local_preview_once_selection(&plan, &["seed".into()], false, false, &once)
        .unwrap();
    assert_eq!(link.tasks.len(), 1);
    // Without the declaration, the source is a mismatch rather than a bypass.
    assert!(
        store
            .prepare_local_preview_selection(&plan, &["seed".into()], false, false, None)
            .is_err()
    );

    // Reopening preserves the hold, guards and refusal.
    drop(store);
    let mut store = SqliteTaskStore::open(&path).unwrap();
    let worker = store.register_worker("fresh").unwrap();
    assert_eq!(state(&store, "protected"), "held");
    assert!(store.claim(&held.id, &worker, 50).unwrap().is_none());
    assert!(store.claim(&other.id, &worker, 50).unwrap().is_none());
}

#[test]
fn classified_failure_of_a_once_scope_is_terminal_and_keeps_the_scope_reserved() {
    let scratch = Scratch::new("preview-once-failure");
    let path = scratch.path().join("run.db");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let task = invocation("failure graph", "flaky");
    let plan = [PreviewSubmission {
        invocation: &task,
        predecessors: &[],
        retry: None,
    }];
    let once: PreviewOnceScopes = [("flaky".to_owned(), scope("warehouse:orders", None))].into();
    store
        .submit_local_preview_once_plan(&plan, None, None, &once)
        .unwrap();
    let worker = store.register_worker("worker").unwrap();
    let admitted = store
        .claim(&task.id, &worker, LIVE_LEASE_MS)
        .unwrap()
        .unwrap();
    // A classified retry request is refused for the once scope.
    assert!(!store.record_preview_retry(&admitted.fence).unwrap());
    store
        .complete(&Completion {
            fence: admitted.fence.clone(),
            commit: format!("local:{}", admitted.fence.attempt),
            status: OutcomeStatus::Failed,
            outcome: failed_outcome(),
        })
        .unwrap();
    assert_eq!(state(&store, "flaky"), "failed");
    assert!(store.claim(&task.id, &worker, 1_000).unwrap().is_none());
    let hold = store.inspect_hold(&task.id).unwrap().unwrap();
    assert!(matches!(
        hold.summary.reason,
        flow_model::native_hold::HoldReason::AcceptedFailure { .. }
    ));
}

mod resolution {
    use super::*;
    use crate::native_task::preview_once::{OnceReconcileRequest, REPEAT_RUN, replacement_id};
    use flow_model::{
        native_repeat::RepeatRisk,
        once_recovery::{OnceRecoveryAction, OnceRecoveryRequest},
    };

    fn key(value: &str) -> StableKey {
        StableKey::new(value).unwrap()
    }

    struct Graph {
        _scratch: Scratch,
        path: std::path::PathBuf,
        store: SqliteTaskStore,
        worker: String,
        seed: Invocation,
        held: Invocation,
        child: Invocation,
    }

    /// seed -> protected (once, lost after admission) -> downstream.
    fn held_graph(name: &str) -> Graph {
        let scratch = Scratch::new(name);
        let path = scratch.path().join("run.db");
        let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
        let seed = invocation("resolution graph", "seed");
        let held = invocation("resolution graph", "protected");
        let child = invocation("resolution graph", "downstream");
        let seed_key = [seed.id.task.clone()];
        let held_key = [held.id.task.clone()];
        let plan = [
            PreviewSubmission {
                invocation: &seed,
                predecessors: &[],
                retry: None,
            },
            PreviewSubmission {
                invocation: &held,
                predecessors: &seed_key,
                retry: None,
            },
            PreviewSubmission {
                invocation: &child,
                predecessors: &held_key,
                retry: None,
            },
        ];
        let once: PreviewOnceScopes = [(
            "protected".to_owned(),
            scope("warehouse:orders", Some("day-1")),
        )]
        .into();
        store
            .submit_local_preview_once_plan(&plan, None, None, &once)
            .unwrap();
        let worker = store.register_worker("worker").unwrap();
        let first = store
            .claim(&seed.id, &worker, LIVE_LEASE_MS)
            .unwrap()
            .unwrap();
        success(&mut store, &first.fence);
        let admitted = store
            .claim(&held.id, &worker, LIVE_LEASE_MS)
            .unwrap()
            .unwrap();
        expire_lease(&store, &admitted.fence);
        assert_eq!(store.recover_expired(&held.id).unwrap(), Recovery::Held);
        Graph {
            _scratch: scratch,
            path,
            store,
            worker,
            seed,
            held,
            child,
        }
    }

    /// The retained plan still matches its source, as `rflow resume` checks.
    fn verify(graph: &Graph) {
        let seed_key = [graph.seed.id.task.clone()];
        let held_key = [graph.held.id.task.clone()];
        let plan = [
            PreviewSubmission {
                invocation: &graph.seed,
                predecessors: &[],
                retry: None,
            },
            PreviewSubmission {
                invocation: &graph.held,
                predecessors: &seed_key,
                retry: None,
            },
            PreviewSubmission {
                invocation: &graph.child,
                predecessors: &held_key,
                retry: None,
            },
        ];
        let once: PreviewOnceScopes = [(
            "protected".to_owned(),
            scope("warehouse:orders", Some("day-1")),
        )]
        .into();
        graph
            .store
            .verify_local_preview_once_plan(&plan, None, &once)
            .unwrap();
    }

    fn reconcile(graph: &Graph, id: &InvocationId, value: ReturnValue) -> OnceReconcileRequest {
        let hold = graph.store.inspect_hold(id).unwrap().unwrap();
        OnceReconcileRequest {
            authority: graph.store.deployment().clone(),
            invocation: id.clone(),
            attempt: hold.summary.attempt,
            hold_generation: hold.summary.generation,
            value,
            actor: key("operator"),
            reason: key("destination-confirmed"),
        }
    }

    fn returned(store: &SqliteTaskStore, commit: &str) -> ReturnValue {
        match store.lookup_bundle(commit).unwrap().unwrap().proposal() {
            ProposedOutcome::Succeeded {
                returned: Some(value),
                ..
            } => value.clone(),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn reconciled_completion_feeds_downstream_without_another_execution() {
        let mut graph = held_graph("once-reconcile");
        let held = graph.held.id.clone();
        let request = reconcile(&graph, &held, ReturnValue::Integer(42));
        // Wrong attempt, generation, authority, value kind and a failed
        // reconcile write all leave the hold unchanged.
        let hold = graph.store.inspect_hold(&held).unwrap();
        for wrong in [
            OnceReconcileRequest {
                attempt: "other".into(),
                ..request.clone()
            },
            OnceReconcileRequest {
                hold_generation: request.hold_generation + 7,
                ..request.clone()
            },
            OnceReconcileRequest {
                authority: Deployment {
                    incarnation: "stale".into(),
                    ..request.authority.clone()
                },
                ..request.clone()
            },
            OnceReconcileRequest {
                invocation: graph.child.id.clone(),
                ..request.clone()
            },
            OnceReconcileRequest {
                invocation: graph.seed.id.clone(),
                ..request.clone()
            },
        ] {
            assert!(matches!(
                graph.store.reconcile_preview_once(&wrong),
                Err(CommandError::Rejected(_))
            ));
        }
        graph
            .store
            .conn
            .execute_batch(
                "CREATE TEMP TRIGGER fail_reconcile AFTER INSERT ON once_reconciliation
             BEGIN SELECT RAISE(ABORT, 'fixture'); END;",
            )
            .unwrap();
        assert!(graph.store.reconcile_preview_once(&request).is_err());
        graph
            .store
            .conn
            .execute_batch("DROP TRIGGER fail_reconcile")
            .unwrap();
        assert_eq!(graph.store.inspect_hold(&held).unwrap(), hold);
        assert_eq!(state(&graph.store, "protected"), "held");

        let record = graph.store.reconcile_preview_once(&request).unwrap();
        assert_eq!(record.value, ReturnValue::Integer(42));
        assert_eq!(record.original, hold.clone().unwrap());
        assert!(
            record.replacement.is_none() && record.resolution_generation > request.hold_generation
        );
        assert_eq!(
            graph.store.reconcile_preview_once(&request).unwrap(),
            record
        );
        for changed in [
            OnceReconcileRequest {
                value: ReturnValue::Integer(41),
                ..request.clone()
            },
            OnceReconcileRequest {
                reason: key("other"),
                ..request.clone()
            },
        ] {
            assert!(matches!(
                graph.store.reconcile_preview_once(&changed),
                Err(CommandError::Rejected(Rejection::Conflict))
            ));
        }
        assert_eq!(graph.store.inspect_hold(&held).unwrap(), None);
        assert_eq!(state(&graph.store, "protected"), "succeeded");
        assert_eq!(
            returned(&graph.store, &record.receipt.completion.commit),
            ReturnValue::Integer(42)
        );
        // The once admission is retained: the original is never claimable,
        // and no repeat decision can be recorded for a resolved hold.
        assert!(
            graph
                .store
                .claim(&held, &graph.worker, 1_000)
                .unwrap()
                .is_none()
        );
        verify(&graph);
        // Downstream reads the reconciled result through ordinary readiness.
        let ready = graph.store.ready(None, READY_PAGE).unwrap().ready;
        assert_eq!(ready, vec![graph.child.id.clone()]);
        let child = graph
            .store
            .claim(&graph.child.id, &graph.worker, LIVE_LEASE_MS)
            .unwrap()
            .unwrap();
        assert_eq!(
            child.predecessors[0].commit,
            record.receipt.completion.commit
        );
        success(&mut graph.store, &child.fence);
        assert_eq!(
            graph.store.lookup_once_reconciliation(&held).unwrap(),
            Some(record.clone())
        );

        // History survives inactive restore; tampering refuses it.
        graph.store.deactivate().unwrap();
        let good = graph.path.with_file_name("restored.db");
        SqliteTaskStore::restore_inactive(&graph.path, &good).unwrap();
        graph
            .store
            .conn
            .execute("UPDATE once_reconciliation SET actor = 'mallory'", [])
            .unwrap();
        let bad = graph.path.with_file_name("tampered.db");
        assert!(matches!(
            SqliteTaskStore::restore_inactive(&graph.path, &bad),
            Err(CommandError::Format)
        ));
    }

    fn repeat(graph: &Graph) -> OnceRecoveryRequest {
        OnceRecoveryRequest {
            authority: graph.store.deployment().clone(),
            original: graph.store.inspect_hold(&graph.held.id).unwrap().unwrap(),
            replacement: replacement_id(&graph.held.id),
            actor: key("operator"),
            reason: key("retry-accepted"),
            action: OnceRecoveryAction::DeliberateRepeat {
                risk: RepeatRisk::AcceptPossibleOverlapAndDuplicateEffects,
            },
        }
    }

    #[test]
    fn deliberate_repeat_runs_one_fenced_replacement_whose_result_the_original_adopts() {
        let mut graph = held_graph("once-repeat");
        let held = graph.held.id.clone();
        let mut request = repeat(&graph);
        // Any other replacement identity is refused on the ordinary route.
        for other in [
            InvocationId {
                task: "downstream".into(),
                ..replacement_id(&held)
            },
            graph.child.id.clone(),
        ] {
            request.replacement = other;
            assert!(graph.store.record_once_recovery(&request).is_err());
        }
        request.replacement = replacement_id(&held);
        assert!(graph.store.record_once_recovery(&request).unwrap());
        assert!(!graph.store.record_once_recovery(&request).unwrap());
        verify(&graph);
        // Recording grants nothing: the hold stays, nothing is ready, and a
        // reconciliation cannot race the recorded decision.
        assert!(graph.store.inspect_hold(&held).unwrap().is_some());
        assert!(
            graph
                .store
                .ready(None, READY_PAGE)
                .unwrap()
                .ready
                .is_empty()
        );
        assert!(matches!(
            graph
                .store
                .reconcile_preview_once(&reconcile(&graph, &held, ReturnValue::Null)),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        assert_eq!(state(&graph.store, "protected"), "held");
        assert_eq!(
            graph.store.pending_preview_once_repeats().unwrap(),
            vec![request.clone()]
        );
        let inputs = graph.store.preview_once_replacement_inputs(&held).unwrap();
        assert_eq!(inputs.len(), 1);
        assert_eq!(inputs[0].task, "seed");

        let fence = graph
            .store
            .reserve_once_recovery(&request, &graph.worker, 1_000)
            .unwrap()
            .unwrap();
        assert_eq!(fence.invocation.run, REPEAT_RUN);
        assert!(
            graph
                .store
                .pending_preview_once_repeats()
                .unwrap()
                .is_empty()
        );
        // The decision is spent: a second reservation is refused.
        assert!(
            graph
                .store
                .reserve_once_recovery(&request, &graph.worker, 1_000)
                .unwrap()
                .is_none()
        );
        assert!(graph.store.authorize_gated_dispatch(&fence).unwrap());
        let bundle = ResultBundle::new(
            NAMESPACE,
            ProposedOutcome::Succeeded {
                returned: Some(ReturnValue::Integer(7)),
                outputs: vec![],
                checks: vec![],
            },
        )
        .unwrap();
        let completion = Completion {
            fence: fence.clone(),
            commit: format!("local:{}", fence.attempt),
            status: OutcomeStatus::Succeeded,
            outcome: bundle.outcome_digest(),
        };
        graph.store.complete_bundle(&completion, &bundle).unwrap();
        graph.store.complete_bundle(&completion, &bundle).unwrap();
        let record = graph
            .store
            .lookup_once_reconciliation(&held)
            .unwrap()
            .unwrap();
        assert_eq!(record.value, ReturnValue::Integer(7));
        assert_eq!(record.replacement.as_ref().unwrap().completion, completion);
        assert_eq!(record.actor, key("operator"));
        assert_eq!(state(&graph.store, "protected"), "succeeded");
        // Once-recovery history remains readable after adoption.
        assert_eq!(
            graph.store.lookup_once_recovery(&held).unwrap(),
            Some(request.clone())
        );
        let child = graph
            .store
            .claim(&graph.child.id, &graph.worker, LIVE_LEASE_MS)
            .unwrap()
            .unwrap();
        assert_eq!(
            child.predecessors[0].commit,
            record.receipt.completion.commit
        );
        assert_eq!(
            returned(&graph.store, &child.predecessors[0].commit),
            ReturnValue::Integer(7)
        );
        assert!(
            graph
                .store
                .claim(&held, &graph.worker, 1_000)
                .unwrap()
                .is_none()
        );
        graph.store.deactivate().unwrap();
        let good = graph.path.with_file_name("restored.db");
        SqliteTaskStore::restore_inactive(&graph.path, &good).unwrap();
    }

    #[test]
    fn a_lost_replacement_is_held_and_its_reconciliation_resolves_the_original() {
        let mut graph = held_graph("once-repeat-lost");
        let held = graph.held.id.clone();
        let request = repeat(&graph);
        graph.store.record_once_recovery(&request).unwrap();
        let fence = graph
            .store
            .reserve_once_recovery(&request, &graph.worker, LIVE_LEASE_MS)
            .unwrap()
            .unwrap();
        assert!(graph.store.authorize_gated_dispatch(&fence).unwrap());
        expire_lease(&graph.store, &fence);
        let replacement = replacement_id(&held);
        assert_eq!(
            graph.store.recover_expired(&replacement).unwrap(),
            Recovery::Held
        );
        // No further repeat of the replacement's hold, and the original stays held.
        let mut again = repeat_of(&graph, &replacement);
        assert!(graph.store.record_once_recovery(&again).is_err());
        again.replacement = InvocationId {
            revision: "x".repeat(8),
            ..replacement.clone()
        };
        assert!(graph.store.record_once_recovery(&again).is_err());
        assert_eq!(state(&graph.store, "protected"), "held");
        let record = graph
            .store
            .reconcile_preview_once(&reconcile(&graph, &replacement, ReturnValue::Bool(true)))
            .unwrap();
        assert_eq!(record.original.summary.invocation, replacement);
        let adopted = graph
            .store
            .lookup_once_reconciliation(&held)
            .unwrap()
            .unwrap();
        assert_eq!(adopted.value, ReturnValue::Bool(true));
        assert_eq!(adopted.replacement.unwrap(), record.receipt);
        assert_eq!(state(&graph.store, "protected"), "succeeded");
        assert!(graph.store.list_holds(None, 16).unwrap().holds.is_empty());
        graph.store.deactivate().unwrap();
        SqliteTaskStore::restore_inactive(&graph.path, &graph.path.with_file_name("r.db")).unwrap();
    }

    fn repeat_of(graph: &Graph, id: &InvocationId) -> OnceRecoveryRequest {
        OnceRecoveryRequest {
            original: graph.store.inspect_hold(id).unwrap().unwrap(),
            replacement: InvocationId {
                run: "elsewhere".into(),
                ..id.clone()
            },
            ..repeat_template(graph)
        }
    }

    fn repeat_template(graph: &Graph) -> OnceRecoveryRequest {
        OnceRecoveryRequest {
            authority: graph.store.deployment().clone(),
            original: graph
                .store
                .inspect_hold(&replacement_id(&graph.held.id))
                .unwrap()
                .unwrap(),
            replacement: graph.child.id.clone(),
            actor: key("operator"),
            reason: key("again"),
            action: OnceRecoveryAction::DeliberateRepeat {
                risk: RepeatRisk::AcceptPossibleOverlapAndDuplicateEffects,
            },
        }
    }

    #[test]
    fn failed_once_scope_cannot_be_reconciled_or_repeated_on_the_ordinary_route() {
        let scratch = Scratch::new("once-failed-resolution");
        let path = scratch.path().join("run.db");
        let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
        let task = invocation("failed resolution", "flaky");
        let plan = [PreviewSubmission {
            invocation: &task,
            predecessors: &[],
            retry: None,
        }];
        let once: PreviewOnceScopes =
            [("flaky".to_owned(), scope("warehouse:orders", None))].into();
        store
            .submit_local_preview_once_plan(&plan, None, None, &once)
            .unwrap();
        let worker = store.register_worker("worker").unwrap();
        let admitted = store
            .claim(&task.id, &worker, LIVE_LEASE_MS)
            .unwrap()
            .unwrap();
        store
            .complete(&Completion {
                fence: admitted.fence.clone(),
                commit: format!("local:{}", admitted.fence.attempt),
                status: OutcomeStatus::Failed,
                outcome: failed_outcome(),
            })
            .unwrap();
        let hold = store.inspect_hold(&task.id).unwrap().unwrap();
        let request = OnceReconcileRequest {
            authority: store.deployment().clone(),
            invocation: task.id.clone(),
            attempt: hold.summary.attempt.clone(),
            hold_generation: hold.summary.generation,
            value: ReturnValue::Null,
            actor: key("operator"),
            reason: key("reviewed"),
        };
        assert!(matches!(
            store.reconcile_preview_once(&request),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        let repeat = OnceRecoveryRequest {
            authority: store.deployment().clone(),
            original: hold.clone(),
            replacement: replacement_id(&task.id),
            actor: key("operator"),
            reason: key("reviewed"),
            action: OnceRecoveryAction::DeliberateRepeat {
                risk: RepeatRisk::AcceptPossibleOverlapAndDuplicateEffects,
            },
        };
        assert!(store.record_once_recovery(&repeat).is_err());
        assert_eq!(store.inspect_hold(&task.id).unwrap(), Some(hold));
        assert_eq!(state(&store, "flaky"), "failed");
    }

    #[test]
    fn run_wide_cancellation_and_a_deliberate_repeat_exclude_each_other() {
        // Cancelled first: no repeat can be recorded or submitted.
        let mut graph = held_graph("once-repeat-cancelled");
        graph.store.cancel_local_preview_run().unwrap();
        let request = repeat(&graph);
        assert!(matches!(
            graph.store.record_once_recovery(&request),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        assert!(
            graph
                .store
                .pending_preview_once_repeats()
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            graph
                .store
                .preview_once_replacement_inputs(&graph.held.id)
                .ok()
                .map(|inputs| inputs.len()),
            Some(1),
        );
        let repeats: i64 = graph
            .store
            .conn
            .query_row(
                "SELECT count(*) FROM invocation WHERE run = ?1",
                [REPEAT_RUN],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(repeats, 0);
        // Recorded first: run-wide cancellation is refused rather than
        // leave the submitted replacement runnable outside the intent.
        let mut graph = held_graph("once-repeat-then-cancel");
        let request = repeat(&graph);
        assert!(graph.store.record_once_recovery(&request).unwrap());
        assert!(graph.store.cancel_local_preview_run().is_err());
        assert_eq!(graph.store.local_preview_run_cancellation().unwrap(), None);
        assert_eq!(
            graph.store.pending_preview_once_repeats().unwrap(),
            vec![request]
        );
    }
}
