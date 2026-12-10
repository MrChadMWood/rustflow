use super::*;
use crate::native_task::{
    Fence, NativeSchema,
    trigger::sensor_fixture::selection::{
        EvaluatorSelection, ObservationWindow, SelectedEvaluator, SelectionInput, authority,
    },
};

mod installed_capture;
pub(in crate::native_task::trigger) mod pinned_load;

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(10)
}

fn definition_pin(marker: &str) -> String {
    // The fixture stands in for the trusted installed ordinary plan resolver.
    // This is a content pin, not a digest of the task's display name.
    blob_digest(format!("fixture singleton ordinary evaluate-sensor plan: {marker}").as_bytes())
}

fn identity(run: &str, definition: &str) -> InvocationId {
    InvocationId {
        run: run.into(),
        revision: definition.into(),
        task: "evaluate-sensor".into(),
    }
}

fn claim(store: &mut SqliteTaskStore, worker: &str, invocation: &Invocation) -> Fence {
    store.submit(invocation).unwrap();
    let admission = store
        .claim(&invocation.id, worker, 60_000)
        .unwrap()
        .unwrap();
    assert_eq!(&admission.invocation, invocation);
    admission.fence
}

fn offer(
    cas: &LocalArtifacts,
    fence: &Fence,
    commit: &str,
    requests: &[TriggerRequest],
) -> (Completion, ResultBundle) {
    let requests: Vec<_> = requests
        .iter()
        .map(
            |r| serde_json::json!({"key": r.key, "catalog_cut": r.catalog_cut().unwrap().unwrap()}),
        )
        .collect();
    let bytes = serde_json::to_vec(&serde_json::json!({
        "format": "sensor-evaluation-v1", "next_cursor": [2], "requests": requests
    }))
    .unwrap();
    let reference = cas.install(&bytes[..], 32 * 1024, deadline()).unwrap();
    let bundle = restart_bundle(ReturnValue::Artifact(reference));
    let completion = Completion {
        fence: fence.clone(),
        commit: commit.into(),
        status: bundle.status(),
        outcome: bundle.outcome_digest(),
    };
    (completion, bundle)
}

#[test]
fn checked_selection_accepts_only_original_bounded_evaluator_and_recovers_intents() {
    if NativeSchema::SensorFixture.version().is_err() {
        return;
    }
    let scratch = Scratch::new("sensor-selected");
    let path = scratch.path().join("sensor.sqlite");
    let mut store = SqliteTaskStore::initialize_sensor_fixture(&path, RESTART_WORKSPACE).unwrap();
    let cas = LocalArtifacts::initialize(scratch.path(), RESTART_WORKSPACE).unwrap();
    let worker = store.register_worker("fixture-evaluator").unwrap();
    let deployment = store.deployment().clone();
    let cursor = store.trigger_cursor(RESTART_TRIGGER).unwrap();
    let definition = definition_pin("deployed v1");
    let id = identity("fixture-poll-1", &definition);
    let windows = [
        ObservationWindow {
            start: 0,
            end: 2,
            evidence: &blob_digest(b"pinned observations 0..2"),
        },
        ObservationWindow {
            start: 4,
            end: 5,
            evidence: &blob_digest(b"pinned observations 4..5"),
        },
    ];
    let items = ["item-1", "item-2", "item-3"];
    let allowed = items.map(|key| {
        let cut = restart_cut(key);
        store.publish_catalog_task_cut(&cut).unwrap();
        TriggerRequest::for_catalog_task(key, &cut).unwrap()
    });
    let alternate = CatalogTaskCut {
        inputs: blob_digest(b"substituted item data"),
        ..restart_cut(items[0])
    };
    store.publish_catalog_task_cut(&alternate).unwrap();
    let input = SelectionInput {
        deployment: &deployment,
        trigger: RESTART_TRIGGER,
        occurrence: RESTART_EVALUATION,
        cursor: &cursor,
        evaluator: SelectedEvaluator {
            id: &id,
            definition: &definition,
        },
        feed: "observed-items",
        windows: &windows,
        max_requests: 2,
        allowed: &allowed,
    };
    for invalid in [
        SelectionInput {
            windows: &[windows[1], windows[0]],
            ..input
        },
        SelectionInput {
            max_requests: 4,
            ..input
        },
    ] {
        assert!(matches!(
            EvaluatorSelection::check(invalid),
            Err(CommandError::Rejected(Rejection::Invalid))
        ));
    }
    let selection = EvaluatorSelection::check(input).unwrap();
    let mut reverse_allowed = allowed.clone();
    reverse_allowed.reverse();
    assert_eq!(
        EvaluatorSelection::check(SelectionInput {
            allowed: &reverse_allowed,
            ..input
        })
        .unwrap()
        .invocation(),
        selection.invocation()
    );
    let fence = claim(&mut store, &worker, selection.invocation());
    let override_request = TriggerRequest::for_catalog_task(items[0], &alternate).unwrap();
    let unauthorized_key =
        TriggerRequest::for_catalog_task("other-key", &restart_cut(items[0])).unwrap();
    for (rejected_commit, requests) in [
        ("too-many", &allowed[..]),
        ("wrong-cut", std::slice::from_ref(&override_request)),
        ("wrong-key", std::slice::from_ref(&unauthorized_key)),
    ] {
        let (completion, bundle) = offer(&cas, &fence, rejected_commit, requests);
        assert!(matches!(
            selection.complete(
                &mut store,
                selection.invocation(),
                &completion,
                &bundle,
                &cas,
                deadline()
            ),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        assert_eq!(store.lookup(rejected_commit).unwrap(), None);
    }
    assert_eq!(store.trigger_cursor(RESTART_TRIGGER).unwrap(), cursor);
    assert!(store.pending_outcomes(4).unwrap().is_empty());
    assert!(store.discover_trigger_requests(0, 4).unwrap().is_empty());

    let late_id = identity("fixture-delayed-poll", &definition);
    let late = EvaluatorSelection::check(SelectionInput {
        occurrence: "delayed-poll",
        evaluator: SelectedEvaluator {
            id: &late_id,
            ..input.evaluator
        },
        ..input
    })
    .unwrap();
    let late_fence = claim(&mut store, &worker, late.invocation());
    // The worker's order is preserved, independent of policy's set ordering.
    let original = [allowed[1].clone(), allowed[0].clone()];
    let (completion, bundle) = offer(&cas, &fence, EVALUATOR_COMMIT, &original);
    let mut changed_offer = selection.invocation().clone();
    changed_offer.definition = definition_pin("deployed v2");
    assert!(matches!(
        selection.complete(
            &mut store,
            &changed_offer,
            &completion,
            &bundle,
            &cas,
            deadline()
        ),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert_eq!(store.lookup(EVALUATOR_COMMIT).unwrap(), None);
    selection
        .complete(
            &mut store,
            selection.invocation(),
            &completion,
            &bundle,
            &cas,
            deadline(),
        )
        .unwrap(); // Ignore the ACK and resolve by durable commit after reopen.
    drop(store);

    let mut store = SqliteTaskStore::open_sensor_fixture(&path, false).unwrap();
    let receipt = Receipt { completion };
    assert_eq!(
        store.lookup(EVALUATOR_COMMIT).unwrap(),
        Some(receipt.clone())
    );
    let head = store.trigger_cursor(RESTART_TRIGGER).unwrap();
    assert_eq!(
        head,
        TriggerCursor {
            revision: 1,
            value: vec![2]
        }
    );
    let history = store.discover_trigger_requests(0, 4).unwrap();
    assert_eq!(
        history
            .iter()
            .map(|intent| &intent.request)
            .collect::<Vec<_>>(),
        original.iter().collect::<Vec<_>>()
    );
    let outbox = store.pending_outcomes(4).unwrap();

    let wrong_cursor = TriggerCursor {
        revision: head.revision,
        value: vec![9],
    };
    let wrong_id = identity("fixture-poll-wrong-cursor", &definition);
    let wrong = EvaluatorSelection::check(SelectionInput {
        occurrence: "wrong-full-cursor",
        cursor: &wrong_cursor,
        evaluator: SelectedEvaluator {
            id: &wrong_id,
            ..input.evaluator
        },
        ..input
    })
    .unwrap();
    let wrong_fence = claim(&mut store, &worker, wrong.invocation());
    let changed_id = identity("fixture-poll-replacement", &changed_offer.definition);
    let changed = EvaluatorSelection::check(SelectionInput {
        cursor: &head,
        evaluator: SelectedEvaluator {
            id: &changed_id,
            definition: &changed_offer.definition,
        },
        ..input // Same original occurrence. A definition change cannot reopen it.
    })
    .unwrap();
    let changed_fence = claim(&mut store, &worker, changed.invocation());
    for (candidate, fence, commit, rejection) in [
        (&late, &late_fence, "late-worker", Rejection::Stale),
        (&wrong, &wrong_fence, "wrong-cursor", Rejection::Stale),
        (
            &changed,
            &changed_fence,
            "changed-evaluator",
            Rejection::Conflict,
        ),
    ] {
        // Otherwise admissible, previously unrequested key and published cut.
        let (completion, bundle) = offer(&cas, fence, commit, &allowed[2..]);
        assert!(matches!(
            candidate.complete(
                &mut store, candidate.invocation(), &completion, &bundle, &cas, deadline()
            ),
            Err(CommandError::Rejected(reason)) if reason == rejection
        ));
        assert_eq!(store.lookup(commit).unwrap(), None);
    }
    for substitute in [
        SelectionInput {
            windows: &windows[..1],
            ..input
        },
        SelectionInput {
            windows: &[
                ObservationWindow {
                    evidence: &blob_digest(b"different evidence for the same offsets"),
                    ..windows[0]
                },
                windows[1],
            ],
            ..input
        },
        SelectionInput {
            max_requests: 3,
            ..input
        },
        SelectionInput {
            allowed: &allowed[..2],
            ..input
        },
        SelectionInput {
            evaluator: SelectedEvaluator {
                definition: &changed_offer.definition,
                ..input.evaluator
            },
            ..input
        },
    ] {
        let other = EvaluatorSelection::check(substitute).unwrap();
        assert_ne!(other.invocation().inputs, selection.invocation().inputs);
        assert!(matches!(
            other.replay(&mut store, &receipt.completion, &bundle),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
    }

    // The original selection replays without evaluator/CAS, and dispatch
    // discovers only the original durable intents (no wake or request key).
    let reference = crate::native_task::bundle::artifact_return(&bundle).unwrap();
    fs::remove_file(
        scratch
            .path()
            .join(RESTART_WORKSPACE)
            .join(reference.local_blob_name().unwrap()),
    )
    .unwrap();
    assert_eq!(
        selection
            .replay(&mut store, &receipt.completion, &bundle)
            .unwrap(),
        receipt
    );
    assert_eq!(store.trigger_cursor(RESTART_TRIGGER).unwrap(), head);
    assert_eq!(store.pending_outcomes(4).unwrap(), outbox);
    assert_eq!(store.discover_trigger_requests(0, 4).unwrap(), history);
    drop(store);

    // Create the first logical run in a fresh process that loses its ACK.
    lose_restart_reply(&path, RestartMode::Atomic, None);
    let mut store = SqliteTaskStore::open_sensor_fixture(&path, false).unwrap();
    let first = store
        .lookup_trigger_run(RESTART_TRIGGER, &original[0].key)
        .unwrap()
        .unwrap();
    let worker = store.register_worker("fixture-consumer").unwrap();
    let mut delivered = Vec::new();
    for expected in &history {
        let page = store.pending_trigger_requests(1).unwrap();
        assert_eq!(page.as_slice(), std::slice::from_ref(expected));
        let intent = &page[0];
        let run = store
            .create_or_get_trigger_run(&intent.trigger, &intent.request)
            .unwrap();
        if delivered.is_empty() {
            assert_eq!(run, first);
        }
        let (_, result) = finish_restart_request(&mut store, intent, &run, &worker);
        delivered.push(result);
    }
    drop(store);
    let reader = SqliteTaskStore::open_sensor_fixture(&path, true).unwrap();
    assert!(reader.pending_trigger_requests(4).unwrap().is_empty());
    assert_eq!(reader.discover_trigger_requests(0, 4).unwrap(), history);
    assert_eq!(reader.trigger_cursor(RESTART_TRIGGER).unwrap(), head);
    for r in delivered {
        assert_eq!(reader.lookup(&r.completion.commit).unwrap(), Some(r));
    }
}

#[test]
fn revoked_sensor_binding_cannot_accept_but_original_receipt_replays() {
    if NativeSchema::SensorFixture.version().is_err() {
        return;
    }
    let scratch = Scratch::new("sensor-authority");
    let path = scratch.path().join("sensor.sqlite");
    let mut store = SqliteTaskStore::initialize_sensor_fixture(&path, RESTART_WORKSPACE).unwrap();
    let cas = LocalArtifacts::initialize(scratch.path(), RESTART_WORKSPACE).unwrap();
    let deployment = store.deployment().clone();
    let worker = store.register_worker("authority-evaluator").unwrap();
    let cursor = store.trigger_cursor(RESTART_TRIGGER).unwrap();
    let definition = definition_pin("approved v1");
    let id = identity("authority-first", &definition);
    let windows = [ObservationWindow {
        start: 0,
        end: 3,
        evidence: &blob_digest(b"original observed items"),
    }];
    let [first, next, denied] =
        ["original-item", "next-item", "published-but-not-approved"].map(|key| {
            let cut = restart_cut(key);
            store.publish_catalog_task_cut(&cut).unwrap();
            TriggerRequest::for_catalog_task(key, &cut).unwrap()
        });
    let original = SelectionInput {
        deployment: &deployment,
        trigger: RESTART_TRIGGER,
        occurrence: "authority-first-occurrence",
        cursor: &cursor,
        evaluator: SelectedEvaluator {
            id: &id,
            definition: &definition,
        },
        feed: "observed-items",
        windows: &windows,
        max_requests: 1,
        allowed: std::slice::from_ref(&first),
    };
    let mut owner = authority::Authority::vacant(&deployment, RESTART_TRIGGER, 0);
    let (original_generation, original_invocation) = owner.issue(original).unwrap();
    let fence = claim(&mut store, &worker, &original_invocation);
    let (committed, original_bundle) = offer(
        &cas,
        &fence,
        "authority-original-commit",
        std::slice::from_ref(&first),
    );
    owner
        .complete(
            &mut store,
            &original_invocation,
            &committed,
            &original_bundle,
            &cas,
            deadline(),
        )
        .unwrap(); // Ignore the ACK.
    let head = store.trigger_cursor(RESTART_TRIGGER).unwrap();
    assert_eq!(head.revision, 1);
    assert_eq!(head.value, vec![2]);
    assert_eq!(original_generation, 1);
    owner.revoke(&original_invocation).unwrap();

    let late_id = identity("authority-late", &definition);
    let later_windows = [ObservationWindow {
        start: 3,
        end: 4,
        evidence: &blob_digest(b"next observed items"),
    }];
    let late = SelectionInput {
        cursor: &head,
        occurrence: "authority-next-occurrence",
        evaluator: SelectedEvaluator {
            id: &late_id,
            ..original.evaluator
        },
        windows: &later_windows,
        allowed: std::slice::from_ref(&next),
        ..original
    };
    let (late_generation, late_invocation) = owner.issue(late).unwrap();
    let late_fence = claim(&mut store, &worker, &late_invocation);
    let (stale, stale_bundle) = offer(
        &cas,
        &late_fence,
        "authority-stale-commit",
        std::slice::from_ref(&next),
    );
    owner.revoke(&late_invocation).unwrap();
    assert!(matches!(
        owner.complete(
            &mut store,
            &late_invocation,
            &stale,
            &stale_bundle,
            &cas,
            deadline()
        ),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert_eq!(store.lookup(&stale.commit).unwrap(), None);
    // While vacant, a historical issued binding still cannot create a receipt.
    assert!(matches!(
        authority::replay(&mut store, late_generation, late, &stale, &stale_bundle),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    drop(store);

    let reference = crate::native_task::bundle::artifact_return(&original_bundle).unwrap();
    fs::remove_file(
        scratch
            .path()
            .join(RESTART_WORKSPACE)
            .join(reference.local_blob_name().unwrap()),
    )
    .unwrap();
    let mut store = SqliteTaskStore::open_sensor_fixture(&path, false).unwrap();
    let outbox = store.pending_outcomes(4).unwrap();
    let intents = store.discover_trigger_requests(0, 4).unwrap();
    assert_eq!(outbox.len(), 1);
    assert_eq!(intents.len(), 1);
    assert_eq!(intents[0].request, first);

    let replacement = definition_pin("approved v2");
    let replacement_id = identity("authority-new", &replacement);
    let fresh = SelectionInput {
        evaluator: SelectedEvaluator {
            id: &replacement_id,
            definition: &replacement,
        },
        ..late // Same live cursor, occurrence, windows and exact allowed pair.
    };
    let (fresh_generation, fresh_invocation) = owner.issue(fresh).unwrap();
    assert_eq!(fresh_generation, 3);
    assert!(matches!(
        owner.revoke(&late_invocation),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    // Revocation is not an expired task lease or a changed cursor. The
    // old fence is still live and the replacement uses the same poll.
    store.renew(&late_fence, 60_000).unwrap();
    assert!(matches!(
        owner.complete(
            &mut store,
            &late_invocation,
            &stale,
            &stale_bundle,
            &cas,
            deadline()
        ),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert_eq!(store.lookup(&stale.commit).unwrap(), None);

    let fence = claim(&mut store, &worker, &fresh_invocation);
    let (substituted, bad_bundle) = offer(
        &cas,
        &fence,
        "authority-unapproved-commit",
        std::slice::from_ref(&denied),
    );
    assert!(matches!(
        owner.complete(
            &mut store,
            &fresh_invocation,
            &substituted,
            &bad_bundle,
            &cas,
            deadline()
        ),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert_eq!(store.lookup(&substituted.commit).unwrap(), None);
    let (accepted, fresh_bundle) = offer(
        &cas,
        &fence,
        "authority-fresh-commit",
        std::slice::from_ref(&next),
    );
    assert!(matches!(
        store.complete_local_bundle(&accepted, &fresh_bundle, &cas, 32 * 1024, deadline()),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert_eq!(store.lookup(&accepted.commit).unwrap(), None);
    assert_eq!(store.trigger_cursor(RESTART_TRIGGER).unwrap(), head);
    assert_eq!(store.pending_outcomes(4).unwrap(), outbox);
    assert_eq!(store.discover_trigger_requests(0, 4).unwrap(), intents);
    assert!(
        store
            .lookup_trigger_evaluation(RESTART_TRIGGER, late.occurrence)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        owner
            .complete(
                &mut store,
                &fresh_invocation,
                &accepted,
                &fresh_bundle,
                &cas,
                deadline()
            )
            .unwrap()
            .completion,
        accepted
    );
    drop(store);

    let mut store = SqliteTaskStore::open_sensor_fixture(&path, false).unwrap();
    let final_head = store.trigger_cursor(RESTART_TRIGGER).unwrap();
    let final_intents = store.discover_trigger_requests(0, 4).unwrap();
    let final_outbox = store.pending_outcomes(4).unwrap();
    assert_eq!(final_head.revision, 2);
    assert_eq!(final_head.value, vec![2]);
    assert_eq!(final_intents.len(), 2);
    assert_eq!(final_intents[0], intents[0]);
    assert_eq!(final_intents[1].request, next);
    assert_eq!(final_outbox.len(), 2);
    assert_eq!(
        store
            .lookup_trigger_evaluation(RESTART_TRIGGER, fresh.occurrence)
            .unwrap(),
        Some(TriggerEvaluation {
            trigger: RESTART_TRIGGER.into(),
            id: fresh.occurrence.into(),
            expected_revision: head.revision,
            next_cursor: final_head.value.clone(),
            requests: vec![next],
        })
    );
    assert_eq!(
        store.lookup(&accepted.commit).unwrap(),
        Some(Receipt {
            completion: accepted
        })
    );
    assert!(matches!(
        authority::replay(
            &mut store,
            fresh_generation,
            original,
            &committed,
            &original_bundle
        ),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert_eq!(
        authority::replay(
            &mut store,
            original_generation,
            original,
            &committed,
            &original_bundle
        )
        .unwrap(),
        Receipt {
            completion: committed
        }
    );
    assert_eq!(store.trigger_cursor(RESTART_TRIGGER).unwrap(), final_head);
    assert_eq!(
        store.discover_trigger_requests(0, 4).unwrap(),
        final_intents
    );
    assert_eq!(store.pending_outcomes(4).unwrap(), final_outbox);
    let stored: (i64, i64) = store
        .conn
        .query_row(
            "SELECT (SELECT count(*) FROM attempt), (SELECT count(*) FROM sensor_acceptance)",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(stored, (3, 2)); // Original, revoked, replacement; only two accepted.
}
