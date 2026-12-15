use super::*;
use crate::test_scratch::Scratch;
use flow_model::{
    identity::blob_digest,
    native_task::Cancellation,
    protected_admission::{
        ApplicationBinding, ExactInputVersion, InputVersionKind, OperationBinding,
        ProtectedAdmission,
    },
};

fn scoped(store: &mut SqliteTaskStore, task: &str, writes: &WriteSet) -> InvocationId {
    let invocation = invocation(task);
    store.submit_scoped(&invocation, writes).unwrap();
    invocation.id
}

fn invocation(task: &str) -> Invocation {
    let id = InvocationId {
        run: "run".into(),
        revision: "rev".into(),
        task: task.into(),
    };
    Invocation {
        id,
        definition: blob_digest(b"definition"),
        inputs: blob_digest(b"input"),
        output_contract: blob_digest(b"output"),
        loss_policy: LossPolicy::Hold,
    }
}

fn key(value: &str) -> StableKey {
    StableKey::new(value).unwrap()
}

fn writes(names: &[&str]) -> WriteSet {
    let scopes: Vec<_> = names
        .iter()
        .map(|name| WriteScope::Resource(key(name)))
        .collect();
    WriteSet::new(key("workspace"), &scopes).unwrap()
}

fn request(store: &SqliteTaskStore, id: &InvocationId) -> StoppedAndAssessed {
    StoppedAndAssessed {
        deployment: store.deployment().clone(),
        hold: store.inspect_hold(id).unwrap().unwrap(),
        actor: key("operator"),
        reason: key("destination-assessed"),
        evidence: blob_digest(b"retained assessment"),
    }
}

#[test]
fn exclusion_only_release_rolls_back_and_preserves_original_application_key() {
    let scratch = Scratch::new("exclusion-only");
    let path = scratch.path().join("source");
    let mut store = SqliteTaskStore::initialize(&path, "workspace").unwrap();
    let worker = store.register_worker("worker").unwrap();
    let original = invocation("original");
    let regrouped = invocation("regrouped");
    let binding = |operation| {
        ProtectedAdmission::new(
            OperationBinding {
                namespace: key("workspace"),
                operation: key(operation),
            },
            &[ApplicationBinding {
                namespace: key("workspace"),
                consumer: key("loader"),
                processing_generation: std::num::NonZeroU64::MIN,
                input: ExactInputVersion::new(InputVersionKind::AcceptedBatch, "batch1").unwrap(),
            }],
            writes(&["destination"]),
        )
        .unwrap()
    };
    let initial = binding("initial-operation");
    let replacement = binding("regrouped-operation");
    store.submit_protected(&original, &initial).unwrap();
    store.submit_protected(&regrouped, &replacement).unwrap();
    let fence = store
        .claim_protected(&original.id, &worker, 60_000, &initial)
        .unwrap()
        .unwrap()
        .fence;
    assert_eq!(
        store.cancel(&original.id).unwrap(),
        Cancellation::HeldForRecovery
    );
    let hold = store.inspect_hold(&original.id).unwrap().unwrap();
    let assessment = request(&store, &original.id);
    let selection = ExclusionReleaseSelection {
        authority: fence.deployment,
        invocation: original.id.clone(),
        attempt: key(&fence.attempt),
        hold_generation: hold.summary.generation,
        actor: key("operator"),
        reason: key("release"),
    };
    store.conn.execute_batch("CREATE TEMP TRIGGER fail_release BEFORE UPDATE OF released ON write_reservation BEGIN SELECT RAISE(ABORT, 'fixture'); END;").unwrap();
    assert!(matches!(
        store.release_without_repeat(&selection),
        Err(CommandError::Sqlite(_))
    ));
    store
        .conn
        .execute_batch("DROP TRIGGER fail_release")
        .unwrap();
    assert_eq!(
        store.inspect_hold(&original.id).unwrap(),
        Some(hold.clone())
    );
    assert!(
        store
            .lookup_exclusion_release(&original.id)
            .unwrap()
            .is_none()
    );
    let recorded = store.release_without_repeat(&selection).unwrap();
    assert_eq!(recorded.hold, hold);
    assert_eq!(
        recorded.receipt.release_generation,
        selection.hold_generation + 1
    );
    assert!(matches!(
        store.release_stopped_and_assessed(&assessment, |_| panic!("not the same decision")),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(
        store
            .claim_protected(&regrouped.id, &worker, 60_000, &replacement)
            .unwrap()
            .is_none()
    );
    assert!(store.lookup_hold_release(&original.id).unwrap().is_none());
    assert_eq!(
        store.lookup_exclusion_release(&original.id).unwrap(),
        Some(recorded)
    );
}

#[test]
fn bounded_inspection_distinguishes_uncertainty_from_active_and_released() {
    let scratch = Scratch::new("inspect-hold");
    let path = scratch.path().join("source");
    let mut store = SqliteTaskStore::initialize(&path, "workspace").unwrap();
    let observer = SqliteTaskStore::open_read_only(&path).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let key = |s| StableKey::new(s).unwrap();
    let mut details = vec![];
    for task in ["active", "success", "lost", "cancelled", "failed"] {
        let writes = WriteSet::new(
            key("workspace"),
            &[
                WriteScope::Asset {
                    asset: key(task),
                    partition: Some(key("east")),
                },
                WriteScope::Resource(key(task)),
            ],
        )
        .unwrap();
        let id = scoped(&mut store, task, &writes);
        assert!(observer.inspect_hold(&id).unwrap().is_none());
        let admitted = store.claim(&id, &worker, 60_000).unwrap().unwrap();
        assert!(observer.inspect_hold(&id).unwrap().is_none());
        let reason = match task {
            "active" => continue,
            "success" | "failed" => {
                store
                    .complete(&Completion {
                        fence: admitted.fence.clone(),
                        commit: task.into(),
                        outcome: blob_digest(b"outcome"),
                        status: if task == "success" {
                            OutcomeStatus::Succeeded
                        } else {
                            OutcomeStatus::Failed
                        },
                    })
                    .unwrap();
                if task == "success" {
                    assert!(observer.inspect_hold(&id).unwrap().is_none());
                    assert!(observer.lookup_hold_release(&id).unwrap().is_none());
                    continue;
                }
                HoldReason::AcceptedFailure {
                    commit: task.into(),
                }
            }
            "lost" => {
                store
                    .conn
                    .execute(
                        "UPDATE attempt SET deadline = 0 WHERE id = ?1",
                        [&admitted.fence.attempt],
                    )
                    .unwrap();
                assert!(observer.inspect_hold(&id).unwrap().is_none());
                assert_eq!(store.recover_expired(&id).unwrap(), Recovery::Held);
                HoldReason::PriorDispatchUnresolved
            }
            "cancelled" => {
                store.cancel(&id).unwrap();
                HoldReason::CancelledAfterAdmission
            }
            _ => unreachable!(),
        };
        let found = observer.inspect_hold(&id).unwrap().unwrap();
        assert_eq!(found.writes, writes);
        assert_eq!(found.summary.reason, reason);
        assert_eq!(found.summary.epoch, admitted.fence.epoch);
        assert_eq!(found.summary.attempt, admitted.fence.attempt);
        details.push(found);
    }
    let page = observer.list_holds(None, 1).unwrap();
    assert!(page.holds.is_empty());
    assert_eq!(page.scanned, 1);
    let page = observer.list_holds(page.next, 2).unwrap();
    assert_eq!(page.scanned, 2);
    assert_eq!(
        page.holds,
        [&details[0], &details[1]].map(|h| h.summary.clone())
    );
    let page = observer.list_holds(page.next, 2).unwrap();
    assert_eq!(page.scanned, 1);
    assert_eq!(page.holds, [details[2].summary.clone()]);
    assert_eq!(page.next, None);
    assert!(matches!(
        observer.list_holds(Some(0), 1),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    assert!(matches!(
        observer.list_holds(None, MAX_DISCOVERY_PAGE + 1),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));

    store.deactivate().unwrap();
    let copy = scratch.path().join("restored");
    let mut staged = SqliteTaskStore::restore_inactive(&path, &copy).unwrap();
    let restored = SqliteTaskStore::open_read_only(&copy).unwrap();
    for expected in details {
        assert_eq!(
            restored.inspect_hold(&expected.summary.invocation).unwrap(),
            Some(expected)
        );
    }
    let active = InvocationId {
        run: "run".into(),
        revision: "rev".into(),
        task: "active".into(),
    };
    assert!(restored.inspect_hold(&active).unwrap().is_none());
    staged.activate_restored().unwrap();
    let activated = SqliteTaskStore::open_read_only(&copy).unwrap();
    assert_eq!(
        activated
            .inspect_hold(&active)
            .unwrap()
            .unwrap()
            .summary
            .reason,
        HoldReason::PriorDispatchUnresolved
    );
}

#[test]
fn release_rolls_back_and_only_distinct_work_can_claim_the_scopes() {
    let scratch = Scratch::new("release-hold");
    let path = scratch.path().join("source");
    let mut store = SqliteTaskStore::initialize(&path, "workspace").unwrap();
    let mut peer = SqliteTaskStore::open(&path).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let protected = |op, names: &[&str], scopes: &[&str]| {
        let apps: Vec<_> = names
            .iter()
            .map(|name| ApplicationBinding {
                namespace: key("workspace"),
                consumer: key("loader"),
                processing_generation: std::num::NonZeroU64::MIN,
                input: ExactInputVersion::new(InputVersionKind::AcceptedBatch, name).unwrap(),
            })
            .collect();
        ProtectedAdmission::new(
            OperationBinding {
                namespace: key("workspace"),
                operation: key(op),
            },
            &apps,
            writes(scopes),
        )
        .unwrap()
    };
    let original = invocation("original");
    let regrouped = invocation("regrouped");
    let original_binding = protected("op1", &["batch1"], &["a", "b"]);
    let regrouped_binding = protected("op2", &["batch1", "batch2"], &["a", "b"]);
    store
        .submit_protected(&original, &original_binding)
        .unwrap();
    store
        .submit_protected(&regrouped, &regrouped_binding)
        .unwrap();
    let fence = store
        .claim_protected(&original.id, &worker, 60_000, &original_binding)
        .unwrap()
        .unwrap()
        .fence;
    store
        .conn
        .execute(
            "UPDATE attempt SET deadline = 0 WHERE id = ?1",
            [&fence.attempt],
        )
        .unwrap();
    assert_eq!(store.recover_expired(&original.id).unwrap(), Recovery::Held);
    let request = request(&store, &original.id);
    let distinct = scoped(&mut peer, "distinct", &writes(&["a", "b"]));
    assert!(peer.claim(&distinct, &worker, 60_000).unwrap().is_none());

    for stale in [
        StoppedAndAssessed {
            hold: HoldDetails {
                writes: writes(&["a"]),
                ..request.hold.clone()
            },
            ..request.clone()
        },
        StoppedAndAssessed {
            hold: HoldDetails {
                summary: HoldSummary {
                    reason: HoldReason::CancelledAfterAdmission,
                    ..request.hold.summary.clone()
                },
                ..request.hold.clone()
            },
            ..request.clone()
        },
        StoppedAndAssessed {
            hold: HoldDetails {
                summary: HoldSummary {
                    attempt: "different-attempt".into(),
                    ..request.hold.summary.clone()
                },
                ..request.hold.clone()
            },
            ..request.clone()
        },
    ] {
        assert!(matches!(
            store.release_stopped_and_assessed(&stale, |_| panic!("stale")),
            Err(CommandError::Rejected(Rejection::Stale))
        ));
    }
    assert!(matches!(
        store.release_stopped_and_assessed(&request, |_| false),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    store.conn.execute_batch("CREATE TEMP TRIGGER fail_release BEFORE UPDATE OF released ON write_reservation BEGIN SELECT RAISE(ABORT, 'fixture'); END;").unwrap();
    assert!(matches!(
        store.release_stopped_and_assessed(&request, |_| true),
        Err(CommandError::Sqlite(_))
    ));
    store
        .conn
        .execute_batch("DROP TRIGGER fail_release")
        .unwrap();
    assert_eq!(
        peer.inspect_hold(&original.id).unwrap(),
        Some(request.hold.clone())
    );
    let count: i64 = peer
        .conn
        .query_row("SELECT count(*) FROM hold_release", [], |row| row.get(0))
        .unwrap();
    assert_eq!(count, 0);
    assert!(peer.lookup_hold_release(&original.id).unwrap().is_none());
    assert!(peer.claim(&distinct, &worker, 60_000).unwrap().is_none());

    // A separate handle commits during the callback: no SQL transaction owns
    // the write lock here. The losing call returns the exact replay despite denial.
    let receipt = store
        .release_stopped_and_assessed(&request, |same| {
            assert_eq!(same, &request);
            peer.release_stopped_and_assessed(same, |_| true).unwrap();
            false
        })
        .unwrap();
    assert_eq!(receipt.hold_generation, request.hold.summary.generation);
    assert_eq!(receipt.release_generation, receipt.hold_generation + 1);
    let reopened = SqliteTaskStore::open_read_only(&path).unwrap();
    assert_eq!(
        reopened
            .lookup_hold_release(&original.id)
            .unwrap()
            .unwrap()
            .receipt,
        receipt
    );
    assert_eq!(
        store
            .release_stopped_and_assessed(&request, |_| panic!("replay"))
            .unwrap(),
        receipt
    );
    assert!(matches!(
        store.release_stopped_and_assessed(
            &StoppedAndAssessed {
                evidence: blob_digest(b"different"),
                ..request.clone()
            },
            |_| panic!("conflict")
        ),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert_eq!(
        store.recover_expired(&original.id).unwrap(),
        Recovery::ExclusionReleased
    );
    assert_eq!(
        store.cancel(&original.id).unwrap(),
        Cancellation::ExclusionReleased
    );
    assert_eq!(
        store
            .release_stopped_and_assessed(&request, |_| false)
            .unwrap(),
        receipt
    );
    assert!(store.inspect_hold(&original.id).unwrap().is_none());
    assert!(store.list_holds(None, 10).unwrap().holds.is_empty());
    assert!(matches!(
        store.complete(&Completion {
            fence,
            commit: "late".into(),
            outcome: blob_digest(b"lost"),
            status: OutcomeStatus::Succeeded
        }),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert!(
        store
            .claim_protected(&original.id, &worker, 60_000, &original_binding)
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .claim_protected(&regrouped.id, &worker, 60_000, &regrouped_binding)
            .unwrap()
            .is_none()
    );
    assert!(store.claim(&distinct, &worker, 60_000).unwrap().is_some());
    store.cancel(&distinct).unwrap();
    assert_eq!(
        store
            .inspect_hold(&distinct)
            .unwrap()
            .unwrap()
            .summary
            .generation,
        receipt.release_generation + 1
    );
}

#[test]
fn restore_preserves_the_release_and_allocator_but_fences_old_authority() {
    let scratch = Scratch::new("restore-release");
    let source = scratch.path().join("source");
    let copy = scratch.path().join("copy");
    let mut store = SqliteTaskStore::initialize(&source, "workspace").unwrap();
    let mut peer = SqliteTaskStore::open(&source).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let scopes = writes(&["target"]);
    let failed = scoped(&mut store, "failed", &scopes);
    let completion = Completion {
        fence: store
            .claim(&failed, &worker, 60_000)
            .unwrap()
            .unwrap()
            .fence,
        commit: "failed-commit".into(),
        outcome: blob_digest(b"failed"),
        status: OutcomeStatus::Failed,
    };
    let accepted = store.complete(&completion).unwrap();
    let request = request(&store, &failed);
    assert!(store.lookup_hold_release(&failed).unwrap().is_none());
    assert!(matches!(
        store.release_stopped_and_assessed(&request, |_| {
            peer.deactivate().unwrap();
            true
        }),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));
    assert_eq!(
        store.inspect_hold(&failed).unwrap(),
        Some(request.hold.clone())
    );

    store.activate_restored().unwrap();
    let mut store = SqliteTaskStore::open(&source).unwrap();
    assert!(matches!(
        store.release_stopped_and_assessed(&request, |_| panic!("old authority")),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    let request = StoppedAndAssessed {
        deployment: store.deployment().clone(),
        ..request
    };
    let receipt = store
        .release_stopped_and_assessed(&request, |_| true)
        .unwrap();
    let record = HoldReleaseRecord {
        authority: request.deployment.clone(),
        hold: request.hold.clone(),
        actor: request.actor.clone(),
        reason: request.reason.clone(),
        evidence: request.evidence.clone(),
        receipt,
    };
    assert_eq!(
        store.lookup_hold_release(&failed).unwrap().as_ref(),
        Some(&record)
    );
    assert_eq!(
        store.cancel(&failed).unwrap(),
        Cancellation::AlreadyAccepted
    );
    assert_eq!(
        store.recover_expired(&failed).unwrap(),
        Recovery::ExclusionReleased
    );
    assert_eq!(store.complete(&completion).unwrap(), accepted);
    store.deactivate().unwrap();
    assert!(matches!(
        store.release_stopped_and_assessed(&request, |_| panic!("inactive")),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));

    let mut restored = SqliteTaskStore::restore_inactive(&source, &copy).unwrap();
    assert_eq!(
        restored.lookup_hold_release(&failed).unwrap().as_ref(),
        Some(&record)
    );
    assert!(restored.inspect_hold(&failed).unwrap().is_none());
    restored.activate_restored().unwrap();
    let mut live = SqliteTaskStore::open(&copy).unwrap();
    assert!(matches!(
        restored.lookup_hold_release(&failed),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));
    assert_eq!(
        live.lookup_hold_release(&failed).unwrap().as_ref(),
        Some(&record)
    );
    assert!(matches!(
        restored.release_stopped_and_assessed(&request, |_| panic!("fenced handle")),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));
    let rebound = StoppedAndAssessed {
        deployment: live.deployment().clone(),
        ..request.clone()
    };
    assert!(matches!(
        live.release_stopped_and_assessed(&rebound, |_| panic!("cannot rebind a receipt")),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert_eq!(live.lookup(&completion.commit).unwrap(), Some(accepted));
    assert_eq!(live.cancel(&failed).unwrap(), Cancellation::AlreadyAccepted);
    let worker = live.register_worker("new-worker").unwrap();
    let next = scoped(&mut live, "next", &scopes);
    assert!(live.claim(&next, &worker, 60_000).unwrap().is_some());
    assert_eq!(live.cancel(&next).unwrap(), Cancellation::HeldForRecovery);
    assert_eq!(
        live.inspect_hold(&next)
            .unwrap()
            .unwrap()
            .summary
            .generation,
        receipt.release_generation + 1
    );

    // A syntactically valid authority and matching digest are insufficient
    // when the claimed authority never owned the release generation.
    let old = StoppedAndAssessed {
        deployment: peer.deployment().clone(),
        ..request
    };
    store
        .conn
        .execute(
            "UPDATE hold_release SET authority = ?1, binding_digest = ?2",
            params![
                old.deployment.incarnation,
                binding_digest(&old, receipt.release_generation)
            ],
        )
        .unwrap();
    assert!(matches!(
        store.lookup_hold_release(&failed),
        Err(CommandError::Format)
    ));
    assert!(matches!(
        SqliteTaskStore::restore_inactive(&source, &scratch.path().join("forged")),
        Err(CommandError::Format)
    ));
}

#[test]
fn restore_rejects_released_without_exact_history() {
    let scratch = Scratch::new("restore-forged-release");
    let path = scratch.path().join("source");
    let mut store = SqliteTaskStore::initialize(&path, "workspace").unwrap();
    let worker = store.register_worker("worker").unwrap();
    let id = scoped(&mut store, "held", &writes(&["target"]));
    let admitted = store.claim(&id, &worker, 60_000).unwrap().unwrap();
    store
        .conn
        .execute(
            "UPDATE attempt SET deadline = 0 WHERE id = ?1",
            [&admitted.fence.attempt],
        )
        .unwrap();
    assert_eq!(store.recover_expired(&id).unwrap(), Recovery::Held);
    let prior = request(&store, &id);
    let mut peer = SqliteTaskStore::open(&path).unwrap();
    assert!(matches!(
        store.release_stopped_and_assessed(&prior, |_| {
            assert_eq!(peer.cancel(&id).unwrap(), Cancellation::HeldForRecovery);
            true
        }),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    let request = request(&store, &id);
    assert_eq!(
        request.hold.summary.reason,
        HoldReason::CancelledAfterAdmission
    );
    store
        .release_stopped_and_assessed(&request, |_| true)
        .unwrap();
    store.deactivate().unwrap();
    for (forge, undo) in [
        (
            "UPDATE declared_write SET name = 'other'",
            "UPDATE declared_write SET name = 'target'",
        ),
        (
            "UPDATE invocation SET state = 'held'",
            "UPDATE invocation SET state = 'cancel_held'",
        ),
        (
            "UPDATE write_reservation SET released = 0",
            "UPDATE write_reservation SET released = 1",
        ),
        (
            "UPDATE write_generation SET highwater = highwater - 1",
            "UPDATE write_generation SET highwater = highwater + 1",
        ),
    ] {
        store.conn.execute_batch(forge).unwrap();
        assert!(
            matches!(store.lookup_hold_release(&id), Err(CommandError::Format)),
            "{forge}"
        );
        assert!(
            matches!(
                SqliteTaskStore::restore_inactive(&path, &scratch.path().join("invalid")),
                Err(CommandError::Format)
            ),
            "{forge}"
        );
        store.conn.execute_batch(undo).unwrap();
    }
    store
        .conn
        .execute_batch(
            "DELETE FROM hold_release; UPDATE write_generation SET highwater = highwater - 1",
        )
        .unwrap();
    assert!(matches!(
        store.lookup_hold_release(&id),
        Err(CommandError::Format)
    ));
    assert!(matches!(
        SqliteTaskStore::restore_inactive(&path, &scratch.path().join("invalid")),
        Err(CommandError::Format)
    ));
}
