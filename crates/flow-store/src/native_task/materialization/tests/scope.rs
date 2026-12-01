use super::*;
use flow_model::{
    protected_admission::StableKey,
    result_bundle::{AssetWriteScope, ScopedOutputSlot, late_reported_output_contract},
};
use std::sync::Barrier;

fn slot(key: char, partition: Option<&str>) -> ScopedOutputSlot {
    ScopedOutputSlot {
        coordinate: format!("asset_coordinate:sha256:{}", key.to_string().repeat(64)),
        binding: format!("asset_binding:sha256:{}", key.to_string().repeat(64)),
        scope: AssetWriteScope {
            asset: StableKey::new("orders").unwrap(),
            partition: partition.map(|s| StableKey::new(s).unwrap()),
        },
    }
}

fn invocation(run: &str, output_contract: String) -> Invocation {
    Invocation {
        id: InvocationId {
            run: run.into(),
            revision: "rev".into(),
            task: "producer".into(),
        },
        definition: blob_digest(run.as_bytes()),
        inputs: blob_digest(b"inputs"),
        output_contract,
        loss_policy: LossPolicy::Hold,
    }
}

fn submit(store: &mut SqliteTaskStore, run: &str, slot: &ScopedOutputSlot) -> Invocation {
    let contract = MaterializedOutputContract::new_scoped(vec![slot.clone()]).unwrap();
    let invocation = invocation(run, contract.digest());
    store
        .submit_materialized_outputs(&invocation, &contract)
        .unwrap();
    invocation
}

fn bundle(slot: &ScopedOutputSlot, coverage: Coverage) -> ResultBundle {
    ResultBundle::new(
        WS,
        ProposedOutcome::Succeeded {
            returned: None,
            checks: vec![],
            outputs: vec![OutputEvidence {
                coordinate: slot.coordinate.clone(),
                binding: slot.binding.clone(),
                coverage,
            }],
        },
    )
    .unwrap()
}

fn command(admission: &Admission, bundle: &ResultBundle) -> Completion {
    Completion {
        fence: admission.fence.clone(),
        commit: admission.invocation.id.run.clone(),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    }
}

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(10)
}

#[test]
fn managed_slice_fences_cross_run_and_publish_only_exact_slots() {
    let scratch = Scratch::new("managed-slice");
    let path = scratch.path().join("db");
    let cas = LocalArtifacts::initialize(scratch.path(), WS).unwrap();
    let bytes = b"artifact";
    let reference = cas.install(&bytes[..], 16, deadline()).unwrap();
    let mut store = SqliteTaskStore::initialize(&path, WS).unwrap();
    let today = slot('a', Some("today"));
    let tomorrow = slot('b', Some("tomorrow"));
    let whole_slot = slot('c', None);
    let slice = submit(&mut store, "slice", &today);
    let whole = submit(&mut store, "whole", &whole_slot);
    let other = submit(&mut store, "other-slice", &tomorrow);
    let same = submit(&mut store, "same-slice", &slot('d', Some("today")));
    let first = store.register_worker("first").unwrap();
    let second = store.register_worker("second").unwrap();
    let barrier = Barrier::new(2);
    let (slice_claim, whole_claim) = std::thread::scope(|threads| {
        let rival = threads.spawn(|| {
            let mut peer = SqliteTaskStore::open(&path).unwrap();
            barrier.wait();
            peer.claim(&whole.id, &second, 60_000).unwrap()
        });
        barrier.wait();
        (
            store.claim(&slice.id, &first, 60_000).unwrap(),
            rival.join().unwrap(),
        )
    });
    let admitted = match (slice_claim, whole_claim) {
        (Some(slice), None) => slice,
        (None, Some(whole_claim)) => {
            let batch = bundle(&whole_slot, Coverage::Materialized(reference.clone()));
            assert!(store.claim(&other.id, &first, 60_000).unwrap().is_none());
            store
                .complete_local_materializations(
                    &command(&whole_claim, &batch),
                    &batch,
                    &cas,
                    16,
                    deadline(),
                )
                .unwrap();
            store.claim(&slice.id, &first, 60_000).unwrap().unwrap()
        }
        _ => panic!("exactly one overlapping claim must win"),
    };
    assert!(store.claim(&same.id, &second, 60_000).unwrap().is_none());
    let other_claim = store.claim(&other.id, &second, 60_000).unwrap().unwrap();
    let wrong = bundle(&tomorrow, Coverage::Materialized(reference.clone()));
    assert!(matches!(
        store.complete_local_materializations(
            &command(&admitted, &wrong),
            &wrong,
            &cas,
            16,
            deadline()
        ),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let exact = bundle(&today, Coverage::Materialized(reference));
    let completion = command(&admitted, &exact);
    store.conn.execute_batch("CREATE TEMP TRIGGER fixture_fail AFTER INSERT ON accepted WHEN NEW.run = 'slice' BEGIN SELECT RAISE(ABORT, 'fixture'); END;").unwrap();
    assert!(matches!(
        store.complete_local_materializations(&completion, &exact, &cas, 16, deadline()),
        Err(CommandError::Sqlite(_))
    ));
    let mut peer = SqliteTaskStore::open(&path).unwrap();
    assert!(peer.lookup(&completion.commit).unwrap().is_none());
    assert!(
        !peer
            .pending_outcomes(8)
            .unwrap()
            .contains(&completion.commit)
    );
    assert!(peer.claim(&same.id, &second, 60_000).unwrap().is_none());
    store
        .conn
        .execute_batch("DROP TRIGGER fixture_fail")
        .unwrap();
    let receipt = store
        .complete_local_materializations(&completion, &exact, &cas, 16, deadline())
        .unwrap();
    assert_eq!(
        peer.complete_local_materializations(&completion, &exact, &cas, 0, Instant::now())
            .unwrap(),
        receipt
    );
    assert_eq!(peer.materializations(&completion.commit).unwrap().len(), 1);
    assert!(peer.claim(&same.id, &second, 60_000).unwrap().is_some());

    store.deactivate().unwrap();
    let copy_path = scratch.path().join("copy");
    let mut copy = SqliteTaskStore::restore_inactive(&path, &copy_path).unwrap();
    assert_eq!(
        copy.lookup_bundle(&completion.commit).unwrap(),
        Some(exact.clone())
    );
    copy.activate_restored().unwrap();
    let mut live = SqliteTaskStore::open(&copy_path).unwrap();
    assert_eq!(
        live.complete_local_materializations(&completion, &exact, &cas, 0, Instant::now())
            .unwrap(),
        receipt
    );
    assert!(matches!(
        live.complete_local_materializations(
            &command(&other_claim, &wrong),
            &wrong,
            &cas,
            16,
            deadline()
        ),
        Err(CommandError::Rejected(Rejection::Stale))
    ));

    // Even without an overlap in the edited history, the retained declaration
    // must match the exact canonical operational scope pin.
    store
        .conn
        .execute(
            "UPDATE declared_write SET slice = 'wrong' WHERE run = 'slice'",
            [],
        )
        .unwrap();
    assert!(matches!(
        SqliteTaskStore::restore_inactive(&path, &scratch.path().join("bad-pin")),
        Err(CommandError::Format)
    ));
}

#[test]
fn late_report_is_atomic_history_and_does_not_release_an_overlapping_hold() {
    let scratch = Scratch::new("late-report");
    let path = scratch.path().join("db");
    let cas = LocalArtifacts::initialize(scratch.path(), WS).unwrap();
    let mut store = SqliteTaskStore::initialize(&path, WS).unwrap();
    let today = slot('a', Some("today"));
    let holder = submit(&mut store, "holder", &today);
    let blocked = submit(&mut store, "blocked", &slot('b', None));
    let report = invocation("observer", late_reported_output_contract());
    let worker = store.register_worker("worker").unwrap();
    let writer = store.claim(&holder.id, &worker, 60_000).unwrap().unwrap();
    store
        .conn
        .execute(
            "UPDATE attempt SET deadline = 0 WHERE id = ?1",
            [&writer.fence.attempt],
        )
        .unwrap();
    assert_eq!(store.recover_expired(&holder.id).unwrap(), Recovery::Held);
    assert!(matches!(
        store.submit(&report),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    let mut retry = report.clone();
    retry.loss_policy = LossPolicy::RetrySafe;
    assert!(matches!(
        store.submit_late_reported_materializations(&retry),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    store
        .submit_late_reported_materializations(&report)
        .unwrap();
    let observed = store.claim(&report.id, &worker, 60_000).unwrap().unwrap();
    let before = store.inspect_hold(&holder.id).unwrap().unwrap();
    let bytes = b"observed";
    let artifact = ArtifactRef::local(WS, &blob_digest(bytes), bytes.len() as u64).unwrap();
    let late = bundle(
        &today,
        Coverage::LateReportedMaterialization {
            scope: today.scope.clone(),
            artifact: artifact.clone(),
        },
    );
    let managed = bundle(&today, Coverage::Materialized(artifact.clone()));
    let completion = command(&observed, &late);
    let mut peer = SqliteTaskStore::open(&path).unwrap();
    let plain = invocation("plain", blob_digest(b"ordinary"));
    store.submit(&plain).unwrap();
    let ordinary = store.claim(&plain.id, &worker, 60_000).unwrap().unwrap();
    assert!(matches!(
        store.complete_local_late_reported_materializations(
            &command(&ordinary, &late),
            &late,
            &cas,
            0,
            Instant::now()
        ),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        store.complete_local_late_reported_materializations(
            &completion,
            &late,
            &cas,
            16,
            deadline()
        ),
        Err(CommandError::Artifact(_))
    ));
    assert_eq!(cas.install(&bytes[..], 16, deadline()).unwrap(), artifact);
    assert!(matches!(
        store.complete_local_materializations(
            &command(&observed, &managed),
            &managed,
            &cas,
            16,
            deadline()
        ),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        store.complete_local_late_reported_materializations(
            &command(&writer, &late),
            &late,
            &cas,
            16,
            deadline()
        ),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    store.conn.execute_batch("CREATE TEMP TRIGGER fixture_fail AFTER UPDATE OF state ON invocation WHEN NEW.state = 'accepted' BEGIN SELECT RAISE(ABORT, 'fixture'); END;").unwrap();
    assert!(matches!(
        store.complete_local_late_reported_materializations(
            &completion,
            &late,
            &cas,
            16,
            deadline()
        ),
        Err(CommandError::Sqlite(_))
    ));
    assert!(
        peer.lookup_late_reported_materializations(&completion.commit)
            .unwrap()
            .is_none()
    );
    assert!(peer.pending_outcomes(8).unwrap().is_empty());
    store
        .conn
        .execute_batch("DROP TRIGGER fixture_fail")
        .unwrap();
    let receipt = store
        .complete_local_late_reported_materializations(&completion, &late, &cas, 16, deadline())
        .unwrap();
    assert_eq!(
        peer.lookup_late_reported_materializations(&completion.commit)
            .unwrap(),
        Some((receipt.clone(), late.clone()))
    );
    assert_eq!(
        peer.lookup_bundle(&completion.commit).unwrap(),
        Some(late.clone())
    );
    assert!(
        peer.materializations(&completion.commit)
            .unwrap()
            .is_empty()
    );
    assert!(peer.checks(&completion.commit).unwrap().is_empty());
    let fake_subject = NativeMaterialization::from_accepted_bundle(&completion.commit, &managed)[0]
        .check_subject();
    let check_slot = flow_model::result_bundle::CheckSlot {
        contract: format!("contract:{}", blob_digest(b"check")),
        subject_commit: completion.commit.clone(),
        subject: fake_subject,
    };
    let checked_slot = slot('b', None);
    let checked = CheckedOutputContract::new(
        MaterializedOutputContract::new_scoped(vec![checked_slot]).unwrap(),
        vec![check_slot],
    )
    .unwrap();
    let checked_invocation = invocation("checked", checked.digest());
    assert!(matches!(
        store.submit_checked_outputs(&checked_invocation, &checked),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert_eq!(peer.inspect_hold(&holder.id).unwrap(), Some(before));
    assert!(peer.claim(&blocked.id, &worker, 60_000).unwrap().is_none());
    let generations: i64 = peer
        .conn
        .query_row("SELECT highwater FROM write_generation", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(generations, 1);
    assert_eq!(
        peer.pending_outcomes(8).unwrap(),
        [completion.commit.as_str()]
    );
    assert!(peer.acknowledge_outcome(&completion.commit).unwrap());
    assert_eq!(
        peer.complete_local_late_reported_materializations(
            &completion,
            &late,
            &cas,
            0,
            Instant::now()
        )
        .unwrap(),
        receipt
    );
    let altered = bundle(
        &today,
        Coverage::LateReportedMaterialization {
            scope: slot('b', None).scope,
            artifact,
        },
    );
    assert!(matches!(
        peer.complete_local_late_reported_materializations(
            &command(&observed, &altered),
            &altered,
            &cas,
            0,
            Instant::now()
        ),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));

    store.deactivate().unwrap();
    let copy_path = scratch.path().join("copy");
    let mut copy = SqliteTaskStore::restore_inactive(&path, &copy_path).unwrap();
    assert_eq!(
        copy.lookup_late_reported_materializations(&completion.commit)
            .unwrap(),
        Some((receipt.clone(), late.clone()))
    );
    copy.activate_restored().unwrap();
    let mut live = SqliteTaskStore::open(&copy_path).unwrap();
    assert_eq!(
        live.complete_local_late_reported_materializations(
            &completion,
            &late,
            &cas,
            0,
            Instant::now()
        )
        .unwrap(),
        receipt
    );
    assert!(live.pending_outcomes(8).unwrap().is_empty());
    store
        .conn
        .execute(
            "UPDATE invocation SET retry_safe = 1 WHERE run = 'observer'",
            [],
        )
        .unwrap();
    assert!(matches!(
        SqliteTaskStore::restore_inactive(&path, &scratch.path().join("bad-route")),
        Err(CommandError::Format)
    ));
}
