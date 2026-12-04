//! Persistent successor exercise, using the checked producer and independent
//! loader readback from the ordered fixture harness.
use super::*;
use flow_model::native_hold::StoppedAndAssessed;
use std::sync::Barrier;

#[path = "launch_fixture.rs"]
mod launch_fixture;
#[cfg(feature = "sqlite-mapped-result-candidate")]
pub(in crate::native_task) use launch_fixture::PreparedMappedResult;

struct LiveMappedClaim(Admission);

impl VerifiedMappedBinding<'_> {
    fn claim(&self, store: &mut SqliteTaskStore) -> Result<Option<LiveMappedClaim>> {
        self.claim_for(store, 60_000)
    }

    fn claim_for(
        &self,
        store: &mut SqliteTaskStore,
        lease_ms: u32,
    ) -> Result<Option<LiveMappedClaim>> {
        store
            .claim_inner(
                &self.invocation.id,
                self.worker,
                lease_ms,
                None,
                None,
                protected::ClaimRoute::MappedFixture(self),
            )
            .map(|result| result.map(LiveMappedClaim))
    }

    fn read_history(&self, store: &SqliteTaskStore) -> Result<Option<persistent::ClaimHistory>> {
        let tx = store.conn.unchecked_transaction()?;
        self.check_exact_binding(&tx, store.deployment(), &self.invocation.id, self.worker)?;
        let history = persistent::validate_join(
            &tx,
            store.deployment(),
            &self.invocation,
            &self.verifier.configured_writes,
        )?;
        if history
            .as_ref()
            .is_some_and(|entry| entry.worker != self.worker)
        {
            return Err(Rejection::Conflict.into());
        }
        tx.commit()?;
        Ok(history)
    }
}

fn revalidated() -> Vec<u8> {
    let path = std::env::var_os("RF_MAPPED_ORIGIN_REVALIDATED_INPUT").unwrap();
    assert_ne!(
        Some(path.clone()),
        std::env::var_os("RF_MAPPED_ORIGIN_CHECKED_INPUT")
    );
    std::fs::read(path).unwrap()
}

fn verifier<'a>(fresh: &'a [u8], sink: &str) -> FixtureVerifier<'a> {
    FixtureVerifier {
        fresh: CheckedMappedInput::from_authenticated(fresh).unwrap(),
        configured_writes: WriteSet::new(
            key(local_preview::NAMESPACE),
            &[WriteScope::Resource(key(sink))],
        )
        .unwrap(),
    }
}

const SINK: &str = "fixture-business-sink";

fn admit(store: &mut SqliteTaskStore, exact: &[u8]) -> InvocationId {
    let deployment = store.deployment().clone();
    store
        .admit_checked_mapped(
            &deployment,
            &key(OPERATION),
            &CheckedMappedInput::from_authenticated(exact).unwrap(),
        )
        .unwrap()
}

#[test]
#[ignore = "persists disposable format 74 before the independent loader recheck"]
fn mapped_claim_persist_format_74() {
    let mut store = SqliteTaskStore::initialize(&native_path(), local_preview::NAMESPACE).unwrap();
    let id = admit(&mut store, &origin());
    empty_attempt(&store, &id);
}

#[test]
#[ignore = "requires persisted format 74 and independently revalidated loader handoff"]
fn mapped_format_74_claim_rollback_ack_loss_and_hold() {
    let path = native_path();
    let exact = origin();
    let fresh = revalidated();
    let verifier74 = verifier(&fresh, SINK);
    let mut store = SqliteTaskStore::open(&path).unwrap();
    let deployment = store.deployment().clone();
    let operation = key(OPERATION);
    let invocation = verifier74.fresh.invocation(&deployment, &operation);
    let id = &invocation.id;
    empty_attempt(&store, id);
    // The fixture owner provisions these incarnations independently of the BLOB.
    let worker = store.register_worker("checked-launcher").unwrap();
    let unrelated = store.register_worker("other-launcher").unwrap();
    let binding = verifier74
        .verify(&store, &deployment, &operation, &worker)
        .unwrap();

    assert!(store.ready(None, 10).unwrap().ready.is_empty());
    assert!(store.local_preview_snapshot().is_err());
    assert!(matches!(
        store.local_preview_has_work(),
        Err(CommandError::Format)
    ));
    assert!(store.claim(id, &worker, 60_000).unwrap().is_none());
    assert!(store.claim_once(id, &worker, 60_000).unwrap().is_none());
    assert!(
        store
            .reserve_gated_once(id, &worker, 60_000)
            .unwrap()
            .is_none()
    );
    assert!(store.submit(&invocation).is_err());
    assert!(matches!(
        store.cancel(id),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        store.write(|tx, deployment| protected::begin_attempt(
            tx, deployment, id, 1, &worker, 60_000, None, None
        )),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        store.claim_inner(
            id,
            &unrelated,
            60_000,
            None,
            None,
            protected::ClaimRoute::MappedFixture(&binding)
        ),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let mut stale_deployment = deployment.clone();
    stale_deployment.incarnation = "wrong-incarnation".into();
    assert!(
        verifier74
            .verify(&store, &stale_deployment, &operation, &worker)
            .is_err()
    );
    assert!(
        verifier74
            .verify(&store, &deployment, &key("wrong-operation"), &worker)
            .is_err()
    );
    assert!(
        verifier(&fresh, "different-sink")
            .verify(&store, &deployment, &operation, &worker)
            .is_err()
    );
    assert!(matches!(
        verifier74.verify(&store, &deployment, &operation, "unregistered"),
        Err(CommandError::Rejected(Rejection::Stale))
    ));

    let mut altered: Value = serde_json::from_slice(&fresh).unwrap();
    altered["destination"]["resource"] = serde_json::json!("different-sink");
    let altered = canonical(&altered, LIMITS).unwrap();
    let changed = verifier(&altered, "different-sink");
    assert_eq!(
        changed.fresh.invocation(&deployment, &operation),
        invocation
    );
    assert!(matches!(
        changed.verify(&store, &deployment, &operation, &worker),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    empty_attempt(&store, id);

    // Fail after the attempt insert, invocation transition and generation
    // increment. Rollback must survive a real close/reopen.
    store
        .conn
        .execute_batch(
            "CREATE TEMP TRIGGER fail_mapped_reservation BEFORE INSERT ON main.write_reservation
         BEGIN SELECT RAISE(ABORT, 'test rollback after attempt'); END;",
        )
        .unwrap();
    assert!(matches!(
        binding.claim(&mut store),
        Err(CommandError::Sqlite(e)) if e.sqlite_error().unwrap().extended_code == rusqlite::ffi::SQLITE_CONSTRAINT_TRIGGER
    ));
    drop(store);
    let mut store = SqliteTaskStore::open(&path).unwrap();
    empty_attempt(&store, id);
    assert_eq!(binding.read_history(&store).unwrap(), None);
    write_scope::validate_history(&store.conn).unwrap();

    // A queued declaration is not a reservation.
    let contender = scoped_writer(&mut store, SINK);
    let LiveMappedClaim(admission) = binding.claim(&mut store).unwrap().unwrap();
    assert_eq!(admission.fence.invocation, *id);
    assert_eq!(admission.fence.deployment, deployment);
    assert_eq!(admission.fence.worker_incarnation, worker);
    assert_eq!(admission.fence.epoch, 1);
    assert_eq!(store.recover_expired(id).unwrap(), Recovery::NotExpired);
    assert!(store.renew(&admission.fence, 60_000).unwrap() >= admission.lease_until_ms);
    let completion = Completion {
        fence: admission.fence.clone(),
        commit: "not-authorized".into(),
        status: OutcomeStatus::Succeeded,
        outcome: blob_digest(b"not a mapped outcome"),
    };
    assert!(matches!(
        store.complete(&completion),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(store.lookup(&completion.commit).unwrap().is_none());
    assert!(
        store
            .claim(&contender.id, &unrelated, 60_000)
            .unwrap()
            .is_none()
    );
    for sql in [
        "UPDATE invocation SET inputs = 'other' WHERE run GLOB 'mapped-run-v1:*'",
        "DELETE FROM declared_write WHERE run GLOB 'mapped-run-v1:*'",
        "UPDATE declared_write SET name = 'elsewhere' WHERE run GLOB 'mapped-run-v1:*'",
        "INSERT OR REPLACE INTO declared_write SELECT * FROM declared_write WHERE run GLOB 'mapped-run-v1:*'",
        "UPDATE attempt SET worker = 'replacement' WHERE run GLOB 'mapped-run-v1:*'",
        "DELETE FROM attempt WHERE run GLOB 'mapped-run-v1:*'",
        "INSERT OR REPLACE INTO attempt SELECT * FROM attempt WHERE run GLOB 'mapped-run-v1:*'",
        "UPDATE write_reservation SET released = 1 WHERE run GLOB 'mapped-run-v1:*'",
        "DELETE FROM write_reservation WHERE run GLOB 'mapped-run-v1:*'",
    ] {
        assert!(
            matches!(
                store.conn.execute(sql, []),
                Err(e) if e.sqlite_error().unwrap().extended_code == rusqlite::ffi::SQLITE_CONSTRAINT_TRIGGER
            ),
            "{sql}"
        );
    }
    let expected = persistent::ClaimHistory {
        attempt: admission.fence.attempt.clone(),
        worker: worker.clone(),
        generation: 1,
        held: false,
        accepted: false,
    };
    // Simulated ACK loss after COMMIT. Neither a claim result nor any open
    // connection crosses the reopen boundary; passive metadata is not a fence.
    drop(completion);
    drop(admission);
    drop(store);
    let read_only = SqliteTaskStore::open_read_only(&path).unwrap();
    assert_eq!(binding.read_history(&read_only).unwrap().unwrap(), expected);
    drop(read_only);
    let mut store = SqliteTaskStore::open(&path).unwrap();
    assert_eq!(admit(&mut store, &exact), *id); // ID only (not a claim replay).
    assert!(binding.claim(&mut store).unwrap().is_none());
    assert!(store.claim(id, &worker, 60_000).unwrap().is_none());

    // Advance only the native lease in this fixture, not the lifecycle.
    store
        .conn
        .execute(
            "UPDATE attempt SET deadline = 0 WHERE id = ?1",
            [&expected.attempt],
        )
        .unwrap();
    assert_eq!(store.recover_expired(id).unwrap(), Recovery::Held);
    drop(store);
    let mut store = SqliteTaskStore::open(&path).unwrap();
    assert_eq!(
        binding.read_history(&store).unwrap().unwrap(),
        persistent::ClaimHistory {
            held: true,
            ..expected
        }
    );
    assert_eq!(store.recover_expired(id).unwrap(), Recovery::Held);
    let hold = store.inspect_hold(id).unwrap().unwrap();
    let stale = Fence {
        deployment: deployment.clone(),
        invocation: id.clone(),
        worker_incarnation: worker.clone(),
        attempt: hold.summary.attempt.clone(),
        epoch: 1,
    };
    assert!(matches!(
        store.renew(&stale, 60_000),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    let release = StoppedAndAssessed {
        deployment: deployment.clone(),
        hold,
        actor: key("fixture-operator"),
        reason: key("assessed"),
        evidence: blob_digest(b"even a validated assessment is outside this slice"),
    };
    assert!(matches!(
        store.release_stopped_and_assessed(&release, |_| panic!(
            "must refuse before invoking adapter"
        )),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(store.lookup_hold_release(id).unwrap().is_none());
    assert!(
        store
            .claim(&contender.id, &unrelated, 60_000)
            .unwrap()
            .is_none()
    );
    assert_eq!(admit(&mut store, &exact), *id);
    assert!(binding.claim(&mut store).unwrap().is_none());
    assert_eq!(store.inspect_hold(id).unwrap().unwrap(), release.hold);
    write_scope::validate_history(&store.conn).unwrap();
    store.deactivate().unwrap();
    assert!(matches!(
        store.activate_restored(),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let copy = path.with_extension("restore-refused.sqlite");
    assert!(matches!(
        SqliteTaskStore::restore_inactive(&path, &copy),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(!copy.exists());
}

#[test]
#[ignore = "requires checked producer and independent loader handoff"]
fn mapped_format_74_two_writers_get_one_first_fence() {
    let (_scratch, path, mut store) = tests::fixture("mapped-claim-race");
    let id = admit(&mut store, &origin());
    let deployment = store.deployment().clone();
    let first = store.register_worker("first-launcher").unwrap();
    let second = store.register_worker("second-launcher").unwrap();
    drop(store);
    let fresh = revalidated();
    let verifier = verifier(&fresh, SINK);
    let operation = key(OPERATION);
    let rendezvous = Barrier::new(2);
    let winners = std::thread::scope(|threads| {
        let racers = [&first, &second].map(|worker| {
            let (path, verifier, deployment, operation, rendezvous) =
                (&path, &verifier, &deployment, &operation, &rendezvous);
            threads.spawn(move || {
                let mut store = SqliteTaskStore::open(path).unwrap();
                let binding = verifier
                    .verify(&store, deployment, operation, worker)
                    .unwrap();
                rendezvous.wait();
                binding
                    .claim(&mut store)
                    .unwrap()
                    .map(|claim| claim.0.fence)
            })
        });
        racers
            .into_iter()
            .filter_map(|thread| thread.join().unwrap())
            .collect::<Vec<_>>()
    });
    let [fence] = winners.as_slice() else {
        panic!("expected exactly one committed fence");
    };
    assert_eq!(fence.invocation, id);
    assert_eq!(fence.epoch, 1);
    let store = SqliteTaskStore::open(&path).unwrap();
    let retained = persistent::validate_join(
        &store.conn,
        &deployment,
        &verifier.fresh.invocation(&deployment, &operation),
        &verifier.configured_writes,
    )
    .unwrap()
    .unwrap();
    assert_eq!(retained.attempt, fence.attempt);
    assert_eq!(retained.worker, fence.worker_incarnation);
    assert_eq!(retained.generation, 1);
}

#[test]
#[ignore = "requires checked producer and independent loader handoff"]
fn mapped_format_74_attachment_rejects_invalid_join_on_exact_schema() {
    let exact = origin();
    let fresh = revalidated();
    let verifier = verifier(&fresh, SINK);
    let operation = key(OPERATION);
    for (trigger, invalid) in [
        ("mapped_admission_no_delete", "DELETE FROM mapped_admission"),
        (
            "mapped_declaration_no_update",
            "UPDATE declared_write SET name = 'wrong-sink'",
        ),
        (
            "mapped_reservation_no_delete",
            "DELETE FROM write_reservation",
        ),
        (
            "mapped_attempt_lifecycle",
            "UPDATE attempt SET state = 'held'",
        ),
    ] {
        let (_scratch, path, mut store) = tests::fixture("mapped-claim-broken-join");
        admit(&mut store, &exact);
        let deployment = store.deployment().clone();
        let worker = store.register_worker("fixture-launcher").unwrap();
        let binding = verifier
            .verify(&store, &deployment, &operation, &worker)
            .unwrap();
        assert!(binding.claim(&mut store).unwrap().is_some());
        drop(store);
        let raw = Connection::open(&path).unwrap();
        let ddl: String = raw
            .query_row(
                "SELECT sql FROM sqlite_schema WHERE type = 'trigger' AND name = ?1",
                [trigger],
                |r| r.get(0),
            )
            .unwrap();
        raw.execute_batch(&format!("DROP TRIGGER {trigger}; {invalid}; {ddl};"))
            .unwrap();
        restore::validate_schema(&raw).unwrap();
        drop(raw);
        assert!(
            matches!(SqliteTaskStore::open(&path), Err(CommandError::Format)),
            "{invalid}"
        );
        assert!(
            matches!(
                SqliteTaskStore::open_read_only(&path),
                Err(CommandError::Format)
            ),
            "{invalid}"
        );
    }
}

#[test]
#[ignore = "requires checked producer and independent loader handoff"]
fn mapped_format_74_reuses_placement_and_unreleased_overlap_checks() {
    let exact = origin();
    let fresh = revalidated();
    let verifier = verifier(&fresh, SINK);
    let operation = key(OPERATION);
    let (_scratch, path, mut store) = tests::fixture("mapped-claim-placement");
    let id = admit(&mut store, &exact);
    let deployment = store.deployment().clone();
    let worker = store.register_worker("placement-launcher").unwrap();
    let binding = verifier
        .verify(&store, &deployment, &operation, &worker)
        .unwrap();
    let mut peer = SqliteTaskStore::open(&path).unwrap();
    peer.activate_placement(None, &PolicySnapshot::default())
        .unwrap();
    assert!(matches!(
        binding.claim(&mut store),
        Err(CommandError::PlacementDenied(_))
    ));
    empty_attempt(&store, &id);
    peer.deactivate().unwrap();
    assert!(matches!(
        binding.claim(&mut store),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));

    let (_scratch, path, mut store) = tests::fixture("mapped-claim-overlap");
    let id = admit(&mut store, &exact);
    let deployment = store.deployment().clone();
    let worker = store.register_worker("overlap-launcher").unwrap();
    let binding = verifier
        .verify(&store, &deployment, &operation, &worker)
        .unwrap();
    let mut peer = SqliteTaskStore::open(&path).unwrap();
    let overlap = scoped_writer(&mut peer, SINK);
    let disjoint = scoped_writer(&mut peer, "disjoint-sink");
    let other = peer.register_worker("ordinary-writer").unwrap();
    assert!(peer.claim(&overlap.id, &other, 60_000).unwrap().is_some());
    assert!(peer.claim(&disjoint.id, &other, 60_000).unwrap().is_some());
    assert!(binding.claim(&mut store).unwrap().is_none());
    assert_eq!(
        peer.cancel(&overlap.id).unwrap(),
        Cancellation::HeldForRecovery
    );
    assert!(binding.claim(&mut store).unwrap().is_none());
    empty_attempt(&store, &id);
}
