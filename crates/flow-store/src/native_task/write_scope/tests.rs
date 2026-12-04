use super::*;
use crate::test_scratch::Scratch;
use flow_model::{identity::blob_digest, protected_admission::StableKey};
use std::sync::Barrier;

mod mapped_storage;
mod shared_resource;

fn key(s: &str) -> StableKey {
    StableKey::new(s).unwrap()
}

fn asset(name: &str, slice: Option<&str>) -> WriteScope {
    WriteScope::Asset {
        asset: key(name),
        partition: slice.map(key),
    }
}

fn submit(store: &mut SqliteTaskStore, name: &str, writes: &[WriteScope]) -> Invocation {
    let inv = Invocation {
        id: InvocationId {
            run: name.into(),
            revision: "rev".into(),
            task: "writer".into(),
        },
        definition: blob_digest(name.as_bytes()),
        inputs: blob_digest(b"inputs"),
        output_contract: blob_digest(b"output"),
        loss_policy: LossPolicy::Hold,
    };
    let set = WriteSet::new(key("space"), writes).unwrap();
    store.submit_scoped(&inv, &set).unwrap();
    store.submit_scoped(&inv, &set).unwrap();
    assert!(matches!(
        store.submit(&inv),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    inv
}

fn complete(admission: &Admission, status: OutcomeStatus) -> Completion {
    Completion {
        fence: admission.fence.clone(),
        commit: admission.invocation.id.run.clone(),
        status,
        outcome: blob_digest(b"outcome"),
    }
}

#[test]
fn overlapping_claims_arbitrate_and_loss_survives_restore() {
    let scratch = Scratch::new("scoped-claim");
    let (path, copy) = (scratch.path().join("source"), scratch.path().join("copy"));
    let mut store = SqliteTaskStore::initialize(&path, "space").unwrap();
    let whole = submit(&mut store, "whole", &[asset("orders", None)]);
    let slice = submit(&mut store, "slice", &[asset("orders", Some("today"))]);
    let other = submit(&mut store, "other", &[asset("customers", None)]);
    let first = store.register_worker("first").unwrap();
    let second = store.register_worker("second").unwrap();
    let gate = Barrier::new(2);
    let (a, b) = std::thread::scope(|scope| {
        let rival = scope.spawn(|| {
            let mut peer = SqliteTaskStore::open(&path).unwrap();
            gate.wait();
            peer.claim(&slice.id, &second, 60_000).unwrap()
        });
        gate.wait();
        (
            store.claim(&whole.id, &first, 60_000).unwrap(),
            rival.join().unwrap(),
        )
    });
    let (winner, loser) = match (a, b) {
        (Some(winner), None) => (winner, slice),
        (None, Some(winner)) => (winner, whole),
        _ => panic!("expected exactly one overlapping claim"),
    };
    store
        .conn
        .execute(
            "UPDATE attempt SET deadline = 0 WHERE id = ?1",
            [&winner.fence.attempt],
        )
        .unwrap();
    assert_eq!(
        store.recover_expired(&winner.invocation.id).unwrap(),
        Recovery::Held
    );
    assert!(matches!(
        store.complete(&complete(&winner, OutcomeStatus::Succeeded)),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert!(store.claim(&loser.id, &first, 60_000).unwrap().is_none());
    store.deactivate().unwrap();
    let mut restored = SqliteTaskStore::restore_inactive(&path, &copy).unwrap();
    restored.activate_restored().unwrap();
    let mut live = SqliteTaskStore::open(&copy).unwrap();
    let worker = live.register_worker("replacement").unwrap();
    assert!(live.claim(&loser.id, &worker, 60_000).unwrap().is_none());
    assert!(live.claim(&other.id, &worker, 60_000).unwrap().is_some());
    store
        .conn
        .execute("UPDATE write_reservation SET released = 1", [])
        .unwrap();
    let corrupt = scratch.path().join("corrupt");
    assert!(matches!(
        SqliteTaskStore::restore_inactive(&path, &corrupt),
        Err(CommandError::Format)
    ));
    assert!(!corrupt.exists());
}

#[test]
fn release_is_atomic_and_failure_retains_the_next_reservation() {
    let scratch = Scratch::new("scoped-release");
    let mut store = SqliteTaskStore::initialize(&scratch.path().join("db"), "space").unwrap();
    let entries = [
        WriteScope::Resource(key("target")),
        asset("orders", Some("today")),
    ];
    let first = submit(&mut store, "first", &entries);
    let next = submit(&mut store, "next", &entries[..1]);
    let last = submit(&mut store, "last", &entries[..1]);
    let other = submit(&mut store, "other", &[asset("orders", Some("tomorrow"))]);
    let worker = store.register_worker("worker").unwrap();
    let admitted = store.claim(&first.id, &worker, 60_000).unwrap().unwrap();
    assert!(store.claim(&other.id, &worker, 60_000).unwrap().is_some());
    assert!(store.claim(&next.id, &worker, 60_000).unwrap().is_none());
    let result = complete(&admitted, OutcomeStatus::Succeeded);
    store.conn.execute_batch("CREATE TEMP TRIGGER deny AFTER INSERT ON accepted BEGIN SELECT RAISE(ABORT, 'fixture'); END;").unwrap();
    assert!(store.complete(&result).is_err());
    assert!(store.lookup(&result.commit).unwrap().is_none());
    assert!(store.pending_outcomes(10).unwrap().is_empty());
    assert!(store.claim(&next.id, &worker, 60_000).unwrap().is_none());
    store.conn.execute_batch("DROP TRIGGER deny").unwrap();
    let receipt = store.complete(&result).unwrap();
    let next = store.claim(&next.id, &worker, 60_000).unwrap().unwrap();
    assert_eq!(store.complete(&result).unwrap(), receipt);
    store
        .complete(&complete(&next, OutcomeStatus::Failed))
        .unwrap();
    assert!(store.claim(&last.id, &worker, 60_000).unwrap().is_none());
    let sequence: (i64, i64) = store
        .conn
        .query_row(
            "SELECT (SELECT generation FROM write_reservation WHERE run = 'first'),
        (SELECT generation FROM write_reservation WHERE run = 'next')",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert!(sequence.0 < sequence.1);
}
