use super::*;
use crate::{native_artifacts::LocalArtifacts, test_scratch::Scratch};
use flow_model::identity::blob_digest;
use std::{fs, sync::Barrier, time::Instant};

const WS: &str = "workspace:r128:0123456789abcdef0123456789abcdef";
const PAYLOAD: &[u8] = b"worker progress";

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(20)
}

fn claim(store: &mut SqliteTaskStore, task: &str, loss_policy: LossPolicy) -> Fence {
    let invocation = Invocation {
        id: InvocationId {
            run: "run".into(),
            revision: "rev".into(),
            task: task.into(),
        },
        definition: blob_digest(b"definition"),
        inputs: blob_digest(b"inputs"),
        output_contract: blob_digest(b"ordinary"),
        loss_policy,
    };
    store.submit(&invocation).unwrap();
    let worker = store.register_worker(task).unwrap();
    store
        .claim(&invocation.id, &worker, 90_000)
        .unwrap()
        .unwrap()
        .fence
}

#[test]
fn worker_checkpoint_restore_keeps_original_fence_and_never_replays_across_activation() {
    let root = Scratch::new("worker-checkpoint-restore");
    let path = root.path().join("coord");
    let mut store = SqliteTaskStore::initialize(&path, WS).unwrap();
    let cas = LocalArtifacts::initialize(root.path(), WS).unwrap();
    let fence = claim(&mut store, "task", LossPolicy::RetrySafe);
    let id = &fence.invocation;
    let missing = ArtifactRef::local(WS, &blob_digest(PAYLOAD), PAYLOAD.len() as u64).unwrap();
    assert!(store.checkpoint_for_fence(&fence).unwrap().is_none());
    let oversized =
        ArtifactRef::local(WS, missing.blob_digest(), MAX_CHECKPOINT_BYTES + 1).unwrap();
    let remote = ArtifactRef::s3(
        WS,
        missing.blob_digest(),
        missing.byte_count(),
        "fixture-bucket",
        "v1",
    )
    .unwrap();
    for unsupported in [oversized, remote] {
        assert!(matches!(
            store.commit_worker_checkpoint(&fence, &unsupported, &cas, Instant::now()),
            Err(CommandError::Rejected(Rejection::Invalid))
        ));
    }
    assert!(matches!(
        store.commit_worker_checkpoint(&fence, &missing, &cas, deadline()),
        Err(CommandError::Artifact(flow_model::Error(
            "ARTIFACT_UNAVAILABLE"
        )))
    ));
    assert!(store.lookup_worker_checkpoint(id).unwrap().is_none());
    let artifact = cas
        .install(PAYLOAD, MAX_CHECKPOINT_BYTES, deadline())
        .unwrap();
    assert_eq!(artifact, missing);

    store
        .conn
        .execute_batch(
            "CREATE TEMP TRIGGER fail_pin BEFORE INSERT ON worker_checkpoint BEGIN
            SELECT RAISE(ABORT, 'test failure'); END;",
        )
        .unwrap();
    assert!(matches!(
        store.commit_worker_checkpoint(&fence, &artifact, &cas, deadline()),
        Err(CommandError::Sqlite(_))
    ));
    store.conn.execute_batch("DROP TRIGGER fail_pin").unwrap();
    assert!(store.lookup_worker_checkpoint(id).unwrap().is_none());
    let pin = store
        .commit_worker_checkpoint(&fence, &artifact, &cas, deadline())
        .unwrap();
    assert_eq!(pin.writer, fence);
    assert_eq!(pin.artifact, artifact);
    assert!(store.pending_outcomes(10).unwrap().is_empty());
    assert_eq!(
        store
            .conn
            .query_row("SELECT count(*) FROM accepted", [], |row| row
                .get::<_, i64>(0))
            .unwrap(),
        0
    );

    // Stop retaining the bytes deliberately to distinguish metadata replay
    // and restore from a verification operation.
    fs::remove_file(
        root.path()
            .join(WS)
            .join(artifact.local_blob_name().unwrap()),
    )
    .unwrap();
    store
        .conn
        .execute(
            "UPDATE attempt SET deadline = 0 WHERE id = ?1",
            [&fence.attempt],
        )
        .unwrap();
    assert!(matches!(
        store.checkpoint_for_fence(&fence),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    let mut peer = SqliteTaskStore::open(&path).unwrap();
    assert_eq!(
        peer.commit_worker_checkpoint(&fence, &artifact, &cas, Instant::now())
            .unwrap(),
        pin
    );
    store.deactivate().unwrap();
    assert!(matches!(
        peer.commit_worker_checkpoint(&fence, &artifact, &cas, deadline()),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));
    let target = root.path().join("target");
    let mut restored = SqliteTaskStore::restore_inactive(&path, &target).unwrap();
    assert_eq!(
        restored.lookup_worker_checkpoint(id).unwrap(),
        Some(pin.clone())
    );
    assert!(matches!(
        restored.checkpoint_for_fence(&fence),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));
    let active_deployment = restored.activate_restored().unwrap();
    assert_ne!(active_deployment, fence.deployment);
    assert!(matches!(
        restored.commit_worker_checkpoint(&fence, &artifact, &cas, deadline()),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));
    let mut active = SqliteTaskStore::open(&target).unwrap();
    assert_eq!(active.lookup_worker_checkpoint(id).unwrap(), Some(pin));
    assert!(matches!(
        active.commit_worker_checkpoint(&fence, &artifact, &cas, deadline()),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    let worker = active.register_worker("after-restore").unwrap();
    assert!(active.claim(id, &worker, 90_000).unwrap().is_none());

    let malformed_route = root.path().join("malformed-route");
    let mut malformed = SqliteTaskStore::restore_inactive(&path, &malformed_route).unwrap();
    malformed
        .conn
        .execute("UPDATE invocation SET retry_safe = 0", [])
        .unwrap();
    assert!(matches!(
        malformed.activate_restored(),
        Err(CommandError::Format)
    ));
    store
        .conn
        .execute("UPDATE worker_checkpoint SET artifact = x'7b7d'", [])
        .unwrap();
    let invalid = root.path().join("invalid");
    assert!(matches!(
        SqliteTaskStore::restore_inactive(&path, &invalid),
        Err(CommandError::Format)
    ));
    assert!(!invalid.exists());
}

#[test]
fn worker_checkpoint_slot_race_and_unsupported_attempts_are_fenced() {
    let root = Scratch::new("worker-checkpoint-race");
    let path = root.path().join("coord");
    let mut store = SqliteTaskStore::initialize(&path, WS).unwrap();
    let cas = LocalArtifacts::initialize(root.path(), WS).unwrap();
    let artifact = cas
        .install(PAYLOAD, MAX_CHECKPOINT_BYTES, deadline())
        .unwrap();
    let other = cas
        .install(&b"other progress"[..], MAX_CHECKPOINT_BYTES, deadline())
        .unwrap();
    let fence = claim(&mut store, "task", LossPolicy::RetrySafe);
    let gate = Barrier::new(2);
    let (left, right) = std::thread::scope(|scope| {
        let racer = scope.spawn(|| {
            let mut peer = SqliteTaskStore::open(&path).unwrap();
            let peer_cas = LocalArtifacts::open(root.path(), WS).unwrap();
            gate.wait();
            peer.commit_worker_checkpoint(&fence, &other, &peer_cas, deadline())
        });
        gate.wait();
        (
            store.commit_worker_checkpoint(&fence, &artifact, &cas, deadline()),
            racer.join().unwrap(),
        )
    });
    let pin = match (left, right) {
        (Ok(pin), Err(CommandError::Rejected(Rejection::Conflict))) => {
            assert_eq!(pin.artifact, artifact);
            pin
        }
        (Err(CommandError::Rejected(Rejection::Conflict)), Ok(pin)) => {
            assert_eq!(pin.artifact, other);
            pin
        }
        results => panic!("expected one immutable winner: {results:?}"),
    };
    assert_eq!(
        store.lookup_worker_checkpoint(&fence.invocation).unwrap(),
        Some(pin)
    );

    let held = claim(&mut store, "hold", LossPolicy::Hold);
    assert!(matches!(
        store.checkpoint_for_fence(&held),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    assert!(matches!(
        store.commit_worker_checkpoint(&held, &artifact, &cas, Instant::now()),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));

    let empty = claim(&mut store, "empty", LossPolicy::RetrySafe);
    store
        .conn
        .execute(
            "UPDATE attempt SET deadline = 0 WHERE id = ?1",
            [&empty.attempt],
        )
        .unwrap();
    assert!(matches!(
        store.commit_worker_checkpoint(&empty, &artifact, &cas, Instant::now()),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert_eq!(
        store.recover_expired(&empty.invocation).unwrap(),
        Recovery::Ready
    );
    let worker = store.register_worker("new").unwrap();
    let replacement = store
        .claim(&empty.invocation, &worker, 90_000)
        .unwrap()
        .unwrap()
        .fence;
    assert_eq!(replacement.epoch, 2);
    assert!(store.checkpoint_for_fence(&replacement).unwrap().is_none());
    assert!(matches!(
        store.commit_worker_checkpoint(&replacement, &artifact, &cas, Instant::now()),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    assert!(
        store
            .lookup_worker_checkpoint(&empty.invocation)
            .unwrap()
            .is_none()
    );
}
