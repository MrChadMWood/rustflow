#![cfg(target_os = "linux")]

use flow_model::{Error, artifact_ref::ArtifactRef, identity::blob_digest};
use flow_model::{
    native_task::{Completion, Invocation, InvocationId, LossPolicy, Rejection, TaskCommands},
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};
use flow_store::native_artifacts::LocalArtifacts;
use flow_store::native_artifacts::unbounded_deadline;
use flow_store::native_task::{CommandError, SqliteTaskStore};
use std::{
    fs::{self, DirBuilder},
    io::{self, Read},
    os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt, symlink},
    path::{Path, PathBuf},
    process::Command,
    sync::Barrier,
    time::{Instant, SystemTime, UNIX_EPOCH},
};

const WS: &str = "workspace:r128:0123456789abcdef0123456789abcdef";
const OTHER: &str = "workspace:r128:0123456789abcdef0123456789abcdee";
const PAYLOAD: &[u8] = b"exact installed native bytes";

fn deadline() -> Instant {
    unbounded_deadline()
}

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir()
            .canonicalize()
            .unwrap()
            .join(format!("native-cas-{}-{nonce}", std::process::id()));
        DirBuilder::new().mode(0o700).create(&path).unwrap();
        Self(path)
    }

    fn object(&self, reference: &ArtifactRef) -> PathBuf {
        self.0.join(WS).join(reference.local_blob_name().unwrap())
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            fs::remove_dir_all(&self.0).unwrap();
        }
    }
}

#[test]
fn exact_local_result_acceptance_rolls_back_without_publishing_the_installed_bytes() {
    let scratch = Scratch::new();
    let artifacts = LocalArtifacts::initialize(&scratch.0, WS).unwrap();
    let path = scratch.0.join("tasks.db");
    let mut store = SqliteTaskStore::initialize(&path, WS).unwrap();
    let invocation = Invocation {
        id: InvocationId {
            run: "run".into(),
            revision: "revision".into(),
            task: "task".into(),
        },
        definition: blob_digest(b"definition"),
        inputs: blob_digest(b"inputs"),
        output_contract: blob_digest(b"ordinary-result-artifact"),
        loss_policy: LossPolicy::Hold,
    };
    store.submit(&invocation).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let granted = store
        .claim(&invocation.id, &worker, 60_000)
        .unwrap()
        .unwrap();

    let reference = ArtifactRef::local(WS, &blob_digest(PAYLOAD), PAYLOAD.len() as u64).unwrap();
    let bundle = ResultBundle::new(
        WS,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Artifact(reference.clone())),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    let mut invalid_fence = granted.fence.clone();
    invalid_fence.epoch += 1;
    let mut request = Completion {
        fence: granted.fence.clone(),
        commit: "result".into(),
        status: bundle.status(),
        outcome: bundle.outcome_digest(),
    };
    let publish = |store: &mut SqliteTaskStore, request: &Completion| {
        store.complete_local_bundle(request, &bundle, &artifacts, 1024, deadline())
    };
    assert!(matches!(
        publish(&mut store, &request),
        Err(CommandError::Artifact(Error("ARTIFACT_UNAVAILABLE")))
    ));
    let object = scratch.object(&reference);
    fs::write(&object, vec![0; PAYLOAD.len()]).unwrap();
    fs::set_permissions(&object, fs::Permissions::from_mode(0o400)).unwrap();
    assert!(matches!(
        publish(&mut store, &request),
        Err(CommandError::Artifact(Error("ARTIFACT_DIGEST_MISMATCH")))
    ));
    fs::remove_file(&object).unwrap();
    assert_eq!(
        artifacts.install(PAYLOAD, 1024, deadline()).unwrap(),
        reference
    );
    request.fence = invalid_fence;
    assert!(matches!(
        publish(&mut store, &request),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    request.fence = granted.fence;
    assert!(matches!(
        store.complete_bundle(&request, &bundle),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));

    // Force COMMIT to fail only after the bundle, attempt, and event are present.
    let control = rusqlite::Connection::open(&path).unwrap();
    control.execute_batch("CREATE TABLE fixture_parent (id INTEGER PRIMARY KEY);
         CREATE TABLE fixture_failure (id INTEGER REFERENCES fixture_parent DEFERRABLE INITIALLY DEFERRED);
         CREATE TRIGGER fixture_commit_failure AFTER UPDATE OF state ON invocation
         WHEN NEW.state = 'accepted' BEGIN
           SELECT CASE WHEN NOT EXISTS (SELECT 1 FROM accepted a
             JOIN outcome_outbox o USING (commit_id) JOIN attempt t USING (run, revision, task, epoch)
             WHERE a.commit_id = 'result' AND a.bundle IS NOT NULL AND o.pending = 1 AND t.state = 'accepted')
           THEN RAISE(ABORT, 'publication writes did not occur') END;
           INSERT INTO fixture_failure VALUES (1);
         END;").unwrap();
    let Err(CommandError::Sqlite(rusqlite::Error::SqliteFailure(error, _))) =
        publish(&mut store, &request)
    else {
        panic!("expected deferred SQLite foreign key failure");
    };
    assert_eq!(
        error.extended_code,
        rusqlite::ffi::SQLITE_CONSTRAINT_FOREIGNKEY
    );
    assert!(matches!(
        SqliteTaskStore::open(&path),
        Err(CommandError::Format)
    ));
    control
        .execute_batch(
            "DROP TRIGGER fixture_commit_failure;
             DROP TABLE fixture_failure;
             DROP TABLE fixture_parent;",
        )
        .unwrap();
    let mut observer = SqliteTaskStore::open(&path).unwrap();
    assert!(observer.lookup(&request.commit).unwrap().is_none());
    assert!(observer.lookup_bundle(&request.commit).unwrap().is_none());
    assert!(observer.pending_outcomes(1).unwrap().is_empty());
    assert_eq!(
        LocalArtifacts::open(&scratch.0, WS)
            .unwrap()
            .read_verified(&reference, PAYLOAD.len() as u64, deadline())
            .unwrap(),
        PAYLOAD
    );

    let receipt = publish(&mut store, &request).unwrap();
    drop(store);
    assert_eq!(
        observer.lookup(&request.commit).unwrap(),
        Some(receipt.clone())
    );
    let retained = observer.lookup_bundle(&request.commit).unwrap().unwrap();
    assert_eq!(retained.canonical_bytes(), bundle.canonical_bytes());
    assert_eq!(
        observer.pending_outcomes(1).unwrap(),
        [request.commit.as_str()]
    );
    assert_eq!(
        LocalArtifacts::open(&scratch.0, WS)
            .unwrap()
            .read_verified(retained.artifacts().next().unwrap(), 1024, deadline())
            .unwrap(),
        PAYLOAD
    );
    assert!(observer.acknowledge_outcome(&request.commit).unwrap());
    // Simulate out-of-band loss: historical replay is not a fresh read or write.
    fs::remove_file(scratch.object(&reference)).unwrap();
    assert_eq!(publish(&mut observer, &request).unwrap(), receipt);
    assert!(observer.pending_outcomes(1).unwrap().is_empty());
    assert!(matches!(
        observer.complete(&request),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));

    observer.deactivate().unwrap();
    let copy = scratch.0.join("restored.db");
    let restored = SqliteTaskStore::restore_inactive(&path, &copy).unwrap();
    assert_eq!(
        restored.lookup_bundle(&request.commit).unwrap(),
        Some(bundle)
    );
    control
        .execute(
            "UPDATE accepted SET digest = ?1",
            [blob_digest(b"different")],
        )
        .unwrap();
    let rejected = scratch.0.join("rejected.db");
    assert!(matches!(
        SqliteTaskStore::restore_inactive(&path, &rejected),
        Err(CommandError::Format)
    ));
    assert!(!rejected.exists());
}

#[test]
fn racing_installers_and_independent_process_readers_agree() {
    let scratch = Scratch::new();
    let installer = LocalArtifacts::initialize(&scratch.0, WS).unwrap();
    let peer = LocalArtifacts::open(&scratch.0, WS).unwrap();
    let barrier = Barrier::new(2);
    let first = std::thread::scope(|scope| {
        let second = scope.spawn(|| {
            barrier.wait();
            peer.install(PAYLOAD, 1024, deadline()).unwrap()
        });
        barrier.wait();
        let first = installer
            .install(PAYLOAD, PAYLOAD.len() as u64, deadline())
            .unwrap();
        assert_eq!(second.join().unwrap(), first);
        first
    });
    assert_eq!(first.blob_digest(), blob_digest(PAYLOAD));
    assert_eq!(first.byte_count(), PAYLOAD.len() as u64);
    let object = scratch.object(&first);
    let initial = fs::metadata(&object).unwrap();
    assert_eq!(initial.mode() & 0o777, 0o400);
    assert_eq!(initial.nlink(), 1);
    assert_eq!(installer.install(PAYLOAD, 1024, deadline()).unwrap(), first);
    assert_eq!(fs::metadata(&object).unwrap().ino(), initial.ino());
    assert_eq!(fs::read_dir(scratch.0.join(WS)).unwrap().count(), 1);
    drop(peer);
    drop(installer);

    let wire = String::from_utf8(first.canonical_bytes().unwrap()).unwrap();
    let reader = || {
        Command::new(std::env::current_exe().unwrap())
            .args(["--ignored", "--exact", "replacement_reader_child"])
            .env("RF_CAS_TEST_ROOT", &scratch.0)
            .env("RF_CAS_TEST_REF", &wire)
            .spawn()
            .unwrap()
    };
    let mut a = reader();
    let mut b = reader();
    assert!(a.wait().unwrap().success());
    assert!(b.wait().unwrap().success());
}

#[test]
#[ignore = "child process fixture invoked by racing_installers_and_independent_process_readers_agree"]
fn replacement_reader_child() {
    let path = std::env::var_os("RF_CAS_TEST_ROOT").unwrap();
    let raw = std::env::var("RF_CAS_TEST_REF").unwrap();
    let reference = ArtifactRef::parse(raw.as_bytes()).unwrap();
    let reader = LocalArtifacts::open(Path::new(&path), WS).unwrap();
    let bytes = reader.read_verified(&reference, 1024, deadline()).unwrap();
    assert_eq!(bytes, PAYLOAD);
}

#[test]
fn stage_is_unnamed_and_rejections_leave_no_blob() {
    struct InspectStage<'a> {
        dir: &'a Path,
        rest: &'a [u8],
    }
    impl Read for InspectStage<'_> {
        fn read(&mut self, target: &mut [u8]) -> io::Result<usize> {
            assert_eq!(fs::read_dir(self.dir).unwrap().count(), 0);
            self.rest.read(target)
        }
    }
    let scratch = Scratch::new();
    let cas = LocalArtifacts::initialize(&scratch.0, WS).unwrap();
    let dir = scratch.0.join(WS);
    let source = || InspectStage {
        dir: &dir,
        rest: PAYLOAD,
    };
    assert_eq!(
        cas.install(source(), 0, deadline()),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(
        cas.install(source(), 1024, Instant::now()),
        Err(Error("ARTIFACT_DEADLINE"))
    );
    assert_eq!(fs::read_dir(&dir).unwrap().count(), 0);
    assert_eq!(
        cas.install(source(), 1024, deadline())
            .unwrap()
            .blob_digest(),
        blob_digest(PAYLOAD)
    );
    let empty = cas.install(io::empty(), 0, deadline()).unwrap();
    assert!(cas.read_verified(&empty, 0, deadline()).unwrap().is_empty());
}

#[test]
fn restore_exact_rejects_wrong_inputs_without_changing_the_cas() {
    let scratch = Scratch::new();
    let cas = LocalArtifacts::initialize(&scratch.0, WS).unwrap();
    LocalArtifacts::initialize(&scratch.0, OTHER).unwrap();
    let kept = cas.install(&b"unrelated"[..], 1024, deadline()).unwrap();
    let kept_path = scratch.object(&kept);
    let kept_inode = fs::metadata(&kept_path).unwrap().ino();
    let digest = blob_digest(PAYLOAD);
    let count = PAYLOAD.len() as u64;
    let reference = ArtifactRef::local(WS, &digest, count).unwrap();
    let wrong_size = ArtifactRef::local(WS, &digest, count + 1).unwrap();
    let wrong_workspace = ArtifactRef::local(OTHER, &digest, count).unwrap();
    let wrong_backend = ArtifactRef::s3(WS, &digest, count, "managed-bucket", "version1").unwrap();
    let wrong_bytes = vec![0; PAYLOAD.len()];
    for (reference, bytes, limit, expires, error) in [
        (&reference, PAYLOAD, count - 1, deadline(), "RESOURCE_LIMIT"),
        (
            &reference,
            &wrong_bytes[..],
            count,
            deadline(),
            "ARTIFACT_DIGEST_MISMATCH",
        ),
        (
            &wrong_size,
            PAYLOAD,
            count + 1,
            deadline(),
            "ARTIFACT_LENGTH_MISMATCH",
        ),
        (
            &wrong_workspace,
            PAYLOAD,
            count,
            deadline(),
            "ARTIFACT_WORKSPACE_MISMATCH",
        ),
        (
            &wrong_backend,
            PAYLOAD,
            count,
            deadline(),
            "ARTIFACT_BACKEND_MISMATCH",
        ),
        (
            &reference,
            PAYLOAD,
            count,
            Instant::now(),
            "ARTIFACT_DEADLINE",
        ),
    ] {
        assert_eq!(
            cas.restore_exact(reference, bytes, limit, expires),
            Err(Error(error))
        );
        assert_eq!(fs::read_dir(scratch.0.join(WS)).unwrap().count(), 1);
        assert_eq!(fs::read_dir(scratch.0.join(OTHER)).unwrap().count(), 0);
        assert_eq!(fs::metadata(&kept_path).unwrap().ino(), kept_inode);
    }
    assert_eq!(fs::read(kept_path).unwrap(), b"unrelated");
}

#[test]
fn restore_exact_recreates_a_missing_object_and_reuses_its_inode() {
    let scratch = Scratch::new();
    let cas = LocalArtifacts::initialize(&scratch.0, WS).unwrap();
    let count = PAYLOAD.len() as u64;
    let reference = cas.install(PAYLOAD, count, deadline()).unwrap();
    let path = scratch.object(&reference);
    fs::remove_file(&path).unwrap();
    assert_eq!(
        cas.read_verified(&reference, count, deadline()),
        Err(Error("ARTIFACT_UNAVAILABLE"))
    );
    cas.restore_exact(&reference, PAYLOAD, count, deadline())
        .unwrap();
    let restored = fs::metadata(&path).unwrap();
    assert_eq!(restored.mode() & 0o777, 0o400);
    assert_eq!(restored.nlink(), 1);
    drop(cas);

    let reopened = LocalArtifacts::open(&scratch.0, WS).unwrap();
    assert_eq!(
        reopened
            .read_verified(&reference, count, deadline())
            .unwrap(),
        PAYLOAD
    );
    reopened
        .restore_exact(&reference, PAYLOAD, count, deadline())
        .unwrap();
    assert_eq!(fs::metadata(&path).unwrap().ino(), restored.ino());
    assert_eq!(fs::read_dir(scratch.0.join(WS)).unwrap().count(), 1);
}

#[test]
fn racing_restores_reuse_one_exact_object() {
    let scratch = Scratch::new();
    let cas = LocalArtifacts::initialize(&scratch.0, WS).unwrap();
    let count = PAYLOAD.len() as u64;
    let reference = ArtifactRef::local(WS, &blob_digest(PAYLOAD), count).unwrap();
    let ready = Barrier::new(2);
    std::thread::scope(|scope| {
        let restore = || {
            let cas = LocalArtifacts::open(&scratch.0, WS).unwrap();
            ready.wait();
            cas.restore_exact(&reference, PAYLOAD, count, deadline())
                .unwrap();
            fs::metadata(scratch.object(&reference)).unwrap().ino()
        };
        let first = scope.spawn(restore);
        let second = restore();
        assert_eq!(first.join().unwrap(), second);
    });
    assert_eq!(
        cas.read_verified(&reference, count, deadline()).unwrap(),
        PAYLOAD
    );
    assert_eq!(fs::read_dir(scratch.0.join(WS)).unwrap().count(), 1);
}

#[test]
fn mismatched_and_unsafe_objects_are_not_replaced_or_read() {
    let scratch = Scratch::new();
    let cas = LocalArtifacts::initialize(&scratch.0, WS).unwrap();
    let good = ArtifactRef::local(WS, &blob_digest(b"good"), 4).unwrap();
    let name = scratch.object(&good);
    fs::write(&name, b"evil").unwrap();
    fs::set_permissions(&name, fs::Permissions::from_mode(0o400)).unwrap();
    let original = fs::metadata(&name).unwrap().ino();
    assert_eq!(
        cas.install(&b"good"[..], 4, deadline()),
        Err(Error("ARTIFACT_OBJECT_COLLISION"))
    );
    assert_eq!(
        cas.restore_exact(&good, b"good", 4, deadline()),
        Err(Error("ARTIFACT_OBJECT_COLLISION"))
    );
    assert_eq!(
        cas.read_verified(&good, 4, deadline()),
        Err(Error("ARTIFACT_DIGEST_MISMATCH"))
    );
    assert_eq!(fs::metadata(&name).unwrap().ino(), original);
    assert_eq!(fs::read(&name).unwrap(), b"evil");
    fs::remove_file(&name).unwrap();

    let outside = scratch.0.join("outside");
    fs::write(&outside, b"good").unwrap();
    fs::set_permissions(&outside, fs::Permissions::from_mode(0o400)).unwrap();
    symlink(&outside, &name).unwrap();
    assert_eq!(
        cas.read_verified(&good, 4, deadline()),
        Err(Error("UNSAFE_ARTIFACT_PATH"))
    );
    assert_eq!(
        cas.install(&b"good"[..], 4, deadline()),
        Err(Error("UNSAFE_ARTIFACT_PATH"))
    );
    assert_eq!(
        cas.restore_exact(&good, b"good", 4, deadline()),
        Err(Error("UNSAFE_ARTIFACT_PATH"))
    );
    assert_eq!(fs::read_link(&name).unwrap(), outside);
    fs::remove_file(&name).unwrap();

    fs::hard_link(&outside, &name).unwrap();
    assert_eq!(
        cas.read_verified(&good, 4, deadline()),
        Err(Error("UNSAFE_ARTIFACT"))
    );
    assert_eq!(
        cas.install(&b"good"[..], 4, deadline()),
        Err(Error("UNSAFE_ARTIFACT"))
    );
    assert_eq!(fs::metadata(&outside).unwrap().nlink(), 2);
}

#[test]
fn malformed_wrong_workspace_and_wrong_backend_inputs_fail_closed() {
    let scratch = Scratch::new();
    assert!(matches!(
        LocalArtifacts::initialize(&scratch.0, "../not-a-workspace"),
        Err(Error("INVALID_ARTIFACT_WORKSPACE"))
    ));
    assert!(matches!(
        LocalArtifacts::open(&scratch.0, WS),
        Err(Error("ARTIFACT_UNAVAILABLE"))
    ));
    let installer = LocalArtifacts::initialize(&scratch.0, WS).unwrap();
    let reference = installer.install(PAYLOAD, 1024, deadline()).unwrap();
    let other = LocalArtifacts::initialize(&scratch.0, OTHER).unwrap();
    assert_eq!(
        other.read_verified(&reference, 1024, deadline()),
        Err(Error("ARTIFACT_WORKSPACE_MISMATCH"))
    );
    let relabeled =
        ArtifactRef::local(OTHER, reference.blob_digest(), reference.byte_count()).unwrap();
    assert_eq!(
        other.read_verified(&relabeled, 1024, deadline()),
        Err(Error("ARTIFACT_UNAVAILABLE"))
    );
    let s3 = ArtifactRef::s3(
        WS,
        reference.blob_digest(),
        reference.byte_count(),
        "managed-bucket",
        "version1",
    )
    .unwrap();
    assert_eq!(
        installer.read_verified(&s3, 1024, deadline()),
        Err(Error("ARTIFACT_BACKEND_MISMATCH"))
    );
    assert_eq!(
        installer.read_verified(&reference, 1, deadline()),
        Err(Error("RESOURCE_LIMIT"))
    );
    let wrong_size = ArtifactRef::local(WS, reference.blob_digest(), 0).unwrap();
    assert_eq!(
        installer.read_verified(&wrong_size, 1024, deadline()),
        Err(Error("ARTIFACT_LENGTH_MISMATCH"))
    );
    let mut wire = reference.to_value();
    wire["path"] = serde_json::json!("../outside");
    assert!(ArtifactRef::parse(wire.to_string().as_bytes()).is_err());
    let link = scratch.0.join("linked-root");
    symlink(&scratch.0, &link).unwrap();
    assert!(matches!(
        LocalArtifacts::open(&link.join(WS), OTHER),
        Err(Error("UNSAFE_ARTIFACT_PATH"))
    ));
}

/// The user's existing root is accepted whatever its mode: a world-readable
/// (`0755`) root is not refused. The namespace RustFlow creates below it
/// keeps its own private mode.
#[test]
fn an_existing_world_readable_root_is_accepted() {
    let scratch = Scratch::new();
    fs::set_permissions(&scratch.0, fs::Permissions::from_mode(0o755)).unwrap();
    let artifacts = LocalArtifacts::initialize(&scratch.0, WS).unwrap();
    let reference = artifacts.install(PAYLOAD, 1024, deadline()).unwrap();
    let reopened = LocalArtifacts::open(&scratch.0, WS).unwrap();
    let read = reopened
        .read_verified(&reference, 1024, deadline())
        .unwrap();
    assert_eq!(read, PAYLOAD);
    assert_eq!(fs::metadata(&scratch.0).unwrap().mode() & 0o777, 0o755);
    assert_eq!(
        fs::metadata(scratch.0.join(WS)).unwrap().mode() & 0o777,
        0o700
    );
}
