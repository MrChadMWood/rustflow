#![cfg(target_os = "linux")]

use flow_model::{Error, artifact_ref::ArtifactRef, identity::blob_digest};
use flow_model::{
    native_task::{Completion, Invocation, InvocationId, LossPolicy, Rejection, TaskCommands},
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};
use flow_store::native_artifacts::LocalArtifacts;
use flow_store::native_task::{CommandError, SqliteTaskStore};
use std::{
    fs::{self, DirBuilder},
    io::{self, Read},
    os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt, symlink},
    path::{Path, PathBuf},
    process::Command,
    sync::Barrier,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

const WS: &str = "workspace:r128:0123456789abcdef0123456789abcdef";
const OTHER: &str = "workspace:r128:0123456789abcdef0123456789abcdee";
const PAYLOAD: &[u8] = b"exact installed native bytes";

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(10)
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
fn installed_bytes_do_not_publish_a_rejected_outcome() {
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

    let reference = artifacts
        .install(PAYLOAD, PAYLOAD.len() as u64, deadline())
        .unwrap();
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
        fence: invalid_fence,
        commit: "result".into(),
        status: bundle.status(),
        outcome: bundle.outcome_digest(),
    };
    assert!(matches!(
        store.complete(&request),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    let observer = SqliteTaskStore::open(&path).unwrap();
    assert!(observer.lookup(&request.commit).unwrap().is_none());
    assert!(observer.pending_outcomes(1).unwrap().is_empty());
    assert_eq!(
        LocalArtifacts::open(&scratch.0, WS)
            .unwrap()
            .read_verified(&reference, PAYLOAD.len() as u64, deadline())
            .unwrap(),
        PAYLOAD
    );

    request.fence = granted.fence;
    assert_eq!(store.complete(&request).unwrap().completion, request);
    assert_eq!(observer.pending_outcomes(1).unwrap(), [request.commit]);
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
