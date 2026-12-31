use super::*;
use flow_model::native_task::{Fence, InvocationId, OutcomeStatus};
use std::{
    fs::{self, DirBuilder, Permissions},
    os::unix::fs::{DirBuilderExt, PermissionsExt},
    path::PathBuf,
    sync::atomic::{AtomicUsize, Ordering},
};

const WORKSPACE: &str = "workspace:r128:0123456789abcdef0123456789abcdef";
const COMMIT: &str = "fixture:prepared-ordinary";

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let root = std::env::temp_dir().canonicalize().unwrap();
        loop {
            let seq = NEXT.fetch_add(1, Ordering::Relaxed);
            let path = root.join(format!("rf-prepared-ordinary-{}-{seq}", std::process::id()));
            match DirBuilder::new().mode(0o700).create(&path) {
                Ok(()) => return Self(path),
                Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(err) => panic!("create recovery fixture root: {err}"),
            }
        }
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// These oracles are identity, refusal and no-overwrite, not elapsed time:
/// the retained envelope is a bounded local write and read whose store
/// deadline is checked only between steps, so no fixed instant is set.
fn until() -> Instant {
    flow_store::native_artifacts::unbounded_deadline()
}

fn deployment() -> Deployment {
    Deployment {
        namespace: WORKSPACE.into(),
        incarnation: "original-deployment".into(),
    }
}

fn bundle(returned: ReturnValue) -> ResultBundle {
    ResultBundle::new(
        WORKSPACE,
        ProposedOutcome::Succeeded {
            returned: Some(returned),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap()
}

fn envelope(version: &str) -> PreparedOrdinary {
    let bundle = bundle(ReturnValue::Artifact(
        ArtifactRef::s3(
            WORKSPACE,
            &identity::blob_digest(b"body"),
            4,
            "fixture-bucket",
            version,
        )
        .unwrap(),
    ));
    let completion = Completion {
        commit: COMMIT.into(),
        fence: Fence {
            deployment: deployment(),
            invocation: InvocationId {
                run: "run".into(),
                revision: "definition".into(),
                task: "produce".into(),
            },
            worker_incarnation: "original-worker".into(),
            attempt: "original-attempt".into(),
            epoch: 1,
        },
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    PreparedOrdinary::new(completion, bundle).unwrap()
}

#[test]
fn fresh_caller_reopens_exact_pair_from_only_original_operation_and_pin() {
    let scratch = Scratch::new();
    let pin_wire = {
        let cas = LocalArtifacts::initialize(&scratch.0, WORKSPACE).unwrap();
        let prepared = envelope("original-version/1+=");
        let pin = prepared.retain(&cas, until()).unwrap();
        assert_eq!(prepared.retain(&cas, until()).unwrap(), pin);
        pin.canonical_bytes().unwrap()
    }; // No producer envelope, CAS handle, provider, body or attempt state survives.

    let original = deployment();
    let pin = ArtifactRef::parse(&pin_wire).unwrap();
    let cas = LocalArtifacts::open(&scratch.0, &original.namespace).unwrap();
    let reopened = PreparedOrdinary::reopen(&cas, &original, COMMIT, &pin, until())
        .unwrap()
        .unwrap();
    let expected = envelope("original-version/1+=");
    assert_eq!(reopened.completion, expected.completion);
    assert_eq!(
        reopened.bundle.canonical_bytes(),
        expected.bundle.canonical_bytes()
    );
    assert_eq!(
        reopened
            .bundle
            .artifacts()
            .next()
            .unwrap()
            .s3_object()
            .unwrap()
            .version_id,
        "original-version/1+="
    );

    // The adapter links directly to the native replay oracle. This offline
    // test never attaches a server or claims that a receipt was observed.
    let _native_replay = PreparedOrdinary::replay;
}

#[test]
fn distinguishes_unavailable_corrupt_and_identity_mismatch_from_exact() {
    let scratch = Scratch::new();
    let cas = LocalArtifacts::initialize(&scratch.0, WORKSPACE).unwrap();
    let prepared = envelope("original-version");
    let bytes = prepared.canonical_bytes().unwrap();
    let pin = ArtifactRef::local(
        WORKSPACE,
        &identity::blob_digest(&bytes),
        bytes.len() as u64,
    )
    .unwrap();
    let reopen = |pin| PreparedOrdinary::reopen(&cas, &deployment(), COMMIT, pin, until());
    assert_eq!(reopen(&pin), Ok(None));
    let wrong_workspace = "workspace:r128:ffffffffffffffffffffffffffffffff";
    let wrong_cas = LocalArtifacts::initialize(&scratch.0, wrong_workspace).unwrap();
    assert_eq!(
        prepared.retain(&wrong_cas, until()),
        Err(Error("ARTIFACT_WORKSPACE_MISMATCH"))
    );
    assert_eq!(
        fs::read_dir(scratch.0.join(wrong_workspace))
            .unwrap()
            .count(),
        0
    );
    assert_eq!(prepared.retain(&cas, until()).unwrap(), pin);
    assert_eq!(reopen(&pin).unwrap().as_ref(), Some(&prepared));

    let mut other = deployment();
    other.incarnation = "replacement-deployment".into();
    assert_eq!(
        PreparedOrdinary::reopen(&cas, &other, COMMIT, &pin, until()),
        Err(INVALID)
    );
    assert_eq!(
        PreparedOrdinary::reopen(&cas, &deployment(), "different-operation", &pin, until()),
        Err(INVALID)
    );

    let oversized =
        ArtifactRef::local(WORKSPACE, pin.blob_digest(), WIRE.bytes as u64 + 1).unwrap();
    assert_eq!(reopen(&oversized), Err(Error("RESOURCE_LIMIT")));

    // A content-addressed object can have a valid digest and still be an invalid record.
    let malformed = cas.install(&b"{}"[..], WIRE.bytes as u64, until()).unwrap();
    assert_eq!(reopen(&malformed), Err(INVALID));

    let path = scratch
        .0
        .join(WORKSPACE)
        .join(pin.local_blob_name().unwrap());
    let mut corrupt = bytes;
    corrupt[0] = b'['; // Keep length unchanged; reach digest verification.
    fs::set_permissions(&path, Permissions::from_mode(0o600)).unwrap();
    fs::write(&path, &corrupt).unwrap();
    fs::set_permissions(&path, Permissions::from_mode(0o400)).unwrap();
    assert_eq!(reopen(&pin), Err(Error("ARTIFACT_DIGEST_MISMATCH")));
    assert!(prepared.retain(&cas, until()).is_err()); // No overwrite or repair.
    assert_eq!(fs::read(path).unwrap(), corrupt);
}

#[test]
fn strict_bounded_records_bind_operation_fence_status_and_version() {
    let mut prepared = envelope("original-version");
    let original = prepared.canonical_bytes().unwrap();
    let changed_version = envelope("different-version");
    assert_ne!(
        prepared.bundle.outcome_digest(),
        changed_version.bundle.outcome_digest()
    );
    assert_ne!(original, changed_version.canonical_bytes().unwrap());
    prepared.completion.fence.epoch = 2;
    assert_ne!(original, prepared.canonical_bytes().unwrap());
    prepared.completion.commit = "different-operation".into();
    let moved = PreparedOrdinary::decode(&prepared.canonical_bytes().unwrap()).unwrap();
    assert_eq!(moved.completion.commit, "different-operation");

    let duplicate = std::str::from_utf8(&original).unwrap().replacen(
        r#""epoch":"1""#,
        r#""epoch":"1","epoch":"1""#,
        1,
    );
    assert_ne!(duplicate.as_bytes(), original);
    assert!(PreparedOrdinary::decode(duplicate.as_bytes()).is_err());
    assert_eq!(
        PreparedOrdinary::decode(&[&original[..], b"\n"].concat()),
        Err(INVALID)
    );
    assert!(PreparedOrdinary::decode(&vec![b' '; WIRE.bytes + 1]).is_err());

    let value = json::parse(&original, WIRE).unwrap();
    for (pointer, replacement) in [
        ("/format", object!("ordinary-prepared-completion-v2")),
        ("/completion/fence/epoch", object!(0)),
        ("/completion/fence/epoch", object!("0")),
        ("/completion/fence/epoch", object!("01")),
        ("/completion/fence/epoch", object!("9223372036854775808")),
        (
            "/completion/fence/deployment/namespace",
            object!("other-workspace"),
        ),
        ("/completion/commit", object!("invalid/operation")),
        ("/completion/status", object!("Failed")),
        (
            "/completion/outcome",
            object!(identity::blob_digest(b"not the bundle")),
        ),
        (
            "/bundle/returned/artifact/version_id",
            object!("other-version"),
        ),
    ] {
        let mut changed = value.clone();
        *changed.pointer_mut(pointer).unwrap() = replacement;
        assert_eq!(
            PreparedOrdinary::decode(&identity::canonical(&changed, WIRE).unwrap()),
            Err(INVALID),
            "{pointer}"
        );
    }
    let mut extra = value;
    extra["completion"]["fence"]["unknown"] = object!("field");
    assert_eq!(
        PreparedOrdinary::decode(&identity::canonical(&extra, WIRE).unwrap()),
        Err(INVALID)
    );
}

#[test]
fn only_versioned_ordinary_return_shape_and_maximal_supported_fields() {
    let mut prepared = envelope(&"a".repeat(1024));
    let completion = &mut prepared.completion;
    let key = "k".repeat(128);
    completion.commit.clone_from(&key);
    completion.fence.deployment.incarnation.clone_from(&key);
    completion.fence.invocation.run.clone_from(&key);
    completion.fence.invocation.revision.clone_from(&key);
    completion.fence.invocation.task.clone_from(&key);
    completion.fence.worker_incarnation.clone_from(&key);
    completion.fence.attempt = key;
    completion.fence.epoch = i64::MAX;
    prepared.bundle = bundle(ReturnValue::Artifact(
        ArtifactRef::s3(
            WORKSPACE,
            &identity::blob_digest(b"body"),
            u64::MAX,
            &"b".repeat(63),
            &"a".repeat(1024),
        )
        .unwrap(),
    ));
    completion.outcome = prepared.bundle.outcome_digest();
    assert_eq!(
        PreparedOrdinary::decode(&prepared.canonical_bytes().unwrap()).unwrap(),
        prepared
    );

    for other in [
        bundle(ReturnValue::Bool(false)),
        bundle(ReturnValue::Artifact(
            ArtifactRef::local(WORKSPACE, &identity::blob_digest(b"body"), 4).unwrap(),
        )),
    ] {
        let mut completion = prepared.completion.clone();
        completion.outcome = other.outcome_digest();
        assert_eq!(PreparedOrdinary::new(completion, other), Err(INVALID));
    }
}
