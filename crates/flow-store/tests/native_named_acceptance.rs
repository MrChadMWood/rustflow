#![cfg(target_os = "linux")]

use flow_model::{
    Limits,
    artifact_ref::ArtifactRef,
    identity::blob_digest,
    native_task::{Completion, Invocation, InvocationId, LossPolicy, OutcomeStatus, TaskCommands},
    ordinary_object::{CodecId, ObjectCodec},
    result_bundle::{
        NamedReturnBundle, NamedReturnContract, ProposedOutcome, ResultBundle, ReturnValue,
    },
    workflow::partitions::ports::TaskOwner,
};
use flow_store::{
    artifact_verification::{
        S3VersionRead, S3VersionReadError, S3VersionReader, named_returns::NamedReturnStorage,
    },
    native_artifacts::LocalArtifacts,
    native_task::{CommandError, SqliteTaskStore},
};
use std::{
    cell::Cell,
    os::unix::fs::DirBuilderExt,
    path::Path,
    time::{Duration, Instant},
};

const WS: &str = "workspace:r128:aa23456789abcdef0123456789abcdef";
fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(15)
}
fn contract(task: &str, max_bytes: u64) -> NamedReturnContract {
    NamedReturnContract::new(
        TaskOwner::new(
            &format!("definition:{}", blob_digest(b"definition")),
            task,
            Limits {
                bytes: 128,
                depth: 4,
                nodes: 32,
                integer_digits: 20,
            },
        )
        .unwrap(),
        ["a", "b"]
            .into_iter()
            .map(|n| {
                (
                    n.into(),
                    ObjectCodec {
                        id: CodecId::Json,
                        version: 1,
                        max_bytes,
                        module: None,
                    },
                )
            })
            .collect(),
    )
    .unwrap()
}
fn invocation(run: &str, contract: &NamedReturnContract) -> Invocation {
    Invocation {
        id: InvocationId {
            run: run.into(),
            revision: "run-revision".into(),
            task: contract.task().task_path().into(),
        },
        definition: blob_digest(b"definition"),
        inputs: blob_digest(b"inputs"),
        output_contract: contract.digest(),
        loss_policy: LossPolicy::Hold,
    }
}
fn proposal(contract: &NamedReturnContract, a: &ArtifactRef, b: &ArtifactRef) -> NamedReturnBundle {
    NamedReturnBundle::new_named(
        WS,
        contract,
        vec![("b".into(), b.clone()), ("a".into(), a.clone())],
    )
    .unwrap()
}

#[test]
#[ignore = "requires trusted local CPython 3.14 and an incompatible CPython for the negative control"]
fn reviewed_mixed_named_codec_accepts_atomically_and_hands_off_only_right() {
    use flow_model::workflow::partitions::ports::TaskPort;
    use serde_json::{Value, json};
    use std::{
        collections::BTreeMap,
        io::{ErrorKind, Write},
        process::{Command, Stdio},
    };

    const CODEC: &str = include_str!("../../../python/flow_sdk/_local_object.py");
    const FIXTURE: &str = include_str!("fixtures/named_mixed_worker.py");
    let root = std::env::temp_dir().join(format!("m402-named-mixed-{}", std::process::id()));
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(&root)
        .unwrap();
    struct Cleanup(std::path::PathBuf);
    impl Drop for Cleanup {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let _cleanup = Cleanup(root.clone());
    let worker = |environment, mode, input: &Value| {
        let python = std::env::var(environment).expect("provision fixture interpreter");
        assert!(Path::new(&python).is_absolute());
        let mut child = Command::new(python)
            .args(["-I", "-S", "-B", "-c", FIXTURE, CODEC, mode])
            .env_clear()
            .current_dir(&root)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        if let Err(error) = child
            .stdin
            .take()
            .unwrap()
            .write_all(&serde_json::to_vec(input).unwrap())
        {
            // An incompatible interpreter is allowed to refuse before stdin.
            assert_eq!(error.kind(), ErrorKind::BrokenPipe);
        }
        child.wait_with_output().unwrap()
    };
    // Independent of worker output and Definition defaults: this exact
    // embedding fixture supplies a reviewed local contract, not launch authority.
    let codec = |id, max_bytes| ObjectCodec {
        id,
        version: 1,
        max_bytes,
        module: None,
    };
    let owner = contract("producer", 8).task().clone();
    let left = codec(CodecId::Json, 8);
    let right = codec(CodecId::Pickle, 32);
    let pin = |right| {
        NamedReturnContract::new(
            owner.clone(),
            vec![("left".into(), left.clone()), ("right".into(), right)],
        )
        .unwrap()
    };
    let pinned = pin(right.clone());
    let wrong_contract = pin(codec(CodecId::Json, 32));
    assert_ne!(wrong_contract.digest(), pinned.digest());
    let mut store = SqliteTaskStore::initialize(&root.join("native.db"), WS).unwrap();
    let cas = LocalArtifacts::initialize(&root, WS).unwrap();
    let storage = NamedReturnStorage::default().with_local(&cas);
    let inv = invocation("mixed-named-fixture", &pinned);
    store.submit_named_returns(&inv, &pinned).unwrap();
    let registration = store.register_worker("fixture").unwrap();
    let fence = store
        .claim(&inv.id, &registration, 60_000)
        .unwrap()
        .unwrap()
        .fence;
    let compatible = "RF_NAMED_MIXED_PYTHON";
    let execution = worker(compatible, "produce", &Value::Null);
    assert!(
        execution.status.success(),
        "{}",
        String::from_utf8_lossy(&execution.stderr)
    );
    let mut bytes: BTreeMap<String, Vec<u8>> = serde_json::from_slice(&execution.stdout).unwrap();
    let left_bytes = bytes.remove("left").unwrap();
    let right_bytes = bytes.remove("right").unwrap();
    assert!(bytes.is_empty());
    assert_eq!(left_bytes, b"false");
    assert_eq!(
        blob_digest(&right_bytes),
        "sha256:33c4d5a9db38595364c3ff7f9974f856218c0ed6a01dec9a61c32cf70fe40c82"
    );
    let left_ref = cas
        .install(&left_bytes[..], left.max_bytes, deadline())
        .unwrap();
    let right_ref =
        ArtifactRef::local(WS, &blob_digest(&right_bytes), right_bytes.len() as u64).unwrap();
    let bundle = |contract: &NamedReturnContract| {
        NamedReturnBundle::new_named(
            WS,
            contract,
            vec![
                ("left".into(), left_ref.clone()),
                ("right".into(), right_ref.clone()),
            ],
        )
        .unwrap()
    };
    let complete = |store: &mut SqliteTaskStore, bundle: &NamedReturnBundle| {
        store.complete_named_bundle(
            &Completion {
                fence: fence.clone(),
                commit: format!("fixture:{}", fence.attempt),
                status: OutcomeStatus::Succeeded,
                outcome: bundle.outcome_digest(),
            },
            bundle,
            &storage,
            left.max_bytes + right.max_bytes,
            deadline(),
        )
    };
    assert!(
        NamedReturnBundle::new_named(WS, &pinned, vec![("left".into(), left_ref.clone())]).is_err()
    );
    let exact = bundle(&pinned);
    assert!(complete(&mut store, &exact).is_err()); // Required right bytes are absent.
    assert_eq!(
        cas.install(&right_bytes[..], right.max_bytes, deadline())
            .unwrap(),
        right_ref
    );
    assert!(complete(&mut store, &bundle(&wrong_contract)).is_err()); // Both bytes now present.
    assert!(
        store
            .lookup(&format!("fixture:{}", fence.attempt))
            .unwrap()
            .is_none()
    );
    assert!(store.pending_outcomes(10).unwrap().is_empty());
    let receipt = complete(&mut store, &exact).unwrap();
    let commit = &receipt.completion.commit;
    assert_eq!(store.pending_outcomes(10).unwrap(), [commit.as_str()]);

    // Disposable fault: the accepted sibling's bytes need not be readable for
    // the selected handoff. Its reference must still exist in accepted metadata.
    std::fs::remove_file(root.join(WS).join(left_ref.local_blob_name().unwrap())).unwrap();
    let reader = SqliteTaskStore::open_read_only(&root.join("native.db")).unwrap();
    let (accepted, retained) = reader.lookup_named_bundle(commit).unwrap().unwrap();
    assert_eq!(accepted, receipt);
    assert_eq!(accepted.completion.fence, fence);
    assert_eq!(accepted.completion.outcome, exact.outcome_digest());
    assert_eq!(retained, exact);
    let port = TaskPort::named_output(
        pinned.task(),
        "right",
        Limits {
            bytes: 64,
            depth: 1,
            nodes: 1,
            integer_digits: 1,
        },
    )
    .unwrap();
    let (selected, reference) = pinned.resolve_port(&retained, &port).unwrap();
    assert_eq!((selected, reference), (&right, &right_ref));
    let packet = json!({
        "slot": port.name(), "parameter": "payload",
        "handle": {"slot": 0, "codec": selected, "size": reference.byte_count()},
        "digest": reference.blob_digest(),
        "bytes": cas.read_verified(reference, selected.max_bytes, deadline()).unwrap(),
    });

    let refuse = |environment, input: &Value, reason| {
        let result = worker(environment, "consume", input);
        assert_eq!(result.status.code(), Some(1));
        assert!(result.stdout.is_empty());
        assert_eq!(String::from_utf8_lossy(&result.stderr).trim(), reason);
    };
    refuse(
        "RF_NAMED_MIXED_WRONG_PYTHON",
        &packet,
        "reviewed fixture environment unavailable",
    );
    let mut substituted = packet.clone();
    substituted["slot"] = json!("left");
    refuse(compatible, &substituted, "selected named port mismatch");
    substituted = packet.clone();
    substituted["handle"]["codec"] = json!(left);
    refuse(compatible, &substituted, "selected codec mismatch");
    let mut wrong_bytes = right_bytes;
    wrong_bytes[0] ^= 1;
    substituted = packet.clone();
    substituted["bytes"] = json!(wrong_bytes);
    refuse(compatible, &substituted, "selected bytes mismatch");
    substituted["digest"] = json!(blob_digest(&wrong_bytes));
    refuse(
        compatible,
        &substituted,
        "not the reviewed fixture representation",
    );

    let consumer = worker(compatible, "consume", &packet);
    assert!(
        consumer.status.success(),
        "{}",
        String::from_utf8_lossy(&consumer.stderr)
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&consumer.stdout).unwrap(),
        json!(42)
    );
}

struct CancelOnGet<'a> {
    db: &'a Path,
    id: &'a InvocationId,
    ran: Cell<bool>,
}
impl S3VersionReader for CancelOnGet<'_> {
    type Body = &'static [u8];
    fn workspace(&self) -> &str {
        WS
    }
    fn bucket(&self) -> &str {
        "managed-bucket"
    }
    fn get_version(
        &self,
        _: &str,
        version: &str,
        _: u64,
        _: Instant,
    ) -> Result<S3VersionRead<Self::Body>, S3VersionReadError> {
        if !self.ran.replace(true) {
            SqliteTaskStore::open(self.db)
                .unwrap()
                .cancel(self.id)
                .unwrap();
        }
        Ok(S3VersionRead {
            returned_version_id: Some(version.into()),
            body: b"1",
        })
    }
}

#[test]
fn composed_format_discriminates_parents_and_restores_named_receipt() {
    let root = std::env::temp_dir().join(format!("named-schedule-format-{}", std::process::id()));
    std::fs::create_dir(&root).unwrap();
    struct Cleanup(std::path::PathBuf);
    impl Drop for Cleanup {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let _cleanup = Cleanup(root.clone());
    let db = root.join("native.db");
    drop(SqliteTaskStore::initialize(&db, WS).unwrap());
    let sql = rusqlite::Connection::open(&db).unwrap();
    let version: i32 = sql
        .pragma_query_value(None, "user_version", |r| r.get(0))
        .unwrap();
    let expected = if cfg!(feature = "sqlite-mapped-result-candidate") {
        75
    } else if cfg!(feature = "sqlite-mapped-claim-candidate") {
        74
    } else if cfg!(feature = "sqlite-mapped-admission-candidate") {
        73
    } else if cfg!(feature = "sqlite-deferral-candidate") {
        72
    } else {
        70
    };
    assert_eq!(version, expected);
    for parent in [60, 64, 65, 66, 67, 68, 69] {
        sql.pragma_update(None, "user_version", parent).unwrap();
        assert!(matches!(
            SqliteTaskStore::open(&db),
            Err(CommandError::Format)
        ));
    }
    sql.pragma_update(None, "user_version", version).unwrap();
    sql.execute_batch("ALTER TABLE attempt RENAME COLUMN named_input TO missing_claim_link")
        .unwrap();
    assert!(matches!(
        SqliteTaskStore::open_read_only(&db),
        Err(CommandError::Format)
    ));
    // Use a fresh canonical file for the positive work, not an altered
    // schema text manufactured by renaming the column back.
    drop(sql);
    let db = root.join("canonical.db");
    drop(SqliteTaskStore::initialize(&db, WS).unwrap());

    let mut store = SqliteTaskStore::open(&db).unwrap();
    let cas_root = root.join("cas");
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(&cas_root)
        .unwrap();
    let cas = LocalArtifacts::initialize(&cas_root, WS).unwrap();
    let pinned = contract("producer", 2);
    let inv = invocation("composed-named", &pinned);
    store.submit_named_returns(&inv, &pinned).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let fence = store
        .claim(&inv.id, &worker, 60_000)
        .unwrap()
        .unwrap()
        .fence;
    let a = cas.install(&b"1"[..], 1, deadline()).unwrap();
    let b = cas.install(&b"2"[..], 1, deadline()).unwrap();
    let bundle = proposal(&pinned, &a, &b);
    let completion = Completion {
        fence,
        commit: "composed-named".into(),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    let receipt = store
        .complete_named_bundle(
            &completion,
            &bundle,
            &NamedReturnStorage::default().with_local(&cas),
            2,
            deadline(),
        )
        .unwrap();
    let no_storage = NamedReturnStorage::default();
    assert_eq!(
        store
            .complete_named_bundle(&completion, &bundle, &no_storage, 0, Instant::now())
            .unwrap(),
        receipt
    );
    store.deactivate().unwrap();
    let mut restored = SqliteTaskStore::restore_inactive(&db, &root.join("copy.db")).unwrap();
    assert_eq!(
        restored.lookup_named_bundle(&completion.commit).unwrap(),
        Some((receipt, bundle.clone()))
    );
    assert!(
        restored
            .complete_named_bundle(&completion, &bundle, &no_storage, 0, Instant::now())
            .is_err()
    );
}

#[test]
fn native_named_acceptance_is_fenced_atomic_and_recoverable() {
    let root = std::env::temp_dir().join(format!("m402-named-sqlite-{}", std::process::id()));
    std::fs::create_dir(&root).unwrap();
    struct Cleanup(std::path::PathBuf);
    impl Drop for Cleanup {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let _cleanup = Cleanup(root.clone());
    let db = root.join("native.db");
    let mut store = SqliteTaskStore::initialize(&db, WS).unwrap();
    let cas_root = root.join("cas");
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(&cas_root)
        .unwrap();
    let cas = LocalArtifacts::initialize(&cas_root, WS).unwrap();
    let storage = NamedReturnStorage::default().with_local(&cas);
    let a = cas.install(&b"1"[..], 1, deadline()).unwrap();
    let missing = ArtifactRef::local(WS, &blob_digest(b"2"), 1).unwrap();
    let pinned = contract("producer", 2);
    let changed = contract("producer", 4);
    let inv = invocation("named", &pinned);
    let mut wrong = inv.clone();
    wrong.definition = blob_digest(b"other-definition");
    assert!(store.submit_named_returns(&wrong, &pinned).is_err());
    wrong = inv.clone();
    wrong.id.task = "other-task".into();
    assert!(store.submit_named_returns(&wrong, &pinned).is_err());
    assert!(store.submit_named_returns(&inv, &changed).is_err());
    assert!(store.ready(None, 10).unwrap().ready.is_empty());
    store.submit_named_returns(&inv, &pinned).unwrap();
    store.submit_named_returns(&inv, &pinned).unwrap();
    assert!(store.submit(&inv).is_err());
    let worker = store.register_worker("worker").unwrap();
    let fence = store
        .claim(&inv.id, &worker, 60_000)
        .unwrap()
        .unwrap()
        .fence;
    let bundle = proposal(&pinned, &a, &missing);
    let request = Completion {
        fence,
        commit: "named-ok".into(),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    assert!(store.complete(&request).is_err());
    for returned in [ReturnValue::Null, ReturnValue::Artifact(a.clone())] {
        let single = ResultBundle::new(
            WS,
            ProposedOutcome::Succeeded {
                returned: Some(returned),
                outputs: vec![],
                checks: vec![],
            },
        )
        .unwrap();
        let mut attempt = request.clone();
        attempt.outcome = single.outcome_digest();
        if matches!(
            single.proposal(),
            ProposedOutcome::Succeeded {
                returned: Some(ReturnValue::Artifact(_)),
                ..
            }
        ) {
            assert!(
                store
                    .complete_local_bundle(&attempt, &single, &cas, 2, deadline())
                    .is_err()
            );
        } else {
            assert!(store.complete_bundle(&attempt, &single).is_err());
        }
    }
    assert!(NamedReturnBundle::new_named(WS, &pinned, vec![("a".into(), a.clone())]).is_err());
    let wrong_bundle = proposal(&changed, &a, &a);
    let mut wrong_request = request.clone();
    wrong_request.outcome = wrong_bundle.outcome_digest();
    assert!(
        store
            .complete_named_bundle(&wrong_request, &wrong_bundle, &storage, 2, deadline())
            .is_err()
    );
    assert!(
        store
            .complete_named_bundle(&request, &bundle, &storage, 2, deadline())
            .is_err()
    );
    assert!(store.lookup(&request.commit).unwrap().is_none());
    assert!(store.pending_outcomes(10).unwrap().is_empty());
    assert_eq!(cas.install(&b"2"[..], 1, deadline()).unwrap(), missing);
    let sql = rusqlite::Connection::open(&db).unwrap();
    sql.execute_batch("CREATE TRIGGER refuse_named AFTER UPDATE OF state ON invocation WHEN NEW.state = 'accepted' BEGIN SELECT RAISE(ABORT, 'injected'); END;").unwrap();
    assert!(
        store
            .complete_named_bundle(&request, &bundle, &storage, 2, deadline())
            .is_err()
    );
    assert!(store.lookup(&request.commit).unwrap().is_none());
    assert!(store.pending_outcomes(10).unwrap().is_empty());
    sql.execute_batch("DROP TRIGGER refuse_named").unwrap();
    let receipt = store
        .complete_named_bundle(&request, &bundle, &storage, 2, deadline())
        .unwrap();
    assert_eq!(store.pending_outcomes(10).unwrap(), ["named-ok"]);
    assert!(store.lookup_bundle(&request.commit).unwrap().is_none());

    let stale = invocation("stale", &pinned);
    store.submit_named_returns(&stale, &pinned).unwrap();
    let r = ArtifactRef::s3(
        WS,
        &blob_digest(b"1"),
        1,
        "managed-bucket",
        "attempt-version",
    )
    .unwrap();
    let stale_bundle = proposal(&pinned, &r, &r);
    let stale_request = Completion {
        fence: store
            .claim(&stale.id, &worker, 60_000)
            .unwrap()
            .unwrap()
            .fence,
        commit: "stale".into(),
        status: OutcomeStatus::Succeeded,
        outcome: stale_bundle.outcome_digest(),
    };
    let reader = CancelOnGet {
        db: &db,
        id: &stale.id,
        ran: Cell::new(false),
    };
    assert!(
        store
            .complete_named_bundle(
                &stale_request,
                &stale_bundle,
                &NamedReturnStorage::default().with_s3(&reader),
                1,
                deadline()
            )
            .is_err()
    );
    assert!(reader.ran.get());
    assert!(store.lookup("stale").unwrap().is_none());
    assert_eq!(store.pending_outcomes(10).unwrap(), ["named-ok"]);

    let no_storage = NamedReturnStorage::default();
    assert_eq!(
        store
            .complete_named_bundle(&request, &bundle, &no_storage, 0, Instant::now())
            .unwrap(),
        receipt
    );
    let mut wrong_receipt = request.clone();
    wrong_receipt.fence.worker_incarnation = "wrong-worker".into();
    assert!(
        store
            .complete_named_bundle(&wrong_receipt, &bundle, &no_storage, 0, Instant::now())
            .is_err()
    );
    assert!(
        store
            .complete_named_bundle(
                &wrong_request,
                &wrong_bundle,
                &no_storage,
                0,
                Instant::now()
            )
            .is_err()
    );
    drop(storage);
    drop(cas);
    std::fs::remove_dir_all(cas_root).unwrap();
    store.deactivate().unwrap();
    let restored = SqliteTaskStore::restore_inactive(&db, &root.join("copy.db")).unwrap();
    assert_eq!(
        restored.lookup_named_bundle("named-ok").unwrap(),
        Some((receipt, bundle.clone()))
    );
    let mut restored = restored;
    assert!(
        restored
            .complete_named_bundle(&request, &bundle, &no_storage, 0, Instant::now())
            .is_err()
    );
    sql.execute(
        "UPDATE invocation SET named_returns = ?1 WHERE run = 'named'",
        [changed.canonical_bytes()],
    )
    .unwrap();
    assert!(store.lookup_named_bundle("named-ok").is_err());
    assert!(SqliteTaskStore::restore_inactive(&db, &root.join("corrupt.db")).is_err());
    sql.execute(
        "UPDATE invocation SET named_returns = ?1 WHERE run = 'named'",
        [pinned.canonical_bytes()],
    )
    .unwrap();
    let mut noncanonical = bundle.canonical_bytes().to_vec();
    noncanonical.push(b' ');
    sql.execute("UPDATE accepted SET bundle = ?1", [noncanonical])
        .unwrap();
    assert!(SqliteTaskStore::restore_inactive(&db, &root.join("noncanonical.db")).is_err());
}

#[test]
fn named_only_route_survives_missing_pin_on_pending_and_failed_work() {
    let root = std::env::temp_dir().join(format!(
        "m402-named-sqlite-coherence-{}",
        std::process::id()
    ));
    std::fs::create_dir(&root).unwrap();
    for failed in [false, true] {
        let path = root.join(if failed { "failed.db" } else { "pending.db" });
        let mut store = SqliteTaskStore::initialize(&path, WS).unwrap();
        let pinned = contract("producer", 2);
        let inv = invocation("native-coherence", &pinned);
        store.submit_named_returns(&inv, &pinned).unwrap();
        let worker = store.register_worker("worker").unwrap();
        let fence = store
            .claim(&inv.id, &worker, 60_000)
            .unwrap()
            .unwrap()
            .fence;
        let mut request = Completion {
            fence,
            commit: "route-coherence".into(),
            status: OutcomeStatus::Failed,
            outcome: blob_digest(b"failure"),
        };
        if failed {
            store.complete(&request).unwrap();
            assert!(store.lookup(&request.commit).unwrap().is_some());
            assert!(
                store
                    .lookup_named_bundle(&request.commit)
                    .unwrap()
                    .is_none()
            );
        }
        let sql = rusqlite::Connection::open(&path).unwrap();
        assert!(
            sql.execute("UPDATE invocation SET named_returns = NULL", [])
                .is_err()
        );
        sql.execute_batch(
            "PRAGMA ignore_check_constraints = ON; UPDATE invocation SET named_returns = NULL;",
        )
        .unwrap();
        if failed {
            assert!(store.complete(&request).is_err());
            assert!(store.lookup(&request.commit).is_err());
            assert!(store.lookup_bundle(&request.commit).is_err());
            assert!(store.lookup_named_bundle(&request.commit).is_err());
        } else {
            assert!(store.submit(&inv).is_err());
            assert!(store.submit_named_returns(&inv, &pinned).is_err());
            request.status = OutcomeStatus::Succeeded;
            assert!(store.complete(&request).is_err());
            let ordinary = ResultBundle::new(
                WS,
                ProposedOutcome::Succeeded {
                    returned: Some(ReturnValue::Null),
                    outputs: vec![],
                    checks: vec![],
                },
            )
            .unwrap();
            request.outcome = ordinary.outcome_digest();
            assert!(store.complete_bundle(&request, &ordinary).is_err());
            assert!(store.lookup(&request.commit).unwrap().is_none());
            assert!(store.pending_outcomes(4).unwrap().is_empty());
        }
        store.deactivate().unwrap();
        assert!(SqliteTaskStore::restore_inactive(&path, &path.with_extension("copy")).is_err());
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn live_open_checks_actual_acceptance_triggers() {
    let path = std::env::temp_dir().join(format!("m402-sqlite-triggers-{}.db", std::process::id()));
    drop(SqliteTaskStore::initialize(&path, WS).unwrap());
    let sql = rusqlite::Connection::open(&path).unwrap();
    for (name, substitute) in [
        (
            "accepted_outbox",
            "AFTER INSERT ON accepted WHEN NEW.succeeded = 0 BEGIN INSERT INTO outcome_outbox (commit_id) VALUES (NEW.commit_id); END",
        ),
        (
            "accepted_outbox",
            "AFTER INSERT ON accepted BEGIN SELECT 1; END",
        ),
        (
            "acceptance_named_bundle",
            "BEFORE UPDATE ON accepted BEGIN SELECT 1; END",
        ),
    ] {
        let original: String = sql
            .query_row(
                "SELECT sql FROM sqlite_schema WHERE name = ?1",
                [name],
                |r| r.get(0),
            )
            .unwrap();
        sql.execute_batch(&format!("DROP TRIGGER {name}")).unwrap();
        assert!(SqliteTaskStore::open(&path).is_err());
        sql.execute_batch(&format!("CREATE TRIGGER {name} {substitute}"))
            .unwrap();
        assert!(SqliteTaskStore::open(&path).is_err());
        assert!(SqliteTaskStore::open_read_only(&path).is_err());
        sql.execute_batch(&format!("DROP TRIGGER {name}; {original}"))
            .unwrap();
    }
    let mut store = SqliteTaskStore::open(&path).unwrap();
    let inv = invocation("ordinary", &contract("producer", 2));
    // An opaque digest alone (even this digest) need not designate the named route.
    store.submit(&inv).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let fence = store
        .claim(&inv.id, &worker, 60_000)
        .unwrap()
        .unwrap()
        .fence;
    let bundle = ResultBundle::new(
        WS,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Bool(false)),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    let request = Completion {
        fence,
        commit: "ordinary-ok".into(),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    assert_eq!(
        store.complete_bundle(&request, &bundle).unwrap(),
        store.lookup(&request.commit).unwrap().unwrap()
    );
    assert_eq!(store.pending_outcomes(4).unwrap(), ["ordinary-ok"]);
    drop(sql);
    drop(store);
    std::fs::remove_file(path).unwrap();
}
