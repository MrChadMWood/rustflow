#![cfg(unix)]

use flow_model::{
    Limits,
    artifact_ref::ArtifactRef,
    identity::blob_digest,
    native_task::{
        Completion, Deployment, Invocation, InvocationId, LossPolicy, OutcomeStatus, TaskCommands,
    },
    ordinary_object::{CodecId, ObjectCodec},
    result_bundle::{
        NamedReturnBundle, NamedReturnContract, ProposedOutcome, ResultBundle, ReturnValue,
    },
    workflow::partitions::ports::TaskOwner,
};
use flow_store::artifact_verification::{
    S3VersionRead, S3VersionReadError, S3VersionReader, named_returns::NamedReturnStorage,
};
use flow_store_postgres::PostgresTasks;
use postgres::{Client, Config, NoTls};
use std::{
    cell::Cell,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

const WS: &str = "workspace:r128:aa23456789abcdef0123456789abcdef";
const BUCKET: &str = "managed-bucket";
fn fixture_socket_directory() -> PathBuf {
    if let Some(path) = std::env::var_os("M402_ISOLATED_PG_SOCKET") {
        return path.into();
    }
    let socket = std::env::var_os("RUSTFLOW_TEST_POSTGRES_SOCKET")
        .expect("set a dedicated disposable PostgreSQL fixture socket");
    Path::new(&socket)
        .parent()
        .expect("fixture socket must have a parent directory")
        .to_owned()
}

fn connect(socket: &Path, db: &str) -> Client {
    Config::new()
        .host_path(socket)
        .user("postgres")
        .dbname(db)
        .connect(NoTls)
        .unwrap()
}
fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(15)
}
fn contract(max_bytes: u64) -> NamedReturnContract {
    NamedReturnContract::new(
        TaskOwner::new(
            &format!("definition:{}", blob_digest(b"definition")),
            "producer",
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
fn reference(bytes: &[u8], version: &str) -> ArtifactRef {
    ArtifactRef::s3(WS, &blob_digest(bytes), bytes.len() as u64, BUCKET, version).unwrap()
}
fn proposal(contract: &NamedReturnContract, a: &ArtifactRef, b: &ArtifactRef) -> NamedReturnBundle {
    NamedReturnBundle::new_named(
        WS,
        contract,
        vec![("b".into(), b.clone()), ("a".into(), a.clone())],
    )
    .unwrap()
}

#[cfg(target_os = "linux")]
#[test]
#[ignore = "requires a dedicated disposable PostgreSQL cluster via M402_ISOLATED_PG_SOCKET"]
fn placed_named_install_rolls_back_and_old_claim_can_complete() {
    use flow_core::worker_policy::{DefinitionRevision, WorkerFacts};
    use flow_model::preview_submission::PreviewSubmission;
    use flow_store::{
        native_artifacts::LocalArtifacts,
        native_task::{
            LocalNamedInput,
            local_preview::{NAMESPACE, RUN, input_bindings_digest, output_contract},
        },
    };
    use flow_store_postgres::{PolicySnapshot, TaskPlacement};
    use std::{
        collections::BTreeMap,
        fs::{DirBuilder, File},
        io::Write,
        os::unix::fs::DirBuilderExt,
    };

    let socket = fixture_socket_directory();
    let db = format!("placed_named_{}", std::process::id());
    connect(&socket, "postgres")
        .batch_execute(&format!("CREATE DATABASE {db}"))
        .unwrap();
    let mut store = PostgresTasks::initialize_local_preview(connect(&socket, &db)).unwrap();
    let mut sql = connect(&socket, &db);
    sql.batch_execute(
        "ALTER TABLE flow_native_v1.invocation DISABLE TRIGGER protect_named_placement",
    )
    .unwrap();
    assert!(matches!(
        PostgresTasks::attach(connect(&socket, &db), store.deployment().clone()),
        Err(flow_store_postgres::Error::UnsupportedFormat)
    ));
    sql.batch_execute(
        "ALTER TABLE flow_native_v1.invocation ENABLE ALWAYS TRIGGER protect_named_placement",
    )
    .unwrap();
    let pinned = contract(8);
    let revision = blob_digest(b"definition");
    let producer = Invocation {
        id: InvocationId {
            run: RUN.into(),
            revision: revision.clone(),
            task: "producer".into(),
        },
        definition: revision,
        inputs: input_bindings_digest(&BTreeMap::new()).unwrap(),
        output_contract: pinned.digest(),
        loss_policy: LossPolicy::Hold,
    };
    let input = LocalNamedInput::new_stock("value", &producer.id, &pinned, "b").unwrap();
    let consumer = Invocation {
        id: InvocationId {
            task: "consumer".into(),
            ..producer.id.clone()
        },
        inputs: input.digest(),
        output_contract: output_contract(),
        ..producer.clone()
    };
    let dependencies = [(&consumer, &input)];
    let named = (&producer, &pinned, dependencies.as_slice());
    let tasks = [
        PreviewSubmission {
            invocation: &producer,
            predecessors: &[],
            retry: None,
        },
        PreviewSubmission {
            invocation: &consumer,
            predecessors: std::slice::from_ref(&producer.id.task),
            retry: None,
        },
    ];
    let bindings: BTreeMap<_, _> = tasks
        .iter()
        .map(|task| {
            let name = task.invocation.id.task.clone();
            (
                name.clone(),
                TaskPlacement {
                    runtime: None,
                    task: name,
                    capabilities: Default::default(),
                },
            )
        })
        .collect();
    let policy = PolicySnapshot {
        tasks: bindings.keys().cloned().collect(),
        workers: BTreeMap::from([(
            "worker".into(),
            WorkerFacts {
                slot: "worker".into(),
                supported: tasks
                    .iter()
                    .map(|task| DefinitionRevision {
                        task: task.invocation.id.task.clone(),
                        revision: task.invocation.definition.clone(),
                    })
                    .collect(),
                ..WorkerFacts::default()
            },
        )]),
        ..PolicySnapshot::default()
    };

    sql.batch_execute("CREATE FUNCTION flow_native_v1.reject_named_install() RETURNS trigger
        LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected'; END; $$;
        CREATE TRIGGER reject_named_install BEFORE INSERT ON flow_native_v1.invocation
        FOR EACH ROW WHEN (NEW.task = 'consumer') EXECUTE FUNCTION flow_native_v1.reject_named_install();").unwrap();
    assert!(
        store
            .configure_local_named_placement(&tasks, &bindings, None, &policy, named)
            .is_err()
    );
    assert!(sql.query_one(
        "SELECT NOT (EXISTS (SELECT 1 FROM flow_native_v1.invocation)
                  OR EXISTS (SELECT 1 FROM flow_native_v1.worker)
                  OR EXISTS (SELECT 1 FROM flow_native_v1.placement_policy)
                  OR EXISTS (SELECT 1 FROM flow_native_v1.placement_head WHERE installed_preview)
                  OR EXISTS (SELECT 1 FROM flow_native_v1.local_preview_v1 WHERE ordinary_inputs_sealed))",
        &[],
    ).unwrap().get::<_, bool>(0));
    sql.batch_execute("DROP TRIGGER reject_named_install ON flow_native_v1.invocation")
        .unwrap();
    let (first, workers) = store
        .configure_local_named_placement(&tasks, &bindings, None, &policy, named)
        .unwrap();
    assert_eq!(first, 1);
    let mut original = store
        .claim_stock_named_producer(&producer, &pinned, &workers["worker"], 60_000)
        .unwrap()
        .unwrap();
    let (head, new_workers) = store
        .configure_local_named_placement(&tasks, &bindings, Some(first), &policy, named)
        .unwrap();
    assert_eq!(head, 2);
    let path = socket.parent().unwrap().join(&db);
    DirBuilder::new().mode(0o700).create(&path).unwrap();
    let cas = LocalArtifacts::initialize(&path, NAMESPACE).unwrap();
    for (writer, bytes) in original
        .writers()
        .unwrap()
        .into_iter()
        .zip([b"false".as_slice(), b"42"])
    {
        File::from(writer).write_all(bytes).unwrap();
    }
    original
        .install(
            &BTreeMap::from([("a".into(), 5), ("b".into(), 2)]),
            &cas,
            deadline(),
        )
        .unwrap();
    let receipt = store
        .complete_local_named_staged(&original, &cas, deadline())
        .unwrap();
    assert_eq!(
        store
            .complete_local_named_staged(&original, &cas, deadline())
            .unwrap(),
        receipt
    );
    assert!(matches!(
        store.claim_stock_named_consumer(&consumer, &input, &workers["worker"], 60_000),
        Err(flow_store_postgres::Error::PlacementDenied(
            flow_store_postgres::PlacementDenial::WorkerNotAccepted
        ))
    ));
    let claim = store
        .claim_stock_named_consumer(&consumer, &input, &new_workers["worker"], 60_000)
        .unwrap()
        .unwrap();
    assert_eq!(claim.admission().fence.epoch, 1);
    for (task, revision) in [("producer", first), ("consumer", head)] {
        let found = store
            .discover_local_preview_placement(task)
            .unwrap()
            .unwrap();
        assert_eq!(found.attempts[0].placement_revision, revision);
    }
    assert!(
        store
            .configure_local_named_placement(&tasks, &bindings, Some(first), &policy, named)
            .is_err()
    );
}

#[cfg(target_os = "linux")]
#[test]
#[ignore = "requires a dedicated disposable PostgreSQL cluster via M402_ISOLATED_PG_SOCKET"]
fn stock_named_local_fence_and_metadata_replay() {
    use flow_model::native_task::{Cancellation, Rejection};
    use flow_store::{
        native_artifacts::LocalArtifacts,
        native_task::{
            LocalNamedInput,
            local_preview::{
                NAMESPACE, RUN, failed_outcome, input_bindings_digest, output_contract,
            },
        },
    };
    use std::{
        collections::BTreeMap,
        fs::{self, DirBuilder, File},
        io::Write,
        os::unix::fs::DirBuilderExt,
    };

    let socket_dir = fixture_socket_directory();
    let socket = socket_dir.as_path();
    let db = format!("m402_named_local_{}", std::process::id());
    let mut cluster = connect(socket, "postgres");
    cluster
        .batch_execute(&format!("CREATE DATABASE {db}"))
        .unwrap();
    let mut store = PostgresTasks::initialize_local_preview(connect(socket, &db)).unwrap();
    let pinned = contract(8);
    let definition = blob_digest(b"definition");
    let producer = Invocation {
        id: InvocationId {
            run: RUN.into(),
            revision: definition.clone(),
            task: "producer".into(),
        },
        definition,
        inputs: input_bindings_digest(&BTreeMap::new()).unwrap(),
        output_contract: pinned.digest(),
        loss_policy: LossPolicy::Hold,
    };
    let input = LocalNamedInput::new_stock("value", &producer.id, &pinned, "b").unwrap();
    let consumer = Invocation {
        id: InvocationId {
            task: "consumer".into(),
            ..producer.id.clone()
        },
        inputs: input.digest(),
        output_contract: output_contract(),
        ..producer.clone()
    };
    let deps = [(&consumer, &input)];
    store
        .submit_stock_named_dependencies(&producer, &pinned, &deps)
        .unwrap();
    let worker = store.register_worker("worker").unwrap();
    assert!(store.claim(&producer.id, &worker, 60_000).is_err());
    assert!(
        store
            .claim_stock_named_consumer(&consumer, &input, &worker, 60_000)
            .unwrap()
            .is_none()
    );
    let mut attempt = store
        .claim_stock_named_producer(&producer, &pinned, &worker, 60_000)
        .unwrap()
        .unwrap();
    let path = socket.parent().unwrap().join(&db);
    DirBuilder::new().mode(0o700).create(&path).unwrap();
    let cas = LocalArtifacts::initialize(&path, NAMESPACE).unwrap();
    let mut writers = attempt.writers().unwrap().into_iter().map(File::from);
    writers.next().unwrap().write_all(b"false").unwrap();
    writers.next().unwrap().write_all(b"42").unwrap();
    attempt
        .install(
            &BTreeMap::from([("a".into(), 5), ("b".into(), 2)]),
            &cas,
            deadline(),
        )
        .unwrap();
    let success = attempt.expected_completion(true, None).unwrap();
    assert!(
        store
            .complete_named_bundle(
                &success,
                attempt.installed_bundle().unwrap(),
                &NamedReturnStorage::default().with_local(&cas),
                8,
                deadline(),
            )
            .is_err()
    );
    let failure = attempt.expected_completion(false, None).unwrap();
    assert!(store.complete(&failure).is_err());
    assert!(store.pending_outcomes(10).unwrap().is_empty());

    let mut sql = connect(socket, &db);
    sql.batch_execute("CREATE FUNCTION flow_native_v1.reject_test_acceptance() RETURNS trigger
        LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected'; END; $$;
        CREATE TRIGGER reject_test_acceptance AFTER UPDATE OF state ON flow_native_v1.invocation
        FOR EACH ROW WHEN (NEW.state = 'complete') EXECUTE FUNCTION flow_native_v1.reject_test_acceptance()").unwrap();
    assert!(
        store
            .complete_local_named_staged(&attempt, &cas, deadline())
            .is_err()
    );
    assert!(store.pending_outcomes(10).unwrap().is_empty());
    assert!(
        !store
            .retains_local_named_attempt(&attempt, &success)
            .unwrap()
    );
    sql.batch_execute("DROP TRIGGER reject_test_acceptance ON flow_native_v1.invocation")
        .unwrap();
    let receipt = store
        .complete_local_named_staged(&attempt, &cas, deadline())
        .unwrap();
    fs::rename(&path, path.with_extension("offline")).unwrap();
    assert_eq!(
        store
            .complete_local_named_staged(&attempt, &cas, Instant::now())
            .unwrap(),
        receipt
    );
    assert!(
        store
            .retains_local_named_attempt(&attempt, &success)
            .unwrap()
    );
    assert_eq!(store.pending_outcomes(10).unwrap(), [success.commit]);

    assert!(store.claim(&consumer.id, &worker, 60_000).is_err());
    let claimed = store
        .claim_stock_named_consumer(&consumer, &input, &worker, 60_000)
        .unwrap()
        .unwrap();
    assert_eq!(
        claimed.admission().predecessors[0].commit,
        receipt.completion.commit
    );
    assert_eq!(claimed.argument().1.blob_digest(), blob_digest(b"42"));
    assert_eq!(
        store.cancel(&consumer.id).unwrap(),
        Cancellation::HeldForRecovery
    );
    let result = store.complete_local_named_consumer(&claimed, None, None);
    assert!(matches!(
        result,
        Err(flow_store_postgres::Error::Rejected(Rejection::Stale))
    ));
    let failure = claimed.expected_completion(None, None);
    assert_eq!(failure.outcome, failed_outcome());
    assert!(store.lookup(&failure.commit).unwrap().is_none());
    assert!(
        store
            .claim_stock_named_consumer(&consumer, &input, &worker, 60_000)
            .unwrap()
            .is_none()
    );
    let original = store.deployment();
    assert!(matches!(
        PostgresTasks::stage_restore(&mut sql, original),
        Err(flow_store_postgres::Error::UnsupportedFormat)
    ));
    // No public deactivation is available for this hold. Force an inactive
    // fixture cut to exercise the generic restore and passive outbox gates.
    sql.batch_execute("UPDATE flow_native_v1.deployment SET active = false")
        .unwrap();
    let fresh = Deployment {
        namespace: original.namespace.clone(),
        incarnation: "named-generic-restore".into(),
    };
    assert!(matches!(
        PostgresTasks::validate_restore(&mut sql, original),
        Err(flow_store_postgres::Error::UnsupportedFormat)
    ));
    assert!(matches!(
        PostgresTasks::activate_restore(&mut sql, original, &fresh),
        Err(flow_store_postgres::Error::UnsupportedFormat)
    ));
    assert!(matches!(
        store.pending_outcomes(10),
        Err(flow_store_postgres::Error::Rejected(Rejection::Inactive))
    ));
    drop((store, sql));
    cluster
        .batch_execute(&format!("DROP DATABASE {db}"))
        .unwrap();
    fs::remove_dir_all(path.with_extension("offline")).unwrap();
}

struct Reader<F> {
    mode: Cell<bool>,
    calls: Cell<usize>,
    on_open: F,
}
impl<F: Fn()> S3VersionReader for Reader<F> {
    type Body = &'static [u8];
    fn workspace(&self) -> &str {
        WS
    }
    fn bucket(&self) -> &str {
        BUCKET
    }
    fn get_version(
        &self,
        _: &str,
        version: &str,
        _: u64,
        _: Instant,
    ) -> Result<S3VersionRead<Self::Body>, S3VersionReadError> {
        self.calls.set(self.calls.get() + 1);
        (self.on_open)();
        let body = match version {
            "version-a" => &b"1"[..],
            "version-b" => &b"2"[..],
            _ => panic!("unexpected version"),
        };
        let returned = if version == "version-b" && self.mode.get() {
            "wrong-version"
        } else {
            version
        };
        Ok(S3VersionRead {
            returned_version_id: Some(returned.into()),
            body,
        })
    }
}

#[test]
#[ignore = "requires a dedicated disposable PostgreSQL cluster via M402_ISOLATED_PG_SOCKET"]
fn native_named_acceptance_postgres() {
    let socket_dir = fixture_socket_directory();
    let socket = socket_dir.as_path();
    let mut cluster = connect(socket, "postgres");
    let db = format!("m402_named_source_{}", std::process::id());
    let copy_db = format!("m402_named_copy_{}", std::process::id());
    cluster
        .batch_execute(&format!("CREATE DATABASE {db}"))
        .unwrap();
    let mut sql = connect(socket, &db);
    let deployment = Deployment {
        namespace: WS.into(),
        incarnation: "named-deployment".into(),
    };
    PostgresTasks::initialize(&mut sql, &deployment).unwrap();
    let mut store = PostgresTasks::attach(connect(socket, &db), deployment.clone()).unwrap();
    let pinned = contract(2);
    let changed = contract(3);
    let inv = Invocation {
        id: InvocationId {
            run: "named".into(),
            revision: "run-revision".into(),
            task: "producer".into(),
        },
        definition: blob_digest(b"definition"),
        inputs: blob_digest(b"inputs"),
        output_contract: pinned.digest(),
        loss_policy: LossPolicy::Hold,
    };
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
    let a = reference(b"1", "version-a");
    let b = reference(b"2", "version-b");
    let bundle = proposal(&pinned, &a, &b);
    let request = Completion {
        fence,
        commit: "named-ok".into(),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    assert!(store.complete(&request).is_err());
    let reader = Reader {
        mode: Cell::new(true),
        calls: Cell::new(0),
        on_open: || {},
    };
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
                    .complete_s3_bundle(&attempt, &single, &reader, 2, deadline())
                    .is_err()
            );
        } else {
            assert!(store.complete_bundle(&attempt, &single).is_err());
        }
    }
    assert!(sql.execute("INSERT INTO flow_native_v1.acceptance (commit_id,run,revision,task,attempt,succeeded,outcome) VALUES ('old-writer','named','run-revision','producer',$1,true,$2)", &[&request.fence.attempt,&request.outcome]).is_err());
    assert!(NamedReturnBundle::new_named(WS, &pinned, vec![("a".into(), a.clone())]).is_err());
    let storage = NamedReturnStorage::default().with_s3(&reader);
    let wrong_bundle = proposal(&changed, &a, &b);
    let mut wrong_request = request.clone();
    wrong_request.outcome = wrong_bundle.outcome_digest();
    reader.calls.set(0);
    assert!(
        store
            .complete_named_bundle(&wrong_request, &wrong_bundle, &storage, 2, deadline())
            .is_err()
    );
    assert_eq!(reader.calls.get(), 0);
    assert!(
        store
            .complete_named_bundle(&request, &bundle, &storage, 2, deadline())
            .is_err()
    );
    assert_eq!(reader.calls.get(), 2);
    assert!(store.pending_outcomes(10).unwrap().is_empty());
    assert!(store.lookup(&request.commit).unwrap().is_none());
    reader.mode.set(false);
    // Simulate pin corruption between preflight and the locked acceptance;
    // the internally valid new bytes and pin cannot accept the old proof.
    let pin_writer = std::cell::RefCell::new(connect(socket, &db));
    let pin_reader = Reader {
        mode: Cell::new(false),
        calls: Cell::new(0),
        on_open: || {
            pin_writer.borrow_mut().execute(
                "UPDATE flow_native_v1.invocation SET named_returns = $1, output_contract = $2 WHERE run = 'named'",
                &[&changed.canonical_bytes(), &changed.digest()],
            ).unwrap();
        },
    };
    assert!(
        store
            .complete_named_bundle(
                &request,
                &bundle,
                &NamedReturnStorage::default().with_s3(&pin_reader),
                2,
                deadline()
            )
            .is_err()
    );
    assert_eq!(pin_reader.calls.get(), 2);
    assert!(store.lookup(&request.commit).unwrap().is_none());
    assert!(store.pending_outcomes(10).unwrap().is_empty());
    drop(pin_writer);
    sql.execute("UPDATE flow_native_v1.invocation SET named_returns = $1, output_contract = $2 WHERE run = 'named'", &[&pinned.canonical_bytes(), &pinned.digest()]).unwrap();
    sql.batch_execute("CREATE FUNCTION flow_native_v1.refuse_named() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected'; END; $$;
      CREATE TRIGGER refuse_named AFTER UPDATE OF state ON flow_native_v1.invocation FOR EACH ROW WHEN (NEW.state = 'complete') EXECUTE FUNCTION flow_native_v1.refuse_named();").unwrap();
    assert!(
        store
            .complete_named_bundle(&request, &bundle, &storage, 2, deadline())
            .is_err()
    );
    assert!(store.lookup(&request.commit).unwrap().is_none());
    assert!(store.pending_outcomes(10).unwrap().is_empty());
    sql.batch_execute("DROP TRIGGER refuse_named ON flow_native_v1.invocation; DROP FUNCTION flow_native_v1.refuse_named()").unwrap();
    let receipt = store
        .complete_named_bundle(&request, &bundle, &storage, 2, deadline())
        .unwrap();
    assert_eq!(store.pending_outcomes(10).unwrap(), ["named-ok"]);
    assert!(store.lookup_bundle(&request.commit).unwrap().is_none());

    let mut stale = inv.clone();
    stale.id.run = "stale".into();
    store.submit_named_returns(&stale, &pinned).unwrap();
    let stale_request = Completion {
        fence: store
            .claim(&stale.id, &worker, 60_000)
            .unwrap()
            .unwrap()
            .fence,
        commit: "stale".into(),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    let cancelling_reader = Reader {
        mode: Cell::new(false),
        calls: Cell::new(0),
        on_open: || {
            let mut other =
                PostgresTasks::attach(connect(socket, &db), deployment.clone()).unwrap();
            other.cancel(&stale.id).unwrap();
        },
    };
    assert!(
        store
            .complete_named_bundle(
                &stale_request,
                &bundle,
                &NamedReturnStorage::default().with_s3(&cancelling_reader),
                2,
                deadline()
            )
            .is_err()
    );
    assert_eq!(cancelling_reader.calls.get(), 2);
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
    drop(store);
    drop(sql);
    cluster
        .batch_execute(&format!("CREATE DATABASE {copy_db} TEMPLATE {db}"))
        .unwrap();
    let mut copy = connect(socket, &copy_db);
    PostgresTasks::stage_restore(&mut copy, &deployment).unwrap();
    PostgresTasks::validate_restore(&mut copy, &deployment).unwrap();
    let mut restored =
        PostgresTasks::attach(connect(socket, &copy_db), deployment.clone()).unwrap();
    assert_eq!(
        restored.lookup_named_bundle("named-ok").unwrap(),
        Some((receipt, bundle.clone()))
    );
    assert!(
        restored
            .complete_named_bundle(&request, &bundle, &no_storage, 0, Instant::now())
            .is_err()
    );
    copy.execute(
        "UPDATE flow_native_v1.invocation SET named_returns = $1 WHERE run = 'named'",
        &[&changed.canonical_bytes()],
    )
    .unwrap();
    assert!(restored.lookup_named_bundle("named-ok").is_err());
    assert!(PostgresTasks::validate_restore(&mut copy, &deployment).is_err());
    copy.execute(
        "UPDATE flow_native_v1.invocation SET named_returns = $1 WHERE run = 'named'",
        &[&pinned.canonical_bytes()],
    )
    .unwrap();
    let mut noncanonical = bundle.canonical_bytes().to_vec();
    noncanonical.push(b' ');
    copy.execute(
        "UPDATE flow_native_v1.acceptance SET bundle = $1",
        &[&noncanonical],
    )
    .unwrap();
    assert!(PostgresTasks::validate_restore(&mut copy, &deployment).is_err());
}

#[test]
#[ignore = "requires a dedicated disposable PostgreSQL cluster via M402_ISOLATED_PG_SOCKET"]
fn native_named_pin_and_trigger_integrity_postgres() {
    use flow_store_postgres::Error;
    let socket_dir = fixture_socket_directory();
    let socket = socket_dir.as_path();
    let mut cluster = connect(socket, "postgres");
    let db = format!("m402_review_source_{}", std::process::id());
    cluster
        .batch_execute(&format!("CREATE DATABASE {db}"))
        .unwrap();
    let mut sql = connect(socket, &db);
    let deployment = Deployment {
        namespace: WS.into(),
        incarnation: "named-integrity".into(),
    };
    PostgresTasks::initialize(&mut sql, &deployment).unwrap();
    let trigger = |name: &str, sql: &mut Client| -> String {
        sql.query_one("SELECT pg_get_triggerdef(oid) FROM pg_trigger WHERE tgrelid = 'flow_native_v1.acceptance'::regclass AND tgname = $1", &[&name]).unwrap().get(0)
    };
    let function = |name: &str, sql: &mut Client| -> String {
        sql.query_one("SELECT pg_get_functiondef(to_regprocedure($1))", &[&name])
            .unwrap()
            .get(0)
    };
    let named = trigger("acceptance_named_bundle", &mut sql);
    let outbox = trigger("accepted_outbox", &mut sql);
    let guard = function("flow_native_v1.require_named_bundle()", &mut sql);
    let enqueue = function("flow_native_v1.enqueue_outcome()", &mut sql);
    let assert_attach_refused = || {
        assert!(matches!(
            PostgresTasks::attach(connect(socket, &db), deployment.clone()),
            Err(Error::UnsupportedFormat)
        ));
    };
    for (name, original, substitute) in [
        (
            "accepted_outbox",
            &outbox,
            "CREATE TRIGGER accepted_outbox AFTER UPDATE ON flow_native_v1.acceptance FOR EACH ROW EXECUTE FUNCTION flow_native_v1.enqueue_outcome()",
        ),
        (
            "accepted_outbox",
            &outbox,
            "CREATE TRIGGER accepted_outbox AFTER INSERT ON flow_native_v1.acceptance FOR EACH ROW WHEN (NEW.succeeded) EXECUTE FUNCTION flow_native_v1.enqueue_outcome()",
        ),
        (
            "acceptance_named_bundle",
            &named,
            "CREATE TRIGGER acceptance_named_bundle BEFORE INSERT ON flow_native_v1.acceptance FOR EACH ROW WHEN (NOT NEW.succeeded) EXECUTE FUNCTION flow_native_v1.require_named_bundle()",
        ),
        (
            "acceptance_named_bundle",
            &named,
            "CREATE TRIGGER acceptance_named_bundle AFTER INSERT ON flow_native_v1.acceptance FOR EACH ROW WHEN (NEW.succeeded) EXECUTE FUNCTION flow_native_v1.require_named_bundle()",
        ),
    ] {
        sql.batch_execute(&format!("DROP TRIGGER {name} ON flow_native_v1.acceptance"))
            .unwrap();
        assert_attach_refused();
        sql.batch_execute(substitute).unwrap();
        assert_attach_refused();
        sql.batch_execute(&format!(
            "DROP TRIGGER {name} ON flow_native_v1.acceptance; {original}"
        ))
        .unwrap();
    }
    let bad_guard = "CREATE OR REPLACE FUNCTION flow_native_v1.require_named_bundle() RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog AS $$BEGIN RETURN NEW; END;$$";
    let bad_enqueue = "CREATE OR REPLACE FUNCTION flow_native_v1.enqueue_outcome() RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog AS $$BEGIN RETURN NULL; END;$$";
    for (substitute, original) in [(bad_guard, guard.as_str()), (bad_enqueue, enqueue.as_str())] {
        sql.batch_execute(substitute).unwrap(); // preserves the function OID
        assert_attach_refused();
        sql.batch_execute(original).unwrap();
    }
    let wrong_target = enqueue.replace("outcome_outbox", "outcome_outb0x");
    assert_eq!(wrong_target.len(), enqueue.len());
    sql.batch_execute(&wrong_target).unwrap();
    assert_attach_refused();
    sql.batch_execute(&enqueue).unwrap();
    sql.batch_execute("ALTER TABLE flow_native_v1.acceptance DISABLE TRIGGER accepted_outbox")
        .unwrap();
    assert_attach_refused();
    sql.batch_execute("ALTER TABLE flow_native_v1.acceptance ENABLE TRIGGER accepted_outbox")
        .unwrap();
    let mut store = PostgresTasks::attach(connect(socket, &db), deployment.clone()).unwrap();
    let pinned = contract(2);
    let inv = Invocation {
        id: InvocationId {
            run: "ordinary".into(),
            revision: "revision".into(),
            task: "producer".into(),
        },
        definition: blob_digest(b"definition"),
        inputs: blob_digest(b"input"),
        output_contract: pinned.digest(),
        loss_policy: LossPolicy::Hold,
    };
    let worker = store.register_worker("worker").unwrap();
    store.submit(&inv).unwrap();
    let bundle = ResultBundle::new(
        WS,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Bool(false)),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    let ordinary = Completion {
        fence: store
            .claim(&inv.id, &worker, 60_000)
            .unwrap()
            .unwrap()
            .fence,
        commit: "ordinary-ok".into(),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    assert_eq!(
        store.complete_bundle(&ordinary, &bundle).unwrap(),
        store.lookup(&ordinary.commit).unwrap().unwrap()
    );
    assert_eq!(store.pending_outcomes(8).unwrap(), ["ordinary-ok"]);
    let mut work = Vec::new();
    for run in ["pending", "failed"] {
        let mut invocation = inv.clone();
        invocation.id.run = run.into();
        store.submit_named_returns(&invocation, &pinned).unwrap();
        let request = Completion {
            fence: store
                .claim(&invocation.id, &worker, 60_000)
                .unwrap()
                .unwrap()
                .fence,
            commit: run.into(),
            status: OutcomeStatus::Failed,
            outcome: blob_digest(b"failure"),
        };
        if run == "failed" {
            store.complete(&request).unwrap();
            assert!(store.lookup(&request.commit).unwrap().is_some());
            assert!(
                store
                    .lookup_named_bundle(&request.commit)
                    .unwrap()
                    .is_none()
            );
        }
        work.push((invocation, request));
    }
    assert!(
        sql.execute(
            "UPDATE flow_native_v1.invocation SET named_returns = NULL WHERE named_only",
            &[]
        )
        .is_err()
    );
    // Test-only relaxation of the SQL constraint: exercise the independent
    // application check on bad retained rows rather than testing CHECK twice.
    sql.batch_execute("ALTER TABLE flow_native_v1.invocation DROP CONSTRAINT invocation_named_returns_v4;
        ALTER TABLE flow_native_v1.invocation ADD CONSTRAINT invocation_named_returns_v4 CHECK (true)").unwrap();
    for (invocation, original) in &work {
        sql.execute(
            "UPDATE flow_native_v1.invocation SET named_returns = NULL WHERE run = $1",
            &[&invocation.id.run],
        )
        .unwrap();
        if original.commit == "pending" {
            let mut request = original.clone();
            request.status = OutcomeStatus::Succeeded;
            assert!(store.submit(invocation).is_err());
            assert!(store.submit_named_returns(invocation, &pinned).is_err());
            assert!(store.complete(&request).is_err());
            request.outcome = bundle.outcome_digest();
            assert!(store.complete_bundle(&request, &bundle).is_err());
            assert!(store.lookup(&request.commit).unwrap().is_none());
        } else {
            assert!(store.complete(original).is_err());
            assert!(store.lookup(&original.commit).is_err());
            assert!(store.lookup_bundle(&original.commit).is_err());
            assert!(store.lookup_named_bundle(&original.commit).is_err());
        }
        sql.execute(
            "UPDATE flow_native_v1.invocation SET named_returns = $1 WHERE run = $2",
            &[&pinned.canonical_bytes(), &invocation.id.run],
        )
        .unwrap();
    }
    assert_eq!(
        store.pending_outcomes(8).unwrap(),
        ["failed", "ordinary-ok"]
    );
    drop(store);
    drop(sql);
    let copy_db = format!("m402_review_clone_{}", std::process::id());
    cluster
        .batch_execute(&format!("CREATE DATABASE {copy_db} TEMPLATE {db}"))
        .unwrap();
    let mut copy = connect(socket, &copy_db);
    // Malformed schemas are refused both before staging and after staging an
    // otherwise valid copy. No call here activates a deployment.
    copy.batch_execute(bad_guard).unwrap();
    assert!(matches!(
        PostgresTasks::stage_restore(&mut copy, &deployment),
        Err(Error::UnsupportedFormat)
    ));
    copy.batch_execute(&guard).unwrap();
    PostgresTasks::stage_restore(&mut copy, &deployment).unwrap();
    PostgresTasks::validate_restore(&mut copy, &deployment).unwrap();
    copy.batch_execute(bad_enqueue).unwrap();
    assert!(matches!(
        PostgresTasks::validate_restore(&mut copy, &deployment),
        Err(Error::UnsupportedFormat)
    ));
    copy.batch_execute(&enqueue).unwrap();
    for (invocation, _) in work {
        copy.execute(
            "UPDATE flow_native_v1.invocation SET named_returns = NULL WHERE run = $1",
            &[&invocation.id.run],
        )
        .unwrap();
        assert!(matches!(
            PostgresTasks::validate_restore(&mut copy, &deployment),
            Err(Error::Invariant)
        ));
        copy.execute(
            "UPDATE flow_native_v1.invocation SET named_returns = $1 WHERE run = $2",
            &[&pinned.canonical_bytes(), &invocation.id.run],
        )
        .unwrap();
    }
    PostgresTasks::validate_restore(&mut copy, &deployment).unwrap();
}
