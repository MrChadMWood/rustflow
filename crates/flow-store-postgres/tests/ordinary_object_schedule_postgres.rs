//! Control-only `all_done` joins and absolute task cutoffs in a fresh
//! unconfigured runner-managed object graph on PostgreSQL, with classified
//! retries on other tasks.
#![cfg(all(target_os = "linux", feature = "unix-control"))]

use std::{
    collections::BTreeMap,
    fs::DirBuilder,
    os::unix::fs::DirBuilderExt,
    path::PathBuf,
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use flow_model::{
    artifact_ref::ArtifactRef,
    identity::blob_digest,
    native_task::{
        Completion, Invocation, InvocationId, LossPolicy, OutcomeStatus, Rejection, TaskCommands,
    },
    ordinary_object::{CodecId, ObjectCodec, ObjectFailure, ObjectPlan},
    ordinary_retry::RetryPolicy,
    preview_submission::{PreviewSubmission, TerminalRule, TerminalRules},
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};
use flow_store::{
    native_artifacts::LocalArtifacts,
    native_task::local_preview::{NAMESPACE, RUN, TaskState, input_bindings_digest},
};
use flow_store_postgres::{Error, ManagedObjectStorage, PostgresTasks};
use postgres::{Client, Config, NoTls};

#[path = "support/versioned_bucket.rs"]
mod versioned_bucket;
use versioned_bucket::VersionedBucket;

fn connect(url: &str) -> Client {
    let mut config: Config = url.parse().expect("local fixture config");
    config
        .connect_timeout(Duration::from_secs(5))
        .options("-c lock_timeout=3000 -c statement_timeout=10000");
    config.connect(NoTls).expect("local fixture connection")
}

fn call<T>(result: Result<T, Error>) -> T {
    match result {
        Err(Error::Database(err)) => panic!("fixture query failed: {:?}", err.as_db_error()),
        result => result.unwrap(),
    }
}

struct Scratch(PathBuf);

impl Scratch {
    fn new(label: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "rustflow-pg-object-schedule-{label}-{}",
            std::process::id()
        ));
        DirBuilder::new().mode(0o700).create(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn plan() -> ObjectPlan {
    let json = ObjectCodec {
        id: CodecId::Json,
        version: 1,
        max_bytes: 64,
        module: None,
    };
    ObjectPlan {
        outputs: BTreeMap::from([("failing".into(), json.clone()), ("producer".into(), json)]),
    }
}

fn tasks<const N: usize>(names: [&str; N], objects: &ObjectPlan) -> [Invocation; N] {
    let revision = blob_digest(b"scheduled object graph");
    let contract = PostgresTasks::local_json_output_contract(objects);
    names.map(|name| Invocation {
        id: InvocationId {
            run: RUN.into(),
            revision: revision.clone(),
            task: name.into(),
        },
        definition: revision.clone(),
        inputs: blob_digest(name.as_bytes()),
        output_contract: contract.clone(),
        loss_policy: LossPolicy::Hold,
    })
}

fn accept_object(
    store: &mut PostgresTasks,
    cas: &LocalArtifacts,
    completion_fence: flow_model::native_task::Fence,
    bytes: &[u8],
) -> Result<Completion, Error> {
    let deadline = Instant::now() + Duration::from_secs(5);
    let reference = cas.install(bytes, 64, deadline).unwrap();
    let bundle = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Artifact(reference)),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    let completion = Completion {
        commit: format!("accepted-{}", completion_fence.invocation.task),
        fence: completion_fence,
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    store.complete_local_bundle(&completion, &bundle, cas, 64, deadline)?;
    Ok(completion)
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

fn reader(url: &str) -> PostgresTasks {
    let mut read = connect(url);
    read.batch_execute("SET default_transaction_read_only = on")
        .unwrap();
    PostgresTasks::open_local_preview(read).unwrap()
}

#[test]
#[ignore = "requires a dedicated fresh disposable PostgreSQL 16+ database"]
fn object_join_bootstraps_with_its_rules_and_settles_on_object_outcomes() {
    let url = std::env::var("RUSTFLOW_TEST_POSTGRES_OBJECT_JOIN").expect("fresh fixture config");
    let objects = plan();
    let [failing, producer, mut join] = tasks(["failing", "producer", "join"], &objects);
    join.inputs = input_bindings_digest(&BTreeMap::new()).unwrap();
    let parents = ["failing".to_owned(), "producer".to_owned()];
    let graph = [
        PreviewSubmission {
            invocation: &failing,
            predecessors: &[],
            retry: None,
        },
        PreviewSubmission {
            invocation: &producer,
            predecessors: &[],
            retry: None,
        },
        PreviewSubmission {
            invocation: &join,
            predecessors: &parents,
            retry: None,
        },
    ];
    let rules = TerminalRules::from([("join".into(), TerminalRule::AllDone)]);
    let none = BTreeMap::new();
    // Hook rules, cutoffs on absent tasks and rules on a root create no
    // state.
    for (refused, deadlines) in [
        (
            TerminalRules::from([("join".into(), TerminalRule::OnFailure)]),
            none.clone(),
        ),
        (rules.clone(), BTreeMap::from([("absent".into(), 1)])),
        (
            TerminalRules::from([("producer".into(), TerminalRule::AllDone)]),
            none.clone(),
        ),
    ] {
        assert!(
            PostgresTasks::initialize_local_object_schedule(
                connect(&url),
                ManagedObjectStorage::LocalCas,
                &graph,
                &objects,
                None,
                &refused,
                &deadlines,
            )
            .is_err()
        );
    }
    let fresh: bool = connect(&url)
        .query_one(
            "SELECT pg_catalog.to_regnamespace('flow_native_v1') IS NULL",
            &[],
        )
        .unwrap()
        .get(0);
    assert!(fresh, "a refused bootstrap must leave the database empty");

    let mut store = call(PostgresTasks::initialize_local_object_schedule(
        connect(&url),
        ManagedObjectStorage::LocalCas,
        &graph,
        &objects,
        None,
        &rules,
        &none,
    ));
    // A second install, or a join installed after bootstrap, is refused.
    assert!(
        store
            .submit_local_object_schedule(&graph, &objects, None, &rules, &none)
            .is_err()
    );
    let scratch = Scratch::new("join");
    let cas = LocalArtifacts::initialize(&scratch.0, NAMESPACE).unwrap();
    let worker = call(store.register_worker("join-worker"));
    assert!(call(store.claim(&join.id, &worker, 60_000)).is_none());
    let root = call(store.claim(&producer.id, &worker, 60_000)).unwrap();
    let produced = call(accept_object(&mut store, &cas, root.fence, b"[6]"));
    assert!(call(store.claim(&join.id, &worker, 60_000)).is_none());
    let stage = call(store.claim(&failing.id, &worker, 60_000)).unwrap();
    let failure = Completion {
        fence: stage.fence,
        commit: "object-encode-failure".into(),
        status: OutcomeStatus::Failed,
        outcome: ObjectFailure::Encode.digest(),
    };
    call(store.complete(&failure));
    let joined = call(store.claim(&join.id, &worker, 60_000)).unwrap();
    assert_eq!(
        joined
            .predecessors
            .iter()
            .map(|parent| (parent.task.as_str(), parent.commit.as_str()))
            .collect::<Vec<_>>(),
        [
            ("failing", failure.commit.as_str()),
            ("producer", produced.commit.as_str()),
        ]
    );
    // The join has no codec entry: an object return is refused, and it
    // returns an inline scalar instead.
    assert!(accept_object(&mut store, &cas, joined.fence.clone(), b"{}").is_err());
    let scalar = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Null),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    let done = Completion {
        fence: joined.fence,
        commit: "accepted-join".into(),
        status: OutcomeStatus::Succeeded,
        outcome: scalar.outcome_digest(),
    };
    call(store.complete_bundle(&done, &scalar));

    let read = reader(&url);
    let snapshot = call(read.verify_local_object_schedule(&graph, &objects, None, &rules, &none));
    let states: BTreeMap<_, _> = snapshot
        .iter()
        .map(|task| (task.name.as_str(), (&task.state, task.terminal_rule)))
        .collect();
    assert!(matches!(
        states["failing"],
        (
            TaskState::ObjectFailed {
                stage: ObjectFailure::Encode,
                ..
            },
            None
        )
    ));
    assert!(matches!(
        states["producer"],
        (TaskState::ObjectSucceeded { .. }, None)
    ));
    assert!(matches!(
        states["join"],
        (TaskState::Succeeded { .. }, Some(TerminalRule::AllDone))
    ));
    for (rules, deadlines) in [
        (TerminalRules::new(), none.clone()),
        (rules.clone(), BTreeMap::from([("join".into(), 1)])),
    ] {
        assert!(
            read.verify_local_object_schedule(&graph, &objects, None, &rules, &deadlines)
                .is_err()
        );
    }
    let mut admin = connect(&url);
    let inspected = call(PostgresTasks::inspect_local_preview(&mut admin));
    assert_eq!(inspected.tasks.len(), 3);
    assert!(
        admin
            .execute("DELETE FROM flow_native_v1.preview_all_done", &[])
            .is_err()
    );
}

#[test]
#[ignore = "requires a dedicated fresh disposable PostgreSQL 16+ database"]
fn object_cutoff_bounds_admission_lease_and_managed_acceptance() {
    let url =
        std::env::var("RUSTFLOW_TEST_POSTGRES_OBJECT_DEADLINE").expect("fresh fixture config");
    let objects = plan();
    let [expired, failing, producer, consumer] =
        tasks(["expired", "failing", "producer", "consumer"], &objects);
    let parents = ["producer".to_owned()];
    let graph = [&expired, &failing, &producer, &consumer].map(|invocation| PreviewSubmission {
        invocation,
        predecessors: if invocation.id.task == "consumer" {
            &parents
        } else {
            &[]
        },
        retry: None,
    });
    let start = now_ms();
    let cutoff = start + 1_500;
    let deadlines = BTreeMap::from([
        ("expired".into(), 1),
        ("failing".into(), cutoff),
        ("producer".into(), start + 600_000),
    ]);
    let rules = TerminalRules::new();
    let mut store = call(PostgresTasks::initialize_local_preview(connect(&url)));
    for refused in [
        BTreeMap::from([("producer".into(), 0)]),
        BTreeMap::from([("absent".into(), cutoff)]),
    ] {
        assert!(matches!(
            store.submit_local_object_schedule(&graph, &objects, None, &rules, &refused),
            Err(Error::Rejected(Rejection::Invalid))
        ));
    }
    call(store.submit_local_object_schedule(&graph, &objects, None, &rules, &deadlines));
    let scratch = Scratch::new("deadline");
    let cas = LocalArtifacts::initialize(&scratch.0, NAMESPACE).unwrap();
    let worker = call(store.register_worker("deadline-worker"));
    assert!(call(store.claim(&expired.id, &worker, 60_000)).is_none());
    let short = call(store.claim(&failing.id, &worker, 600_000)).unwrap();
    assert!(short.lease_until_ms <= cutoff);
    let root = call(store.claim(&producer.id, &worker, 60_000)).unwrap();
    let produced = call(accept_object(&mut store, &cas, root.fence, b"[1]"));
    let dependent = call(store.claim(&consumer.id, &worker, 60_000)).unwrap();
    assert_eq!(dependent.predecessors[0].commit, produced.commit);

    while now_ms() <= cutoff + 50 {
        thread::sleep(Duration::from_millis(50));
    }
    assert!(accept_object(&mut store, &cas, short.fence, b"[2]").is_err());

    let read = reader(&url);
    let snapshot =
        call(read.verify_local_object_schedule(&graph, &objects, None, &rules, &deadlines));
    let mut changed = deadlines.clone();
    changed.insert("producer".into(), start + 600_001);
    assert!(
        read.verify_local_object_schedule(&graph, &objects, None, &rules, &changed)
            .is_err()
    );
    assert!(read.verify_local_json_plan(&graph, &objects).is_err());
    let states: BTreeMap<_, _> = snapshot
        .iter()
        .map(|task| (task.name.as_str(), &task.state))
        .collect();
    assert!(matches!(
        states["expired"],
        TaskState::DeadlineExpired { deadline_at_ms: 1 }
    ));
    assert!(matches!(
        states["failing"],
        TaskState::DeadlineExpired { .. } | TaskState::Held
    ));
    assert!(matches!(
        states["producer"],
        TaskState::ObjectSucceeded { .. }
    ));
    assert!(matches!(states["consumer"], TaskState::InFlight));
    let accepted: i64 = connect(&url)
        .query_one("SELECT count(*) FROM flow_native_v1.acceptance", &[])
        .unwrap()
        .get(0);
    assert_eq!(accepted, 1);
}

#[test]
#[ignore = "requires a dedicated fresh disposable PostgreSQL 16+ database"]
fn object_joins_cutoffs_and_retried_producers_share_one_plan() {
    let url = std::env::var("RUSTFLOW_TEST_POSTGRES_OBJECT_SCHEDULE_RETRY")
        .expect("fresh fixture config");
    let json = ObjectCodec {
        id: CodecId::Json,
        version: 1,
        max_bytes: 64,
        module: None,
    };
    let objects = ObjectPlan {
        outputs: ["capped", "failing", "producer"]
            .into_iter()
            .map(|name| (name.to_owned(), json.clone()))
            .collect(),
    };
    let [capped, failing, late, producer, mut blocked, mut join] = tasks(
        ["capped", "failing", "late", "producer", "blocked", "join"],
        &objects,
    );
    let empty = input_bindings_digest(&BTreeMap::new()).unwrap();
    blocked.inputs = empty.clone();
    join.inputs = empty;
    let blocked_parents = ["late".to_owned(), "producer".to_owned()];
    let joined_parents = [
        "capped".to_owned(),
        "failing".to_owned(),
        "producer".to_owned(),
    ];
    let mut graph = [&capped, &failing, &late, &producer, &blocked, &join].map(|invocation| {
        PreviewSubmission {
            invocation,
            predecessors: match invocation.id.task.as_str() {
                "blocked" => &blocked_parents,
                "join" => &joined_parents,
                _ => &[],
            },
            retry: None,
        }
    });
    // The producer retries; the capped producer, the expired root and the
    // join carry cutoffs.
    graph[3].retry = Some(RetryPolicy {
        max_retries: 2,
        ..RetryPolicy::fixed(1)
    });
    let start = now_ms();
    let future = start + 600_000;
    let deadlines = BTreeMap::from([
        ("capped".into(), future),
        ("join".into(), future),
        ("late".into(), 1),
    ]);
    let rules = TerminalRules::from([
        ("blocked".into(), TerminalRule::AllDone),
        ("join".into(), TerminalRule::AllDone),
    ]);
    // As on the scalar route, one task cannot both retry and carry a cutoff.
    let mut both = deadlines.clone();
    both.insert("producer".into(), future);
    assert!(
        PostgresTasks::initialize_local_object_schedule(
            connect(&url),
            ManagedObjectStorage::LocalCas,
            &graph,
            &objects,
            None,
            &rules,
            &both,
        )
        .is_err()
    );
    let mut store = call(PostgresTasks::initialize_local_object_schedule(
        connect(&url),
        ManagedObjectStorage::LocalCas,
        &graph,
        &objects,
        None,
        &rules,
        &deadlines,
    ));
    let scratch = Scratch::new("retry");
    let cas = LocalArtifacts::initialize(&scratch.0, NAMESPACE).unwrap();
    let worker = call(store.register_worker("retry-worker"));

    // Two classified failures spend the bounded budget; the third attempt
    // commits its object atomically. A stale fence cannot accept.
    let mut fences = Vec::new();
    for epoch in 1..=2 {
        let attempt = call(store.claim(&producer.id, &worker, 60_000)).unwrap();
        assert_eq!(attempt.fence.epoch, epoch);
        assert!(call(store.record_preview_retry(&attempt.fence)));
        assert!(call(store.record_preview_retry(&attempt.fence)));
        fences.push(attempt.fence);
        thread::sleep(Duration::from_millis(20));
    }
    let last = call(store.claim(&producer.id, &worker, 60_000)).unwrap();
    assert_eq!(last.fence.epoch, 3);
    assert!(accept_object(&mut store, &cas, fences[0].clone(), b"[0]").is_err());
    let produced = call(accept_object(&mut store, &cas, last.fence, b"[3]"));
    let bounded = call(store.claim(&capped.id, &worker, 600_000)).unwrap();
    assert!(bounded.lease_until_ms <= future);
    let capped_done = call(accept_object(&mut store, &cas, bounded.fence, b"[4]"));
    let stage = call(store.claim(&failing.id, &worker, 60_000)).unwrap();
    let failure = Completion {
        fence: stage.fence,
        commit: "object-decode-failure".into(),
        status: OutcomeStatus::Failed,
        outcome: ObjectFailure::Decode.digest(),
    };
    call(store.complete(&failure));

    // A join after a past-cutoff parent never settles; the other settles on
    // the cutoff-bearing object, the retried object and the stage failure,
    // under its own cutoff.
    assert!(call(store.claim(&late.id, &worker, 60_000)).is_none());
    assert!(call(store.claim(&blocked.id, &worker, 60_000)).is_none());
    let joined = call(store.claim(&join.id, &worker, 600_000)).unwrap();
    assert!(joined.lease_until_ms <= future);
    assert_eq!(
        joined
            .predecessors
            .iter()
            .map(|parent| (parent.task.as_str(), parent.commit.as_str()))
            .collect::<Vec<_>>(),
        [
            ("capped", capped_done.commit.as_str()),
            ("failing", failure.commit.as_str()),
            ("producer", produced.commit.as_str()),
        ]
    );
    let scalar = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Bool(true)),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    let done = Completion {
        fence: joined.fence,
        commit: "accepted-join".into(),
        status: OutcomeStatus::Succeeded,
        outcome: scalar.outcome_digest(),
    };
    call(store.complete_bundle(&done, &scalar));
    assert!(!call(store.local_preview_has_work()));

    let read = reader(&url);
    let snapshot =
        call(read.verify_local_object_schedule(&graph, &objects, None, &rules, &deadlines));
    let mut no_retry = graph;
    no_retry[3].retry = None;
    let one_rule = TerminalRules::from([("join".into(), TerminalRule::AllDone)]);
    let mut fewer = deadlines.clone();
    fewer.remove("join");
    for (graph, rules, deadlines) in [
        (&no_retry, &rules, &deadlines),
        (&graph, &one_rule, &deadlines),
        (&graph, &rules, &fewer),
    ] {
        assert!(
            read.verify_local_object_schedule(graph, &objects, None, rules, deadlines)
                .is_err()
        );
    }
    let states: BTreeMap<_, _> = snapshot
        .iter()
        .map(|task| (task.name.as_str(), &task.state))
        .collect();
    assert!(matches!(
        states["late"],
        TaskState::DeadlineExpired { deadline_at_ms: 1 }
    ));
    for name in ["capped", "producer"] {
        assert!(matches!(states[name], TaskState::ObjectSucceeded { .. }));
    }
    assert!(matches!(
        states["failing"],
        TaskState::ObjectFailed {
            stage: ObjectFailure::Decode,
            ..
        }
    ));
    assert!(matches!(states["join"], TaskState::Succeeded { .. }));
    assert!(matches!(states["blocked"], TaskState::Queued));
    let accepted = connect(&url)
        .query(
            "SELECT a.task, t.epoch, a.cutoff_accepted_at_ms IS NOT NULL
             FROM flow_native_v1.acceptance a JOIN flow_native_v1.attempt t ON t.id = a.attempt
             ORDER BY a.task",
            &[],
        )
        .unwrap()
        .into_iter()
        .map(|row| {
            (
                row.get::<_, String>(0),
                row.get::<_, i64>(1),
                row.get::<_, bool>(2),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        accepted,
        [
            ("capped".into(), 1, true),
            ("failing".into(), 1, false),
            ("join".into(), 1, true),
            ("producer".into(), 3, false),
        ]
    );
}

/// Upload one attempt's bytes as a new bucket version and return its exact
/// reference and the bundle that names it.
fn upload(bucket: &VersionedBucket, bytes: &[u8]) -> (ArtifactRef, ResultBundle) {
    let digest = blob_digest(bytes);
    let len = bytes.len() as u64;
    let key = ArtifactRef::s3(NAMESPACE, &digest, len, bucket.bucket, "placeholder")
        .unwrap()
        .s3_object()
        .unwrap()
        .key;
    let version = bucket.put(&key, bytes);
    let reference = ArtifactRef::s3(NAMESPACE, &digest, len, bucket.bucket, &version).unwrap();
    (reference.clone(), s3_bundle(reference))
}

fn s3_bundle(reference: ArtifactRef) -> ResultBundle {
    ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Artifact(reference)),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap()
}

fn completion(fence: &flow_model::native_task::Fence, bundle: &ResultBundle) -> Completion {
    Completion {
        commit: format!("accepted-{}-{}", fence.invocation.task, fence.epoch),
        fence: fence.clone(),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    }
}

#[test]
#[ignore = "run via the native-minio group of tools/qualify_local_preview.py"]
fn configured_s3_schedule_accepts_only_the_retried_attempts_exact_version() {
    let url =
        std::env::var("RUSTFLOW_TEST_POSTGRES_OBJECT_SCHEDULE_S3").expect("fresh fixture config");
    let bucket = VersionedBucket::create(
        std::env::var("RUSTFLOW_TEST_MINIO").expect("versioned MinIO fixture"),
        NAMESPACE,
        "object-schedule",
    );
    let json = ObjectCodec {
        id: CodecId::Json,
        version: 1,
        max_bytes: 64,
        module: None,
    };
    let objects = ObjectPlan {
        outputs: ["capped", "failing", "producer"]
            .into_iter()
            .map(|name| (name.to_owned(), json.clone()))
            .collect(),
    };
    let storage = ManagedObjectStorage::VersionedS3;
    let [capped, failing, late, producer, mut blocked, mut join] = tasks(
        ["capped", "failing", "late", "producer", "blocked", "join"],
        &objects,
    )
    .map(|mut invocation| {
        invocation.output_contract = PostgresTasks::managed_output_contract(&objects, storage);
        invocation
    });
    let empty = input_bindings_digest(&BTreeMap::new()).unwrap();
    blocked.inputs = empty.clone();
    join.inputs = empty;
    let blocked_parents = ["late".to_owned(), "producer".to_owned()];
    let joined_parents = [
        "capped".to_owned(),
        "failing".to_owned(),
        "producer".to_owned(),
    ];
    let mut graph = [&capped, &failing, &late, &producer, &blocked, &join].map(|invocation| {
        PreviewSubmission {
            invocation,
            predecessors: match invocation.id.task.as_str() {
                "blocked" => &blocked_parents,
                "join" => &joined_parents,
                _ => &[],
            },
            retry: None,
        }
    });
    graph[3].retry = Some(RetryPolicy {
        max_retries: 2,
        ..RetryPolicy::fixed(1)
    });
    let future = now_ms() + 600_000;
    let deadlines = BTreeMap::from([
        ("capped".into(), future),
        ("join".into(), future),
        ("late".into(), 1),
    ]);
    let rules = TerminalRules::from([
        ("blocked".into(), TerminalRule::AllDone),
        ("join".into(), TerminalRule::AllDone),
    ]);
    // The storage choice is part of every task's pinned output contract: a
    // local-CAS bootstrap of the S3-pinned graph creates no state.
    assert!(
        PostgresTasks::initialize_local_object_schedule(
            connect(&url),
            ManagedObjectStorage::LocalCas,
            &graph,
            &objects,
            None,
            &rules,
            &deadlines,
        )
        .is_err()
    );
    let mut store = call(PostgresTasks::initialize_local_object_schedule(
        connect(&url),
        storage,
        &graph,
        &objects,
        None,
        &rules,
        &deadlines,
    ));
    let worker = call(store.register_worker("s3-retry-worker"));

    // Each attempt uploads its own version before it ends. The first two
    // spend the classified budget; their versions are never accepted.
    let mut spent = Vec::new();
    for epoch in 1..=2 {
        let attempt = call(store.claim(&producer.id, &worker, 60_000)).unwrap();
        assert_eq!(attempt.fence.epoch, epoch);
        let uploaded = upload(&bucket, format!("[{epoch}]").as_bytes());
        assert!(call(store.record_preview_retry(&attempt.fence)));
        spent.push((attempt.fence, uploaded));
        thread::sleep(Duration::from_millis(20));
    }
    let last = call(store.claim(&producer.id, &worker, 60_000)).unwrap();
    assert_eq!(last.fence.epoch, 3);
    let deadline = || Instant::now() + Duration::from_secs(10);
    // A stale attempt's own exact version is refused by its fence.
    for (fence, (_, bundle)) in &spent {
        assert!(matches!(
            store.complete_s3_bundle(&completion(fence, bundle), bundle, &bucket, 64, deadline()),
            Err(Error::Rejected(Rejection::Stale))
        ));
    }
    // The current fence cannot adopt an earlier attempt's version ID for
    // its own bytes: the exact version read refuses before any write.
    let (current, bundle) = upload(&bucket, b"[3]");
    let foreign = ArtifactRef::s3(
        NAMESPACE,
        &blob_digest(b"[3]"),
        3,
        bucket.bucket,
        spent[0].1.0.s3_object().unwrap().version_id,
    )
    .unwrap();
    let foreign = s3_bundle(foreign);
    let mut refused = completion(&last.fence, &foreign);
    refused.commit = "foreign-version".into();
    assert!(matches!(
        store.complete_s3_bundle(&refused, &foreign, &bucket, 64, deadline()),
        Err(Error::Artifact(_))
    ));
    assert_eq!(call(store.lookup(&refused.commit)), None);
    let accepted = completion(&last.fence, &bundle);
    let receipt = call(store.complete_s3_bundle(&accepted, &bundle, &bucket, 64, deadline()));
    assert_eq!(
        call(store.lookup_bundle(&accepted.commit)),
        Some(bundle.clone())
    );
    // Exact replay is decided from retained rows without any bucket read.
    let reads = bucket.reads.get();
    assert_eq!(
        call(store.complete_s3_bundle(&accepted, &bundle, &bucket, 64, Instant::now())),
        receipt
    );
    assert_eq!(bucket.reads.get(), reads);
    // A completed producer cannot be retried again.
    assert!(!matches!(store.record_preview_retry(&last.fence), Ok(true)));

    let bounded = call(store.claim(&capped.id, &worker, 600_000)).unwrap();
    assert!(bounded.lease_until_ms <= future);
    let (_, capped_bundle) = upload(&bucket, b"[4]");
    let capped_done = completion(&bounded.fence, &capped_bundle);
    call(store.complete_s3_bundle(&capped_done, &capped_bundle, &bucket, 64, deadline()));
    let stage = call(store.claim(&failing.id, &worker, 60_000)).unwrap();
    let failure = Completion {
        fence: stage.fence,
        commit: "object-upload-failure".into(),
        status: OutcomeStatus::Failed,
        outcome: ObjectFailure::OutputWrite.digest(),
    };
    call(store.complete(&failure));

    // A join after a past-cutoff parent never settles; the other settles on
    // the S3 objects (one retried) and the failed upload, under its cutoff.
    assert!(call(store.claim(&late.id, &worker, 60_000)).is_none());
    assert!(call(store.claim(&blocked.id, &worker, 60_000)).is_none());
    let joined = call(store.claim(&join.id, &worker, 600_000)).unwrap();
    assert!(joined.lease_until_ms <= future);
    assert_eq!(
        joined
            .predecessors
            .iter()
            .map(|parent| (parent.task.as_str(), parent.commit.as_str()))
            .collect::<Vec<_>>(),
        [
            ("capped", capped_done.commit.as_str()),
            ("failing", failure.commit.as_str()),
            ("producer", accepted.commit.as_str()),
        ]
    );
    let scalar = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Bool(true)),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    let done = Completion {
        fence: joined.fence,
        commit: "accepted-join".into(),
        status: OutcomeStatus::Succeeded,
        outcome: scalar.outcome_digest(),
    };
    call(store.complete_bundle(&done, &scalar));
    assert!(!call(store.local_preview_has_work()));

    // Exact verification needs the same storage choice; a local-CAS handle
    // cannot adopt the S3 plan.
    let local = reader(&url);
    assert!(
        local
            .verify_local_object_schedule(&graph, &objects, None, &rules, &deadlines)
            .is_err()
    );
    let mut read = reader(&url);
    read.set_managed_object_storage(storage);
    let snapshot =
        call(read.verify_local_object_schedule(&graph, &objects, None, &rules, &deadlines));
    let states: BTreeMap<_, _> = snapshot
        .iter()
        .map(|task| (task.name.as_str(), &task.state))
        .collect();
    let TaskState::ObjectSucceeded {
        bundle: retained, ..
    } = states["producer"]
    else {
        panic!("the retried producer has no accepted object");
    };
    assert_eq!(retained, &bundle);
    assert!(matches!(
        states["late"],
        TaskState::DeadlineExpired { deadline_at_ms: 1 }
    ));
    assert!(matches!(
        states["capped"],
        TaskState::ObjectSucceeded { .. }
    ));
    assert!(matches!(
        states["failing"],
        TaskState::ObjectFailed {
            stage: ObjectFailure::OutputWrite,
            ..
        }
    ));
    assert!(matches!(states["join"], TaskState::Succeeded { .. }));
    assert!(matches!(states["blocked"], TaskState::Queued));
    // Only the retried attempt's exact version is referenced; the spent
    // attempts' uploads remain unaccepted orphans in the bucket.
    let mut admin = connect(&url);
    let bundles = admin
        .query(
            "SELECT a.task, t.epoch, a.cutoff_accepted_at_ms IS NOT NULL, a.bundle
             FROM flow_native_v1.acceptance a JOIN flow_native_v1.attempt t ON t.id = a.attempt
             ORDER BY a.task",
            &[],
        )
        .unwrap();
    let text = bundles
        .iter()
        .filter_map(|row| row.get::<_, Option<Vec<u8>>>(3))
        .map(|bytes| String::from_utf8_lossy(&bytes).into_owned())
        .collect::<String>();
    assert!(text.contains(current.s3_object().unwrap().version_id));
    for (_, (reference, _)) in &spent {
        assert!(!text.contains(reference.s3_object().unwrap().version_id));
    }
    assert_eq!(
        bundles
            .iter()
            .map(|row| (
                row.get::<_, String>(0),
                row.get::<_, i64>(1),
                row.get::<_, bool>(2)
            ))
            .collect::<Vec<_>>(),
        [
            ("capped".into(), 1, true),
            ("failing".into(), 1, false),
            ("join".into(), 1, true),
            ("producer".into(), 3, false),
        ]
    );
}

#[test]
#[ignore = "requires dedicated fresh disposable PostgreSQL 16+ source and target databases"]
fn linked_object_rerun_pins_accepted_epoch_and_retries_atomically() {
    let source_url = std::env::var("RUSTFLOW_TEST_POSTGRES_OBJECT_LINKED_RETRY_SOURCE")
        .expect("fresh source fixture config");
    let target_url = std::env::var("RUSTFLOW_TEST_POSTGRES_OBJECT_LINKED_RETRY_TARGET")
        .expect("fresh target fixture config");
    let json = ObjectCodec {
        id: CodecId::Json,
        version: 1,
        max_bytes: 64,
        module: None,
    };
    let objects = ObjectPlan {
        outputs: BTreeMap::from([("a".into(), json.clone()), ("b".into(), json)]),
    };
    let [a, b] = tasks(["a", "b"], &objects);
    let parents = ["a".to_owned()];
    let budget = RetryPolicy {
        max_retries: 2,
        ..RetryPolicy::fixed(1)
    };
    let graph = [
        PreviewSubmission {
            invocation: &a,
            predecessors: &[],
            retry: Some(RetryPolicy::fixed(1)),
        },
        PreviewSubmission {
            invocation: &b,
            predecessors: &parents,
            retry: Some(budget),
        },
    ];
    let none = BTreeMap::new();
    let mut source = call(PostgresTasks::initialize_local_object_schedule(
        connect(&source_url),
        ManagedObjectStorage::LocalCas,
        &graph,
        &objects,
        None,
        &TerminalRules::new(),
        &none,
    ));
    let scratch = Scratch::new("linked-retry");
    let cas = LocalArtifacts::initialize(&scratch.0, NAMESPACE).unwrap();
    let worker = call(source.register_worker("source-worker"));

    // The source producer retries once; only its accepted second epoch is
    // retainable, and the stale first fence cannot commit.
    let first = call(source.claim(&a.id, &worker, 60_000)).unwrap();
    assert!(call(source.record_preview_retry(&first.fence)));
    thread::sleep(Duration::from_millis(20));
    let second = call(source.claim(&a.id, &worker, 60_000)).unwrap();
    assert_eq!(second.fence.epoch, 2);
    assert!(accept_object(&mut source, &cas, first.fence, b"\"stale\"").is_err());
    let retained = call(accept_object(&mut source, &cas, second.fence, b"\"a\""));
    let consumer = call(source.claim(&b.id, &worker, 60_000)).unwrap();
    call(accept_object(&mut source, &cas, consumer.fence, b"\"b1\""));
    drop(source);

    let read = reader(&source_url);
    let link = call(read.prepare_local_preview_selection(
        &graph,
        &["b".into()],
        false,
        false,
        Some(&objects),
    ));
    let [selected] = link.tasks.as_slice() else {
        panic!("expected one selected task");
    };
    assert_eq!(selected.retry, Some(budget));
    assert_eq!(selected.retained["a"].commit, retained.commit);
    assert_eq!(selected.retained["a"].outcome, retained.outcome);
    // Exact pins: a different retry policy on any source task conflicts.
    let mut drifted = graph;
    drifted[0].retry = None;
    assert!(
        read.prepare_local_preview_selection(&drifted, &["b".into()], false, false, Some(&objects))
            .is_err()
    );

    let mut target = call(PostgresTasks::initialize_local_preview_rerun(
        connect(&target_url),
        &link,
    ));
    let target_b = link
        .invocations_with_object_contract(PostgresTasks::local_json_output_contract)
        .unwrap()
        .remove(0);
    let worker = call(target.register_worker("target-worker"));
    let mut fences = Vec::new();
    for epoch in 1..=3 {
        let until = Instant::now() + Duration::from_secs(10);
        let claim = loop {
            if let Some(claim) = call(target.claim(&target_b.id, &worker, 60_000)) {
                break claim;
            }
            assert!(Instant::now() < until, "retry never became eligible");
            thread::sleep(Duration::from_millis(10));
        };
        assert_eq!(claim.fence.epoch, epoch);
        assert!(claim.predecessors.is_empty());
        if epoch < 3 {
            assert!(call(target.record_preview_retry(&claim.fence)));
            // An exact acknowledgment replay schedules nothing more.
            assert!(call(target.record_preview_retry(&claim.fence)));
        }
        fences.push(claim.fence);
    }
    // The bounded budget is spent: the third attempt has no further retry.
    assert!(!call(target.record_preview_retry(&fences[2])));
    for stale in &fences[..2] {
        assert!(accept_object(&mut target, &cas, stale.clone(), b"\"old\"").is_err());
    }
    let deadline = Instant::now() + Duration::from_secs(5);
    let reference = cas.install(b"\"b2\"".as_slice(), 64, deadline).unwrap();
    let bundle = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Artifact(reference)),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    let completion = Completion {
        commit: "accepted-b".into(),
        fence: fences[2].clone(),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    let receipt = call(target.complete_local_bundle(&completion, &bundle, &cas, 64, deadline));
    // Exact replay neither stages nor reads bytes: a zero budget and an
    // expired deadline still return the committed receipt.
    assert_eq!(
        call(target.complete_local_bundle(&completion, &bundle, &cas, 0, Instant::now())),
        receipt
    );
    assert!(!call(target.local_preview_has_work()));
    drop(target);
    let accepted = connect(&target_url)
        .query(
            "SELECT t.epoch, a.commit_id FROM flow_native_v1.acceptance a
             JOIN flow_native_v1.attempt t ON t.id = a.attempt",
            &[],
        )
        .unwrap()
        .into_iter()
        .map(|row| (row.get::<_, i64>(0), row.get::<_, String>(1)))
        .collect::<Vec<_>>();
    assert_eq!(accepted, [(3, "accepted-b".to_owned())]);

    // Passive inspection reads metadata only: the retained link and the
    // accepted object, without decoding bytes or reading the source.
    let passive = reader(&target_url);
    assert_eq!(call(passive.local_preview_rerun_link()), Some(link.clone()));
    call(passive.verify_local_preview_linked_resume(&link.parent_revision));
    let snapshot = call(passive.local_preview_snapshot());
    assert_eq!(snapshot.len(), 1);
    assert!(
        matches!(&snapshot[0].state, TaskState::ObjectSucceeded { codec, .. }
            if codec == &objects.outputs["b"])
    );
    // The target cannot become another rerun's source.
    assert!(
        passive
            .prepare_local_preview_selection(&graph, &["b".into()], false, false, Some(&objects))
            .is_err()
    );
}
