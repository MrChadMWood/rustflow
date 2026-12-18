//! Control-only `all_done` joins and absolute task cutoffs in a fresh
//! unconfigured runner-managed object graph on PostgreSQL.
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
    identity::blob_digest,
    native_task::{
        Completion, Invocation, InvocationId, LossPolicy, OutcomeStatus, Rejection, TaskCommands,
    },
    ordinary_object::{CodecId, ObjectCodec, ObjectFailure, ObjectPlan},
    preview_submission::{PreviewSubmission, TerminalRule, TerminalRules},
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};
use flow_store::{
    native_artifacts::LocalArtifacts,
    native_task::local_preview::{NAMESPACE, RUN, TaskState, input_bindings_digest},
};
use flow_store_postgres::{Error, ManagedObjectStorage, PostgresTasks};
use postgres::{Client, Config, NoTls};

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
    // Hook rules, rules with cutoffs and rules on a root create no state.
    for (refused, deadlines) in [
        (
            TerminalRules::from([("join".into(), TerminalRule::OnFailure)]),
            none.clone(),
        ),
        (rules.clone(), BTreeMap::from([("producer".into(), 1)])),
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
