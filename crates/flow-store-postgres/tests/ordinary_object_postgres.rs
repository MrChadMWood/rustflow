use std::{
    cell::Cell,
    collections::BTreeMap,
    io::Cursor,
    thread,
    time::{Duration, Instant},
};

use flow_model::{
    artifact_ref::ArtifactRef,
    identity::blob_digest,
    native_task::{
        Completion, Invocation, InvocationId, LossPolicy, OutcomeStatus, Rejection, TaskCommands,
    },
    ordinary_object::{CodecId, ObjectCodec, ObjectFailure, ObjectPlan},
    preview_submission::PreviewSubmission,
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};
use flow_store::{
    artifact_verification::{S3VersionRead, S3VersionReadError, S3VersionReader},
    native_task::local_preview::{NAMESPACE, RUN, TaskState},
};
use flow_store_postgres::{Error, PostgresTasks};
use postgres::{Client, Config, NoTls};

const CONTENT: &[u8] = b"retained shared object bytes";
const BUCKET: &str = "object-plan-fixture";

struct Reader<'a> {
    reference: &'a ArtifactRef,
    calls: Cell<usize>,
    version: &'a str,
    body: &'static [u8],
}

impl S3VersionReader for Reader<'_> {
    type Body = Cursor<&'static [u8]>;

    fn workspace(&self) -> &str {
        NAMESPACE
    }
    fn bucket(&self) -> &str {
        BUCKET
    }

    fn get_version(
        &self,
        key: &str,
        version: &str,
        byte_limit: u64,
        deadline: Instant,
    ) -> Result<S3VersionRead<Self::Body>, S3VersionReadError> {
        self.calls.set(self.calls.get() + 1);
        let expected = self.reference.s3_object().unwrap();
        assert_eq!(key, expected.key);
        assert_eq!(version, expected.version_id);
        assert_eq!(byte_limit, CONTENT.len() as u64);
        assert!(deadline > Instant::now());
        Ok(S3VersionRead {
            returned_version_id: Some(self.version.to_owned()),
            body: Cursor::new(self.body),
        })
    }
}

fn connect(config: &str) -> Client {
    let mut config: Config = config.parse().expect("local fixture config");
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

fn pid(client: &mut Client) -> i32 {
    client
        .query_one("SELECT pg_backend_pid()", &[])
        .unwrap()
        .get(0)
}

fn wait_for_blocker(admin: &mut Client, waiter: i32, blocker: i32) {
    let until = Instant::now() + Duration::from_secs(2);
    while !admin
        .query_one(
            "SELECT $2 = ANY(pg_blocking_pids($1))",
            &[&waiter, &blocker],
        )
        .unwrap()
        .get::<_, bool>(0)
    {
        assert!(Instant::now() < until, "expected a blocked fixture session");
        thread::sleep(Duration::from_millis(5));
    }
}

fn graph<'a>(tasks: &'a [Invocation; 3], parents: &'a [String]) -> [PreviewSubmission<'a>; 3] {
    std::array::from_fn(|i| PreviewSubmission {
        invocation: &tasks[i],
        predecessors: if i == 1 { parents } else { &[] },
        retry: None,
    })
}

fn bundle(value: ReturnValue) -> ResultBundle {
    ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(value),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap()
}

#[test]
#[ignore = "requires a dedicated fresh disposable PostgreSQL 16+ database; no S3 service required"]
fn shared_object_plan_is_atomic_and_accepts_only_exact_versioned_returns() {
    let config = std::env::var("RUSTFLOW_TEST_POSTGRES_OBJECT_PLAN").expect("fresh fixture config");
    let mut admin = connect(&config);
    let mut installer = connect(&config);
    let (admin_pid, installer_pid) = (pid(&mut admin), pid(&mut installer));
    let mut store = call(PostgresTasks::initialize_local_preview(installer));
    let mut other = call(PostgresTasks::open_local_preview(connect(&config)));
    let plan = ObjectPlan {
        outputs: BTreeMap::from([(
            "producer".into(),
            ObjectCodec {
                id: CodecId::Custom,
                version: 2,
                max_bytes: CONTENT.len() as u64,
                module: Some("fixture.codec".into()),
            },
        )]),
    };
    let revision = blob_digest(b"fixture object graph");
    let tasks = ["producer", "consumer", "failed"].map(|name| Invocation {
        id: InvocationId {
            run: RUN.into(),
            revision: revision.clone(),
            task: name.into(),
        },
        definition: revision.clone(),
        inputs: blob_digest(name.as_bytes()),
        output_contract: plan.digest(),
        loss_policy: LossPolicy::Hold,
    });
    let parents = ["producer".into()];
    let submissions = graph(&tasks, &parents);

    admin.batch_execute(
        "CREATE FUNCTION flow_native_v1.fixture_refuse_plan() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN RAISE EXCEPTION 'fixture rollback'; END; $$;
         CREATE TRIGGER fixture_refuse_plan BEFORE INSERT ON flow_native_v1.preview_object_plan
           FOR EACH ROW EXECUTE FUNCTION flow_native_v1.fixture_refuse_plan();",
    ).unwrap();
    assert!(matches!(
        store.submit_shared_object_plan(&submissions, &plan),
        Err(Error::Database(_))
    ));
    assert!(call(other.ready(None, 16)).ready.is_empty());
    admin
        .batch_execute(
            "DROP FUNCTION flow_native_v1.fixture_refuse_plan() CASCADE;
         SELECT pg_advisory_lock(321588);
         CREATE FUNCTION flow_native_v1.fixture_pause_plan() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN PERFORM pg_advisory_xact_lock(321588); RETURN NEW; END; $$;
         CREATE TRIGGER fixture_pause_plan BEFORE INSERT ON flow_native_v1.preview_object_plan
           FOR EACH ROW EXECUTE FUNCTION flow_native_v1.fixture_pause_plan();",
        )
        .unwrap();
    let mut extra = tasks[0].clone();
    extra.id.task = "extra".into();
    let mut generic = connect(&config);
    let generic_pid = pid(&mut generic);
    let mut generic = call(PostgresTasks::attach(generic, store.deployment().clone()));
    thread::scope(|scope| {
        let install = scope.spawn(|| store.submit_shared_object_plan(&submissions, &plan));
        wait_for_blocker(&mut admin, installer_pid, admin_pid);
        let submit = scope.spawn(|| generic.submit(&extra));
        wait_for_blocker(&mut admin, generic_pid, installer_pid);
        assert!(call(other.ready(None, 16)).ready.is_empty());
        admin
            .batch_execute("SELECT pg_advisory_unlock(321588)")
            .unwrap();
        call(install.join().unwrap());
        assert!(matches!(
            submit.join().unwrap(),
            Err(Error::Rejected(Rejection::Conflict))
        ));
    });
    assert!(matches!(
        store.submit_shared_object_plan(&submissions, &plan),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    for statement in [
        "UPDATE flow_native_v1.preview_object_plan SET digest = digest",
        "DELETE FROM flow_native_v1.preview_object_plan",
        "TRUNCATE flow_native_v1.preview_object_plan",
    ] {
        let error = admin.batch_execute(statement).unwrap_err();
        assert_eq!(error.code().unwrap().code(), "RF001");
    }
    assert!(matches!(
        other.submit(&extra),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        PostgresTasks::stage_restore(&mut admin, store.deployment()),
        Err(Error::UnsupportedFormat)
    ));
    call(other.verify_shared_object_plan(&submissions, &plan));
    assert!(matches!(
        other.verify_shared_object_plan(&graph(&tasks, &[]), &plan),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    let mut changed_plan = plan.clone();
    changed_plan.outputs.get_mut("producer").unwrap().version += 1;
    let mut changed_tasks = tasks.clone();
    for task in &mut changed_tasks {
        task.output_contract = changed_plan.digest();
    }
    assert!(matches!(
        other.verify_shared_object_plan(&graph(&changed_tasks, &parents), &changed_plan),
        Err(Error::Rejected(Rejection::Conflict))
    ));

    let [producer, consumer, failed] = &tasks;
    let producer_worker = call(store.register_worker("producer_worker"));
    let consumer_worker = call(other.register_worker("consumer_worker"));
    assert!(call(other.claim(&consumer.id, &consumer_worker, 60_000)).is_none());
    let fence = call(store.claim(&producer.id, &producer_worker, 60_000))
        .unwrap()
        .fence;
    let reference = ArtifactRef::s3(
        NAMESPACE,
        &blob_digest(CONTENT),
        CONTENT.len() as u64,
        BUCKET,
        &"v".repeat(1024),
    )
    .unwrap();
    let version = reference.s3_object().unwrap().version_id;
    let valid_reader = Reader {
        reference: &reference,
        calls: Cell::new(0),
        version,
        body: CONTENT,
    };
    let wrong_version = Reader {
        version: "latest",
        calls: Cell::new(0),
        ..valid_reader
    };
    let wrong_digest = Reader {
        body: b"retained WRONG! object bytes",
        calls: Cell::new(0),
        ..valid_reader
    };
    let scalar = bundle(ReturnValue::Bool(false));
    let retained = bundle(ReturnValue::Artifact(reference.clone()));
    let accepted = Completion {
        commit: "fixture:producer".into(),
        fence,
        outcome: retained.outcome_digest(),
        status: OutcomeStatus::Succeeded,
    };
    let limit = CONTENT.len() as u64 + 100;
    let deadline = || Instant::now() + Duration::from_secs(5);
    assert!(matches!(
        store.complete(&accepted),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        store.complete_bundle(
            &Completion {
                outcome: scalar.outcome_digest(),
                ..accepted.clone()
            },
            &scalar
        ),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    let oversized = bundle(ReturnValue::Artifact(
        ArtifactRef::s3(NAMESPACE, reference.blob_digest(), limit, BUCKET, version).unwrap(),
    ));
    assert!(matches!(
        store.complete_s3_bundle(
            &Completion {
                outcome: oversized.outcome_digest(),
                ..accepted.clone()
            },
            &oversized,
            &valid_reader,
            limit,
            deadline()
        ),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert_eq!(valid_reader.calls.get(), 0);
    for reader in [&wrong_version, &wrong_digest] {
        assert!(matches!(
            store.complete_s3_bundle(&accepted, &retained, reader, limit, deadline()),
            Err(Error::Artifact(_))
        ));
        assert_eq!(reader.calls.get(), 1);
    }
    assert!(call(other.lookup(&accepted.commit)).is_none());
    assert!(call(other.pending_outcomes(16)).is_empty());
    assert!(call(other.claim(&consumer.id, &consumer_worker, 60_000)).is_none());

    let receipt =
        call(store.complete_s3_bundle(&accepted, &retained, &valid_reader, limit, deadline()));
    assert_eq!(valid_reader.calls.get(), 1);
    assert_eq!(
        call(other.lookup_bundle(&accepted.commit)).as_ref(),
        Some(&retained)
    );
    assert_eq!(
        call(other.pending_outcomes(16)),
        vec![accepted.commit.clone()]
    );
    assert_eq!(
        call(other.complete_s3_bundle(&accepted, &retained, &valid_reader, 0, Instant::now())),
        receipt
    );
    let changed_reference = ArtifactRef::s3(
        NAMESPACE,
        reference.blob_digest(),
        reference.byte_count(),
        BUCKET,
        "other-version",
    )
    .unwrap();
    let changed_bundle = bundle(ReturnValue::Artifact(changed_reference));
    assert!(matches!(
        other.complete_s3_bundle(
            &Completion {
                outcome: changed_bundle.outcome_digest(),
                ..accepted.clone()
            },
            &changed_bundle,
            &valid_reader,
            0,
            Instant::now()
        ),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert_eq!(valid_reader.calls.get(), 1);

    let fence = call(other.claim(&consumer.id, &consumer_worker, 60_000))
        .unwrap()
        .fence;
    let consumer_commit = Completion {
        commit: "fixture:consumer".into(),
        fence,
        outcome: scalar.outcome_digest(),
        status: OutcomeStatus::Succeeded,
    };
    assert!(matches!(
        other.complete_s3_bundle(
            &Completion {
                outcome: retained.outcome_digest(),
                ..consumer_commit.clone()
            },
            &retained,
            &valid_reader,
            limit,
            deadline()
        ),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    call(other.complete_bundle(&consumer_commit, &scalar));
    let fence = call(other.claim(&failed.id, &consumer_worker, 60_000))
        .unwrap()
        .fence;
    let failure = Completion {
        commit: "fixture:failed".into(),
        fence,
        outcome: ObjectFailure::Decode.digest(),
        status: OutcomeStatus::Failed,
    };
    assert!(matches!(
        other.complete(&Completion {
            outcome: blob_digest(b"not an ordinary object failure"),
            ..failure.clone()
        }),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert_eq!(
        call(other.complete(&failure)),
        call(other.complete(&failure))
    );
    let view = call(PostgresTasks::inspect_local_preview(&mut admin));
    assert_eq!(view.object_plan.as_ref(), Some(&plan));
    assert!(view.tasks.iter().any(|task| task.name == "producer"
        && matches!(&task.state, TaskState::Succeeded { bundle, .. } if bundle == &retained)));
    assert!(
        view.tasks
            .iter()
            .any(|task| task.name == "failed" && matches!(&task.state, TaskState::Failed { .. }))
    );
    call(other.verify_shared_object_plan(&submissions, &plan));

    admin
        .batch_execute("ALTER TABLE flow_native_v1.invocation DISABLE TRIGGER close_object_graph")
        .unwrap();
    assert!(matches!(
        PostgresTasks::open_local_preview(connect(&config)),
        Err(Error::UnsupportedFormat)
    ));
}

fn server_ms(client: &mut Client) -> i64 {
    client
        .query_one(
            "SELECT floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint",
            &[],
        )
        .unwrap()
        .get(0)
}

#[test]
#[ignore = "requires a dedicated fresh disposable PostgreSQL 16+ database; no S3 service required"]
fn shared_object_cutoff_caps_renewal_and_is_rechecked_after_acceptance_wait() {
    let config =
        std::env::var("RUSTFLOW_TEST_POSTGRES_OBJECT_CUTOFF").expect("fresh fixture config");
    let mut admin = connect(&config);
    let admin_pid = pid(&mut admin);
    let mut store = call(PostgresTasks::initialize_local_preview(connect(&config)));
    let mut peer_client = connect(&config);
    peer_client
        .batch_execute("SET lock_timeout = '9s'")
        .unwrap();
    let peer_pid = pid(&mut peer_client);
    let mut peer = call(PostgresTasks::open_local_preview(peer_client));
    let mut timeout_client = connect(&config);
    timeout_client
        .batch_execute("SET lock_timeout = '75ms'")
        .unwrap();
    let mut timed = call(PostgresTasks::open_local_preview(timeout_client));
    let plan = ObjectPlan {
        outputs: BTreeMap::from([(
            "producer".into(),
            ObjectCodec {
                id: CodecId::Json,
                version: 1,
                max_bytes: CONTENT.len() as u64,
                module: None,
            },
        )]),
    };
    let revision = blob_digest(b"fixture cutoff object graph");
    let tasks = [
        "producer",
        "scalar",
        "blocked",
        "past",
        "unbounded",
        "waiting",
    ]
    .map(|name| Invocation {
        id: InvocationId {
            run: RUN.into(),
            revision: revision.clone(),
            task: name.into(),
        },
        definition: revision.clone(),
        inputs: blob_digest(name.as_bytes()),
        output_contract: plan.digest(),
        loss_policy: LossPolicy::Hold,
    });
    let producer_parent = ["producer".into()];
    let blocked_parent = ["blocked".into()];
    let submissions = std::array::from_fn::<_, 6, _>(|i| PreviewSubmission {
        invocation: &tasks[i],
        predecessors: match i {
            1 => &producer_parent,
            3 => &blocked_parent,
            _ => &[],
        },
        retry: None,
    });
    let [producer, scalar, blocked, past, unbounded, waiting] = &tasks;
    let worker = call(store.register_worker("cutoff-worker"));
    let cutoff = server_ms(&mut admin) + 4_000;
    let deadlines = BTreeMap::from([
        ("producer".into(), cutoff),
        ("scalar".into(), cutoff),
        ("blocked".into(), cutoff),
        ("past".into(), 1),
        ("waiting".into(), cutoff),
    ]);
    call(store.submit_shared_object_plan_with_deadlines(&submissions, &plan, &deadlines));
    let change_cutoff = admin
        .execute(
            "UPDATE flow_native_v1.invocation SET deadline_at_ms = NULL WHERE task = 'producer'",
            &[],
        )
        .unwrap_err();
    assert_eq!(change_cutoff.code().unwrap().code(), "RF001");
    assert!(matches!(
        peer.verify_shared_object_plan(&submissions, &plan),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    let mut changed = deadlines.clone();
    changed.insert("producer".into(), cutoff + 1);
    assert!(matches!(
        peer.verify_shared_object_plan_with_deadlines(&submissions, &plan, &changed),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    let page = call(peer.ready(None, 16));
    assert!(page.ready.contains(&producer.id));
    assert!(page.ready.contains(&waiting.id));
    assert!(!page.ready.contains(&past.id));
    assert!(call(peer.claim(&past.id, &worker, 60_000)).is_none());

    let admitted = call(store.claim(&producer.id, &worker, 60_000)).unwrap();
    assert_eq!(admitted.lease_until_ms, cutoff);
    let reference = ArtifactRef::s3(
        NAMESPACE,
        &blob_digest(CONTENT),
        CONTENT.len() as u64,
        BUCKET,
        "cutoff-version",
    )
    .unwrap();
    let reader = Reader {
        reference: &reference,
        calls: Cell::new(0),
        version: "cutoff-version",
        body: CONTENT,
    };
    let object = bundle(ReturnValue::Artifact(reference.clone()));
    let object_cmd = Completion {
        commit: "cutoff:producer".into(),
        fence: admitted.fence,
        outcome: object.outcome_digest(),
        status: OutcomeStatus::Succeeded,
    };
    let receipt = call(store.complete_s3_bundle(
        &object_cmd,
        &object,
        &reader,
        CONTENT.len() as u64,
        Instant::now() + Duration::from_secs(5),
    ));
    let short = call(peer.claim(&scalar.id, &worker, 1_000)).unwrap();
    assert!(short.lease_until_ms < cutoff);
    assert_eq!(call(peer.renew(&short.fence, 60_000)), cutoff);
    let value = bundle(ReturnValue::Bool(false));
    let scalar_cmd = Completion {
        commit: "cutoff:scalar".into(),
        fence: short.fence,
        outcome: value.outcome_digest(),
        status: OutcomeStatus::Succeeded,
    };
    let scalar_receipt = call(peer.complete_bundle(&scalar_cmd, &value));
    let blocked_fence = call(store.claim(&blocked.id, &worker, 60_000))
        .unwrap()
        .fence;
    let blocked_cmd = Completion {
        commit: "cutoff:blocked".into(),
        fence: blocked_fence,
        outcome: value.outcome_digest(),
        status: OutcomeStatus::Succeeded,
    };

    // Pause after the initial live-fence check (but before the final decision).
    admin.batch_execute(
        "CREATE FUNCTION flow_native_v1.fixture_pause_cutoff() RETURNS trigger LANGUAGE plpgsql AS $$
          BEGIN PERFORM pg_advisory_xact_lock(321589); RETURN NEW; END; $$;
         CREATE TRIGGER fixture_pause_cutoff BEFORE INSERT ON flow_native_v1.acceptance FOR EACH ROW
         WHEN (NEW.commit_id = 'cutoff:blocked') EXECUTE FUNCTION flow_native_v1.fixture_pause_cutoff();
         SELECT pg_advisory_lock(321589);",
    ).unwrap();
    assert!(matches!(
        timed.complete_bundle(&blocked_cmd, &value),
        Err(Error::Database(_))
    ));
    assert!(
        server_ms(&mut admin) < cutoff,
        "fixture must exercise a database error before cutoff"
    );
    thread::scope(|scope| {
        let waiter = scope.spawn(|| peer.complete_bundle(&blocked_cmd, &value));
        wait_for_blocker(&mut admin, peer_pid, admin_pid);
        let bound = Instant::now() + Duration::from_secs(5);
        while server_ms(&mut admin) < cutoff {
            assert!(
                Instant::now() < bound,
                "PostgreSQL clock did not reach cutoff"
            );
            thread::sleep(Duration::from_millis(5));
        }
        admin
            .batch_execute("SELECT pg_advisory_unlock(321589)")
            .unwrap();
        assert!(matches!(
            waiter.join().unwrap(),
            Err(Error::Rejected(Rejection::Stale))
        ));
    });
    assert!(call(store.lookup(&blocked_cmd.commit)).is_none());
    assert!(!call(store.pending_outcomes(16)).contains(&blocked_cmd.commit));
    assert!(call(peer.claim(&waiting.id, &worker, 60_000)).is_none());
    assert!(!call(peer.ready(None, 16)).ready.contains(&waiting.id));
    assert!(call(peer.expired(16)).contains(&blocked.id));
    assert!(matches!(
        peer.renew(&blocked_cmd.fence, 60_000),
        Err(Error::Rejected(Rejection::Stale))
    ));
    assert_eq!(
        call(peer.recover_expired(&blocked.id)),
        flow_model::native_task::Recovery::Held
    );

    assert_eq!(
        call(peer.complete_s3_bundle(&object_cmd, &object, &reader, 0, Instant::now())),
        receipt
    );
    assert_eq!(reader.calls.get(), 1);
    assert_eq!(
        call(peer.complete_bundle(&scalar_cmd, &value)),
        scalar_receipt
    );
    assert!(matches!(
        peer.complete_bundle(
            &Completion {
                commit: "cutoff:new".into(),
                ..scalar_cmd
            },
            &value
        ),
        Err(Error::Rejected(Rejection::Stale))
    ));
    call(peer.verify_shared_object_plan_with_deadlines(&submissions, &plan, &deadlines));
    assert!(matches!(
        PostgresTasks::stage_restore(&mut admin, store.deployment()),
        Err(Error::UnsupportedFormat)
    ));
    assert!(
        call(peer.local_preview_snapshot())
            .iter()
            .any(|t| t.name == "past"
                && matches!(t.state, TaskState::DeadlineExpired { deadline_at_ms: 1 }))
    );

    // Unbounded work still runs after all bounded work has stopped.
    let live = call(store.claim(&unbounded.id, &worker, 60_000)).unwrap();
    assert!(live.lease_until_ms > cutoff);
    assert!(!call(peer.ready(None, 16)).ready.contains(&past.id));
    assert!(call(peer.local_preview_has_work()));
    call(store.complete_bundle(
        &Completion {
            commit: "cutoff:unbounded".into(),
            fence: live.fence,
            outcome: value.outcome_digest(),
            status: OutcomeStatus::Succeeded,
        },
        &value,
    ));
    assert!(!call(peer.local_preview_has_work()));
}
