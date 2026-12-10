use super::*;
use flow_model::{
    artifact_ref::ArtifactRef,
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};
use flow_store::{
    artifact_verification::{S3VersionRead, S3VersionReadError, S3VersionReader},
    native_task::local_preview::NAMESPACE,
};
use std::{cell::Cell, io::Cursor};

const CONTENT: &[u8] = b"fixture versioned bytes";
const BUCKET: &str = "owned-acceptance-fixture";
const CODEC_LIMIT: u64 = 256;

#[cfg(feature = "unix-control-test")]
#[path = "retained_registration.rs"]
mod retained_registration;

struct Reader {
    calls: Cell<usize>,
    returned_version: &'static str,
}

impl S3VersionReader for Reader {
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
        let expected = reference("original");
        assert_eq!(expected.s3_object().unwrap().key, key);
        assert_eq!(version, "original");
        assert_eq!(byte_limit, CODEC_LIMIT);
        assert!(Instant::now() < deadline);
        Ok(S3VersionRead {
            returned_version_id: Some(self.returned_version.into()),
            body: Cursor::new(CONTENT),
        })
    }
}

fn reference(version: &str) -> ArtifactRef {
    ArtifactRef::s3(
        NAMESPACE,
        &blob_digest(CONTENT),
        CONTENT.len() as u64,
        BUCKET,
        version,
    )
    .unwrap()
}

fn result(version: &str) -> ResultBundle {
    ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Artifact(reference(version))),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap()
}

#[test]
#[ignore = "requires a fresh disposable PostgreSQL Unix-socket fixture"]
fn exact_completion_ack_loss_and_lock_wait() {
    let upstream = PathBuf::from(
        std::env::var_os("RUSTFLOW_TEST_POSTGRES_OWNED_SOCKET_DIR").expect("disposable socket dir"),
    );
    let connect = || {
        postgres::Config::new()
            .host_path(&upstream)
            .user("postgres")
            .dbname("postgres")
            .ssl_mode(SslMode::Disable)
            .options("-c statement_timeout=5000 -c lock_timeout=5000")
            .connect(NoTls)
            .unwrap()
    };
    let mut admin = connect();
    let mut work = PostgresTasks::initialize_local_preview(connect()).unwrap();
    let deployment = work.deployment().clone();
    let names = ["timely", "lost", "locked"];
    let plan = ObjectPlan {
        outputs: names
            .into_iter()
            .map(|name| {
                (
                    name.into(),
                    ObjectCodec {
                        id: CodecId::Json,
                        version: 1,
                        max_bytes: CODEC_LIMIT,
                        module: None,
                    },
                )
            })
            .collect(),
    };
    let revision = blob_digest(b"owned exact completion");
    let tasks = names.map(|name| Invocation {
        id: InvocationId {
            run: RUN.into(),
            revision: revision.clone(),
            task: name.into(),
        },
        definition: revision.clone(),
        inputs: blob_digest(b"exact input"),
        output_contract: plan.digest(),
        loss_policy: LossPolicy::Hold,
    });
    work.submit_shared_object_plan(
        &tasks.each_ref().map(|invocation| PreviewSubmission {
            invocation,
            predecessors: &[],
            retry: None,
        }),
        &plan,
    )
    .unwrap();
    let worker = work.register_worker("owned-acceptance").unwrap();
    let bundle = result("original");
    let [timely, lost, locked] = tasks.each_ref().map(|task| Completion {
        commit: format!("commit:{}", task.id.task),
        fence: work
            .claim(&task.id, &worker, 60_000)
            .unwrap()
            .unwrap()
            .fence,
        outcome: bundle.outcome_digest(),
        status: OutcomeStatus::Succeeded,
    });
    let reader = Reader {
        calls: Cell::new(0),
        returned_version: "original",
    };
    let wrong = Reader {
        calls: Cell::new(0),
        returned_version: "wrong",
    };
    let until = || Instant::now() + ACK_BUDGET;
    let complete = |owner: &mut Acceptance, completion: &Completion, reader: &Reader| {
        let deadline = until();
        owner.complete_s3_bundle(
            completion,
            &bundle,
            reader,
            4096,
            CompletionDeadlines {
                preflight: deadline,
                artifact: deadline,
                acceptance: deadline,
            },
        )
    };
    let upstream = upstream.join(".s.PGSQL.5432");
    let attach =
        |path: &Path| Acceptance::attach(path, &config(), deployment.clone(), until()).unwrap();
    let mut healthy = attach(&upstream);
    assert!(matches!(
        complete(&mut healthy, &timely, &wrong),
        Err(Error::Artifact(_))
    ));
    assert_eq!(wrong.calls.get(), 1);
    assert!(work.lookup(&timely.commit).unwrap().is_none());
    let receipt = complete(&mut healthy, &timely, &reader).unwrap();
    assert_eq!(receipt.completion, timely);
    assert_eq!(complete(&mut healthy, &timely, &reader).unwrap(), receipt);
    assert_eq!(reader.calls.get(), 1);

    let dir = SocketDir::new("acceptance-commit");
    let (path, listener) = dir.listener();
    thread::scope(|scope| {
        let (held, wait_held) = mpsc::sync_channel(1);
        let (closed, wait_closed) = mpsc::sync_channel(1);
        let (release, wait_release) = mpsc::sync_channel(1);
        let relay = scope.spawn(|| hold_commit(listener, &upstream, 3, held, closed, wait_release));
        let mut owner = attach(&path);
        let start = Instant::now();
        assert!(matches!(
            complete(&mut owner, &lost, &reader),
            Err(Error::ControlUnacknowledged)
        ));
        assert!((ACK_BUDGET..Duration::from_secs(3)).contains(&start.elapsed()));
        wait_held.recv_timeout(IO_LIMIT).unwrap();
        assert!(wait_closed.recv_timeout(IO_LIMIT).unwrap());
        assert_eq!(work.lookup(&lost.commit).unwrap().unwrap().completion, lost);
        assert_eq!(
            work.lookup_bundle(&lost.commit)
                .unwrap()
                .unwrap()
                .canonical_bytes(),
            bundle.canonical_bytes()
        );
        release.send(()).unwrap();
        relay.join().unwrap();
        assert!(matches!(
            complete(&mut owner, &lost, &reader),
            Err(Error::ControlUnacknowledged)
        ));
        assert_eq!(reader.calls.get(), 2);
        let mut replay = attach(&upstream);
        assert_eq!(
            replay
                .replay_s3_bundle(&lost, &bundle, until())
                .unwrap()
                .unwrap()
                .completion,
            lost
        );
        let changed = result("changed");
        let changed_completion = Completion {
            outcome: changed.outcome_digest(),
            ..lost.clone()
        };
        assert!(matches!(
            replay.replay_s3_bundle(&changed_completion, &changed, until()),
            Err(Error::Rejected(Rejection::Conflict))
        ));
        assert!(
            work.claim(&lost.fence.invocation, &worker, 30_000)
                .unwrap()
                .is_none()
        );
    });

    let mut blocker = connect();
    let mut lock = blocker.transaction().unwrap();
    lock.query_one(
        "SELECT 1 FROM flow_native_v1.invocation WHERE task = 'locked' FOR UPDATE",
        &[],
    )
    .unwrap();
    thread::scope(|scope| {
        let writer = scope.spawn(|| {
            let mut config = config();
            config.application_name("owned-acceptance-lock");
            let mut owner =
                Acceptance::attach(&upstream, &config, deployment.clone(), until()).unwrap();
            let reader = Reader {
                calls: Cell::new(0),
                returned_version: "original",
            };
            assert!(matches!(
                complete(&mut owner, &locked, &reader),
                Err(Error::ControlUnacknowledged)
            ));
            assert_eq!(reader.calls.get(), 1);
            assert!(matches!(
                owner.replay_s3_bundle(&locked, &bundle, until()),
                Err(Error::ControlUnacknowledged)
            ));
        });
        let deadline = until();
        loop {
            let blocked: bool = admin
                .query_one(
                    "SELECT EXISTS (SELECT 1 FROM pg_stat_activity
                WHERE application_name = 'owned-acceptance-lock' AND wait_event_type = 'Lock')",
                    &[],
                )
                .unwrap()
                .get(0);
            if blocked {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "expected a real invocation lock wait"
            );
            thread::sleep(Duration::from_millis(5));
        }
        assert!(
            healthy
                .replay_s3_bundle(&locked, &bundle, until())
                .unwrap()
                .is_none()
        );
        writer.join().unwrap();
    });
    lock.rollback().unwrap();
    assert_eq!(
        work.cancel(&locked.fence.invocation).unwrap(),
        Cancellation::HeldForRecovery
    );
    assert!(matches!(
        complete(&mut healthy, &locked, &reader),
        Err(Error::Rejected(Rejection::Stale))
    ));
    assert!(work.lookup(&locked.commit).unwrap().is_none());
    let row = admin.query_one("SELECT (SELECT count(*) FROM flow_native_v1.attempt),
        (SELECT count(*) FROM flow_native_v1.acceptance), (SELECT count(*) FROM flow_native_v1.outcome_outbox)", &[]).unwrap();
    assert_eq!(
        (
            row.get::<_, i64>(0),
            row.get::<_, i64>(1),
            row.get::<_, i64>(2)
        ),
        (3, 2, 2)
    );
}
