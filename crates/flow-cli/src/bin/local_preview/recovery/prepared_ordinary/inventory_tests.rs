use super::*;
use flow_model::{
    native_task::{
        Fence, Invocation, InvocationId, LossPolicy, OutcomeStatus, Rejection, TaskCommands,
    },
    ordinary_object::{CodecId, ObjectCodec, ObjectPlan},
    preview_submission::PreviewSubmission,
};
use flow_store::{
    artifact_verification::{S3VersionRead, S3VersionReadError, S3VersionReader},
    native_task::local_preview::RUN,
};
use flow_store_postgres::{
    PostgresTasks,
    owned_control::{CompletionDeadlines, claim_ordinary_once},
};
use postgres::{IsolationLevel, NoTls, config::SslMode};
use std::{
    cell::Cell, io::Cursor, os::unix::net::UnixListener, path::PathBuf, sync::mpsc, thread,
    time::Duration,
};

#[path = "../../../../../../flow-store-postgres/tests/support/renewal_ack.rs"]
mod fixture;
#[path = "../../../../../../flow-store-postgres/tests/support/hold_commit.rs"]
mod relay;

struct Reader(Cell<usize>);

impl S3VersionReader for Reader {
    type Body = Cursor<&'static [u8]>;

    fn workspace(&self) -> &str {
        flow_store::native_task::local_preview::NAMESPACE
    }

    fn bucket(&self) -> &str {
        "fixture-bucket"
    }

    fn get_version(
        &self,
        _: &str,
        version: &str,
        _: u64,
        deadline: Instant,
    ) -> std::result::Result<S3VersionRead<Self::Body>, S3VersionReadError> {
        assert!(Instant::now() < deadline);
        assert_eq!(version, "original");
        self.0.set(self.0.get() + 1);
        Ok(S3VersionRead {
            returned_version_id: Some(version.into()),
            body: Cursor::new(b"body"),
        })
    }
}

fn socket_dir() -> PathBuf {
    let dir = PathBuf::from(
        std::env::var_os("RUSTFLOW_TEST_PREPARED_INVENTORY_SOCKET_DIR")
            .expect("disposable socket dir"),
    );
    assert!(dir.is_absolute());
    dir
}

fn connect(dir: &Path, application: &str) -> Client {
    postgres::Config::new()
        .host_path(dir)
        .user("postgres")
        .dbname("postgres")
        .ssl_mode(SslMode::Disable)
        .application_name(application)
        .connect_timeout(Duration::from_secs(2))
        .options("-c statement_timeout=5000 -c lock_timeout=2000")
        .connect(NoTls)
        .unwrap()
}

fn config(application: &str) -> Config {
    let mut config = Config::new();
    config
        .user("postgres")
        .dbname("postgres")
        .ssl_mode(tokio_postgres::config::SslMode::Disable)
        .application_name(application);
    config
}

fn setup(dir: &Path) -> (Client, PostgresTasks, Fence) {
    let mut admin = connect(dir, "inventory-operator");
    let mut work = PostgresTasks::initialize_local_preview(connect(dir, "native-fixture")).unwrap();
    initialize(&mut admin).unwrap();
    let plan = ObjectPlan {
        outputs: [(
            "produce".into(),
            ObjectCodec {
                id: CodecId::Json,
                version: 1,
                max_bytes: 256,
                module: None,
            },
        )]
        .into(),
    };
    let revision = identity::blob_digest(b"inventory fixture definition");
    let invocation = Invocation {
        id: InvocationId {
            run: RUN.into(),
            revision: revision.clone(),
            task: "produce".into(),
        },
        definition: revision,
        inputs: identity::blob_digest(b"inventory fixture input"),
        output_contract: plan.digest(),
        loss_policy: LossPolicy::Hold,
    };
    work.submit_shared_object_plan(
        &[PreviewSubmission {
            invocation: &invocation,
            predecessors: &[],
            retry: None,
        }],
        &plan,
    )
    .unwrap();
    let worker = work.register_worker("inventory-fixture").unwrap();
    let fence = claim_ordinary_once(
        &dir.join(".s.PGSQL.5432"),
        &config("inventory-claim"),
        work.deployment(),
        &invocation.id,
        &worker,
        60_000,
        Instant::now() + Duration::from_secs(3),
    )
    .unwrap()
    .unwrap()
    .fence;
    (admin, work, fence)
}

fn make(fence: &Fence, version: &str) -> PreparedOrdinary {
    let deployment = &fence.deployment;
    let bundle = ResultBundle::new(
        &deployment.namespace,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Artifact(
                ArtifactRef::s3(
                    &deployment.namespace,
                    &identity::blob_digest(b"body"),
                    4,
                    "fixture-bucket",
                    version,
                )
                .unwrap(),
            )),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    PreparedOrdinary::new(
        Completion {
            commit: "inventory:original".into(),
            fence: fence.clone(),
            status: OutcomeStatus::Succeeded,
            outcome: bundle.outcome_digest(),
        },
        bundle,
    )
    .unwrap()
}

// Test choreography for the original caller only, not a source of native
// authority. Recovery never receives this send port.
fn send_after_fresh(publication: Result<Publication>, send: impl FnOnce()) -> Result<()> {
    if publication? == Publication::Fresh {
        send();
    }
    Ok(())
}

#[test]
#[ignore = "requires a fresh disposable PostgreSQL Unix-socket fixture"]
fn postgres_owned_claim_inventory_native_acceptance() {
    let dir = socket_dir();
    let (mut admin, work, fence) = setup(&dir);
    let socket = dir.join(".s.PGSQL.5432");
    let deadline = || Instant::now() + Duration::from_secs(3);
    let original = make(&fence, "original");
    let commit = &original.completion.commit;
    let publish_config = config("inventory-publication");
    let inventory = Inventory {
        socket: &socket,
        config: &publish_config,
    };
    let publication = publish(&inventory, &original, deadline());
    assert!(matches!(publication, Ok(Publication::Fresh)));
    let observer_config = config("inventory-observer");
    let discovery = Inventory {
        socket: &socket,
        config: &observer_config,
    };
    assert_eq!(
        reopen(&discovery, &fence.deployment, commit, deadline())
            .unwrap()
            .as_ref(),
        Some(&original)
    );
    assert!(work.lookup(commit).unwrap().is_none());
    let reader = Reader(Cell::new(0));
    send_after_fresh(publication, || {
        let mut owner = Acceptance::attach(
            &socket,
            &config("inventory-acceptance"),
            fence.deployment.clone(),
            deadline(),
        )
        .unwrap();
        let until = deadline();
        let receipt = owner
            .complete_s3_bundle(
                &original.completion,
                &original.bundle,
                &reader,
                4096,
                CompletionDeadlines {
                    preflight: until,
                    artifact: until,
                    acceptance: until,
                },
            )
            .unwrap();
        assert_eq!(receipt.completion, original.completion);
        assert_eq!(work.lookup(commit).unwrap(), Some(receipt));
    })
    .unwrap();
    assert_eq!(reader.0.get(), 1);
    assert_eq!(
        work.lookup_bundle(commit).unwrap().as_ref(),
        Some(&original.bundle)
    );
    let row = admin.query_one("SELECT (SELECT count(*) FROM flow_prepared_ordinary_test.pin),
        (SELECT count(*) FROM flow_native_v1.attempt), (SELECT count(*) FROM flow_native_v1.acceptance),
        (SELECT count(*) FROM flow_native_v1.outcome_outbox)", &[]).unwrap();
    assert_eq!([0, 1, 2, 3].map(|i| row.get::<_, i64>(i)), [1, 1, 1, 1]);
}

#[test]
#[ignore = "requires a fresh disposable PostgreSQL Unix-socket fixture"]
fn postgres_inventory_race_reopen_and_native_receipt() {
    let dir = socket_dir();
    let (mut admin, work, fence) = setup(&dir);
    let deployment = fence.deployment.clone();
    let make = |version| make(&fence, version);
    let until = || Instant::now() + Duration::from_secs(5);
    let socket = dir.join(".s.PGSQL.5432");
    let discovery = config("inventory-discovery");
    let replacement = Inventory {
        socket: &socket,
        config: &discovery,
    };
    let owner = || Acceptance::attach(&socket, &discovery, deployment.clone(), until()).unwrap();
    let publish = |name: &str, prepared: &PreparedOrdinary| {
        publish(
            &Inventory {
                socket: &socket,
                config: &config(name),
            },
            prepared,
            until(),
        )
    };
    let original = make("original");
    let commit = original.completion.commit.clone();
    let changed = make("changed");
    let mut producer = connect(&dir, "inventory-producer");
    let mut publication = producer
        .build_transaction()
        .isolation_level(IsolationLevel::ReadCommitted)
        .start()
        .unwrap();
    publication.batch_execute(SETTINGS).unwrap();
    let decision = pin_in_transaction(&mut publication, &original).unwrap();
    assert_eq!(decision, Publication::Fresh);
    let acknowledged = thread::scope(|scope| {
        let exact = scope.spawn(|| publish("inventory-exact", &original));
        let conflict = scope.spawn(|| publish("inventory-conflict", &changed));
        let deadline = Instant::now() + Duration::from_secs(1);
        loop {
            let waiting: i64 = admin
                .query_one(
                    "SELECT count(*) FROM pg_stat_activity WHERE application_name IN
                 ('inventory-exact', 'inventory-conflict') AND wait_event_type = 'Lock'",
                    &[],
                )
                .unwrap()
                .get(0);
            if waiting == 2 {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "both competing publishers must reach the real table lock"
            );
            thread::sleep(Duration::from_millis(5));
        }
        assert!(
            resolve(&replacement, &deployment, &commit, &mut owner(), until())
                .unwrap()
                .is_none()
        );
        publication.commit().unwrap(); // Acknowledged pre-send boundary.
        assert_eq!(exact.join().unwrap().unwrap(), Publication::ExactRepeat);
        assert!(matches!(
            conflict.join().unwrap(),
            Err(InventoryError::Conflict)
        ));
        Ok(decision)
    });
    drop(producer);

    let mut stale = deployment.clone();
    stale.incarnation = "not-the-database-incarnation".into();
    assert!(matches!(
        reopen(&replacement, &stale, &commit, until()),
        Err(InventoryError::WrongDeployment)
    ));
    assert_eq!(
        reopen(&replacement, &deployment, &commit, until())
            .unwrap()
            .as_ref(),
        Some(&original)
    );
    assert!(
        resolve(&replacement, &deployment, &commit, &mut owner(), until())
            .unwrap()
            .is_none()
    );
    assert!(work.lookup(&commit).unwrap().is_none());

    // Only the original producer sends final acceptance, after publication.
    // No real provider: one fake read on fresh native acceptance, none on replay.
    let reader = Reader(Cell::new(0));
    let deadline = until();
    send_after_fresh(acknowledged, || {
        owner()
            .complete_s3_bundle(
                &original.completion,
                &original.bundle,
                &reader,
                4096,
                CompletionDeadlines {
                    preflight: deadline,
                    artifact: deadline,
                    acceptance: deadline,
                },
            )
            .unwrap(); // Discard the returned receipt; native COMMIT I/O is not faulted here.
    })
    .unwrap();
    assert_eq!(reader.0.get(), 1);
    let canonical = original.bundle.canonical_bytes().to_vec();
    drop(original);
    let receipt = resolve(&replacement, &deployment, &commit, &mut owner(), until())
        .unwrap()
        .unwrap();
    assert_eq!(receipt, work.lookup(&commit).unwrap().unwrap());
    assert_eq!(
        work.lookup_bundle(&commit)
            .unwrap()
            .unwrap()
            .canonical_bytes(),
        canonical
    );
    assert_eq!(reader.0.get(), 1);

    // Simulate out-of-band corruption with a privileged test connection.
    // One fault breaks integrity, the other has a valid digest for the WRONG operation.
    admin
        .execute(
            "UPDATE flow_prepared_ordinary_test.pin SET digest = $1",
            &[&&[0u8; 32][..]],
        )
        .unwrap();
    assert!(matches!(
        resolve(&replacement, &deployment, &commit, &mut owner(), until()),
        Err(InventoryError::InvalidRecord)
    ));
    let mut moved = make("original");
    moved.completion.commit = "different-operation".into();
    let record = moved.canonical_bytes().unwrap();
    let digest = identity::sha256_bytes(&record);
    admin
        .execute(
            "UPDATE flow_prepared_ordinary_test.pin SET record = $1, digest = $2",
            &[&record, &&digest[..]],
        )
        .unwrap();
    assert!(matches!(
        reopen(&replacement, &deployment, &commit, until()),
        Err(InventoryError::InvalidRecord)
    ));
    assert!(matches!(
        publish("inventory-no-repair", &make("original")),
        Err(InventoryError::Conflict)
    ));
    // Canonical and scoped but disagrees with native retained evidence.
    let record = changed.canonical_bytes().unwrap();
    let digest = identity::sha256_bytes(&record);
    admin
        .execute(
            "UPDATE flow_prepared_ordinary_test.pin SET record = $1, digest = $2",
            &[&record, &&digest[..]],
        )
        .unwrap();
    assert!(matches!(
        resolve(&replacement, &deployment, &commit, &mut owner(), until()),
        Err(InventoryError::Oracle(PostgresError::Rejected(
            Rejection::Conflict
        )))
    ));

    let mut other = make("independent");
    other.completion.fence.deployment = stale;
    assert!(matches!(
        publish("inventory-stale", &other),
        Err(InventoryError::WrongDeployment)
    ));
    other.completion.fence.deployment = deployment.clone();
    let mut lock = admin.transaction().unwrap();
    lock.batch_execute("LOCK TABLE flow_prepared_ordinary_test.pin IN ACCESS EXCLUSIVE MODE")
        .unwrap();
    other.completion.commit = "inventory:blocked".into();
    thread::scope(|scope| {
        let writer = scope.spawn(|| publish("inventory-blocked", &other));
        assert!(matches!(
            resolve(&replacement, &deployment, &commit, &mut owner(), until()),
            Err(InventoryError::Unacknowledged)
        ));
        assert!(matches!(
            writer.join().unwrap(),
            Err(InventoryError::Unacknowledged)
        ));
    });
    lock.rollback().unwrap();
    assert!(
        reopen(&replacement, &deployment, "inventory:blocked", until())
            .unwrap()
            .is_none()
    );
    for i in 2..=CAPACITY {
        other.completion.commit = format!("inventory:{i}");
        assert_eq!(
            publish("inventory-fill", &other).unwrap(),
            Publication::Fresh
        );
    }
    assert_eq!(
        publish("inventory-full-exact", &other).unwrap(),
        Publication::ExactRepeat
    );
    other.completion.commit = "inventory:over-capacity".into();
    assert!(matches!(
        publish("inventory-full", &other),
        Err(InventoryError::Full)
    ));

    let row = admin.query_one("SELECT (SELECT count(*) FROM flow_prepared_ordinary_test.pin),
        (SELECT count(*) FROM flow_native_v1.attempt), (SELECT count(*) FROM flow_native_v1.acceptance),
        (SELECT count(*) FROM flow_native_v1.outcome_outbox)", &[]).unwrap();
    assert_eq!(
        [0, 1, 2, 3].map(|i| row.get::<_, i64>(i)),
        [i64::from(CAPACITY), 1, 1, 1]
    );
}

#[test]
#[ignore = "requires a fresh disposable PostgreSQL Unix-socket fixture"]
fn postgres_inventory_withheld_publication_ack_never_sends_acceptance() {
    const IO_LIMIT: Duration = Duration::from_secs(5);
    const ACK_BUDGET: Duration = Duration::from_millis(900);

    let dir = socket_dir();
    let (mut admin, work, fence) = setup(&dir);
    let deployment = &fence.deployment;
    let original = make(&fence, "original");
    let commit = &original.completion.commit;
    let until = || Instant::now() + IO_LIMIT;
    let socket = dir.join(".s.PGSQL.5432");
    let discovery = config("inventory-independent-observer");
    let replacement = Inventory {
        socket: &socket,
        config: &discovery,
    };
    let owner = || Acceptance::attach(&socket, &discovery, deployment.clone(), until()).unwrap();
    assert!(
        reopen(&replacement, deployment, commit, until())
            .unwrap()
            .is_none()
    );
    assert!(
        resolve(&replacement, deployment, commit, &mut owner(), until())
            .unwrap()
            .is_none()
    );

    let proxy = dir.join("publication-relay");
    let listener = UnixListener::bind(&proxy).unwrap();
    listener.set_nonblocking(true).unwrap();
    let (held, wait_held) = mpsc::sync_channel(1);
    let (closed, wait_closed) = mpsc::sync_channel(1);
    let (release, wait_release) = mpsc::sync_channel(1);
    let (returned, wait_returned) = mpsc::sync_channel(1);
    thread::scope(|scope| {
        let socket = &socket;
        let relayer = scope.spawn(move || {
            // The dedicated publisher has exactly one transaction. The relay
            // observes actual COMMIT + idle ReadyForQuery from PG, forwards neither.
            relay::hold_commit(listener, socket, 1, held, closed, wait_release);
        });
        let caller = scope.spawn(|| {
            let inventory = Inventory {
                socket: &proxy,
                config: &config("inventory-original"),
            };
            let start = Instant::now();
            let publication = publish(&inventory, &original, start + ACK_BUDGET);
            let elapsed = start.elapsed();
            let result = send_after_fresh(publication, || panic!("final acceptance was sent"));
            returned.send((result, elapsed)).unwrap();
        });
        wait_held.recv_timeout(IO_LIMIT).unwrap();
        assert_eq!(
            reopen(&replacement, deployment, commit, until())
                .unwrap()
                .as_ref(),
            Some(&original)
        );
        assert!(
            resolve(&replacement, deployment, commit, &mut owner(), until())
                .unwrap()
                .is_none()
        );
        let (result, elapsed) = wait_returned.recv_timeout(IO_LIMIT).unwrap();
        assert!(matches!(result, Err(InventoryError::Unacknowledged)));
        assert!((ACK_BUDGET..Duration::from_secs(3)).contains(&elapsed));
        assert!(
            wait_closed.recv_timeout(IO_LIMIT).unwrap(),
            "publisher socket must retire before relay release"
        );
        release.send(()).unwrap();
        relayer.join().unwrap();
        caller.join().unwrap();
    });
    std::fs::remove_file(&proxy).unwrap();

    let repeat = publish(&replacement, &original, until());
    assert!(matches!(repeat, Ok(Publication::ExactRepeat)));
    send_after_fresh(repeat, || panic!("metadata repeat cannot send acceptance")).unwrap();
    assert!(
        resolve(&replacement, deployment, commit, &mut owner(), until())
            .unwrap()
            .is_none()
    );
    assert!(work.lookup(commit).unwrap().is_none());
    let row = admin.query_one("SELECT (SELECT count(*) FROM flow_prepared_ordinary_test.pin),
        (SELECT count(*) FROM flow_native_v1.attempt), (SELECT count(*) FROM flow_native_v1.acceptance),
        (SELECT count(*) FROM flow_native_v1.outcome_outbox)", &[]).unwrap();
    assert_eq!([0, 1, 2, 3].map(|i| row.get::<_, i64>(i)), [1, 1, 0, 0]);
}
