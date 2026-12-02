use super::*;
use flow_model::{
    native_task::{
        Cancellation, Fence, Invocation, InvocationId, LossPolicy, OutcomeStatus, Rejection,
        TaskCommands,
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
use postgres::{Client, IsolationLevel, NoTls, config::SslMode};
use std::{
    cell::Cell, io::Cursor, os::unix::net::UnixListener, path::PathBuf, sync::mpsc, thread,
    time::Duration,
};

#[path = "../../../../../../flow-store-postgres/tests/support/renewal_ack.rs"]
mod fixture;
#[path = "../../../../../../flow-store-postgres/tests/support/hold_commit.rs"]
mod relay;

pub(super) struct Reader(pub(super) Cell<usize>);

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
    let (admin, work, admission) = setup_admission(dir);
    (admin, work, admission.fence)
}

fn setup_admission(dir: &Path) -> (Client, PostgresTasks, Admission) {
    let mut admin = connect(dir, "inventory-operator");
    let mut work = PostgresTasks::initialize_local_preview(connect(dir, "native-fixture")).unwrap();
    initialize(&mut admin).unwrap();
    let (id, worker) = submit_plan(&mut work);
    let admission = claim_ordinary_once(
        &dir.join(".s.PGSQL.5432"),
        &config("inventory-claim"),
        work.deployment(),
        &id,
        &worker,
        60_000,
        Instant::now() + Duration::from_secs(3),
    )
    .unwrap()
    .unwrap();
    (admin, work, admission)
}

pub(super) fn submit_plan(work: &mut PostgresTasks) -> (InvocationId, String) {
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
    (invocation.id, worker)
}

pub(super) fn make(fence: &Fence, version: &str) -> PreparedOrdinary {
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

fn login(admin: &mut Client, role: &str, grants: &str) -> Config {
    // Fixed test role names, random disposable SCRAM secrets kept in process
    // memory only. Admin is a peer-authenticated deployment account.
    let secret: String = admin
        .query_one("SELECT gen_random_uuid()::text", &[])
        .unwrap()
        .get(0);
    admin
        .batch_execute(&format!(
            "CREATE ROLE {role} LOGIN PASSWORD '{secret}'; {grants}"
        ))
        .unwrap();
    let mut login = config(role);
    login.user(role).password(secret);
    login
}

fn acl_client(dir: &Path, config: &Config) -> Client {
    let mut config = postgres::Config::from(config.clone());
    config
        .host_path(dir)
        .connect_timeout(Duration::from_secs(2));
    config.connect(NoTls).unwrap()
}

fn peer_login(role: &str) -> Config {
    let mut config = config(role);
    config.user(role);
    config
}

#[test]
#[ignore = "requires fresh PostgreSQL with peer admin/publisher and SCRAM for unrelated logins"]
fn postgres_inventory_operation_bound_roles() {
    bound_roles(false);
}

#[test]
#[ignore = "requires fresh PostgreSQL with peer admin/publisher and SCRAM for unrelated logins"]
fn postgres_inventory_operation_bound_roles_lost_ack() {
    bound_roles(true);
}

fn bound_roles(lose_ack: bool) {
    let dir = socket_dir();
    let (mut admin, mut work, admission) = setup_admission(&dir);
    let fence = &admission.fence;
    let original = make(fence, "original");
    let stable_commit = "inventory:original"; // chosen by the original control owner
    let socket = dir.join(".s.PGSQL.5432");
    let until = || Instant::now() + Duration::from_secs(4);
    let owner_config = config("inventory-deployment-owner");
    let owner = Inventory {
        socket: &socket,
        config: &owner_config,
    };
    let publication_acl = |role: &str| {
        format!(
            "GRANT USAGE ON SCHEMA flow_prepared_ordinary_test TO {role};
        GRANT EXECUTE ON FUNCTION flow_prepared_ordinary_test.publish(bytea) TO {role}"
        )
    };
    let writer = peer_login("rf_publisher");
    let blank = login(&mut admin, "inv_unbound", &publication_acl("inv_unbound"));
    let reader = login(&mut admin, "inv_reader", "GRANT USAGE ON SCHEMA flow_prepared_ordinary_test TO inv_reader;
        GRANT SELECT ON flow_prepared_ordinary_test.deployment, flow_prepared_ordinary_test.pin TO inv_reader");
    let task = login(&mut admin, "inv_task", "");
    let provider = login(&mut admin, "inv_provider", "");
    let author = Inventory {
        socket: &socket,
        config: &writer,
    };
    let discovery = Inventory {
        socket: &socket,
        config: &reader,
    };
    let observe = || reopen(&discovery, &fence.deployment, stable_commit, until()).unwrap();
    let mut other_op = make(fence, "original");
    other_op.completion.commit = "another-operation".into();
    let allocate = |login, admission: &Admission, commit, prepared| {
        allocate_original_publisher(
            &owner,
            login,
            admission,
            admission.lease_until_ms,
            commit,
            prepared,
            until(),
        )
    };
    assert!(matches!(
        allocate("rf_publisher", &admission, stable_commit, &other_op),
        Err(InventoryError::Denied)
    ));
    let mut false_admission = admission.clone();
    false_admission.fence.worker_incarnation = work.register_worker("different-worker").unwrap();
    let false_prepared = make(&false_admission.fence, "original");
    assert!(matches!(
        allocate(
            "rf_publisher",
            &false_admission,
            stable_commit,
            &false_prepared
        ),
        Err(InventoryError::Denied)
    ));
    assert!(observe().is_none());
    assert!(matches!(
        publish_bound(&author, &original, until()),
        Err(InventoryError::Unacknowledged)
    ));
    assert!(matches!(
        allocate_original_publisher(
            &owner,
            "rf_publisher",
            &admission,
            admission.lease_until_ms + 1,
            stable_commit,
            &original,
            until()
        ),
        Err(InventoryError::Denied)
    ));
    allocate("rf_publisher", &admission, stable_commit, &original).unwrap();
    assert_eq!(
        admin
            .query_one(
                "SELECT expires_ms FROM flow_prepared_ordinary_test.publisher",
                &[]
            )
            .unwrap()
            .get::<_, i64>(0),
        admission.lease_until_ms
    );
    assert!(allocate("rf_publisher", &admission, "another-operation", &other_op).is_err());
    assert!(allocate("inv_new_role", &admission, stable_commit, &original).is_err());
    assert!(allocate("inv_unbound", &admission, "another-operation", &other_op).is_err());
    assert!(
        admin
            .query_opt("SELECT 1 FROM pg_roles WHERE rolname = 'inv_new_role'", &[])
            .unwrap()
            .is_none()
    );
    let bytes = original.canonical_bytes().unwrap();
    let privilege = |err: postgres::Error| {
        assert_eq!(
            err.code(),
            Some(&postgres::error::SqlState::INSUFFICIENT_PRIVILEGE)
        )
    };
    for candidate in [&writer, &reader, &task, &provider, &blank] {
        let mut raw = acl_client(&dir, candidate);
        for sql in [
            "SELECT * FROM flow_prepared_ordinary_test.publisher",
            "INSERT INTO flow_prepared_ordinary_test.publisher DEFAULT VALUES",
            "UPDATE flow_prepared_ordinary_test.publisher SET expires_ms = 9223372036854775807",
            "INSERT INTO flow_prepared_ordinary_test.pin DEFAULT VALUES",
            "UPDATE flow_prepared_ordinary_test.pin SET record = ''::bytea",
            "DELETE FROM flow_prepared_ordinary_test.pin",
            "SELECT * FROM flow_native_v1.attempt",
            "SELECT * FROM flow_native_v1.acceptance",
            "SELECT flow_prepared_ordinary_test.pin_exact(NULL, NULL, NULL, NULL, NULL, NULL)",
        ] {
            privilege(raw.simple_query(sql).expect_err("role escaped its ACL"));
        }
        privilege(
            raw.simple_query("SET SESSION AUTHORIZATION postgres")
                .err()
                .unwrap(),
        );
        if candidate.get_user() != writer.get_user() {
            privilege(raw.simple_query("SET ROLE rf_publisher").err().unwrap());
        }
        if candidate.get_user() != reader.get_user() {
            privilege(
                raw.simple_query("SELECT * FROM flow_prepared_ordinary_test.pin")
                    .err()
                    .unwrap(),
            );
        }
    }
    for candidate in [&task, &provider, &reader] {
        privilege(
            acl_client(&dir, candidate)
                .query_one("SELECT flow_prepared_ordinary_test.publish($1)", &[&bytes])
                .unwrap_err(),
        );
    }
    // Merely having EXECUTE is insufficient and caller-supplied session labels
    // do not change the authenticated role supplying the binding.
    let mut raw_unbound = acl_client(&dir, &blank);
    raw_unbound
        .simple_query("SET application_name = 'rf_publisher'")
        .unwrap();
    assert_eq!(
        raw_unbound
            .query_one("SELECT flow_prepared_ordinary_test.publish($1)", &[&bytes])
            .unwrap()
            .get::<_, &str>(0),
        "denied"
    );
    for other in [
        &other_op,
        &false_prepared,
        &make(fence, "substituted-version"),
    ] {
        assert!(matches!(
            publish_bound(&author, other, until()),
            Err(InventoryError::Denied)
        ));
    }
    let mut different_deployment = fence.clone();
    different_deployment.deployment.incarnation = "other-incarnation".into();
    assert!(matches!(
        publish_bound(&author, &make(&different_deployment, "original"), until()),
        Err(InventoryError::Denied)
    ));
    assert!(observe().is_none());
    assert!(work.lookup(stable_commit).unwrap().is_none());
    // The mapped subprocess fixture tests startup denial across kernel UIDs.
    // This SQL-only fixture uses one runner UID for the peer-mapped logins.

    if lose_ack {
        let proxy = dir.join("bound-publication-relay");
        let listener = UnixListener::bind(&proxy).unwrap();
        listener.set_nonblocking(true).unwrap();
        let (held, wait_held) = mpsc::sync_channel(1);
        let (closed, wait_closed) = mpsc::sync_channel(1);
        let (release, wait_release) = mpsc::sync_channel(1);
        thread::scope(|scope| {
            let upstream = &socket;
            let relayer = scope.spawn(move || {
                relay::hold_commit(listener, upstream, 1, held, closed, wait_release)
            });
            let caller = scope.spawn(|| {
                let start = Instant::now();
                let publication = publish_bound(
                    &Inventory {
                        socket: &proxy,
                        config: &writer,
                    },
                    &original,
                    start + Duration::from_millis(900),
                );
                assert!(
                    (Duration::from_millis(900)..Duration::from_secs(3)).contains(&start.elapsed())
                );
                assert!(matches!(
                    send_after_fresh(publication, || panic!(
                        "sent acceptance on unknown publication"
                    )),
                    Err(InventoryError::Unacknowledged)
                ));
            });
            wait_held.recv_timeout(Duration::from_secs(4)).unwrap();
            assert_eq!(observe().as_ref(), Some(&original));
            assert!(work.lookup(stable_commit).unwrap().is_none());
            caller.join().unwrap();
            assert!(wait_closed.recv_timeout(Duration::from_secs(4)).unwrap());
            release.send(()).unwrap();
            relayer.join().unwrap();
        });
        std::fs::remove_file(&proxy).unwrap();
    } else {
        assert_eq!(
            publish_bound(&author, &original, until()).unwrap(),
            Publication::Fresh
        );
    }
    assert_eq!(observe().as_ref(), Some(&original));
    let repeat = publish_bound(&author, &original, until());
    assert!(matches!(repeat, Ok(Publication::ExactRepeat)));
    send_after_fresh(repeat, || panic!("repeat is not permission to send")).unwrap();
    let mut established = acl_client(&dir, &writer);
    assert_eq!(
        retire_bound_publisher(
            &owner,
            &fence.deployment,
            &fence.attempt,
            stable_commit,
            until()
        )
        .unwrap(),
        Retirement::Retired
    );
    assert!(matches!(
        publish_bound(&author, &original, until()),
        Err(InventoryError::Unacknowledged)
    ));
    // NOLOGIN does not terminate a session. The retired binding independently
    // denies publication on a connection that was authenticated before it.
    assert_eq!(
        established
            .query_one("SELECT 1", &[])
            .unwrap()
            .get::<_, i32>(0),
        1
    );
    assert_eq!(
        established
            .query_one("SELECT flow_prepared_ordinary_test.publish($1)", &[&bytes])
            .unwrap()
            .get::<_, &str>(0),
        "denied"
    );
    let row = admin.query_one("SELECT (SELECT count(*) FROM flow_prepared_ordinary_test.publisher),
         (SELECT count(*) FROM flow_prepared_ordinary_test.pin), (SELECT count(*) FROM flow_native_v1.attempt),
         (SELECT count(*) FROM flow_native_v1.acceptance), (SELECT count(*) FROM flow_native_v1.outcome_outbox)", &[]).unwrap();
    assert_eq!(
        [0, 1, 2, 3, 4].map(|i| row.get::<_, i64>(i)),
        [1, 1, 1, 0, 0]
    );

    // Compare with real native cancellation: the read-only pin remains, but
    // the issuer cannot mint another grant under the old fence.
    assert_eq!(
        work.cancel(&fence.invocation).unwrap(),
        Cancellation::HeldForRecovery
    );
    assert!(matches!(
        allocate("inv_new_role", &admission, "another-operation", &other_op),
        Err(InventoryError::Denied)
    ));
    assert_eq!(observe().as_ref(), Some(&original));
}

#[test]
#[ignore = "requires fresh PostgreSQL with peer-mapped admin, publisher and replacement owner"]
fn postgres_inventory_allocation_lost_before_commit() {
    allocation_owner_loss(false);
}

#[test]
#[ignore = "requires fresh PostgreSQL with peer-mapped admin, publisher and replacement owner"]
fn postgres_inventory_allocation_lost_after_commit() {
    allocation_owner_loss(true);
}

fn allocation_owner_loss(committed: bool) {
    let dir = socket_dir();
    let (mut admin, work, admission) = setup_admission(&dir);
    assert_eq!(
        admin
            .query_one("SHOW server_version_num", &[])
            .unwrap()
            .get::<_, &str>(0),
        "160004"
    );
    let socket = dir.join(".s.PGSQL.5432");
    let commit = "inventory:original";
    let deployment = admission.fence.deployment.clone();
    let attempt = admission.fence.attempt.clone();
    admin
        .batch_execute(
            "REVOKE ALL ON DATABASE postgres FROM PUBLIC;
        CREATE ROLE inv_allocation_replacement LOGIN SUPERUSER;
        CREATE ROLE inv_unrelated LOGIN;",
        )
        .unwrap();
    let proxy = dir.join("allocation-relay");
    let listener = UnixListener::bind(&proxy).unwrap();
    listener.set_nonblocking(true).unwrap();
    let (held, wait_held) = mpsc::sync_channel(1);
    let (closed, wait_closed) = mpsc::sync_channel(1);
    let (release, wait_release) = mpsc::sync_channel(1);
    let allocation_state = |client: &mut Client| {
        let row = client.query_one("SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'inv_allocated'),
            EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'inv_allocated' AND rolcanlogin),
            EXISTS (SELECT 1 FROM flow_prepared_ordinary_test.publisher p JOIN pg_roles r
                ON r.oid = p.role_oid AND r.rolname = p.role_name WHERE r.rolname = 'inv_allocated'
                AND p.namespace = $1 AND p.incarnation = $2 AND p.attempt = $3 AND p.commit_key = $4 AND NOT p.retired)",
                &[&deployment.namespace, &deployment.incarnation, &attempt, &commit]).unwrap();
        [0, 1, 2].map(|i| row.get::<_, bool>(i))
    };
    {
        let prepared = make(&admission.fence, "original");
        let issuer = config("allocation-original-owner");
        let target = if committed {
            // First COMMIT is read-only native deployment attachment.
            (fixture::COMMIT, b'I', 2)
        } else {
            // The last DDL ran, but the client cannot send COMMIT before
            // it receives this simple-query reply and ReadyForQuery.
            (b"ALTER ROLE\0".as_slice(), b'T', 1)
        };
        thread::scope(|scope| {
            let upstream = &socket;
            let relayer = scope.spawn(move || {
                relay::at_command(listener, upstream, target, closed, |_, _| {
                    held.send(()).unwrap();
                    wait_release.recv_timeout(Duration::from_secs(6)).unwrap();
                });
            });
            let caller = scope.spawn(move || {
                allocate_original_publisher(
                    &Inventory {
                        socket: &proxy,
                        config: &issuer,
                    },
                    "inv_allocated",
                    &admission,
                    admission.lease_until_ms,
                    commit,
                    &prepared,
                    Instant::now() + Duration::from_millis(900),
                )
            });
            wait_held.recv_timeout(Duration::from_secs(4)).unwrap();
            assert_eq!(allocation_state(&mut admin), [committed; 3]);
            assert!(matches!(
                caller.join().unwrap(),
                Err(InventoryError::Unacknowledged)
            ));
            assert!(wait_closed.recv_timeout(Duration::from_secs(4)).unwrap());
            release.send(()).unwrap();
            relayer.join().unwrap();
        });
    }
    if !committed {
        // Synchronize with rollback of the abandoned role DDL, not merely
        // a snapshot that cannot yet see the pending transaction.
        admin
            .batch_execute(
                "BEGIN; LOCK TABLE pg_catalog.pg_authid IN SHARE ROW EXCLUSIVE MODE; COMMIT",
            )
            .unwrap();
        assert_eq!(allocation_state(&mut admin), [false; 3]);
    }
    // Fresh owner has trusted scope and its own authentication only. It
    // does not get the publisher identity, original admission or envelope.
    let replacement = peer_login("inv_allocation_replacement");
    let retirement = retire_bound_publisher(
        &Inventory {
            socket: &socket,
            config: &replacement,
        },
        &deployment,
        &attempt,
        commit,
        Instant::now() + Duration::from_secs(3),
    );
    if committed {
        assert_eq!(retirement.unwrap(), Retirement::Retired);
    } else {
        assert!(matches!(
            retirement,
            Err(InventoryError::NoPublisherBinding)
        ));
    }
    let mut startup = postgres::Config::from(peer_login("inv_allocated"));
    startup
        .host_path(&dir)
        .connect_timeout(Duration::from_secs(2));
    assert_eq!(
        startup
            .connect(NoTls)
            .err()
            .expect("publisher startup denied")
            .code(),
        Some(&postgres::error::SqlState::INVALID_AUTHORIZATION_SPECIFICATION)
    );
    let row = admin.query_one("SELECT (SELECT count(*) FROM flow_prepared_ordinary_test.publisher),
         (SELECT count(*) FROM flow_prepared_ordinary_test.publisher WHERE retired),
         (SELECT count(*) FROM flow_prepared_ordinary_test.pin), (SELECT count(*) FROM flow_native_v1.attempt),
         (SELECT count(*) FROM flow_native_v1.acceptance), (SELECT count(*) FROM flow_native_v1.outcome_outbox),
         (SELECT rolcanlogin FROM pg_roles WHERE rolname = 'inv_unrelated')", &[]).unwrap();
    assert_eq!(
        [0, 1, 2, 3, 4, 5].map(|i| row.get::<_, i64>(i)),
        [i64::from(committed), i64::from(committed), 0, 1, 0, 0]
    );
    assert!(row.get::<_, bool>(6));
    assert!(work.lookup(commit).unwrap().is_none());
}

#[test]
#[ignore = "requires fresh PostgreSQL with peer admin/publisher and SCRAM for unrelated logins"]
fn postgres_inventory_reconcile_retirement_ack_loss() {
    let dir = socket_dir();
    let (mut admin, work, admission) = setup_admission(&dir);
    let socket = dir.join(".s.PGSQL.5432");
    let until = || Instant::now() + Duration::from_secs(4);
    let commit = "inventory:original"; // original deployment control metadata
    let deployment = &admission.fence.deployment.clone();
    let attempt = admission.fence.attempt.clone();
    // A separate fixture deployment principal, provisioned through the same
    // trusted admin channel. Neither publisher nor inventory reader is elevated.
    let replacement = login(
        &mut admin,
        "inv_replacement_owner",
        "ALTER ROLE inv_replacement_owner SUPERUSER",
    );
    let writer = peer_login("inv_abandoned");
    login(&mut admin, "inv_not_bound", "");
    let recover = |deployment: &Deployment, attempt: &str, commit: &str| {
        retire_bound_publisher(
            &Inventory {
                socket: &socket,
                config: &replacement,
            },
            deployment,
            attempt,
            commit,
            until(),
        )
    };
    assert!(matches!(
        recover(deployment, &attempt, commit),
        Err(InventoryError::NoPublisherBinding)
    ));
    let prepared = make(&admission.fence, "original");
    let bytes = prepared.canonical_bytes().unwrap();
    let mut established;
    {
        let (admission, prepared) = (admission, prepared);
        let issuer = config("original-inventory-owner");
        allocate_original_publisher(
            &Inventory {
                socket: &socket,
                config: &issuer,
            },
            "inv_abandoned",
            &admission,
            admission.lease_until_ms,
            commit,
            &prepared,
            until(),
        )
        .unwrap();
        established = acl_client(&dir, &writer);
        // Prove this exact established session and envelope can publish before
        // retirement. Roll back the probe to recover an abandoned binding with
        // no discoverable pin or acceptance, not a completed operation.
        let mut probe = established.transaction().unwrap();
        assert_eq!(
            probe
                .query_one("SELECT flow_prepared_ordinary_test.publish($1)", &[&bytes])
                .unwrap()
                .get::<_, &str>(0),
            "fresh"
        );
        probe.rollback().unwrap();
        let mut wrong_deployment = deployment.clone();
        wrong_deployment.incarnation = "other-incarnation".into();
        for (d, a, c) in [
            (&wrong_deployment, attempt.as_str(), commit),
            (deployment, "other-attempt", commit),
            (deployment, attempt.as_str(), "other-commit"),
        ] {
            assert!(matches!(
                recover(d, a, c),
                Err(InventoryError::NoPublisherBinding)
            ));
        }
        let proxy = dir.join("retirement-relay");
        let listener = UnixListener::bind(&proxy).unwrap();
        listener.set_nonblocking(true).unwrap();
        let (held, wait_held) = mpsc::sync_channel(1);
        let (closed, wait_closed) = mpsc::sync_channel(1);
        let (release, wait_release) = mpsc::sync_channel(1);
        thread::scope(|scope| {
            let upstream = &socket;
            let relayer = scope.spawn(move || {
                relay::hold_commit(listener, upstream, 1, held, closed, wait_release)
            });
            let caller = scope.spawn(|| {
                retire_bound_publisher(
                    &Inventory {
                        socket: &proxy,
                        config: &issuer,
                    },
                    deployment,
                    &attempt,
                    commit,
                    Instant::now() + Duration::from_millis(900),
                )
            });
            // The relay saw COMMIT and idle ReadyForQuery, but the issuer did not.
            wait_held.recv_timeout(Duration::from_secs(4)).unwrap();
            assert!(matches!(
                caller.join().unwrap(),
                Err(InventoryError::Unacknowledged)
            ));
            assert!(wait_closed.recv_timeout(Duration::from_secs(4)).unwrap());
            release.send(()).unwrap();
            relayer.join().unwrap();
        });
        std::fs::remove_file(proxy).unwrap();
    }
    // A fresh owner uses only its own SQL access and the retained original
    // scope. Neither an envelope/pin nor the abandoned login is an input.
    assert_eq!(
        recover(deployment, &attempt, commit).unwrap(),
        Retirement::AlreadyRetired
    );
    let mut startup = postgres::Config::from(writer);
    startup
        .host_path(&dir)
        .connect_timeout(Duration::from_secs(2));
    let err = startup
        .connect(NoTls)
        .err()
        .expect("NOLOGIN must deny fresh startup");
    assert_eq!(
        err.code(),
        Some(&postgres::error::SqlState::INVALID_AUTHORIZATION_SPECIFICATION)
    );
    let row = established
        .query_one(
            "SELECT session_user::text, flow_prepared_ordinary_test.publish($1)",
            &[&bytes],
        )
        .unwrap();
    assert_eq!(
        (row.get::<_, &str>(0), row.get::<_, &str>(1)),
        ("inv_abandoned", "denied")
    );
    assert!(
        admin
            .query_one(
                "SELECT rolcanlogin FROM pg_catalog.pg_roles WHERE rolname = 'inv_not_bound'",
                &[]
            )
            .unwrap()
            .get::<_, bool>(0)
    );
    let row = admin.query_one("SELECT (SELECT count(*) FROM flow_prepared_ordinary_test.publisher WHERE retired),
         (SELECT count(*) FROM flow_prepared_ordinary_test.pin), (SELECT count(*) FROM flow_native_v1.attempt),
         (SELECT count(*) FROM flow_native_v1.acceptance), (SELECT count(*) FROM flow_native_v1.outcome_outbox)", &[]).unwrap();
    assert_eq!(
        [0, 1, 2, 3, 4].map(|i| row.get::<_, i64>(i)),
        [1, 0, 1, 0, 0]
    );
    assert!(work.lookup(commit).unwrap().is_none());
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
