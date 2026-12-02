use super::*;
use flow_model::{
    native_task::{Invocation, InvocationId, LossPolicy, OutcomeStatus, Rejection, TaskCommands},
    ordinary_object::{CodecId, ObjectCodec, ObjectPlan},
    preview_submission::PreviewSubmission,
};
use flow_store::{
    artifact_verification::{S3VersionRead, S3VersionReadError, S3VersionReader},
    native_task::local_preview::RUN,
};
use flow_store_postgres::{PostgresTasks, owned_control::CompletionDeadlines};
use postgres::{NoTls, config::SslMode};
use std::{cell::Cell, io::Cursor, path::PathBuf, thread, time::Duration};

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

#[test]
#[ignore = "requires a fresh disposable PostgreSQL Unix-socket fixture"]
fn postgres_inventory_race_reopen_and_native_receipt() {
    let dir = PathBuf::from(
        std::env::var_os("RUSTFLOW_TEST_PREPARED_INVENTORY_SOCKET_DIR")
            .expect("disposable socket dir"),
    );
    assert!(dir.is_absolute());
    let connect = |application: &str| {
        postgres::Config::new()
            .host_path(&dir)
            .user("postgres")
            .dbname("postgres")
            .ssl_mode(SslMode::Disable)
            .application_name(application)
            .connect_timeout(Duration::from_secs(2))
            .options("-c statement_timeout=5000 -c lock_timeout=2000")
            .connect(NoTls)
            .unwrap()
    };
    let mut admin = connect("inventory-operator");
    let mut work = PostgresTasks::initialize_local_preview(connect("native-fixture")).unwrap();
    initialize(&mut admin).unwrap();
    let deployment = work.deployment().clone();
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
    let fence = work
        .claim(&invocation.id, &worker, 60_000)
        .unwrap()
        .unwrap()
        .fence;
    let make = |version: &str| {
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
    };
    let until = || Instant::now() + Duration::from_secs(5);
    let owner = || {
        let mut config = tokio_postgres::Config::new();
        config
            .user("postgres")
            .dbname("postgres")
            .ssl_mode(tokio_postgres::config::SslMode::Disable);
        Acceptance::attach(
            &dir.join(".s.PGSQL.5432"),
            &config,
            deployment.clone(),
            until(),
        )
        .unwrap()
    };
    let original = make("original");
    let commit = original.completion.commit.clone();
    let changed = make("changed");
    let mut replacement = connect("inventory-replacement");

    let mut producer = connect("inventory-producer");
    let mut publication = producer
        .build_transaction()
        .isolation_level(IsolationLevel::ReadCommitted)
        .start()
        .unwrap();
    assert_eq!(
        pin_in_transaction(&mut publication, &original).unwrap(),
        Publication::Fresh
    );
    thread::scope(|scope| {
        let exact = scope.spawn(|| publish(connect("inventory-exact"), &original));
        let conflict = scope.spawn(|| publish(connect("inventory-conflict"), &changed));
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
            resolve(
                &mut replacement,
                &deployment,
                &commit,
                &mut owner(),
                until()
            )
            .unwrap()
            .is_none()
        );
        publication.commit().unwrap(); // Acknowledged pre-send boundary.
        assert_eq!(exact.join().unwrap().unwrap(), Publication::ExactRepeat);
        assert!(matches!(
            conflict.join().unwrap(),
            Err(InventoryError::Conflict)
        ));
    });
    drop(producer);

    let mut stale = deployment.clone();
    stale.incarnation = "not-the-database-incarnation".into();
    assert!(matches!(
        reopen(&mut replacement, &stale, &commit),
        Err(InventoryError::WrongDeployment)
    ));
    assert_eq!(
        reopen(&mut replacement, &deployment, &commit)
            .unwrap()
            .as_ref(),
        Some(&original)
    );
    assert!(
        resolve(
            &mut replacement,
            &deployment,
            &commit,
            &mut owner(),
            until()
        )
        .unwrap()
        .is_none()
    );
    assert!(work.lookup(&commit).unwrap().is_none());

    // Only the original producer sends final acceptance, after publication.
    // No real provider: one fake read on fresh native acceptance, none on replay.
    let reader = Reader(Cell::new(0));
    let deadline = until();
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
        .unwrap(); // Discard the returned receipt; this does not inject lost COMMIT I/O.
    assert_eq!(reader.0.get(), 1);
    let canonical = original.bundle.canonical_bytes().to_vec();
    drop((original, replacement));
    let mut replacement = connect("inventory-reattached");
    let receipt = resolve(
        &mut replacement,
        &deployment,
        &commit,
        &mut owner(),
        until(),
    )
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
        resolve(
            &mut replacement,
            &deployment,
            &commit,
            &mut owner(),
            until()
        ),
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
        reopen(&mut replacement, &deployment, &commit),
        Err(InventoryError::InvalidRecord)
    ));
    assert!(matches!(
        publish(connect("inventory-no-repair"), &make("original")),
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
        resolve(
            &mut replacement,
            &deployment,
            &commit,
            &mut owner(),
            until()
        ),
        Err(InventoryError::Oracle(PostgresError::Rejected(
            Rejection::Conflict
        )))
    ));

    let mut other = make("independent");
    other.completion.fence.deployment = stale;
    assert!(matches!(
        publish(connect("inventory-stale"), &other),
        Err(InventoryError::WrongDeployment)
    ));
    other.completion.fence.deployment = deployment.clone();
    let mut lock = admin.transaction().unwrap();
    lock.batch_execute("LOCK TABLE flow_prepared_ordinary_test.pin IN ACCESS EXCLUSIVE MODE")
        .unwrap();
    other.completion.commit = "inventory:blocked".into();
    thread::scope(|scope| {
        let writer = scope.spawn(|| publish(connect("inventory-blocked"), &other));
        assert!(matches!(
            resolve(
                &mut replacement,
                &deployment,
                &commit,
                &mut owner(),
                until()
            ),
            Err(InventoryError::Unacknowledged)
        ));
        assert!(matches!(
            writer.join().unwrap(),
            Err(InventoryError::Unacknowledged)
        ));
    });
    lock.rollback().unwrap();
    assert!(
        reopen(&mut replacement, &deployment, "inventory:blocked")
            .unwrap()
            .is_none()
    );
    for i in 2..=CAPACITY {
        other.completion.commit = format!("inventory:{i}");
        assert_eq!(
            publish(connect("inventory-fill"), &other).unwrap(),
            Publication::Fresh
        );
    }
    assert_eq!(
        publish(connect("inventory-full-exact"), &other).unwrap(),
        Publication::ExactRepeat
    );
    other.completion.commit = "inventory:over-capacity".into();
    assert!(matches!(
        publish(connect("inventory-full"), &other),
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
