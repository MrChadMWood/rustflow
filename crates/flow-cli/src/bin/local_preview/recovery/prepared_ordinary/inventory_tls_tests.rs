use super::*;
use flow_model::native_task::TaskCommands;
use flow_store_postgres::{
    PostgresTasks,
    owned_control::{CompletionDeadlines, Control, ProvisionedTls, claim_ordinary_once_tls},
};
use postgres::NoTls;
use std::{cell::Cell, env, fs, net::SocketAddr, path::PathBuf, time::Duration};

#[test]
#[ignore = "requires tests/postgres_rust_transport_fixture.sh"]
fn bounded_inventory_tls() {
    let dir = PathBuf::from(env::var_os("RF_M201_FIXTURE").unwrap());
    let address: SocketAddr = env::var("RF_M201_ADDRESS").unwrap().parse().unwrap();
    let root = fs::read(dir.join("root.der")).unwrap();
    let secrets = [
        "worker",
        "acceptance",
        "issuer",
        "retire",
        "publisher",
        "discovery",
        "oracle",
    ]
    .map(|role| fs::read(dir.join(format!("{role}.secret"))).unwrap());
    let endpoint = |role, idx: usize| ProvisionedTls {
        address,
        server_name: "db.fixture.invalid",
        ca_der: &root,
        database: "fixture_inventory",
        role,
        password: &secrets[idx],
    };
    let roles = [
        "fixture_worker",
        "fixture_acceptance",
        "fixture_issuer",
        "fixture_retire",
        "fixture_publisher",
        "fixture_discovery",
        "fixture_oracle",
    ];
    let [
        worker_port,
        acceptance,
        issuer,
        retire,
        publisher,
        discovery,
        oracle,
    ] = std::array::from_fn(|i| endpoint(roles[i], i));
    let until = || Instant::now() + Duration::from_secs(4);
    let connect_admin = || {
        postgres::Config::new()
            .host_path(dir.join("socket"))
            .port(5543)
            .user("postgres")
            .dbname("fixture_inventory")
            .connect_timeout(Duration::from_secs(2))
            .options("-c statement_timeout=5000")
            .connect(NoTls)
            .unwrap()
    };
    let mut work = PostgresTasks::initialize_local_preview(connect_admin()).unwrap();
    let (id, worker) = tests::submit_plan(&mut work);
    let deployment = work.deployment().clone();
    drop(work);
    let mut admin = connect_admin();
    initialize(&mut admin).unwrap();
    admin.batch_execute(
        "REVOKE ALL ON SCHEMA public FROM PUBLIC;
         GRANT USAGE ON SCHEMA flow_native_v1 TO fixture_worker, fixture_acceptance, fixture_issuer, fixture_oracle;
         GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA flow_native_v1 TO fixture_worker, fixture_acceptance;
         GRANT USAGE ON ALL SEQUENCES IN SCHEMA flow_native_v1 TO fixture_worker, fixture_acceptance;
         GRANT SELECT ON ALL TABLES IN SCHEMA flow_native_v1 TO fixture_issuer, fixture_oracle;
         GRANT UPDATE (singleton) ON flow_native_v1.deployment TO fixture_issuer, fixture_oracle;
         GRANT USAGE ON SCHEMA flow_prepared_ordinary_test TO fixture_publisher, fixture_discovery, fixture_retire, fixture_issuer;
         GRANT SELECT ON flow_prepared_ordinary_test.deployment, flow_prepared_ordinary_test.pin TO fixture_discovery;
         GRANT EXECUTE ON FUNCTION flow_prepared_ordinary_test.publish(bytea) TO fixture_publisher;
         GRANT SELECT, UPDATE (retired) ON flow_prepared_ordinary_test.publisher TO fixture_retire;
         GRANT INSERT ON flow_prepared_ordinary_test.publisher TO fixture_issuer;",
    ).unwrap();
    let admission =
        claim_ordinary_once_tls(&worker_port, &deployment, &id, &worker, 90_000, until())
            .unwrap()
            .unwrap();
    let prepared = tests::make(&admission.fence, "original");
    let commit = prepared.completion.commit.as_str();
    assert!(
        reopen(&discovery, &deployment, commit, until())
            .unwrap()
            .is_none()
    );
    assert!(Control::attach_tls(&publisher, deployment.clone(), until()).is_err());
    assert!(Control::attach_tls(&discovery, deployment.clone(), until()).is_err());

    assert!(matches!(
        fixture_allocate_original_ordinary::<InventoryError>(
            (&issuer).into(),
            &admission,
            admission.lease_until_ms,
            until(),
            |_, _| panic!("issuer with SELECT-only invocation grants reached role allocation")
        ),
        Err(InventoryError::Unacknowledged)
    ));
    let grant_probe: Result<()> = fixture_transaction(
        (&issuer).into(),
        FixtureMode::Publish,
        until(),
        SETTINGS,
        |tx| {
            assert!(
                tx.query_one("SELECT 1 FROM flow_native_v1.deployment FOR SHARE", &[])
                    .is_ok()
            );
            let denial = tx
                .query_one("SELECT 1 FROM flow_native_v1.invocation FOR UPDATE", &[])
                .unwrap_err();
            assert!(
                matches!(denial, PostgresError::Database(ref e) if e.code() == Some(&postgres::error::SqlState::INSUFFICIENT_PRIVILEGE))
            );
            // A failed SQL command marks the transaction aborted; no issue attempt
            // or substitute grant follows.
            Err(denial.into())
        },
    );
    assert!(matches!(grant_probe, Err(InventoryError::Unacknowledged)));
    let created_role_probe: Result<()> = fixture_transaction(
        (&issuer).into(),
        FixtureMode::Publish,
        until(),
        SETTINGS,
        |tx| {
            tx.batch_execute("CREATE ROLE fixture_ddl_probe NOLOGIN")?;
            assert!(tx.query_one("SELECT EXISTS (SELECT FROM pg_catalog.pg_auth_members
            WHERE roleid = 'fixture_ddl_probe'::regrole AND member = session_user::regrole AND admin_option)", &[])?.get::<_, bool>(0));
            // Test-only role probe; never commit it.
            Err(InventoryError::Denied)
        },
    );
    assert!(matches!(created_role_probe, Err(InventoryError::Denied)));
    assert!(
        !admin
            .query_one(
                "SELECT EXISTS (SELECT FROM pg_roles WHERE rolname = 'fixture_ddl_probe')",
                &[]
            )
            .unwrap()
            .get::<_, bool>(0)
    );
    println!(
        "PASS: issuer native row-lock refusal; stock CREATEROLE adds membership which exact allocation rejects"
    );

    // Fixture antecedent only: seed a prior exact acknowledged binding as the
    // provisioning owner; this is not a substitute issuance path or a test of
    // successful TLS issuance.
    let bytes = prepared.canonical_bytes().unwrap();
    let hash = identity::sha256_bytes(&bytes);
    admin.execute(
        "INSERT INTO flow_prepared_ordinary_test.publisher
            (role_oid, role_name, namespace, incarnation, attempt, commit_key, digest, expires_ms)
         SELECT oid, rolname, $1, $2, $3, $4, $5, $6 FROM pg_catalog.pg_roles WHERE rolname = 'fixture_publisher'",
        &[&deployment.namespace, &deployment.incarnation, &admission.fence.attempt, &commit, &&hash[..], &admission.lease_until_ms],
    ).unwrap();

    assert!(matches!(
        retire_bound_publisher(
            &retire,
            &deployment,
            &admission.fence.attempt,
            "unbound",
            until()
        ),
        Err(InventoryError::NoPublisherBinding)
    ));
    assert!(matches!(
        retire_bound_publisher(
            &retire,
            &deployment,
            &admission.fence.attempt,
            commit,
            until()
        ),
        Err(InventoryError::Unacknowledged)
    ));
    let lock_probe: Result<()> = fixture_transaction(
        (&retire).into(),
        FixtureMode::Publish,
        until(),
        SETTINGS,
        |tx| {
            tx.query_one(
                "SELECT role_oid FROM flow_prepared_ordinary_test.publisher FOR UPDATE",
                &[],
            )?;
            tx.batch_execute("LOCK TABLE pg_catalog.pg_authid IN SHARE ROW EXCLUSIVE MODE")?;
            panic!("retirement role unexpectedly locked the shared catalog");
        },
    );
    assert!(matches!(lock_probe, Err(InventoryError::Unacknowledged)));
    assert!(admin.query_one("SELECT r.rolcanlogin AND NOT p.retired FROM flow_prepared_ordinary_test.publisher p
         JOIN pg_catalog.pg_roles r ON r.oid = p.role_oid", &[]).unwrap().get::<_, bool>(0));
    println!(
        "PASS: separate retirement identity cannot lock pg_authid; no role or binding changed"
    );
    drop(admin); // Leave both ordinary slots for independent recovery identities.

    assert!(reopen(&publisher, &deployment, commit, until()).is_err());
    assert!(publish_bound(&discovery, &prepared, until()).is_err());
    assert!(matches!(
        publish_bound(
            &publisher,
            &tests::make(&admission.fence, "wrong-version"),
            until()
        ),
        Err(InventoryError::Denied)
    ));
    let publication = publish_bound(&publisher, &prepared, until());
    assert!(matches!(publication, Ok(Publication::Fresh)));
    assert_eq!(
        reopen(&discovery, &deployment, commit, until())
            .unwrap()
            .as_ref(),
        Some(&prepared)
    );
    assert_eq!(
        publish_bound(&publisher, &prepared, until()).unwrap(),
        Publication::ExactRepeat
    );
    let mut recovery = Acceptance::attach_tls(&oracle, deployment.clone(), until()).unwrap();
    assert!(
        resolve(&discovery, &deployment, commit, &mut recovery, until())
            .unwrap()
            .is_none()
    );
    drop(recovery);
    let reader = tests::Reader(Cell::new(0));
    let receipt = send_after_fresh(publication, || {
        let mut owner = Acceptance::attach_tls(&acceptance, deployment.clone(), until()).unwrap();
        let deadline = until();
        let (completion, bundle) = prepared.envelope();
        owner
            .complete_s3_bundle(
                completion,
                bundle,
                &reader,
                256,
                CompletionDeadlines {
                    preflight: deadline,
                    artifact: deadline,
                    acceptance: deadline,
                },
            )
            .unwrap()
    })
    .unwrap()
    .unwrap();
    assert_eq!(reader.0.get(), 1);
    let mut recovery = Acceptance::attach_tls(&oracle, deployment.clone(), until()).unwrap();
    assert_eq!(
        resolve(&discovery, &deployment, commit, &mut recovery, until()).unwrap(),
        Some(receipt)
    );
    drop(recovery);
    println!(
        "PASS: scoped TLS publication, read-only discovery and distinct native receipt replay"
    );

    let mut admin = connect_admin();
    let mut lock = admin.transaction().unwrap();
    lock.batch_execute("LOCK TABLE flow_prepared_ordinary_test.pin IN ACCESS EXCLUSIVE MODE")
        .unwrap();
    let start = Instant::now();
    let budget = Duration::from_millis(700);
    assert!(matches!(
        reopen(&discovery, &deployment, commit, start + budget),
        Err(InventoryError::Unacknowledged)
    ));
    assert!((budget..Duration::from_secs(2)).contains(&start.elapsed()));
    lock.rollback().unwrap();
    assert_eq!(
        reopen(&discovery, &deployment, commit, until())
            .unwrap()
            .as_ref(),
        Some(&prepared)
    );
    println!("PASS: TLS discovery stall bounded, reported error rather than a miss");
}
