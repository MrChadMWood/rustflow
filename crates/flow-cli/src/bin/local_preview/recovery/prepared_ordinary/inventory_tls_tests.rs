use super::*;
use flow_model::native_task::TaskCommands;
use flow_store_postgres::{
    PostgresTasks,
    owned_control::{
        CompletionDeadlines, ProvisionedTls, StartupAllowance, claim_ordinary_once_tls,
    },
};
use postgres::NoTls;
use std::{
    cell::Cell,
    env, fs,
    io::{Read, Write},
    process::{Command, Stdio},
    time::Duration,
};
use tokio_postgres::config::SslMode;

const SOCKET: &str = "/fixture/socket/.s.PGSQL.5543";
const CHILD_CASE: &str =
    "runner::recovery::prepared_ordinary::inventory::tls_tests::peer_publisher_child";

fn until() -> Instant {
    Instant::now() + Duration::from_secs(4)
}

fn peer(role: &str, database: &str) -> Config {
    let mut config = Config::new();
    config
        .user(role)
        .dbname(database)
        .ssl_mode(SslMode::Disable);
    config
}

fn local<'a>(config: &'a Config, allowance: &'a mut StartupAllowance) -> PeerStartup<'a> {
    PeerStartup::guarded(Path::new(SOCKET), config, allowance)
}

// A local fixture subprocess only. Its stdin carries an already assigned
// record, not a cross-host authority or role-selection protocol.
fn publish_as_peer(
    prepared: &PreparedOrdinary,
    database: &str,
    role: &str,
    lose_ack: bool,
) -> Result<Publication> {
    let mut child = Command::new("/usr/bin/timeout")
        .args(["-k", "1s", "7s"])
        .arg(env::var_os("RF_M201_GOSU").unwrap())
        .arg("nobody")
        .arg(env::var_os("RF_M201_LOADER").unwrap())
        .args([
            "--library-path",
            "/test-runtime",
            "/test-runtime/test",
            CHILD_CASE,
            "--ignored",
            "--exact",
            "--nocapture",
        ])
        .env_clear()
        .env("RF_M201_PEER_DATABASE", database)
        .env("RF_M201_PEER_ROLE", role)
        .env("RF_M201_PEER_LOSE_ACK", if lose_ack { "yes" } else { "no" })
        // Fixture launcher grants one start for each negative peer probe and
        // one for publication. This is not the production assignment format.
        .env("RF_M201_PEER_STARTS", "3")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let written = child
        .stdin
        .take()
        .unwrap()
        .write_all(&prepared.canonical_bytes().unwrap());
    let output = child.wait_with_output().unwrap();
    if written.is_err() || !output.status.success() {
        return Err(InventoryError::Unacknowledged);
    }
    let marks: Vec<_> = output
        .stdout
        .split(|byte| *byte == b'\n')
        .filter(|line| line.starts_with(b"RF_PUB_"))
        .collect();
    match marks.as_slice() {
        [b"RF_PUB_FRESH"] => Ok(Publication::Fresh),
        [b"RF_PUB_REPEAT"] => Ok(Publication::ExactRepeat),
        [b"RF_PUB_DENIED"] => Err(InventoryError::Denied),
        _ => Err(InventoryError::Unacknowledged),
    }
}

#[test]
#[ignore = "local isolated subprocess for the disposable TLS/peer fixture"]
fn peer_publisher_child() {
    assert_ne!(rustix::process::getuid(), rustix::process::Uid::ROOT);
    let database = env::var("RF_M201_PEER_DATABASE").unwrap();
    let role = env::var("RF_M201_PEER_ROLE").unwrap();
    assert_eq!(env::var("RF_M201_PEER_STARTS").as_deref(), Ok("3"));
    let [mut first, mut second, mut publish] =
        std::array::from_fn(|_| StartupAllowance::provisioned_once());
    for (db, allowance) in [(&*database, &mut first), ("postgres", &mut second)] {
        let config = peer("postgres", db);
        let privileged: Result<()> = fixture_transaction(
            local(&config, allowance).into(),
            FixtureMode::Discover,
            until(),
            SETTINGS,
            |_| panic!("publisher UID reached a privileged local session"),
        );
        assert!(matches!(privileged, Err(InventoryError::Unacknowledged)));
        assert!(allowance.is_spent());
    }
    let mut bytes = Vec::new();
    std::io::stdin()
        .take(WIRE.bytes as u64 + 1)
        .read_to_end(&mut bytes)
        .unwrap();
    let prepared = PreparedOrdinary::decode(&bytes).unwrap();
    let result = publish_bound(
        local(&peer(&role, &database), &mut publish),
        &prepared,
        until(),
    );
    assert!(publish.is_spent());
    match result {
        Ok(Publication::Fresh) if env::var("RF_M201_PEER_LOSE_ACK").as_deref() == Ok("yes") => {
            // Deliberately withhold only the caller ACK, after SQL committed.
            std::process::exit(75);
        }
        Ok(Publication::Fresh) => println!("RF_PUB_FRESH"),
        Ok(Publication::ExactRepeat) => println!("RF_PUB_REPEAT"),
        Err(InventoryError::Denied) => println!("RF_PUB_DENIED"),
        _ => (),
    }
}

#[test]
#[ignore = "requires tests/postgres_rust_transport_fixture.sh"]
fn bounded_inventory_tls() {
    for (db, role, lose_ack) in [
        ("fixture_inventory", "fixture_publisher", false),
        ("fixture_inventory_fault", "fixture_publisher_fault", true),
    ] {
        joined(db, role, lose_ack);
    }
}

fn joined(database: &str, publisher_role: &str, lose_ack: bool) {
    let root = fs::read("/private-fixture/root.der").unwrap();
    let secrets = ["worker", "acceptance", "discovery", "oracle"]
        .map(|role| fs::read(format!("/private-fixture/{role}.secret")).unwrap());
    let endpoint = |role, password| ProvisionedTls {
        address: "127.0.0.1:5543".parse().unwrap(),
        server_name: "db.fixture.invalid",
        ca_der: &root,
        database,
        role,
        password,
    };
    let [worker_port, acceptance, discovery, oracle] = std::array::from_fn(|i| {
        endpoint(
            [
                "fixture_worker",
                "fixture_acceptance",
                "fixture_discovery",
                "fixture_oracle",
            ][i],
            &secrets[i],
        )
    });
    let local_owner = peer("postgres", database);
    let admin = || {
        let mut config = postgres::Config::from(local_owner.clone());
        config
            .host_path("/fixture/socket")
            .port(5543)
            .connect_timeout(Duration::from_secs(2))
            .options("-c statement_timeout=5000");
        StartupAllowance::provisioned_once().begin(until()).unwrap();
        config.connect(NoTls).unwrap()
    };
    let mut work = PostgresTasks::initialize_local_preview(admin()).unwrap();
    let (id, worker) = tests::submit_plan(&mut work);
    let deployment = work.deployment().clone();
    drop(work);
    let mut setup = admin();
    initialize(&mut setup).unwrap();
    setup.batch_execute(
        "REVOKE ALL ON SCHEMA public FROM PUBLIC;
         GRANT USAGE ON SCHEMA flow_native_v1 TO fixture_worker, fixture_acceptance, fixture_oracle;
         GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA flow_native_v1 TO fixture_worker, fixture_acceptance;
         REVOKE INSERT, UPDATE, DELETE ON flow_native_v1.deployment, flow_native_v1.deployment_incarnation FROM fixture_worker, fixture_acceptance;
         GRANT USAGE ON ALL SEQUENCES IN SCHEMA flow_native_v1 TO fixture_worker, fixture_acceptance;
         GRANT SELECT ON ALL TABLES IN SCHEMA flow_native_v1 TO fixture_oracle;
         GRANT UPDATE (singleton) ON flow_native_v1.deployment TO fixture_worker, fixture_acceptance, fixture_oracle;
         GRANT USAGE ON SCHEMA flow_prepared_ordinary_test TO fixture_discovery;
         GRANT SELECT ON flow_prepared_ordinary_test.deployment, flow_prepared_ordinary_test.pin TO fixture_discovery;",
    ).unwrap();
    drop(setup);
    let admission = claim_ordinary_once_tls(
        &worker_port,
        &mut StartupAllowance::provisioned_once(),
        &deployment,
        &id,
        &worker,
        90_000,
        until(),
    )
    .unwrap()
    .unwrap();
    let prepared = tests::make(&admission.fence, "original");
    let commit = prepared.completion.commit.as_str();
    let attempt = admission.fence.attempt.as_str();
    assert!(
        reopen(
            FixtureEndpoint::Tls(&discovery, &mut StartupAllowance::provisioned_once()),
            &deployment,
            commit,
            until()
        )
        .unwrap()
        .is_none()
    );
    assert!(matches!(
        retire_bound_publisher(
            local(&local_owner, &mut StartupAllowance::provisioned_once()),
            &deployment,
            attempt,
            commit,
            until()
        ),
        Err(InventoryError::NoPublisherBinding)
    ));
    let mut allocate = StartupAllowance::provisioned_once();
    allocate_original_publisher(
        local(&local_owner, &mut allocate),
        publisher_role,
        &admission,
        admission.lease_until_ms,
        commit,
        &prepared,
        until(),
    )
    .unwrap();
    assert!(allocate.is_spent());
    assert!(matches!(
        retire_bound_publisher(
            local(&local_owner, &mut allocate),
            &deployment,
            attempt,
            commit,
            until()
        ),
        Err(InventoryError::StartupExhausted)
    ));
    assert!(
        reopen(
            FixtureEndpoint::Tls(
                &endpoint("postgres", b"not-a-password"),
                &mut StartupAllowance::provisioned_once()
            ),
            &deployment,
            commit,
            until()
        )
        .is_err()
    );
    assert!(
        reopen(
            FixtureEndpoint::Tls(
                &endpoint(publisher_role, b"not-a-password"),
                &mut StartupAllowance::provisioned_once()
            ),
            &deployment,
            commit,
            until()
        )
        .is_err()
    );
    // The root kernel identity cannot impersonate the mapped publisher.
    let mut refused_peer = StartupAllowance::provisioned_once();
    assert!(
        publish_bound(
            local(&peer(publisher_role, database), &mut refused_peer),
            &prepared,
            until()
        )
        .is_err()
    );
    assert!(refused_peer.is_spent());
    assert!(matches!(
        publish_as_peer(
            &tests::make(&admission.fence, "wrong-version"),
            database,
            publisher_role,
            false
        ),
        Err(InventoryError::Denied)
    ));
    let ack = publish_as_peer(&prepared, database, publisher_role, lose_ack);
    if lose_ack {
        assert!(matches!(ack, Err(InventoryError::Unacknowledged)));
    } else {
        assert_eq!(ack.as_ref().unwrap(), &Publication::Fresh);
    }
    assert_eq!(
        reopen(
            FixtureEndpoint::Tls(&discovery, &mut StartupAllowance::provisioned_once()),
            &deployment,
            commit,
            until()
        )
        .unwrap()
        .as_ref(),
        Some(&prepared)
    );
    let reader = tests::Reader(Cell::new(0));
    let accepted = send_after_fresh(ack, || {
        let mut accept = Acceptance::attach_tls(
            &acceptance,
            &mut StartupAllowance::provisioned_once(),
            deployment.clone(),
            until(),
        )
        .unwrap();
        let deadline = until();
        let (completion, bundle) = prepared.envelope();
        accept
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
    });
    let expected = if lose_ack {
        assert!(matches!(accepted, Err(InventoryError::Unacknowledged)));
        assert_eq!(reader.0.get(), 0);
        None
    } else {
        assert_eq!(reader.0.get(), 1);
        accepted.unwrap()
    };
    assert_eq!(
        retire_bound_publisher(
            local(&local_owner, &mut StartupAllowance::provisioned_once()),
            &deployment,
            attempt,
            commit,
            until()
        )
        .unwrap(),
        Retirement::Retired
    );
    assert_eq!(
        retire_bound_publisher(
            local(&local_owner, &mut StartupAllowance::provisioned_once()),
            &deployment,
            attempt,
            commit,
            until()
        )
        .unwrap(),
        Retirement::AlreadyRetired
    );
    assert!(matches!(
        publish_as_peer(&prepared, database, publisher_role, false),
        Err(InventoryError::Unacknowledged)
    ));
    let mut recovery = Acceptance::attach_tls(
        &oracle,
        &mut StartupAllowance::provisioned_once(),
        deployment.clone(),
        until(),
    )
    .unwrap();
    assert_eq!(
        resolve(
            FixtureEndpoint::Tls(&discovery, &mut StartupAllowance::provisioned_once()),
            &deployment,
            commit,
            &mut recovery,
            until()
        )
        .unwrap(),
        expected
    );
    drop(recovery);
    let row = admin().query_one(
        "SELECT (SELECT count(*) FROM flow_prepared_ordinary_test.pin),
         (SELECT count(*) FROM flow_prepared_ordinary_test.publisher p JOIN pg_authid r ON r.oid = p.role_oid
          WHERE p.retired AND NOT r.rolcanlogin AND r.rolpassword IS NULL),
         (SELECT count(*) FROM flow_native_v1.attempt), (SELECT count(*) FROM flow_native_v1.acceptance)", &[],
    ).unwrap();
    assert_eq!(
        [0, 1, 2, 3].map(|i| row.get::<_, i64>(i)),
        [1, 1, 1, i64::from(!lose_ack)]
    );
    if lose_ack {
        println!(
            "PASS: withheld publisher ACK cannot authorize acceptance; exact retirement retains original pin and attempt"
        );
    } else {
        println!(
            "PASS: TLS claim, peer allocation and distinct-UID publication, TLS acceptance, peer retirement and TLS exact recovery"
        );
    }
}
