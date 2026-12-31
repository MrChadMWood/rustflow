//! Several nodes share one deployment over TCP with verified TLS
//! (`flow_store_postgres::transport`): a worker whose lease ran out is
//! recovered by another worker, the run completes there, and the old
//! worker's late renewal and completion are refused under its stale fence.
//!
//! Reads `RUSTFLOW_TEST_POSTGRES_TLS_URL` (a `postgresql://` URL with
//! `sslrootcert`, no password), `RUSTFLOW_TEST_POSTGRES_TLS_PASSWORD_FILE`
//! and `RUSTFLOW_TEST_POSTGRES_TLS_OTHER_ROOT` (an unrelated CA). The
//! fixture is `tests/postgres_shared_deployment_fixture.sh`.

#![cfg(unix)]

mod exec_cases;

use exec_cases::{plan, submit, task};
use flow_engine::{Engine, Envelope, Error, Output, Selector, Status};
use flow_model::identity::blob_digest;
use flow_model::native_task::{InvocationId, LossPolicy};
use flow_runtime::exec::{
    Attempt, ExecOptions, Exit, Fixed, Outcome, Program, RETURN_SLOT, RunState, Stop, execute,
};
use flow_store_postgres::transport::{Endpoint, TlsMode};
use flow_store_postgres::v2::PostgresStore;
use std::sync::Arc;
use std::time::{Duration, Instant};

fn var(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} is required"))
}

fn endpoint(url: &str) -> Endpoint {
    let password = std::fs::read(var("RUSTFLOW_TEST_POSTGRES_TLS_PASSWORD_FILE")).unwrap();
    Endpoint::parse(url)
        .unwrap()
        .with_password(password.trim_ascii_end())
}

fn store(endpoint: &Arc<Endpoint>, schema: &str) -> PostgresStore {
    let endpoint = endpoint.clone();
    PostgresStore::open_with(Box::new(move || endpoint.connect()), schema).unwrap()
}

#[test]
#[ignore = "requires a TLS PostgreSQL fixture"]
fn a_recovered_worker_is_fenced_over_tls_and_the_run_completes_on_another() {
    let url = var("RUSTFLOW_TEST_POSTGRES_TLS_URL");
    let tls = Arc::new(endpoint(&url));
    assert!(!tls.is_unix());
    assert_eq!(tls.mode(), TlsMode::VerifyFull);
    assert!(tls.describe().starts_with("tls(verify-full)"));
    assert!(
        !tls.describe()
            .contains(&var("RUSTFLOW_TEST_POSTGRES_TLS_PASSWORD_FILE"))
    );

    // A server certificate from another root is never accepted.
    let root = url
        .split(['?', '&'])
        .find_map(|part| part.strip_prefix("sslrootcert="))
        .unwrap()
        .to_owned();
    let other = endpoint(&url.replace(&root, &var("RUSTFLOW_TEST_POSTGRES_TLS_OTHER_ROOT")));
    assert!(other.connect().is_err(), "an unrelated root was accepted");

    let schema = format!("shared_tls_{}", std::process::id());
    drop(PostgresStore::initialize(tls.connect().unwrap(), &schema, "shared").unwrap());
    let mut operator = Engine::open(store(&tls, &schema)).unwrap();
    let mut slow = task("slow");
    slow.loss_policy = LossPolicy::RetrySafe;
    let mut tasks = vec![slow, exec_cases::after("tail", &["slow"])];
    tasks.extend((0..6).map(|n| task(&format!("fast{n}"))));
    let run = submit(&mut operator, &plan(tasks), "shared-tls");

    // Node A joins, takes `slow` with a short lease, and then is silent: a
    // stopped or partitioned process.
    let mut a = Engine::open(store(&tls, &schema)).unwrap();
    let a_worker = a
        .register_worker_with("node-a", "host-a", r#"{"cpus":1}"#)
        .unwrap();
    let slow_id = InvocationId {
        run: run.run.clone(),
        revision: run.revision.clone(),
        task: "slow".into(),
    };
    let held = a
        .claim(&a_worker, &Selector::only(&slow_id), 1_500)
        .unwrap()
        .expect("node A admits slow");
    let lease_from_db = held.lease_until_ms - a.now_ms().unwrap();
    assert!(
        (0..=1_500).contains(&lease_from_db),
        "the lease is measured on the database clock: {lease_from_db}"
    );

    // Node B joins the running deployment and serves the run. Once A's lease
    // ends on the database clock, B recovers `slow` (retry-safe) and
    // finishes everything.
    let body =
        Fixed(Arc::new(|_: &Attempt, _: &Stop| Outcome::value(b"1".to_vec())) as Arc<dyn Program>);
    let started = Instant::now();
    let mut b = Engine::open(store(&tls, &schema)).unwrap();
    let report = execute(
        &mut b,
        &body,
        &run.run,
        &ExecOptions {
            slots: 2,
            lease_ms: 5_000,
            poll: Duration::from_millis(50),
            worker: "node-b".into(),
            host: "host-b".into(),
            capability: Some(r#"{"cpus":2}"#.into()),
            deadline: Some(Duration::from_secs(60)),
            ..ExecOptions::default()
        },
    )
    .unwrap();
    assert_eq!(report.exit, Exit::Settled);
    assert_eq!(report.status.state, RunState::Succeeded);
    assert_eq!(report.status.counts.succeeded, 8);
    assert_eq!(report.worker.recovered_ready, 1);
    assert_eq!(report.worker.claimed, 8);
    assert!(started.elapsed() < Duration::from_secs(60));

    // A returns late. Its fence is stale: renewal and completion are refused
    // and nothing it sends changes the run.
    let late = Envelope {
        fence: held.fence.clone(),
        commit: "late-a".into(),
        status: Status::Succeeded,
        outputs: vec![Output::inline(RETURN_SLOT, &blob_digest(b"codec"), *b"2")],
        report: Vec::new(),
        checks: Vec::new(),
        evaluation: None,
        empty: Vec::new(),
        paced: Vec::new(),
        capture: None,
        consumption: None,
        expanded: None,
    };
    assert!(matches!(
        a.renew(&held.fence, 1_500),
        Err(Error::Rejected(_))
    ));
    assert!(matches!(a.complete(&late), Err(Error::Rejected(_))));
    assert_eq!(a.lookup("late-a").unwrap(), None);
    let explained = operator.explain(&slow_id, "observer").unwrap().unwrap();
    assert_eq!(
        explained.invocation.state,
        flow_store_api::InvocationState::Succeeded
    );

    // The registry shows both nodes with what they measured.
    let workers = operator.workers(None, 10).unwrap();
    let mut hosts: Vec<_> = workers
        .iter()
        .map(|w| {
            let document = operator.capability(&w.capability_revision).unwrap();
            (w.host.clone(), document.expect("stored capability"))
        })
        .collect();
    hosts.sort_unstable();
    assert_eq!(
        hosts,
        [
            ("host-a".to_owned(), r#"{"cpus":1}"#.to_owned()),
            ("host-b".to_owned(), r#"{"cpus":2}"#.to_owned())
        ]
    );
}
