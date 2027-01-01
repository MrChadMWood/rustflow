//! The execution-kernel store on PostgreSQL: the engine conformance suite,
//! the format marker and rendered guards, real races between connections
//! with explicit pause points, a COMMIT lost on the wire, and the exchange
//! and latency measurement of the hot commands.
//!
//! Every test reads one fresh disposable database from
//! `RUSTFLOW_TEST_POSTGRES` (any libpq-style DSN: socket or TCP). The lost
//! COMMIT test reaches it through a fixture-only TCP relay, so the store is
//! also exercised over a network connection.

use flow_engine::conformance::{Backend, Harness, faults, run_every_case};
use flow_engine::{
    Admission, EdgeSpec, Engine, Envelope, Error, Limits, Output, PlanSpec, REPEAT_RISK, Resolve,
    ResolveRequest, RunRequest, Selector, SlotContract, Status, Submitted, TaskSpec, Verdict, Wait,
    WriteScope,
};
use flow_model::identity::blob_digest;
use flow_model::native_task::{Cancellation, InvocationId, LossPolicy, Recovery, Rejection};
use flow_store_api::read::{Dialect, Param};
use flow_store_api::testkit::{Controlled, Controls};
use flow_store_api::{
    EventKind, InvocationState, RunOrder, RunQuery, StoreError, TriggerRule, run_list, schema,
};
use flow_store_postgres::v2::{Existing, PostgresStore};
use postgres::config::{Host, SslMode};
use postgres::{Client, Config, NoTls};
use std::io::{self, Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::sync::mpsc;
use std::time::{Duration, Instant};

const LIMIT: Duration = Duration::from_secs(20);
const LEASE: u32 = 60_000;

fn config() -> Config {
    let mut config: Config = std::env::var("RUSTFLOW_TEST_POSTGRES")
        .expect("fresh disposable PostgreSQL database required")
        .parse()
        .unwrap();
    config.connect_timeout(Duration::from_secs(5));
    // Bounds a broken fixture; never reached by a passing test.
    config.options("-c statement_timeout=30000 -c lock_timeout=25000");
    config
}

fn session() -> Client {
    config().connect(NoTls).unwrap()
}

static NEXT_SCHEMA: AtomicU64 = AtomicU64::new(0);

fn fresh_schema(label: &str) -> String {
    format!(
        "v2_{label}_{}_{}",
        std::process::id(),
        NEXT_SCHEMA.fetch_add(1, Ordering::SeqCst)
    )
}

fn initialize(schema: &str) {
    drop(PostgresStore::initialize(session(), schema, "deployment").unwrap());
}

fn open(schema: &str) -> PostgresStore {
    PostgresStore::open(session(), schema).unwrap()
}

struct Pg {
    schema: String,
}

/// A case's schema is dropped once the case is done with it, unless the
/// case failed (its rows stay to read). A whole-suite run then keeps one
/// case's tables at a time: every relation it left would stay in the
/// server's catalog and cumulative statistics, which live in dynamic shared
/// memory, and a few hundred thousand of them exhaust the default 64 MiB
/// /dev/shm of a container (the server then fails `could not resize
/// shared memory segment` and restarts, closing every connection).
impl Drop for Pg {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            drop_schema(&mut session(), &self.schema);
        }
    }
}

fn drop_schema(session: &mut Client, schema: &str) {
    session
        .batch_execute(&format!("DROP SCHEMA \"{schema}\" CASCADE"))
        .unwrap();
}

impl Backend for Pg {
    type Store = PostgresStore;

    fn connect(&mut self) -> PostgresStore {
        open(&self.schema)
    }

    fn restore_copy(&mut self) -> Self {
        let schema = fresh_schema("restored");
        open(&self.schema).restore_copy(&schema).unwrap();
        Self { schema }
    }

    fn lose_outputs(&mut self, commit: &str) {
        session()
            .batch_execute(&format!(
                "DROP TRIGGER IF EXISTS output_no_delete ON \"{schema}\".output;
                 DELETE FROM \"{schema}\".output WHERE commit_id = '{commit}'",
                schema = self.schema
            ))
            .unwrap();
    }

    fn lose_checkpoints(&mut self, run: &str, task: &str) {
        session()
            .batch_execute(&format!(
                "DROP TRIGGER IF EXISTS checkpoint_no_delete ON \"{schema}\".checkpoint;
                 DELETE FROM \"{schema}\".checkpoint WHERE run = '{run}' AND task = '{task}'",
                schema = self.schema
            ))
            .unwrap();
    }
}

#[test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
fn postgres_store_passes_every_conformance_case() {
    run_every_case(|_| {
        let schema = fresh_schema("conformance");
        initialize(&schema);
        Harness::new(Pg { schema })
    });
}

/// Due automations under a write intent are row-locked `FOR UPDATE SKIP
/// LOCKED`: a second evaluator passes over a row the first holds instead of
/// waiting for it, and finds it again once the first transaction ends. A
/// targeted load locks the row too.
#[test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
fn due_automations_skip_a_row_another_evaluator_holds() {
    use flow_store_api::{
        AutomationKind, AutomationRow, AutomationState, Intent, Mutation, Store, Tx,
    };
    let schema = fresh_schema("automation");
    initialize(&schema);
    let row = |name: &str, due: i64| AutomationRow {
        name: name.into(),
        kind: AutomationKind::Schedule,
        flow: Some("etl.orders".into()),
        state: AutomationState::Active,
        digest: blob_digest(name.as_bytes()),
        document: "{}".into(),
        managed_by: "direct".into(),
        changed_generation: 0,
        pinned_revision: None,
        cursor: None,
        revision: 0,
        evaluation: 0,
        evaluation_run: None,
        due_at_ms: Some(due),
        paused_at_ms: None,
        last_evaluated_at_ms: None,
        last_result: None,
        changed_at_ms: 0,
    };
    let mut store = open(&schema);
    let mut tx = store.begin(Intent::Write).unwrap();
    tx.apply(vec![
        Mutation::InsertAutomation(row("first", 1)),
        Mutation::InsertAutomation(row("second", 2)),
        Mutation::InsertAutomation(row("third", 3)),
    ])
    .unwrap();
    tx.commit().unwrap();
    let names = |rows: Vec<AutomationRow>| rows.into_iter().map(|r| r.name).collect::<Vec<_>>();
    let mut one = open(&schema);
    let mut two = open(&schema);
    let mut held = one.begin(Intent::Write).unwrap();
    assert_eq!(
        names(held.load_due_automations(AutomationKind::ALL, 1).unwrap()),
        ["first"]
    );
    let mut other = two.begin(Intent::Write).unwrap();
    assert_eq!(
        names(other.load_due_automations(AutomationKind::ALL, 10).unwrap()),
        ["second", "third"]
    );
    drop(other);
    // A read takes no lock and sees every due row.
    let mut reader = open(&schema);
    let mut snapshot = reader.begin(Intent::Read).unwrap();
    assert_eq!(
        names(
            snapshot
                .load_due_automations(AutomationKind::ALL, 10)
                .unwrap()
        ),
        ["first", "second", "third"]
    );
    drop(snapshot);
    drop(held);
    let mut targeted = one.begin(Intent::Write).unwrap();
    assert!(targeted.load_automation("second").unwrap().is_some());
    let mut other = two.begin(Intent::Write).unwrap();
    assert_eq!(
        names(other.load_due_automations(AutomationKind::ALL, 10).unwrap()),
        ["first", "third"]
    );
}

/// Four connections evaluate and dispatch one schedule at once, on
/// a frozen clock with three ticks due under `catchup: all`. Each tick ends
/// with one request and one run `hourly:KEY`, whatever the interleaving of
/// the row locks and run submissions.
#[test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
fn concurrent_schedule_passes_make_one_run_per_tick() {
    use flow_engine::eligibility::PolicySpec;
    use flow_engine::project::{Desired, DesiredFlow, Value, canonical};
    use flow_store_api::{
        AutomationKind, AutomationRow, AutomationState, Intent, Mutation, RequestState, Store, Tx,
    };
    use serde_json::json;
    const HOUR: i64 = 3_600_000;
    let schema = fresh_schema("schedules");
    initialize(&schema);
    let controls = Controls::default();
    let mut first = engine(&schema, &controls);
    let spec = PlanSpec::new(vec![TaskSpec {
        task: "a".into(),
        definition: blob_digest(b"a"),
        inputs: blob_digest(b"inputs"),
        outputs: Vec::new(),
        loss_policy: LossPolicy::Hold,
        queue: "default".into(),
        trigger_rule: TriggerRule::AllSuccess,
        retry: None,
        deadline_at_ms: None,
        attempt_timeout_ms: None,
        after: Vec::new(),
        writes: Vec::new(),
        once: false,
        checkpoint: None,
    }]);
    let desired = Desired {
        project: "sales".into(),
        target: "prod".into(),
        namespace: "deployment".into(),
        flows: vec![DesiredFlow {
            name: "etl.orders".into(),
            plan: spec,
            values: vec![Value {
                path: "file".into(),
                value: json!("flows/etl/orders.py"),
                origin: "explicit".into(),
                source: "rflow_project.yml:9".into(),
            }],
        }],
        policy: PolicySpec::parse(b"{}").unwrap(),
        policy_values: Vec::new(),
        resources: Vec::new(),
        warnings: Vec::new(),
        on_missing: Default::default(),
        take_ownership: false,
        automations: Vec::new(),
        automation_on_missing: flow_engine::project::OnMissing::Warn,
        partitions: Default::default(),
    };
    let planned = first.plan_project(&desired).unwrap();
    first.apply_project(&planned.document, None, None).unwrap();
    let start = (first.now_ms().unwrap() / HOUR + 24) * HOUR;
    let value = |path: &str, value: serde_json::Value| json!({"path": path, "value": value, "origin": "explicit", "source": "x"});
    let document = canonical(&json!([
        value("catchup.mode", json!("all")),
        value("every", json!("1h")),
        value("flow", json!("etl.orders")),
    ]));
    let mut store = open(&schema);
    let mut tx = store.begin(Intent::Write).unwrap();
    tx.apply(vec![Mutation::InsertAutomation(AutomationRow {
        name: "hourly".into(),
        kind: AutomationKind::Schedule,
        flow: Some("etl.orders".into()),
        state: AutomationState::Active,
        digest: blob_digest(document.as_bytes()),
        document,
        managed_by: "project:sales".into(),
        changed_generation: 1,
        pinned_revision: None,
        cursor: Some((start - 1).to_string()),
        revision: 0,
        evaluation: 0,
        evaluation_run: None,
        due_at_ms: Some(start - 1),
        paused_at_ms: None,
        last_evaluated_at_ms: None,
        last_result: None,
        changed_at_ms: start - 1,
    })])
    .unwrap();
    tx.commit().unwrap();
    controls.freeze_clock(start + 2 * HOUR + 1000);
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                let mut engine = engine(&schema, &controls);
                for _ in 0..3 {
                    engine.evaluate_automations(16).unwrap();
                    engine.dispatch_requests(16).unwrap();
                }
            });
        }
    });
    let mut tx = store.begin(Intent::Read).unwrap();
    let requests = tx.load_requests("hourly", None, 16).unwrap();
    let keys: Vec<_> = requests.iter().map(|row| row.key.clone()).collect();
    let expect: Vec<_> = (0..3)
        .map(|n| flow_core::tick::key((start + n * HOUR) / 1000))
        .collect();
    assert_eq!(keys, expect);
    assert!(
        requests
            .iter()
            .all(|row| row.state == RequestState::Dispatched)
    );
    let runs = tx.load_runs(None, 16).unwrap();
    assert_eq!(runs.len(), 3, "one run per tick");
    for request in &requests {
        let run = format!("hourly:{}", request.key);
        assert_eq!(request.run.as_deref(), Some(run.as_str()));
        assert!(runs.iter().any(|row| row.run == run));
    }
}

/// Publication ordering under faults: no committed output names missing
/// bytes and no orphan is published, with the same cases as the other stores.
#[test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
fn postgres_store_passes_every_publication_fault_case() {
    let all = flow_artifacts::conformance::cases::<Pg>();
    assert_eq!(all.len(), 6);
    for (name, case) in all {
        eprintln!("artifact case: {name}");
        let schema = fresh_schema("artifacts");
        initialize(&schema);
        case(&mut Harness::new(Pg { schema }));
    }
}

/// PostgreSQL with a local content-addressed directory, and with an S3
/// bucket when `RUSTFLOW_TEST_S3` names a store configuration.
#[test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
fn postgres_runs_the_artifact_journey_on_local_and_s3_stores() {
    use flow_artifacts::conformance::{damage_local, journey, s3_fixture};
    let root = std::env::temp_dir().join(format!("flow-v2-pg-cas-{}", std::process::id()));
    let store = flow_artifacts::LocalCas::open(&root).unwrap();
    let schema = fresh_schema("journey_local");
    initialize(&schema);
    journey(
        &mut Harness::new(Pg { schema }),
        Arc::new(store.clone()),
        &mut damage_local(&store),
    );
    std::fs::remove_dir_all(&root).unwrap();
    match s3_fixture(std::env::var_os("RUSTFLOW_TEST_S3")) {
        None => eprintln!("artifact journey on postgres: S3 not configured, local store only"),
        Some(store) => {
            let store = Arc::new(store);
            let schema = fresh_schema("journey_s3");
            initialize(&schema);
            let damaged = store.clone();
            journey(
                &mut Harness::new(Pg { schema }),
                store,
                &mut |artifact, fault| damaged.damage(artifact, fault),
            );
            eprintln!("artifact journey on postgres: local store and S3");
        }
    }
}

/// The protected-path fault corpus: the same list as the in-memory run.
#[test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
fn postgres_store_never_duplicates_an_effect_across_the_fault_corpus() {
    let schema = fresh_schema("faults");
    initialize(&schema);
    let report = faults::run_all(&mut Harness::new(Pg { schema }));
    eprintln!("fault corpus on postgres: {report:?}");
    assert_eq!(report.scenarios, faults::EXPECTED_SCENARIOS);
}

fn task(name: &str) -> TaskSpec {
    TaskSpec {
        task: name.into(),
        definition: blob_digest(name.as_bytes()),
        inputs: blob_digest(b"inputs"),
        outputs: vec![SlotContract {
            slot: "return".into(),
            codec_contract: blob_digest(b"codec"),
            required: false,
            keyed: false,
        }],
        loss_policy: LossPolicy::Hold,
        queue: "default".into(),
        trigger_rule: TriggerRule::AllSuccess,
        retry: None,
        deadline_at_ms: None,
        attempt_timeout_ms: None,
        after: Vec::new(),
        writes: Vec::new(),
        once: false,
        checkpoint: None,
    }
}

fn plan(mut tasks: Vec<TaskSpec>) -> PlanSpec {
    tasks.sort_by(|a, b| a.task.cmp(&b.task));
    PlanSpec::new(tasks)
}

fn after(name: &str, predecessors: &[&str]) -> TaskSpec {
    let mut spec = task(name);
    spec.after = predecessors.iter().map(|p| EdgeSpec::control(p)).collect();
    spec
}

fn request(run: &str) -> RunRequest {
    RunRequest {
        run: Some(run.into()),
        parameters: blob_digest(b"parameters"),
        deadline_at_ms: None,
        max_running: None,
        context: None,
    }
}

fn id(run: &Submitted, task: &str) -> InvocationId {
    InvocationId {
        run: run.run.clone(),
        revision: run.revision.clone(),
        task: task.into(),
    }
}

fn succeed(admission: &Admission, commit: &str) -> Envelope {
    Envelope {
        fence: admission.fence.clone(),
        commit: commit.into(),
        status: Status::Succeeded,
        outputs: vec![Output::inline("return", &blob_digest(b"codec"), *b"null")],
        report: Vec::new(),
        checks: Vec::new(),
        evaluation: None,
        empty: Vec::new(),
        paced: Vec::new(),
        capture: None,
        consumption: None,
        expanded: None,
    }
}

type E = Engine<Controlled<PostgresStore>>;

/// One handle; `controls` moves only this handle's clock.
fn engine(schema: &str, controls: &Controls) -> E {
    Engine::open(Controlled::new(open(schema), controls.clone())).unwrap()
}

fn pid(engine: &mut E) -> i32 {
    engine.store_mut().inner.backend_pid()
}

fn admit(engine: &mut E, worker: &str, id: &InvocationId) -> Admission {
    engine
        .claim(worker, &Selector::only(id), LEASE)
        .unwrap()
        .unwrap_or_else(|| panic!("{} must be admitted", id.task))
}

fn state(engine: &mut E, id: &InvocationId) -> InvocationState {
    engine
        .explain(id, "observer")
        .unwrap()
        .unwrap()
        .invocation
        .state
}

/// Wait until `waiter` is blocked on a lock held by `holder`.
fn wait_blocked(observer: &mut Client, waiter: i32, holder: i32) {
    let deadline = Instant::now() + LIMIT;
    while !observer
        .query_one("SELECT $2 = ANY(pg_blocking_pids($1))", &[&waiter, &holder])
        .unwrap()
        .get::<_, bool>(0)
    {
        assert!(
            Instant::now() < deadline,
            "{waiter} never waited for {holder}"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// How the second command meets the first, which is paused inside its
/// commit with every lock held.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Meets {
    /// The second waits on the first's locks until the first commits.
    Waits,
    /// The second finishes while the first is still paused.
    Passes,
}

/// Run `first` on `a` until it is about to send COMMIT, then `second` on
/// `b`; release `first` once `second` waits (or has finished).
fn race<A: Send, B: Send>(
    a: &mut E,
    first: impl FnOnce(&mut E) -> A + Send,
    b: &mut E,
    second: impl FnOnce(&mut E) -> B + Send,
    meets: Meets,
) -> (A, B) {
    let mut observer = session();
    let (a_pid, b_pid) = (pid(a), pid(b));
    let (reached, in_commit) = mpsc::channel();
    let (release, released) = mpsc::channel::<()>();
    a.store_mut()
        .inner
        .pause_before_commit(Some(Box::new(move || {
            reached.send(()).unwrap();
            released.recv_timeout(LIMIT).unwrap();
        })));
    let result = std::thread::scope(|scope| {
        let first = scope.spawn(|| first(a));
        in_commit
            .recv_timeout(LIMIT)
            .expect("first command commits");
        let second = scope.spawn(|| second(b));
        let early = match meets {
            Meets::Waits => {
                wait_blocked(&mut observer, b_pid, a_pid);
                assert!(!second.is_finished());
                Err(second)
            }
            Meets::Passes => Ok(second.join().unwrap()),
        };
        release.send(()).unwrap();
        let first = first.join().unwrap();
        let second = early.unwrap_or_else(|second| second.join().unwrap());
        (first, second)
    });
    a.store_mut().inner.pause_before_commit(None);
    result
}

fn succeeded_events(engine: &mut E, task: &str) -> usize {
    engine
        .events(1_000)
        .unwrap()
        .into_iter()
        .filter(|event| event.task == task && event.kind == EventKind::Succeeded)
        .count()
}

#[test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
fn every_table_refuses_deletes_but_propagation_and_unreferenced_workers() {
    let mut raw = session();
    let schema = fresh_schema("deletes");
    initialize(&schema);
    let clock = Controls::default();
    let mut e = engine(&schema, &clock);
    let run = e
        .submit(&plan(vec![task("a"), task("b")]), &request("run"))
        .unwrap();
    let worker = e.register_worker("worker", "host").unwrap();
    let idle = e.register_worker("idle", "host").unwrap();
    let admitted = admit(&mut e, &worker, &id(&run, "a"));
    e.complete(&succeed(&admitted, "commit-a")).unwrap();
    let mut exercised = Vec::new();
    for table in schema::TABLES {
        let rows: i64 = raw
            .query_one(
                &format!("SELECT count(*) FROM {schema}.\"{}\"", table.name),
                &[],
            )
            .unwrap()
            .get(0);
        if rows == 0 || matches!(table.deletable, schema::Deletion::Always) {
            continue;
        }
        let sql = match table.deletable {
            // The idle registration is not referenced: only the others are tried.
            schema::Deletion::Unreferenced(_) if table.name == "worker" => format!(
                "DELETE FROM {schema}.\"{}\" WHERE incarnation <> '{idle}'",
                table.name
            ),
            _ => format!("DELETE FROM {schema}.\"{}\"", table.name),
        };
        let refused = raw.batch_execute(&sql).unwrap_err();
        assert!(
            refused.to_string().contains("rejected") || format!("{refused:?}").contains("rejected"),
            "{sql}: {refused:?}"
        );
        exercised.push(table.name);
    }
    for required in [
        "deployment",
        "deployment_incarnation",
        "run",
        "invocation",
        "attempt",
        "acceptance",
        "output",
        "worker",
        "plan",
        "maintenance_job",
    ] {
        assert!(exercised.contains(&required), "{required}: {exercised:?}");
    }
    // The referenced registration stays; the unreferenced one may go.
    assert!(
        raw.batch_execute(&format!(
            "DELETE FROM {schema}.worker WHERE incarnation = '{worker}'"
        ))
        .is_err()
    );
    let deleted = raw
        .execute(
            &format!("DELETE FROM {schema}.worker WHERE incarnation = $1"),
            &[&idle],
        )
        .unwrap();
    assert_eq!(deleted, 1);
}

/// A role that owns no database privilege but what a test grants, and the
/// session that runs as it (`SET ROLE`: `current_user` is the role).
struct Role {
    name: String,
}

impl Role {
    fn new(label: &str) -> Self {
        let name = fresh_schema(&format!("role_{label}"));
        session()
            .batch_execute(&format!("CREATE ROLE {name} NOLOGIN"))
            .unwrap();
        Self { name }
    }

    fn session(&self) -> Client {
        let mut client = session();
        client
            .batch_execute(&format!("SET ROLE {}", self.name))
            .unwrap();
        client
    }
}

impl Drop for Role {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            session()
                .batch_execute(&format!(
                    "DROP OWNED BY {name} CASCADE; DROP ROLE {name}",
                    name = self.name
                ))
                .unwrap();
        }
    }
}

fn objects(raw: &mut Client, schema: &str) -> i64 {
    raw.query_one(
        "SELECT (SELECT count(*) FROM pg_class c WHERE c.relnamespace = n.oid)
              + (SELECT count(*) FROM pg_proc p WHERE p.pronamespace = n.oid)
              + (SELECT count(*) FROM pg_type t WHERE t.typnamespace = n.oid)
         FROM pg_namespace n WHERE n.nspname = $1",
        &[&schema],
    )
    .unwrap()
    .get(0)
}

/// An administrator creates an empty schema owned by a role without CREATE
/// on the database; that role initialises it, and nothing else is adopted.
#[test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
fn an_empty_schema_the_login_owns_is_initialised_and_no_other_is() {
    let mut raw = session();
    let app = Role::new("app");
    let has_create: bool = raw
        .query_one(
            "SELECT has_database_privilege($1, current_database(), 'CREATE')",
            &[&app.name],
        )
        .unwrap()
        .get(0);
    assert!(!has_create, "the role has no CREATE on the database");
    // Default privileges are settings of the schema, not objects in it.
    let schema = fresh_schema("adopted");
    raw.batch_execute(&format!(
        "CREATE SCHEMA {schema} AUTHORIZATION {app};
         ALTER DEFAULT PRIVILEGES FOR ROLE {app} IN SCHEMA {schema} GRANT SELECT ON TABLES TO PUBLIC",
        app = app.name
    ))
    .unwrap();
    let store = PostgresStore::create(app.session(), &schema, "deployment")
        .unwrap()
        .expect("an empty schema the login owns is initialised");
    drop(store);
    let _pg = Pg {
        schema: schema.clone(),
    };
    let (format, owner): (i64, String) = {
        let row = raw
            .query_one(
                &format!(
                    "SELECT d.format, pg_get_userbyid(c.relowner)::text FROM {schema}.deployment d, pg_class c
                     WHERE c.oid = '{schema}.deployment'::regclass"
                ),
                &[],
            )
            .unwrap();
        (row.get(0), row.get(1))
    };
    assert_eq!(format, schema::FORMAT);
    assert_eq!(owner, app.name, "the login owns what it initialised");
    drop(open(&schema));
    // Initialised once: a second time it holds a deployment.
    match PostgresStore::create(app.session(), &schema, "deployment") {
        Ok(Err(Existing::NotEmpty {
            deployment: true, ..
        })) => {}
        other => panic!("expected a deployment, got {:?}", other.map(|r| r.err())),
    }

    // A schema that holds anything is never adopted, whoever owns it; it
    // is left exactly as it was.
    for (label, ddl, named) in [
        ("table", "CREATE TABLE {s}.t (x int)", "table {s}.t"),
        ("view", "CREATE VIEW {s}.v AS SELECT 1 AS x", "view {s}.v"),
        ("sequence", "CREATE SEQUENCE {s}.q", "sequence {s}.q"),
        (
            "function",
            "CREATE FUNCTION {s}.f() RETURNS int LANGUAGE sql AS 'SELECT 1'",
            "function {s}.f()",
        ),
        (
            "procedure",
            "CREATE PROCEDURE {s}.p() LANGUAGE sql AS 'SELECT 1'",
            "function {s}.p()",
        ),
        (
            "type",
            "CREATE TYPE {s}.mood AS ENUM ('ok')",
            "type {s}.mood",
        ),
        ("domain", "CREATE DOMAIN {s}.d AS int", "type {s}.d"),
        (
            "collation",
            "CREATE COLLATION {s}.c (locale = 'C')",
            "collation {s}.c",
        ),
        (
            "text_search",
            "CREATE TEXT SEARCH CONFIGURATION {s}.ts (COPY = pg_catalog.simple)",
            "text search configuration {s}.ts",
        ),
        (
            "operator",
            "CREATE FUNCTION {s}.eq(int, int) RETURNS bool LANGUAGE sql AS 'SELECT $1 = $2';
             CREATE OPERATOR {s}.=== (LEFTARG = int, RIGHTARG = int, FUNCTION = {s}.eq)",
            "operator {s}.===(integer,integer)",
        ),
    ] {
        let full = fresh_schema(&format!("full_{label}"));
        raw.batch_execute(&format!(
            "CREATE SCHEMA {full} AUTHORIZATION {app}; SET ROLE {app}; {ddl}; RESET ROLE",
            app = app.name,
            ddl = ddl.replace("{s}", &full)
        ))
        .unwrap();
        let before = objects(&mut raw, &full);
        match PostgresStore::create(app.session(), &full, "deployment") {
            Ok(Err(Existing::NotEmpty {
                deployment: false,
                count,
                objects,
            })) => {
                assert!(count >= 1, "{label}");
                let named = named.replace("{s}", &full);
                assert!(objects.contains(&named), "{label}: {objects:?}");
                let text = Existing::NotEmpty {
                    deployment: false,
                    count,
                    objects,
                }
                .to_string();
                assert!(
                    text.contains("not empty") && text.contains(&named),
                    "{text}"
                );
            }
            other => panic!(
                "{label}: expected not empty, got {:?}",
                other.map(|r| r.err())
            ),
        }
        assert_eq!(objects(&mut raw, &full), before, "{label}: nothing changed");
        drop_schema(&mut raw, &full);
    }

    // An empty schema another role owns is never adopted: not by a member
    // of the owning role, nor by a superuser that does not own it.
    let other = Role::new("other");
    raw.batch_execute(&format!("GRANT {} TO {}", other.name, app.name))
        .unwrap();
    let foreign = fresh_schema("foreign_owner");
    raw.batch_execute(&format!(
        "CREATE SCHEMA {foreign} AUTHORIZATION {}",
        other.name
    ))
    .unwrap();
    let superuser: String = raw
        .query_one("SELECT current_user::text", &[])
        .unwrap()
        .get(0);
    for (client, login) in [(app.session(), &app.name), (session(), &superuser)] {
        match PostgresStore::create(client, &foreign, "deployment") {
            Ok(Err(existing @ Existing::Foreign { .. })) => {
                assert_eq!(
                    existing,
                    Existing::Foreign {
                        owner: other.name.clone(),
                        login: login.clone(),
                    }
                );
                assert!(existing.to_string().contains(&other.name), "{existing}");
            }
            other => panic!("expected another owner, got {:?}", other.map(|r| r.err())),
        }
        assert_eq!(objects(&mut raw, &foreign), 0, "nothing was written");
    }
    // `initialize` refuses every existing schema it leaves alone as a conflict.
    assert!(matches!(
        PostgresStore::initialize(app.session(), &foreign, "deployment"),
        Err(StoreError::Conflict(_))
    ));
    drop_schema(&mut raw, &foreign);
}

/// Two initialisations of the same schema, new or empty, both waiting on the
/// initialisation lock: exactly one initialises it, and the other finds the
/// deployment and writes nothing.
#[test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
fn concurrent_initialisations_of_one_schema_initialise_it_once() {
    let mut raw = session();
    let created = fresh_schema("race_new");
    let adopted = fresh_schema("race_empty");
    raw.batch_execute(&format!("CREATE SCHEMA {adopted}"))
        .unwrap();
    for schema in [&created, &adopted] {
        let mut holder = session();
        let holder_pid: i32 = holder
            .query_one("SELECT pg_backend_pid()", &[])
            .unwrap()
            .get(0);
        holder
            .execute(
                "SELECT pg_advisory_lock(hashtextextended('rflow deploy init/' || $1, 0))",
                &[schema],
            )
            .unwrap();
        let mut clients: Vec<(i32, Client)> = (0..2)
            .map(|_| {
                let mut client = session();
                let pid = client
                    .query_one("SELECT pg_backend_pid()", &[])
                    .unwrap()
                    .get(0);
                (pid, client)
            })
            .collect();
        let outcomes = std::thread::scope(|scope| {
            let running: Vec<_> = clients
                .drain(..)
                .map(|(pid, client)| {
                    let handle = scope.spawn(move || {
                        PostgresStore::create(client, schema, "deployment")
                            .unwrap()
                            .map(drop)
                    });
                    (pid, handle)
                })
                .collect();
            for (pid, _) in &running {
                wait_blocked(&mut raw, *pid, holder_pid);
            }
            holder
                .execute(
                    "SELECT pg_advisory_unlock(hashtextextended('rflow deploy init/' || $1, 0))",
                    &[schema],
                )
                .unwrap();
            running
                .into_iter()
                .map(|(_, handle)| handle.join().unwrap())
                .collect::<Vec<_>>()
        });
        assert_eq!(outcomes.iter().filter(|o| o.is_ok()).count(), 1, "{schema}");
        assert!(
            outcomes.iter().any(|o| matches!(
                o,
                Err(Existing::NotEmpty {
                    deployment: true,
                    ..
                })
            )),
            "{schema}: {outcomes:?}"
        );
        let deployments: i64 = raw
            .query_one(&format!("SELECT count(*) FROM {schema}.deployment"), &[])
            .unwrap()
            .get(0);
        assert_eq!(deployments, 1);
        drop_schema(&mut raw, schema);
    }
}

#[test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
fn only_the_v2_marker_opens_and_the_rendered_schema_guards_itself() {
    let mut raw = session();
    // A missing schema and a schema of another store are refused by name.
    let missing = fresh_schema("missing");
    match PostgresStore::open(session(), &missing) {
        Err(error @ StoreError::Format { .. }) => {
            assert!(error.to_string().contains(&missing), "{error}");
            assert!(
                error
                    .to_string()
                    .contains(&format!("execution format {}", schema::FORMAT)),
                "{error}"
            );
        }
        other => panic!("expected a format refusal, got {:?}", other.err()),
    }
    let foreign = fresh_schema("foreign");
    raw.batch_execute(&format!(
        "CREATE SCHEMA {foreign}; CREATE TABLE {foreign}.deployment (singleton int, incarnation text);
         INSERT INTO {foreign}.deployment VALUES (1, 'other')"
    ))
    .unwrap();
    assert!(matches!(
        PostgresStore::open(session(), &foreign),
        Err(StoreError::Format { .. })
    ));
    let untouched: String = raw
        .query_one(
            &format!("SELECT incarnation FROM {foreign}.deployment"),
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(untouched, "other");
    assert!(PostgresStore::open(session(), "Robert'); DROP").is_err());

    let schema = fresh_schema("format");
    // `schema_exists` reads the catalog only: false before, true after.
    assert!(!flow_store_postgres::v2::schema_exists(&mut raw, &schema).unwrap());
    assert!(flow_store_postgres::v2::schema_exists(&mut raw, &foreign).unwrap());
    assert!(flow_store_postgres::v2::schema_exists(&mut raw, "Robert'); DROP").is_err());
    initialize(&schema);
    assert!(flow_store_postgres::v2::schema_exists(&mut raw, &schema).unwrap());
    assert!(
        matches!(
            PostgresStore::initialize(session(), &schema, "deployment"),
            Err(StoreError::Conflict(_))
        ),
        "a deployment is never adopted"
    );
    let format: i64 = raw
        .query_one(&format!("SELECT format FROM {schema}.deployment"), &[])
        .unwrap()
        .get(0);
    assert_eq!(format, schema::FORMAT);

    let clock = Controls::default();
    let mut e = engine(&schema, &clock);
    let run = e
        .submit(&plan(vec![task("a"), task("b")]), &request("run"))
        .unwrap();
    let worker = e.register_worker("worker", "host").unwrap();
    let admitted = admit(&mut e, &worker, &id(&run, "a"));
    e.complete(&succeed(&admitted, "commit-a")).unwrap();
    for refused in [
        // Immutable columns, generated from the description's annotation.
        "UPDATE {s}.invocation SET inputs = 'changed'",
        "UPDATE {s}.attempt SET epoch = 9",
        "UPDATE {s}.run SET revision = 'changed'",
        "UPDATE {s}.deployment SET namespace = 'other'",
        "UPDATE {s}.output SET bytes = 'x'",
        // History is never deleted.
        "DELETE FROM {s}.attempt",
        "DELETE FROM {s}.invocation",
        "DELETE FROM {s}.acceptance",
        // Closed vocabularies and one outcome per invocation.
        "UPDATE {s}.invocation SET state = 'claimed'",
        "UPDATE {s}.attempt SET state = 'dispatch'",
        "INSERT INTO {s}.acceptance VALUES ('c2', 'run', 'a', 1, 'x', 'succeeded', 'o', 0)",
    ] {
        let sql = refused.replace("{s}", &schema);
        assert!(raw.batch_execute(&sql).is_err(), "{sql}");
    }
    raw.batch_execute(&format!("DELETE FROM {schema}.propagation"))
        .unwrap();

    // Discovery walks the claim index in claim order: no sort, no table scan
    // once the planner may not prefer a scan of this tiny table.
    raw.batch_execute("SET enable_seqscan = off; SET enable_bitmapscan = off")
        .unwrap();
    let plan_text: Vec<String> = raw
        .query(
            &format!(
                "EXPLAIN {}",
                flow_store_postgres::v2::claim_discovery_sql(&schema)
            ),
            &[&Vec::<String>::new(), &0i64],
        )
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect();
    let plan_text = plan_text.join("\n");
    assert!(plan_text.contains("invocation_claimable"), "{plan_text}");
    assert!(!plan_text.contains("Sort"), "{plan_text}");
    // `rflow runs list --newest` (with `--flow NAME`), first and later
    // pages, walks its creation-order index in order: no sort.
    for (flow, before, index) in [
        (None, None, "run_created"),
        (None, Some((1, "run")), "run_created"),
        (Some("daily"), None, "run_flow_created"),
        (Some("daily"), Some((1, "run")), "run_flow_created"),
    ] {
        let query = RunQuery {
            flow,
            state: None,
            order: RunOrder::Newest { before },
            limit: 10,
        };
        let (statement, params) = run_list::statement(&Dialect::Postgres(schema.clone()), &query);
        let params: Vec<Box<dyn postgres::types::ToSql + Sync>> = params
            .iter()
            .map(|param| -> Box<dyn postgres::types::ToSql + Sync> {
                match *param {
                    Param::Text(text) => Box::new(text.to_owned()),
                    Param::Int(number) => Box::new(number),
                    other => panic!("unexpected parameter {other:?}"),
                }
            })
            .collect();
        let params: Vec<&(dyn postgres::types::ToSql + Sync)> =
            params.iter().map(|param| param.as_ref()).collect();
        let plan_text: Vec<String> = raw
            .query(&format!("EXPLAIN {}", statement.sql), &params)
            .unwrap()
            .iter()
            .map(|row| row.get(0))
            .collect();
        let plan_text = plan_text.join("\n");
        assert!(
            plan_text.contains(&format!("using {index} ")),
            "{index}: {plan_text}"
        );
        assert!(!plan_text.contains("Sort"), "{index}: {plan_text}");
    }
    raw.batch_execute("RESET enable_seqscan; RESET enable_bitmapscan")
        .unwrap();

    // The marker inside the deployment row is checked by open and by every command.
    raw.batch_execute(&format!(
        "ALTER TABLE {schema}.deployment DISABLE TRIGGER deployment_immutable;
         UPDATE {schema}.deployment SET format = 199"
    ))
    .unwrap();
    assert!(matches!(
        e.submit(&plan(vec![task("c")]), &request("later")),
        Err(Error::Store(StoreError::Format { .. }))
    ));
    match PostgresStore::open(session(), &schema) {
        Err(error @ StoreError::Format { .. }) => {
            assert!(
                error.to_string().contains("execution format 199"),
                "{error}"
            )
        }
        other => panic!("expected a format refusal, got {:?}", other.err()),
    }
    let format: i64 = raw
        .query_one(&format!("SELECT format FROM {schema}.deployment"), &[])
        .unwrap()
        .get(0);
    assert_eq!(format, 199, "a refused deployment is left as found");
}

#[test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
fn claims_race_on_the_invocation_lock_and_discovery_skips_locked_rows() {
    let schema = fresh_schema("claims");
    initialize(&schema);
    let clock = Controls::default();
    let (mut a, mut b) = (engine(&schema, &clock), engine(&schema, &clock));
    let run = a
        .submit(
            &plan(vec![task("contended"), task("other")]),
            &request("targeted"),
        )
        .unwrap();
    let (wa, wb) = (
        a.register_worker("first", "host").unwrap(),
        b.register_worker("second", "host").unwrap(),
    );

    // Targeted: the loser waits on the winner's invocation lock, then sees it running.
    let contended = id(&run, "contended");
    let (won, lost) = race(
        &mut a,
        |e| e.claim(&wa, &Selector::only(&contended), LEASE),
        &mut b,
        |e| e.claim(&wb, &Selector::only(&contended), LEASE),
        Meets::Waits,
    );
    assert_eq!(won.unwrap().unwrap().fence.epoch, 1);
    assert!(lost.unwrap().is_none(), "one invocation, one attempt");
    assert_eq!(state(&mut b, &contended), InvocationState::Running);

    // Discovery: the second claim skips the row the first holds and takes
    // the next one without waiting.
    let wide = a
        .submit(&plan(vec![task("x"), task("y")]), &request("discovery"))
        .unwrap();
    let (first, second) = race(
        &mut a,
        |e| e.claim(&wa, &Selector::default(), LEASE),
        &mut b,
        |e| e.claim(&wb, &Selector::default(), LEASE),
        Meets::Passes,
    );
    let (first, second) = (first.unwrap().unwrap(), second.unwrap().unwrap());
    let mut taken = [first.invocation.id.clone(), second.invocation.id.clone()];
    taken.sort_by(|l, r| l.task.cmp(&r.task));
    // "other" of the first run is older than both and goes first.
    assert_eq!(first.invocation.id, id(&run, "other"));
    assert_eq!(second.invocation.id, id(&wide, "x"));
    let third = b.claim(&wb, &Selector::default(), LEASE).unwrap().unwrap();
    assert_eq!(third.invocation.id, id(&wide, "y"));
    assert!(b.claim(&wb, &Selector::default(), LEASE).unwrap().is_none());
}

#[test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
fn claim_and_cancellation_have_one_winner() {
    let schema = fresh_schema("cancel");
    initialize(&schema);
    let clock = Controls::default();
    let (mut a, mut b) = (engine(&schema, &clock), engine(&schema, &clock));
    let run = a
        .submit(
            &plan(vec![task("claim-first"), task("cancel-first")]),
            &request("cancel"),
        )
        .unwrap();
    let wa = a.register_worker("first", "host").unwrap();

    // The claim commits first: the intent waits, then reports a held dispatch.
    let racing = id(&run, "claim-first");
    let (claimed, cancelled) = race(
        &mut a,
        |e| e.claim(&wa, &Selector::only(&racing), LEASE),
        &mut b,
        |e| e.cancel(&racing),
        Meets::Waits,
    );
    let admission = claimed.unwrap().unwrap();
    assert_eq!(cancelled.unwrap(), Cancellation::HeldForRecovery);
    assert_eq!(state(&mut b, &racing), InvocationState::Held);
    assert!(matches!(
        a.complete(&succeed(&admission, "late")),
        Err(Error::Rejected(Rejection::Stale))
    ));

    // The intent commits first: the claim waits, then admits nothing.
    let racing = id(&run, "cancel-first");
    let (cancelled, claimed) = race(
        &mut b,
        |e| e.cancel(&racing),
        &mut a,
        |e| e.claim(&wa, &Selector::only(&racing), LEASE),
        Meets::Waits,
    );
    assert_eq!(cancelled.unwrap(), Cancellation::CancelledBeforeDispatch);
    assert!(claimed.unwrap().is_none());
    assert_eq!(state(&mut a, &racing), InvocationState::Cancelled);
}

#[test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
fn completion_and_expiry_recovery_have_one_winner() {
    let schema = fresh_schema("expire");
    initialize(&schema);
    let (now, late) = (Controls::default(), Controls::default());
    // The recovering handle's clock is past every lease of the worker's.
    late.advance(i64::from(LEASE) + 60_000);
    let (mut worker, mut recovery) = (engine(&schema, &now), engine(&schema, &late));
    let run = worker
        .submit(
            &plan(vec![task("complete-first"), task("expire-first")]),
            &request("expire"),
        )
        .unwrap();
    let w = worker.register_worker("worker", "host").unwrap();

    // The completion commits first; recovery waits, then finds nothing to recover.
    let racing = id(&run, "complete-first");
    let envelope = succeed(&admit(&mut worker, &w, &racing), "complete-first");
    let (receipt, recovered) = race(
        &mut worker,
        |e| e.complete(&envelope),
        &mut recovery,
        |e| e.recover_expired(&racing),
        Meets::Waits,
    );
    let receipt = receipt.unwrap();
    assert_eq!(recovered.unwrap(), Recovery::NotExpired);
    assert_eq!(recovery.lookup("complete-first").unwrap(), Some(receipt));
    assert_eq!(state(&mut recovery, &racing), InvocationState::Succeeded);

    // Recovery commits first; the completion waits, then is stale.
    let racing = id(&run, "expire-first");
    let envelope = succeed(&admit(&mut worker, &w, &racing), "expire-first");
    let (recovered, completed) = race(
        &mut recovery,
        |e| e.recover_expired(&racing),
        &mut worker,
        |e| e.complete(&envelope),
        Meets::Waits,
    );
    assert_eq!(recovered.unwrap(), Recovery::Held);
    assert!(matches!(completed, Err(Error::Rejected(Rejection::Stale))));
    assert_eq!(worker.lookup("expire-first").unwrap(), None);
    assert_eq!(state(&mut worker, &racing), InvocationState::Held);
}

#[test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
fn unstarted_release_and_expiry_recovery_have_one_winner() {
    let schema = fresh_schema("unstarted");
    initialize(&schema);
    let (now, late) = (Controls::default(), Controls::default());
    late.advance(i64::from(LEASE) + 60_000);
    let (mut worker, mut recovery) = (engine(&schema, &now), engine(&schema, &late));
    let run = worker
        .submit(
            &plan(vec![task("release-first"), task("expire-first")]),
            &request("unstarted"),
        )
        .unwrap();
    let w = worker.register_worker("worker", "host").unwrap();

    // The release commits first; recovery waits, then finds nothing to settle.
    let racing = id(&run, "release-first");
    let fence = admit(&mut worker, &w, &racing).fence;
    let (released, recovered) = race(
        &mut worker,
        |e| e.release_unstarted(&fence),
        &mut recovery,
        |e| e.recover_expired(&racing),
        Meets::Waits,
    );
    released.unwrap();
    assert_eq!(recovered.unwrap(), Recovery::NotExpired);
    assert_eq!(state(&mut recovery, &racing), InvocationState::Ready);

    // Recovery commits first (the task holds); the release waits, then is stale.
    let racing = id(&run, "expire-first");
    let fence = admit(&mut worker, &w, &racing).fence;
    let (recovered, released) = race(
        &mut recovery,
        |e| e.recover_expired(&racing),
        &mut worker,
        |e| e.release_unstarted(&fence),
        Meets::Waits,
    );
    assert_eq!(recovered.unwrap(), Recovery::Held);
    assert!(matches!(released, Err(Error::Rejected(Rejection::Stale))));
    assert_eq!(state(&mut worker, &racing), InvocationState::Held);
    let holds: Vec<_> = worker
        .holds(None, 10)
        .unwrap()
        .into_iter()
        .map(|hold| hold.task)
        .collect();
    assert_eq!(holds, ["expire-first"]);
}

#[test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
fn concurrent_identical_completions_accept_once_and_replay_the_receipt() {
    let schema = fresh_schema("replay");
    initialize(&schema);
    let clock = Controls::default();
    let (mut a, mut b) = (engine(&schema, &clock), engine(&schema, &clock));
    let run = a
        .submit(&plan(vec![task("replayed")]), &request("replay"))
        .unwrap();
    let w = a.register_worker("worker", "host").unwrap();
    let envelope = succeed(&admit(&mut a, &w, &id(&run, "replayed")), "replayed");
    let (first, second) = race(
        &mut a,
        |e| e.complete(&envelope),
        &mut b,
        |e| e.complete(&envelope),
        Meets::Waits,
    );
    let receipt = first.unwrap();
    assert_eq!(
        second.unwrap(),
        receipt,
        "the waiter replays the stored receipt"
    );
    assert_eq!(b.lookup("replayed").unwrap(), Some(receipt));
    assert_eq!(succeeded_events(&mut b, "replayed"), 1);
    let mut changed = envelope.clone();
    changed.outputs[0].value = flow_engine::Value::Inline(b"1".to_vec());
    assert!(matches!(
        b.complete(&changed),
        Err(Error::Rejected(Rejection::Conflict))
    ));
}

/// Two completions land slices of the same new dynamic key at once (two
/// assets bound to `regions`, each on a reported port, so their write
/// scopes do not overlap). The second waits on the domain row (lock 10)
/// until the first commits, then finds `ap` already a member and adds only
/// `sa`: one member row per key, consecutive ordinals, one revision per
/// completion that added a key, and every record carries its member's
/// ordinal.
#[test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
fn completions_adding_one_dynamic_key_together_add_it_once() {
    use flow_engine::partition::{
        AssetPartitionSpec, DomainSpec, ExtentSpec, OutputPort, TaskPorts,
    };
    use std::collections::BTreeMap;
    let schema = fresh_schema("landing");
    initialize(&schema);
    let clock = Controls::default();
    let (mut a, mut b) = (engine(&schema, &clock), engine(&schema, &clock));
    let codec = blob_digest(b"codec");
    let mut tasks = Vec::new();
    let mut plan_assets = BTreeMap::new();
    let mut ports = BTreeMap::new();
    let mut bound = BTreeMap::new();
    for (name, asset) in [("orders", "sales:orders"), ("refunds", "sales:refunds")] {
        let mut spec = task(name);
        spec.outputs = vec![SlotContract {
            slot: "asset.0".into(),
            codec_contract: codec.clone(),
            required: true,
            keyed: false,
        }];
        tasks.push(spec);
        plan_assets.insert(
            name.to_owned(),
            flow_engine::TaskAssets {
                outputs: BTreeMap::from([(asset.to_owned(), "asset.0".to_owned())]),
                ..Default::default()
            },
        );
        ports.insert(
            name.to_owned(),
            TaskPorts {
                inputs: Vec::new(),
                outputs: BTreeMap::from([(
                    asset.to_owned(),
                    OutputPort {
                        mapping: None,
                        reported: true,
                    },
                )]),
                consumes: Vec::new(),
            },
        );
        bound.insert(
            asset.to_owned(),
            AssetPartitionSpec {
                domain: "regions".into(),
                extent: ExtentSpec::default(),
            },
        );
    }
    let mut landing = plan(tasks);
    landing.assets = plan_assets;
    landing
        .partitions
        .domains
        .insert("regions".into(), DomainSpec::Dynamic {});
    landing.partitions.assets = bound;
    landing.partitions.ports = ports;
    let run = a.submit(&landing, &request("landing")).unwrap();
    let (wa, wb) = (
        a.register_worker("first", "host").unwrap(),
        b.register_worker("second", "host").unwrap(),
    );
    let lands = |engine: &mut E, worker: &str, name: &str, keys: &[&str]| {
        let mut envelope = succeed(&admit(engine, worker, &id(&run, name)), name);
        envelope.outputs = keys
            .iter()
            .map(|key| Output::inline(&format!("asset.0@{key}"), &codec, *b"1"))
            .collect();
        envelope
    };
    let orders = lands(&mut a, &wa, "orders", &["ap"]);
    let refunds = lands(&mut b, &wb, "refunds", &["ap", "sa"]);
    let (first, second) = race(
        &mut a,
        |e| e.complete(&orders),
        &mut b,
        |e| e.complete(&refunds),
        Meets::Waits,
    );
    first.unwrap();
    second.unwrap();
    let members: Vec<(String, i64, i64)> = session()
        .query(
            &format!(
                "SELECT key, ordinal, added_revision FROM \"{schema}\".partition_member
                 WHERE domain = 'regions' ORDER BY key, added_revision"
            ),
            &[],
        )
        .unwrap()
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2)))
        .collect();
    assert_eq!(members, [("ap".into(), 0, 2), ("sa".into(), 1, 3)]);
    let revision: i64 = session()
        .query_one(
            &format!("SELECT revision FROM \"{schema}\".partition_domain WHERE name = 'regions'"),
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(revision, 3);
    let mut records = Vec::new();
    for commit in ["orders", "refunds"] {
        for row in a.asset_records(commit).unwrap().0 {
            records.push((row.asset, row.partition.unwrap(), row.order_key));
        }
    }
    records.sort();
    assert_eq!(
        records,
        [
            ("sales:orders".into(), "ap".into(), 0),
            ("sales:refunds".into(), "ap".into(), 0),
            ("sales:refunds".into(), "sa".into(), 1),
        ]
    );
}

/// The lost-readiness case: two predecessors of one dependant complete at
/// once. The second waits on the dependant's lock and then reads the first's
/// committed outcome, so the dependant becomes ready inside the completion,
/// with no propagation row and no reconcile.
#[test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
fn two_predecessors_completing_together_make_their_dependant_ready() {
    let schema = fresh_schema("join");
    initialize(&schema);
    let clock = Controls::default();
    let (mut a, mut b) = (engine(&schema, &clock), engine(&schema, &clock));
    let run = a
        .submit(
            &plan(vec![
                task("left"),
                task("right"),
                after("joined", &["left", "right"]),
            ]),
            &request("join"),
        )
        .unwrap();
    let (wa, wb) = (
        a.register_worker("first", "host").unwrap(),
        b.register_worker("second", "host").unwrap(),
    );
    let left = succeed(&admit(&mut a, &wa, &id(&run, "left")), "left");
    let right = succeed(&admit(&mut b, &wb, &id(&run, "right")), "right");
    let joined = id(&run, "joined");
    assert_eq!(state(&mut a, &joined), InvocationState::Waiting);
    let (l, r) = race(
        &mut a,
        |e| e.complete(&left),
        &mut b,
        |e| e.complete(&right),
        Meets::Waits,
    );
    l.unwrap();
    r.unwrap();
    assert_eq!(state(&mut a, &joined), InvocationState::Ready);
    assert!(!a.propagate(1).unwrap(), "no propagation row was needed");
    let admitted = admit(&mut b, &wb, &joined);
    assert_eq!(admitted.inputs.len(), 2);
}

/// Two propagation steps read the same row: the second waits for the
/// dependants the first locked, then finds the row's cursor moved. That
/// page was evaluated by the first step, so the second writes nothing and
/// reads again; neither step fails, and every dependant becomes ready once.
#[test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
fn concurrent_propagation_steps_on_one_row_both_succeed() {
    let schema = fresh_schema("propagation");
    initialize(&schema);
    let clock = Controls::default();
    // A completion defers its two dependants; a step evaluates one.
    let limits = Limits {
        fanout: 1,
        propagation_batch: 1,
        ..Limits::default()
    };
    let open_engine = || {
        Engine::open_with(
            Controlled::new(open(&schema), clock.clone()),
            limits.clone(),
        )
        .unwrap()
    };
    let (mut a, mut b) = (open_engine(), open_engine());
    let run = a
        .submit(
            &plan(vec![
                task("root"),
                after("one", &["root"]),
                after("two", &["root"]),
            ]),
            &request("propagation"),
        )
        .unwrap();
    let worker = a.register_worker("first", "host").unwrap();
    let root = admit(&mut a, &worker, &id(&run, "root"));
    a.complete(&succeed(&root, "root")).unwrap();
    let (one, two) = (id(&run, "one"), id(&run, "two"));
    assert_eq!(state(&mut a, &one), InvocationState::Waiting);
    // The first step is paused in its commit holding `one`; the second
    // reads the same row and waits for `one`.
    let (first, second) = race(
        &mut a,
        |e| e.propagate(1),
        &mut b,
        |e| e.propagate(1),
        Meets::Waits,
    );
    assert!(first.unwrap(), "the first step leaves the row's next page");
    assert!(second.unwrap(), "a moved page is no failure");
    assert_eq!(state(&mut a, &one), InvocationState::Ready);
    while b.propagate(1).unwrap() {}
    assert_eq!(state(&mut a, &two), InvocationState::Ready);
    assert!(!a.propagate(1).unwrap(), "every row is drained");
}

/// Which COMMIT the relay interferes with, once.
const PASS: u8 = 0;
/// Forward COMMIT, wait for the server's reply, then cut the connection.
const DROP_REPLY: u8 = 1;
/// Cut the connection instead of forwarding COMMIT.
const DROP_REQUEST: u8 = 2;

/// Fixture-only TCP relay in front of the test database (socket or TCP).
/// Counts the client's exchanges (`Q` simple queries and `S` syncs).
struct Relay {
    address: std::net::SocketAddr,
    mode: Arc<AtomicU8>,
    exchanges: Arc<AtomicU64>,
    /// Close new connections at once: the database is unreachable.
    refuse: Arc<AtomicBool>,
    /// Connections accepted (including refused ones).
    connections: Arc<AtomicU64>,
}

enum Upstream {
    Tcp(TcpStream),
    #[cfg(unix)]
    Unix(std::os::unix::net::UnixStream),
}

impl Upstream {
    fn connect(config: &Config) -> io::Result<Self> {
        let port = config.get_ports().first().copied().unwrap_or(5432);
        match config.get_hosts().first() {
            Some(Host::Tcp(host)) => Ok(Self::Tcp(TcpStream::connect((host.as_str(), port))?)),
            #[cfg(unix)]
            Some(Host::Unix(dir)) => Ok(Self::Unix(std::os::unix::net::UnixStream::connect(
                dir.join(format!(".s.PGSQL.{port}")),
            )?)),
            _ => Err(io::Error::other("no PostgreSQL host in the fixture DSN")),
        }
    }

    fn try_clone(&self) -> io::Result<Self> {
        Ok(match self {
            Self::Tcp(s) => Self::Tcp(s.try_clone()?),
            #[cfg(unix)]
            Self::Unix(s) => Self::Unix(s.try_clone()?),
        })
    }

    fn shutdown(&self) {
        let _ = match self {
            Self::Tcp(s) => s.shutdown(Shutdown::Both),
            #[cfg(unix)]
            Self::Unix(s) => s.shutdown(Shutdown::Both),
        };
    }
}

impl Read for Upstream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Tcp(s) => s.read(buf),
            #[cfg(unix)]
            Self::Unix(s) => s.read(buf),
        }
    }
}

impl Write for Upstream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            Self::Tcp(s) => s.write(buf),
            #[cfg(unix)]
            Self::Unix(s) => s.write(buf),
        }
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// One protocol frame: tag and length-prefixed body.
fn frame(from: &mut impl Read) -> io::Result<(u8, Vec<u8>)> {
    let mut header = [0; 5];
    from.read_exact(&mut header)?;
    let length = u32::from_be_bytes(header[1..].try_into().unwrap()) as usize;
    let mut body = vec![0; length.saturating_sub(4)];
    from.read_exact(&mut body)?;
    Ok((header[0], body))
}

fn send(to: &mut impl Write, tag: u8, body: &[u8]) -> io::Result<()> {
    let mut out = vec![tag];
    out.extend_from_slice(&(body.len() as u32 + 4).to_be_bytes());
    out.extend_from_slice(body);
    to.write_all(&out)
}

impl Relay {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let relay = Self {
            address: listener.local_addr().unwrap(),
            mode: Arc::default(),
            exchanges: Arc::default(),
            refuse: Arc::default(),
            connections: Arc::default(),
        };
        let (mode, exchanges) = (relay.mode.clone(), relay.exchanges.clone());
        let (refuse, connections) = (relay.refuse.clone(), relay.connections.clone());
        std::thread::spawn(move || {
            for caller in listener.incoming() {
                let Ok(caller) = caller else { return };
                connections.fetch_add(1, Ordering::SeqCst);
                if refuse.load(Ordering::SeqCst) {
                    let _ = caller.shutdown(Shutdown::Both);
                    continue;
                }
                let (mode, exchanges) = (mode.clone(), exchanges.clone());
                std::thread::spawn(move || {
                    let _ = Self::serve(caller, &mode, &exchanges);
                });
            }
        });
        relay
    }

    fn serve(mut caller: TcpStream, mode: &AtomicU8, exchanges: &AtomicU64) -> io::Result<()> {
        let mut server = Upstream::connect(&config())?;
        // Startup message: untagged, length-prefixed.
        let mut length = [0; 4];
        caller.read_exact(&mut length)?;
        let mut startup = vec![0; u32::from_be_bytes(length) as usize - 4];
        caller.read_exact(&mut startup)?;
        server.write_all(&length)?;
        server.write_all(&startup)?;
        let awaiting_reply = Arc::new(AtomicBool::new(false));
        let (mut replies, mut back) = (server.try_clone()?, caller.try_clone()?);
        let (cut_server, cut_caller) = (server.try_clone()?, caller.try_clone()?);
        let awaiting = awaiting_reply.clone();
        std::thread::spawn(move || -> io::Result<()> {
            loop {
                let (tag, body) = frame(&mut replies)?;
                if tag == b'C' && body == b"COMMIT\0" && awaiting.swap(false, Ordering::SeqCst) {
                    // Committed on the server; the caller never hears it.
                    cut_server.shutdown();
                    let _ = cut_caller.shutdown(Shutdown::Both);
                    return Ok(());
                }
                send(&mut back, tag, &body)?;
            }
        });
        loop {
            let (tag, body) = frame(&mut caller)?;
            if tag == b'Q' || tag == b'S' {
                exchanges.fetch_add(1, Ordering::SeqCst);
            }
            if tag == b'Q' && body == b"COMMIT\0" {
                match mode.swap(PASS, Ordering::SeqCst) {
                    DROP_REQUEST => {
                        server.shutdown();
                        let _ = caller.shutdown(Shutdown::Both);
                        return Ok(());
                    }
                    DROP_REPLY => awaiting_reply.store(true, Ordering::SeqCst),
                    _ => {}
                }
            }
            send(&mut server, tag, &body)?;
        }
    }

    /// A client of the test database through this relay, over TCP.
    fn client(&self) -> Client {
        self.client_config().connect(NoTls).unwrap()
    }

    fn client_config(&self) -> Config {
        let base = config();
        let mut config = Config::new();
        config
            .host(&self.address.ip().to_string())
            .port(self.address.port())
            .user(base.get_user().unwrap_or("postgres"))
            .dbname(base.get_dbname().unwrap_or("postgres"))
            .ssl_mode(SslMode::Disable)
            .connect_timeout(Duration::from_secs(5))
            .options("-c statement_timeout=30000 -c lock_timeout=25000");
        if let Some(password) = base.get_password() {
            config.password(password);
        }
        config
    }

    /// A store that opens a new session through this relay when one is lost.
    fn reconnecting(&self, schema: &str) -> PostgresStore {
        let config = self.client_config();
        PostgresStore::open_with(Box::new(move || config.connect(NoTls)), schema).unwrap()
    }

    fn arm(&self, mode: u8) {
        self.mode.store(mode, Ordering::SeqCst);
    }

    fn exchanges(&self) -> u64 {
        self.exchanges.load(Ordering::SeqCst)
    }
}

/// A completion whose COMMIT is cut on the wire is `CommitUnknown`, never
/// assumed rolled back; `lookup` on another connection decides it both ways.
#[test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
fn commit_lost_on_the_wire_is_unknown_and_resolved_by_lookup() {
    let schema = fresh_schema("unknown");
    initialize(&schema);
    let clock = Controls::default();
    let mut direct = engine(&schema, &clock);
    let run = direct
        .submit(&plan(vec![task("landed"), task("lost")]), &request("wire"))
        .unwrap();
    let worker = direct.register_worker("worker", "host").unwrap();
    let relay = Relay::start();
    let remote = |relay: &Relay| {
        Engine::open(PostgresStore::open(relay.client(), &schema).unwrap()).unwrap()
    };

    // The COMMIT reaches the server and commits; its reply is lost.
    let mut networked = remote(&relay);
    let landed = id(&run, "landed");
    let admission = networked
        .claim(&worker, &Selector::only(&landed), LEASE)
        .unwrap()
        .unwrap();
    let envelope = succeed(&admission, "landed");
    relay.arm(DROP_REPLY);
    assert!(matches!(
        networked.complete(&envelope),
        Err(Error::CommitUnknown)
    ));
    let receipt = direct
        .lookup("landed")
        .unwrap()
        .expect("the commit took effect");
    assert_eq!(direct.complete(&envelope).unwrap(), receipt);
    assert_eq!(state(&mut direct, &landed), InvocationState::Succeeded);
    assert_eq!(succeeded_events(&mut direct, "landed"), 1);

    // The COMMIT never reaches the server: the transaction rolls back and
    // the same envelope is accepted on retry.
    let mut networked = remote(&relay);
    let lost = id(&run, "lost");
    let admission = networked
        .claim(&worker, &Selector::only(&lost), LEASE)
        .unwrap()
        .unwrap();
    let envelope = succeed(&admission, "lost");
    relay.arm(DROP_REQUEST);
    assert!(matches!(
        networked.complete(&envelope),
        Err(Error::CommitUnknown)
    ));
    assert_eq!(direct.lookup("lost").unwrap(), None);
    assert_eq!(state(&mut direct, &lost), InvocationState::Running);
    let receipt = direct.complete(&envelope).unwrap();
    assert_eq!(direct.lookup("lost").unwrap(), Some(receipt));
}

/// A store opened with a connector survives a lost session: the command
/// that lost it is `CommitUnknown` (or transient), the next one opens a new
/// session, and the same engine decides the unknown commit by lookup. While
/// the database is unreachable every command is transient and nothing is
/// published.
#[test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
fn a_lost_session_reconnects_and_the_same_engine_decides_its_unknown_commit() {
    let schema = fresh_schema("reconnect");
    initialize(&schema);
    let clock = Controls::default();
    let mut direct = engine(&schema, &clock);
    let run = direct
        .submit(
            &plan(vec![task("landed"), task("refused"), task("later")]),
            &request("reconnect"),
        )
        .unwrap();
    let worker = direct.register_worker("worker", "host").unwrap();
    let relay = Relay::start();
    let mut networked = Engine::open(relay.reconnecting(&schema)).unwrap();

    let landed = id(&run, "landed");
    let admission = networked
        .claim(&worker, &Selector::only(&landed), LEASE)
        .unwrap()
        .unwrap();
    let envelope = succeed(&admission, "landed-reconnect");
    relay.arm(DROP_REPLY);
    assert!(matches!(
        networked.complete(&envelope),
        Err(Error::CommitUnknown)
    ));
    assert_eq!(networked.store_mut().reconnects(), 0);
    // The same engine, on a new session, finds the receipt.
    let receipt = networked
        .lookup("landed-reconnect")
        .unwrap()
        .expect("the commit took effect");
    assert_eq!(networked.store_mut().reconnects(), 1);
    assert_eq!(networked.complete(&envelope).unwrap(), receipt);
    assert_eq!(succeeded_events(&mut direct, "landed"), 1);

    // Unreachable: the lost session cannot be replaced. Every command is
    // transient and writes nothing; it succeeds once the database is back.
    let refused = id(&run, "refused");
    let admission = networked
        .claim(&worker, &Selector::only(&refused), LEASE)
        .unwrap()
        .unwrap();
    let envelope = succeed(&admission, "refused-reconnect");
    relay.refuse.store(true, Ordering::SeqCst);
    relay.arm(DROP_REQUEST);
    assert!(matches!(
        networked.complete(&envelope),
        Err(Error::CommitUnknown)
    ));
    // Failed reconnects back off: a busy caller does not poll the server.
    let (refusing, before) = (Instant::now(), relay.connections.load(Ordering::SeqCst));
    while refusing.elapsed() < Duration::from_millis(1_000) {
        assert!(matches!(
            networked.lookup("refused-reconnect"),
            Err(Error::Store(StoreError::Transient(_)))
        ));
        assert!(matches!(
            networked.claim(&worker, &Selector::default(), LEASE),
            Err(Error::Store(StoreError::Transient(_)))
        ));
    }
    let attempts = relay.connections.load(Ordering::SeqCst) - before;
    assert!(
        (2..=6).contains(&attempts),
        "{attempts} connection attempts in one second"
    );
    assert_eq!(direct.lookup("refused-reconnect").unwrap(), None);
    assert_eq!(state(&mut direct, &refused), InvocationState::Running);
    assert_eq!(
        state(&mut direct, &id(&run, "later")),
        InvocationState::Ready
    );
    relay.refuse.store(false, Ordering::SeqCst);
    let back = Instant::now();
    let found = loop {
        match networked.lookup("refused-reconnect") {
            Err(Error::Store(StoreError::Transient(_))) if back.elapsed() < LIMIT => {
                std::thread::sleep(Duration::from_millis(50));
            }
            other => break other.unwrap(),
        }
    };
    assert_eq!(found, None);
    assert_eq!(networked.store_mut().reconnects(), 2);
    networked.complete(&envelope).unwrap();
    assert_eq!(state(&mut direct, &refused), InvocationState::Succeeded);
}

fn measure<T>(
    store: impl Fn(&mut E) -> u64,
    e: &mut E,
    run: impl FnOnce(&mut E) -> T,
) -> (T, u64, Duration) {
    let before = store(e);
    let started = Instant::now();
    let value = run(e);
    (value, store(e) - before, started.elapsed())
}

/// Exchanges and latency per command on a real connection. Asserts the
/// claim budget (no more exchanges than today's 16 per claim) and that the
/// store's own count matches what a relay sees on the wire.
#[test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
fn exchanges_and_latency_per_command_stay_within_the_claim_budget() {
    let schema = fresh_schema("measure");
    initialize(&schema);
    let clock = Controls::default();
    let mut e = engine(&schema, &clock);
    let exchanges = |e: &mut E| e.store_mut().inner.exchanges();
    let page = Limits::default().submit_page;
    let (count, half) = (4 * page, 2 * page);
    let names: Vec<String> = (0..count).map(|n| format!("task-{n:05}")).collect();
    let mut tasks: Vec<TaskSpec> = names.iter().map(|name| task(name)).collect();
    // The second half depends on the first half, pairwise.
    for n in half..count {
        tasks[n].after = vec![EdgeSpec::control(&names[n - half])];
    }
    let (run, submit_exchanges, submit_time) = measure(exchanges, &mut e, |e| {
        e.submit(&plan(tasks), &request("measure")).unwrap()
    });
    let pages = count.div_ceil(page) as u64;
    let worker = e.register_worker("worker", "host").unwrap();

    let cycles = 200u32;
    let mut totals = [(0u64, Duration::ZERO); 3];
    let mut worst = [0u64; 3];
    for n in 0..cycles {
        let (admission, x, t) = measure(exchanges, &mut e, |e| {
            e.claim(&worker, &Selector::default(), LEASE)
                .unwrap()
                .unwrap()
        });
        totals[0].0 += x;
        totals[0].1 += t;
        worst[0] = worst[0].max(x);
        let (_, x, t) = measure(exchanges, &mut e, |e| {
            e.renew(&admission.fence, LEASE).unwrap()
        });
        totals[1].0 += x;
        totals[1].1 += t;
        worst[1] = worst[1].max(x);
        let envelope = succeed(&admission, &format!("measure-{n}"));
        let (_, x, t) = measure(exchanges, &mut e, |e| e.complete(&envelope).unwrap());
        totals[2].0 += x;
        totals[2].1 += t;
        worst[2] = worst[2].max(x);
    }
    let cycles64 = u64::from(cycles);
    println!(
        "v2 PostgreSQL measurement: {count} tasks, {} edges, {cycles} claim/renew/complete cycles",
        count - half
    );
    println!(
        "submit: {pages} pages of {page}: {} exchanges/page, {:?}/page",
        submit_exchanges / pages,
        submit_time / pages as u32
    );
    for (n, name) in ["claim", "renew", "complete (+1 successor)"]
        .iter()
        .enumerate()
    {
        println!(
            "{name}: {:.2} exchanges/op (max {}), {:?}/op",
            totals[n].0 as f64 / cycles64 as f64,
            worst[n],
            totals[n].1 / cycles
        );
    }
    assert!(
        worst[0] <= 16,
        "claim exchanges {} exceed the budget",
        worst[0]
    );

    // The store's count is what goes over the wire.
    let relay = Relay::start();
    let mut networked =
        Engine::open(PostgresStore::open(relay.client(), &schema).unwrap()).unwrap();
    let (before, wire) = (networked.store_mut().exchanges(), relay.exchanges());
    let admission = networked
        .claim(&worker, &Selector::default(), LEASE)
        .unwrap()
        .unwrap();
    networked.renew(&admission.fence, LEASE).unwrap();
    networked
        .complete(&succeed(&admission, "measure-wire"))
        .unwrap();
    let counted = networked.store_mut().exchanges() - before;
    let seen = relay.exchanges() - wire;
    println!("wire check: claim+renew+complete counted {counted}, relay saw {seen}");
    assert_eq!(counted, seen);
    assert_eq!(run.run, "measure");
}

fn writer(name: &str, writes: Vec<WriteScope>, once: bool) -> TaskSpec {
    TaskSpec {
        writes,
        once,
        ..task(name)
    }
}

fn resolution(id: &InvocationId, action: Resolve) -> ResolveRequest {
    ResolveRequest {
        id: id.clone(),
        epoch: 1,
        actor: "operator".into(),
        explanation: "assessed".into(),
        evidence: Some(blob_digest(b"assessment")),
        action,
    }
}

fn waits(engine: &mut E, id: &InvocationId, worker: &str) -> Option<Wait> {
    let explained = engine.explain(id, worker).unwrap().unwrap();
    explained
        .guards
        .into_iter()
        .find_map(|(_, verdict)| match verdict {
            Verdict::Wait(wait) => Some(wait),
            _ => None,
        })
}

fn active_reservations(schema: &str) -> i64 {
    session()
        .query_one(
            &format!("SELECT count(*) FROM \"{schema}\".reservation WHERE state <> 'released'"),
            &[],
        )
        .unwrap()
        .get(0)
}

/// Two invocations that write one asset are claimed together. The first is
/// paused in its commit holding the scope lock; the second never waits on a
/// scope (it would hold its invocation lock meanwhile), admits nothing, and
/// after the commit finds the reservation.
#[test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
fn overlapping_scope_claims_have_one_winner_and_never_wait_on_the_scope() {
    let schema = fresh_schema("scopes");
    initialize(&schema);
    let clock = Controls::default();
    let (mut a, mut b) = (engine(&schema, &clock), engine(&schema, &clock));
    let slice = plan(vec![writer(
        "writer",
        vec![WriteScope::asset("wh:orders", Some("d1"))],
        true,
    )]);
    let whole = plan(vec![
        task("free"),
        writer("writer", vec![WriteScope::asset("wh:orders", None)], false),
    ]);
    let first = a.submit(&slice, &request("first")).unwrap();
    let second = a.submit(&whole, &request("second")).unwrap();
    let (first, second, free) = (
        id(&first, "writer"),
        id(&second, "writer"),
        id(&second, "free"),
    );
    let (wa, wb) = (
        a.register_worker("first", "host").unwrap(),
        b.register_worker("second", "host").unwrap(),
    );

    let (won, lost) = race(
        &mut a,
        |e| e.claim(&wa, &Selector::only(&first), LEASE),
        &mut b,
        |e| e.claim(&wb, &Selector::only(&second), LEASE),
        Meets::Passes,
    );
    let won = won.unwrap().unwrap();
    assert!(lost.unwrap().is_none(), "one asset, one writer");
    assert_eq!(active_reservations(&schema), 1);
    assert!(matches!(
        waits(&mut b, &second, &wb),
        Some(Wait::ScopeReserved { run, held: false, .. }) if run == first.run
    ));

    // Discovery passes the blocked writer and takes unrelated work, also
    // while the scope lock is held by a completion in its commit.
    let (done, other) = race(
        &mut a,
        |e| e.complete(&succeed(&won, "first-1")),
        &mut b,
        |e| e.claim(&wb, &Selector::default(), LEASE),
        Meets::Passes,
    );
    done.unwrap();
    assert_eq!(other.unwrap().unwrap().invocation.id, free);
    // Released, and the once admission of the slice now forbids the whole asset.
    assert_eq!(active_reservations(&schema), 0);
    assert!(
        b.claim(&wb, &Selector::only(&second), LEASE)
            .unwrap()
            .is_none()
    );
    assert!(matches!(
        waits(&mut b, &second, &wb),
        Some(Wait::OnceAdmitted { run, .. }) if run == first.run
    ));
}

/// Guard 9 against a concurrent completion: the writer of
/// `wh:orders` is paused inside the commit that releases its scope and
/// records v1 with a passing check. A consumer gated on `{asset:
/// wh:orders, is: checked, otherwise: skip}` claims meanwhile from one
/// `load_gate` statement: it sees the reservation, so the asset is pending
/// and the consumer is parked, never skipped. After the commit its
/// recheck admits it on v1's own pass.
#[test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
fn a_gate_never_skips_on_a_completion_paused_in_its_commit() {
    let schema = fresh_schema("gates");
    initialize(&schema);
    let clock = Controls::default();
    let (mut a, mut b) = (engine(&schema, &clock), engine(&schema, &clock));
    let mut writes = writer("load", vec![WriteScope::asset("wh:orders", None)], false);
    writes.outputs = vec![SlotContract {
        slot: "asset.0".into(),
        codec_contract: blob_digest(b"codec"),
        required: true,
        keyed: false,
    }];
    let mut producer = plan(vec![writes]);
    producer.assets.insert(
        "load".into(),
        flow_engine::TaskAssets {
            outputs: [("wh:orders".to_owned(), "asset.0".to_owned())].into(),
            partitions: None,
            checks: [(
                "positive".to_owned(),
                flow_engine::CheckSpec {
                    asset: "wh:orders".into(),
                    severity: flow_store_api::CheckSeverity::Error,
                },
            )]
            .into(),
            expands: None,
        },
    );
    let mut consumer = plan(vec![task("report")]);
    consumer.requires.insert(
        "report".into(),
        serde_json::json!({"asset": "wh:orders", "is": "checked", "otherwise": "skip"}),
    );
    let produced = a.submit(&producer, &request("v1")).unwrap();
    let reads = a.submit(&consumer, &request("reads")).unwrap();
    let report = id(&reads, "report");
    let (wa, wb) = (
        a.register_worker("first", "host").unwrap(),
        b.register_worker("second", "host").unwrap(),
    );
    let loading = admit(&mut a, &wa, &id(&produced, "load"));
    let mut envelope = succeed(&loading, "v1");
    envelope.outputs = vec![Output::inline("asset.0", &blob_digest(b"codec"), *b"[1]")];
    envelope.checks = vec![flow_engine::ReportedCheck {
        name: "positive".into(),
        verdict: flow_store_api::CheckVerdict::Pass,
        partition: None,
    }];
    let (done, claimed) = race(
        &mut a,
        |e| e.complete(&envelope),
        &mut b,
        |e| e.claim(&wb, &Selector::only(&report), LEASE),
        Meets::Passes,
    );
    done.unwrap();
    assert!(
        claimed.unwrap().is_none(),
        "pending evidence admits nothing"
    );
    assert_eq!(state(&mut b, &report), InvocationState::Ready);
    clock.advance(i64::from(Limits::default().gate_recheck_ms) + 1);
    let admitted = admit(&mut b, &wb, &report);
    assert_eq!(admitted.fence.epoch, 1);
    let mut tx = flow_store_api::Store::begin(b.store_mut(), flow_store_api::Intent::Read).unwrap();
    let kept =
        flow_store_api::Tx::load_order_decisions(&mut tx, &reads.run, Some("report")).unwrap();
    assert_eq!(kept.len(), 1);
    assert_eq!(
        kept[0].kind,
        flow_store_api::orders::OrderDecisionKind::Admitted
    );
    let tree: serde_json::Value = serde_json::from_str(&kept[0].gates).unwrap();
    assert_eq!(tree["version"][1], "v1");
}

fn daily(run: &str, day: u32) -> RunRequest {
    let at = |day: u32| format!("2026-01-{day:02}T00:00:00Z");
    let context = serde_json::json!({"kind": "schedule", "key": format!("202601{day:02}T000000Z"),
        "scheduled_at": at(day), "interval": {"start": at(day - 1), "end": at(day)}});
    RunRequest::with_context(
        Some(run.into()),
        flow_engine::context_document(&context).unwrap(),
    )
}

fn ordered(name: &str, otherwise: &str) -> PlanSpec {
    let mut ordered = plan(vec![task(name)]);
    ordered.order.insert(
        name.into(),
        serde_json::json!({"by": "interval", "after": "previous", "requires": "succeeded",
            "otherwise": otherwise, "unit": "strict", "stream": "daily",
            "start": "20260102T000000Z"}),
    );
    ordered
}

/// Day 2's success is paused inside its commit, which writes day 2's unit
/// facts and wakes later positions. Day 3 claims meanwhile: it reads day 2
/// still running, so it is parked (`otherwise: skip` never settles on a
/// live predecessor), and the wake, already spent, finds nothing. The park
/// recheck admits it on day 2's facts.
#[test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
fn an_ordered_day_parked_during_its_predecessors_commit_is_admitted_at_the_recheck() {
    let schema = fresh_schema("ordered");
    initialize(&schema);
    let clock = Controls::default();
    let (mut a, mut b) = (engine(&schema, &clock), engine(&schema, &clock));
    let plan = ordered("load", "skip");
    let day2 = a.submit(&plan, &daily("day2", 2)).unwrap();
    let day3 = b.submit(&plan, &daily("day3", 3)).unwrap();
    let (wa, wb) = (
        a.register_worker("first", "host").unwrap(),
        b.register_worker("second", "host").unwrap(),
    );
    let envelope = succeed(&admit(&mut a, &wa, &id(&day2, "load")), "day2");
    let later = id(&day3, "load");
    let (done, claimed) = race(
        &mut a,
        |e| e.complete(&envelope),
        &mut b,
        |e| e.claim(&wb, &Selector::only(&later), LEASE),
        Meets::Passes,
    );
    done.unwrap();
    assert!(
        claimed.unwrap().is_none(),
        "a live predecessor admits nothing"
    );
    assert_eq!(state(&mut b, &later), InvocationState::Ready);
    clock.advance(i64::from(Limits::default().gate_recheck_ms) + 1);
    let admitted = admit(&mut b, &wb, &later);
    assert_eq!(admitted.fence.epoch, 1);
}

/// A group of `b001` and `b002` succeeds, paused inside its commit, which
/// writes both members' facts. A strict successor at `b002` (inside the
/// group's span, `otherwise: skip`) claims meanwhile: it reads the group
/// still running, so an unexecuted member satisfies nothing and nothing is
/// skipped. The park recheck admits it on the group's one commit, which
/// owns both members.
#[test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
fn a_groups_success_paused_in_its_commit_admits_no_member_successor_early() {
    let schema = fresh_schema("grouped");
    initialize(&schema);
    let clock = Controls::default();
    let (mut a, mut b) = (engine(&schema, &clock), engine(&schema, &clock));
    let batches = |unit: &str| {
        let mut ordered = plan(vec![task("load")]);
        ordered.order.insert(
            "load".into(),
            serde_json::json!({"by": "explicit", "after": "recorded", "requires": "succeeded",
                "otherwise": "skip", "unit": unit, "stream": "batches", "start": "b001"}),
        );
        ordered
    };
    let keyed = |run: &str, keys: &[&str]| {
        RunRequest::with_context(
            Some(run.into()),
            flow_engine::context_document(&serde_json::json!({"kind": "manual", "keys": keys}))
                .unwrap(),
        )
    };
    let group = a
        .submit(&batches("group"), &keyed("group", &["b001", "b002"]))
        .unwrap();
    let inside = b
        .submit(&batches("strict"), &keyed("inside", &["b002"]))
        .unwrap();
    let (wa, wb) = (
        a.register_worker("first", "host").unwrap(),
        b.register_worker("second", "host").unwrap(),
    );
    let envelope = succeed(&admit(&mut a, &wa, &id(&group, "load")), "group-1");
    let later = id(&inside, "load");
    let (done, claimed) = race(
        &mut a,
        |e| e.complete(&envelope),
        &mut b,
        |e| e.claim(&wb, &Selector::only(&later), LEASE),
        Meets::Passes,
    );
    done.unwrap();
    assert!(
        claimed.unwrap().is_none(),
        "an unexecuted member admits nothing"
    );
    assert_eq!(state(&mut b, &later), InvocationState::Ready);
    let mut store = open(&schema);
    let mut tx = flow_store_api::Store::begin(&mut store, flow_store_api::Intent::Read).unwrap();
    let units = flow_store_api::Tx::load_order_units(&mut tx, "batches", None, 10).unwrap();
    assert_eq!(
        units
            .iter()
            .map(|unit| (unit.position.as_str(), unit.commit.as_deref(), unit.grouped))
            .collect::<Vec<_>>(),
        [
            ("b001", Some("group-1"), true),
            ("b002", Some("group-1"), true)
        ]
    );
    drop(tx);
    clock.advance(i64::from(Limits::default().gate_recheck_ms) + 1);
    let admitted = admit(&mut b, &wb, &later);
    assert_eq!(admitted.fence.epoch, 1);
}

/// Two runs of one day succeed at once. The second completion waits on
/// the first's lock of the shared unit row, then reads its facts and
/// replaces them only as the newer acceptance: the unit is written twice,
/// never lost, and owned by the later `(accepted_at_ms, commit)`.
#[test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
fn two_successes_of_one_unit_serialize_on_its_row_and_the_newer_owns_it() {
    let schema = fresh_schema("units");
    initialize(&schema);
    let clock = Controls::default();
    let (mut a, mut b) = (engine(&schema, &clock), engine(&schema, &clock));
    let plan = ordered("load", "wait");
    let first = a.submit(&plan, &daily("first", 2)).unwrap();
    let second = a.submit(&plan, &daily("second", 2)).unwrap();
    let (wa, wb) = (
        a.register_worker("first", "host").unwrap(),
        b.register_worker("second", "host").unwrap(),
    );
    let one = succeed(&admit(&mut a, &wa, &id(&first, "load")), "c-a");
    let two = succeed(&admit(&mut b, &wb, &id(&second, "load")), "c-b");
    let (l, r) = race(
        &mut a,
        |e| e.complete(&one),
        &mut b,
        |e| e.complete(&two),
        Meets::Waits,
    );
    l.unwrap();
    r.unwrap();
    let mut store = open(&schema);
    let mut tx = flow_store_api::Store::begin(&mut store, flow_store_api::Intent::Read).unwrap();
    let units = flow_store_api::Tx::load_order_units(&mut tx, "daily", None, 10).unwrap();
    assert_eq!(units.len(), 1);
    assert_eq!(
        (units[0].revision, units[0].commit.as_deref()),
        (3, Some("c-b"))
    );
}

/// A resolution in its commit holds the scope lock: a rival claim admits
/// nothing early, and of two contradictory resolutions the second waits and
/// then finds the hold already decided.
#[test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
fn resolutions_serialize_with_claims_and_with_each_other() {
    let schema = fresh_schema("resolve");
    initialize(&schema);
    let clock = Controls::default();
    let (mut a, mut b) = (engine(&schema, &clock), engine(&schema, &clock));
    let spec = plan(vec![
        writer("load", vec![WriteScope::resource("warehouse")], false),
        writer(
            "once",
            vec![WriteScope::asset("wh:orders", Some("d1"))],
            true,
        ),
    ]);
    let held = a.submit(&spec, &request("held")).unwrap();
    let rival = a.submit(&spec, &request("rival")).unwrap();
    let (wa, wb) = (
        a.register_worker("first", "host").unwrap(),
        b.register_worker("second", "host").unwrap(),
    );
    let (load, once) = (id(&held, "load"), id(&held, "once"));
    admit(&mut a, &wa, &load);
    admit(&mut a, &wa, &once);
    clock.advance(i64::from(LEASE) + 50_000);
    assert_eq!(a.recover_expired(&load).unwrap(), Recovery::Held);
    assert_eq!(a.recover_expired(&once).unwrap(), Recovery::Held);

    // Release against a rival claim of the same resource.
    let rival_load = id(&rival, "load");
    let (released, early) = race(
        &mut a,
        |e| e.resolve(&resolution(&load, Resolve::ReleaseExclusion)),
        &mut b,
        |e| e.claim(&wb, &Selector::only(&rival_load), LEASE),
        Meets::Passes,
    );
    assert!(!released.unwrap().replayed);
    assert!(
        early.unwrap().is_none(),
        "not admitted before the release commits"
    );
    let admitted = admit(&mut b, &wb, &rival_load);
    assert_eq!(active_reservations(&schema), 2);
    b.complete(&succeed(&admitted, "rival-load")).unwrap();

    // Authorise a repeat against an abandonment of the same hold.
    let repeat = Resolve::AuthoriseRepeat {
        risk: REPEAT_RISK.into(),
    };
    let (authorised, abandoned) = race(
        &mut a,
        |e| e.resolve(&resolution(&once, repeat)),
        &mut b,
        |e| e.resolve(&resolution(&once, Resolve::Abandon)),
        Meets::Waits,
    );
    assert!(!authorised.unwrap().replayed);
    assert!(matches!(abandoned, Err(Error::Rejected(Rejection::Stale))));
    assert_eq!(state(&mut b, &once), InvocationState::Ready);
    // Either handle replays the one record; a replay writes nothing.
    let again = || Resolve::AuthoriseRepeat {
        risk: REPEAT_RISK.into(),
    };
    assert!(a.resolve(&resolution(&once, again())).unwrap().replayed);
    assert!(b.resolve(&resolution(&once, again())).unwrap().replayed);
    let repeated = admit(&mut b, &wb, &once);
    assert_eq!(repeated.fence.epoch, 3);
    assert!(
        a.claim(&wa, &Selector::only(&id(&rival, "once")), LEASE)
            .unwrap()
            .is_none()
    );
}

/// P36: a claim reads the accepted placement rows under the deployment
/// lock it holds shared; policy publication and domain assignment take it
/// exclusively. Each claim is therefore wholly before or wholly after each
/// placement write, never between.
#[test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
fn claims_and_placement_writes_have_one_transactional_order() {
    use flow_engine::Refusal;
    use flow_engine::eligibility::{Ineligibility, PolicySpec};
    let schema = fresh_schema("placement");
    initialize(&schema);
    let clock = Controls::default();
    let (mut a, mut b) = (engine(&schema, &clock), engine(&schema, &clock));
    let policy = |document: &str| PolicySpec::parse(document.as_bytes()).unwrap();
    let run = a
        .submit(
            &plan(vec![task("one"), task("two"), task("three")]),
            &request("ordered"),
        )
        .unwrap();
    let worker = a.register_worker("node", "host").unwrap();
    let fenced =
        policy(r#"{"task_routes":{"one":{"pools":["elsewhere"]},"two":{"pools":["elsewhere"]}}}"#);

    // A claim that reached its commit first is admitted under the policy it
    // read; the publication waits for it.
    let (claimed, published) = race(
        &mut a,
        |e| e.claim(&worker, &Selector::only(&id(&run, "one")), LEASE),
        &mut b,
        |e| e.publish_policy(&fenced, None),
        Meets::Waits,
    );
    let admitted = claimed.unwrap().expect("admitted before the policy");
    assert_eq!(published.unwrap().generation, 1);
    let record: serde_json::Value =
        serde_json::from_str(&recorded_placement(&mut a, &id(&run, "one"))).unwrap();
    assert_eq!(record["policy"], serde_json::Value::Null);
    a.complete(&succeed(&admitted, "one")).unwrap();

    // A publication that reached its commit first is what the claim reads.
    let open = policy("{}");
    let (published, claimed) = race(
        &mut a,
        |e| e.publish_policy(&open, Some(1)),
        &mut b,
        |e| e.claim(&worker, &Selector::only(&id(&run, "two")), LEASE),
        Meets::Waits,
    );
    assert_eq!(published.unwrap().generation, 2);
    claimed.unwrap().expect("admitted under the new policy");
    let record: serde_json::Value =
        serde_json::from_str(&recorded_placement(&mut b, &id(&run, "two"))).unwrap();
    assert_eq!(record["policy"]["generation"], 2);

    // Restoring the fence while a claim waits: the claim is refused.
    let (published, claimed) = race(
        &mut a,
        |e| {
            e.publish_policy(
                &policy(r#"{"task_routes":{"three":{"pools":["elsewhere"]}}}"#),
                Some(2),
            )
        },
        &mut b,
        |e| e.claim(&worker, &Selector::only(&id(&run, "three")), LEASE),
        Meets::Waits,
    );
    assert_eq!(published.unwrap().generation, 3);
    assert!(matches!(
        claimed,
        Err(Error::Refused(Refusal::Ineligible(reasons)))
            if reasons == [Ineligibility::PoolNotRouted]
    ));
    assert_eq!(state(&mut b, &id(&run, "three")), InvocationState::Ready);
}

/// One flow `etl` of `tasks` and one limit `db` of `slots` over `members`.
fn limited(tasks: &[&str], slots: i64, members: &[&str]) -> flow_engine::project::Desired {
    use flow_engine::eligibility::PolicySpec;
    use flow_engine::project::{Desired, DesiredFlow, DesiredResource, OnMissing, Value};
    let value = |path: &str, value: serde_json::Value| Value {
        path: path.into(),
        value,
        origin: "explicit".into(),
        source: "rflow_project.yml:9".into(),
    };
    Desired {
        project: "sales".into(),
        target: "prod".into(),
        namespace: "deployment".into(),
        flows: vec![DesiredFlow {
            name: "etl".into(),
            plan: plan(tasks.iter().map(|name| task(name)).collect()),
            values: vec![value("file", "flows/etl.py".into())],
        }],
        policy: PolicySpec::parse(b"{}").unwrap(),
        policy_values: Vec::new(),
        resources: vec![DesiredResource {
            kind: flow_store_api::ResourceKind::Limit,
            name: "db".into(),
            values: vec![
                value("slots", slots.into()),
                value("tasks", serde_json::json!(members)),
            ],
        }],
        warnings: Vec::new(),
        on_missing: OnMissing::Warn,
        take_ownership: false,
        automations: Vec::new(),
        automation_on_missing: OnMissing::Retire,
        partitions: Default::default(),
    }
}

/// `(reserved, waiting)` of the limit `db`.
fn slots_of(engine: &mut E) -> (i64, i64) {
    let usage = engine.named_limit("db").unwrap().unwrap().view.usage;
    (usage.reserved, usage.waiting)
}

/// Guard 7 on a named limit between connections (lock 11, the limit row).
/// Two claims of the last slot: the first is paused in its commit holding
/// the row; the second never waits on it (it holds its invocation lock),
/// admits nothing and, after the commit, is parked behind the one holder.
/// A parking claim paused in its commit makes the completion that frees
/// the slot wait for the row, so the wake it runs afterwards finds the
/// waiter: no wakeup is lost. A definition change and a claim order
/// wholly, each way.
#[test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
fn the_last_slot_of_a_limit_has_one_winner_and_a_release_never_loses_a_waiter() {
    let schema = fresh_schema("limits");
    initialize(&schema);
    let clock = Controls::default();
    // A recheck far beyond the test: a waiter is admitted because it was woken.
    let limits = Limits {
        limit_recheck_ms: 6_000_000,
        ..Limits::default()
    };
    let open_engine = || {
        Engine::open_with(
            Controlled::new(open(&schema), clock.clone()),
            limits.clone(),
        )
        .unwrap()
    };
    let (mut a, mut b) = (open_engine(), open_engine());
    let members = ["etl.a", "etl.b", "etl.c", "etl.d"];
    let tasks = ["a", "b", "c", "d", "e"];
    let apply = |e: &mut E, desired: &flow_engine::project::Desired| {
        let planned = e.plan_project(desired).unwrap();
        e.apply_project(&planned.document, None, None)
    };
    apply(&mut a, &limited(&tasks, 1, &members)).unwrap();
    let run = a.submit_flow("etl", &request("r1")).unwrap();
    let (wa, wb) = (
        a.register_worker("first", "host").unwrap(),
        b.register_worker("second", "host").unwrap(),
    );
    let of = |name: &str| id(&run, name);

    // The last slot: one winner; the other never waits on the limit row.
    let (won, lost) = race(
        &mut a,
        |e| e.claim(&wa, &Selector::only(&of("a")), LEASE),
        &mut b,
        |e| e.claim(&wb, &Selector::only(&of("b")), LEASE),
        Meets::Passes,
    );
    let won = won.unwrap().expect("the first claim takes the slot");
    assert!(lost.unwrap().is_none(), "one slot, one holder");
    assert_eq!(slots_of(&mut a), (1, 0));
    // Looking again, the loser is parked behind the holder.
    assert!(
        b.claim(&wb, &Selector::only(&of("b")), LEASE)
            .unwrap()
            .is_none()
    );
    assert_eq!(slots_of(&mut a), (1, 1));
    // (A parked task also waits for its recheck time: look at guard 7.)
    let explained = b.explain(&of("b"), &wb).unwrap().unwrap();
    assert!(explained.guards.iter().any(|(_, verdict)| matches!(
        verdict,
        Verdict::Wait(Wait::Limit { limit, holders, .. })
            if limit == "db" && holders.len() == 1 && holders[0].task == "a"
    )));

    // A claim parking `c` is paused in its commit holding the limit row:
    // the completion that frees the slot waits for it, then wakes both
    // waiters' turn in park order.
    let (parked, done) = race(
        &mut b,
        |e| e.claim(&wb, &Selector::only(&of("c")), LEASE),
        &mut a,
        |e| e.complete(&succeed(&won, "a-1")),
        Meets::Waits,
    );
    assert!(parked.unwrap().is_none());
    done.unwrap();
    assert_eq!(slots_of(&mut a), (0, 2));
    // The oldest waiter was woken: it is due now, not at its recheck.
    let second = admit(&mut b, &wb, &of("b"));
    assert_eq!(slots_of(&mut a), (1, 1));

    // A completion paused in its commit holds the row: a member claimed
    // meanwhile admits nothing and does not wait; the freed slot then goes
    // to the waiter the completion woke.
    let (done, early) = race(
        &mut a,
        |e| e.complete(&succeed(&second, "b-1")),
        &mut b,
        |e| e.claim(&wb, &Selector::only(&of("d")), LEASE),
        Meets::Passes,
    );
    done.unwrap();
    assert!(early.unwrap().is_none());
    let third = admit(&mut b, &wb, &of("c"));
    assert_eq!(slots_of(&mut a).0, 1);

    // A definition change orders with claims. A claim in its commit first:
    // the apply waits, and `e` was admitted outside the limit it read.
    let wider = ["etl.a", "etl.b", "etl.c", "etl.d", "etl.e"];
    let (claimed, applied) = race(
        &mut a,
        |e| e.claim(&wa, &Selector::only(&of("e")), LEASE),
        &mut b,
        |e| {
            let planned = e.plan_project(&limited(&tasks, 2, &wider)).unwrap();
            e.apply_project(&planned.document, None, None)
        },
        Meets::Waits,
    );
    let outside = claimed.unwrap().expect("not yet a member");
    applied.unwrap();
    assert_eq!(slots_of(&mut a).0, 1);
    // An apply in its commit first: the claim waits and reads the two slots.
    a.complete(&succeed(&outside, "e-1")).unwrap();
    let (applied, claimed) = race(
        &mut a,
        |e| {
            let planned = e.plan_project(&limited(&tasks, 3, &wider)).unwrap();
            e.apply_project(&planned.document, None, None)
        },
        &mut b,
        |e| e.claim(&wb, &Selector::only(&of("d")), LEASE),
        Meets::Waits,
    );
    applied.unwrap();
    claimed
        .unwrap()
        .expect("a second slot under the new definition");
    assert_eq!(slots_of(&mut a).0, 2);
    a.complete(&succeed(&third, "c-1")).unwrap();
    assert_eq!(slots_of(&mut a).0, 1);
}

/// A parked limit waiter is not due until a wake makes it so, and the
/// wake skips waiters another transaction holds. Discovery therefore never
/// locks a candidate that is not due: a claim scan open on the other
/// connection while the holder completes leaves the waiter to the wake,
/// which makes it due at once rather than at its recheck.
#[test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
fn discovery_never_holds_a_parked_waiter_from_the_wake() {
    use flow_store_api::{ClaimSelector, Intent, Store, Tx};
    let schema = fresh_schema("waiter");
    initialize(&schema);
    let clock = Controls::default();
    // A recheck far beyond the test: the waiter is admitted because it was woken.
    let limits = Limits {
        limit_recheck_ms: 6_000_000,
        ..Limits::default()
    };
    let open_engine = || {
        Engine::open_with(
            Controlled::new(open(&schema), clock.clone()),
            limits.clone(),
        )
        .unwrap()
    };
    let (mut a, mut b) = (open_engine(), open_engine());
    let planned = a
        .plan_project(&limited(&["a", "b"], 1, &["etl.a", "etl.b"]))
        .unwrap();
    a.apply_project(&planned.document, None, None).unwrap();
    let run = a.submit_flow("etl", &request("r1")).unwrap();
    let (wa, wb) = (
        a.register_worker("first", "host").unwrap(),
        b.register_worker("second", "host").unwrap(),
    );
    let of = |name: &str| id(&run, name);
    let holder = admit(&mut a, &wa, &of("a"));
    assert!(
        b.claim(&wb, &Selector::default(), LEASE).unwrap().is_none(),
        "one slot, one holder"
    );
    assert_eq!(slots_of(&mut a), (1, 1), "the other member is parked");

    // A claim scan is open on the second connection, its transaction
    // still running, while the holder completes: the release wakes the
    // waiter, which the scan did not lock (it is not due).
    let store = b.store_mut();
    let mut scan = store.begin(Intent::Write).unwrap();
    let found = scan
        .load_claim_context(&ClaimSelector {
            worker_incarnation: wb.clone(),
            queues: Vec::new(),
            only: None,
            after: None,
            due_by_ms: None,
        })
        .unwrap();
    a.complete(&succeed(&holder, "a-1")).unwrap();
    drop(scan);
    assert_eq!(slots_of(&mut a), (0, 1));
    let woken = b
        .claim(&wb, &Selector::default(), LEASE)
        .unwrap()
        .expect("the woken waiter is due now, not at its recheck");
    assert_eq!(woken.fence.invocation, of("b"));
    assert!(
        found.is_none(),
        "a waiter that is not due is not a candidate"
    );
}

fn recorded_placement(engine: &mut E, id: &InvocationId) -> String {
    engine
        .run_page(&id.run, None, 100)
        .unwrap()
        .tasks
        .into_iter()
        .find(|(row, _)| row.id.task == id.task)
        .and_then(|(_, attempt)| attempt)
        .expect("attempt")
        .placement
}
