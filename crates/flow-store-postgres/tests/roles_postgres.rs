//! The deployment's group roles on a real PostgreSQL server: the engine
//! conformance suite as a non-owner member of `<prefix>_runtime` (the owner
//! creates, restores and grants), what neither role may do, the named
//! refusal of a read-only member, and `roles::apply` with and without
//! `CREATEROLE`.
//!
//! `RUSTFLOW_TEST_POSTGRES` names a fresh disposable database as a superuser
//! on a socket with trust authentication: each test creates its own login
//! roles there and connects as them without a password.

use flow_engine::conformance::{Backend, Harness, run_every_case};
use flow_engine::{
    Engine, Envelope, Error, Output, PlanSpec, RunRequest, Selector, SlotContract, Status, TaskSpec,
};
use flow_model::identity::blob_digest;
use flow_model::native_task::{InvocationId, LossPolicy};
use flow_store_api::{StoreError, TriggerRule};
use flow_store_postgres::v2::PostgresStore;
use flow_store_postgres::v2::roles::{self, Names};
use postgres::error::SqlState;
use postgres::{Client, Config, NoTls};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

const LEASE: u32 = 60_000;

fn config(user: Option<&str>) -> Config {
    let mut config: Config = std::env::var("RUSTFLOW_TEST_POSTGRES")
        .expect("fresh disposable PostgreSQL database required")
        .parse()
        .unwrap();
    config.connect_timeout(Duration::from_secs(5));
    config.options("-c statement_timeout=30000 -c lock_timeout=25000");
    if let Some(user) = user {
        config.user(user);
    }
    config
}

fn admin() -> Client {
    config(None).connect(NoTls).unwrap()
}

fn login(user: &str) -> Client {
    config(Some(user)).connect(NoTls).unwrap()
}

static NEXT: AtomicU64 = AtomicU64::new(0);

fn unique(label: &str) -> String {
    format!(
        "{label}_{}_{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::SeqCst)
    )
}

/// A login that may create schemas in the database, and roles when asked.
fn owner(create_role: bool) -> String {
    // Concurrent grants on one database row collide; take them in turn.
    static DATABASE_ACL: std::sync::Mutex<()> = std::sync::Mutex::new(());
    let _turn = DATABASE_ACL.lock().unwrap();
    let name = unique("owner");
    let mut admin = admin();
    let database: String = admin
        .query_one("SELECT current_database()::text", &[])
        .unwrap()
        .get(0);
    admin
        .batch_execute(&format!(
            "CREATE ROLE \"{name}\" LOGIN{};
             GRANT CREATE ON DATABASE \"{database}\" TO \"{name}\";",
            if create_role { " CREATEROLE" } else { "" }
        ))
        .unwrap();
    name
}

/// A login that is a member of `group` and nothing else.
fn member(group: &str) -> String {
    let name = unique("login");
    admin()
        .batch_execute(&format!(
            "CREATE ROLE \"{name}\" LOGIN; GRANT \"{group}\" TO \"{name}\";"
        ))
        .unwrap();
    name
}

fn initialize(owner: &str, schema: &str, names: &Names) {
    drop(PostgresStore::initialize(login(owner), schema, "deployment").unwrap());
    let applied = roles::apply(&mut login(owner), schema, names).unwrap();
    assert!(applied.finished(), "{applied:?}");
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

fn request(run: &str) -> RunRequest {
    RunRequest {
        run: Some(run.into()),
        parameters: blob_digest(b"parameters"),
        deadline_at_ms: None,
        max_running: None,
        context: None,
    }
}

/// The conformance store: every engine command runs as `runtime`, a login
/// that is only a member of the runtime group role. The schema owner creates
/// each schema, restores copies and grants; the faults that drop a guard are
/// the owner's too, as only an owner can drop one.
struct AsRuntime {
    owner: String,
    runtime: String,
    names: Names,
    schema: String,
}

/// Once a case is done with its schema the owner drops it, unless the case
/// failed: a whole-suite run keeps one case's tables at a time, as each
/// relation left behind stays in the server's catalog and cumulative
/// statistics (dynamic shared memory, which a container's default 64 MiB
/// /dev/shm bounds).
impl Drop for AsRuntime {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            login(&self.owner)
                .batch_execute(&format!("DROP SCHEMA \"{}\" CASCADE", self.schema))
                .unwrap();
        }
    }
}

impl Backend for AsRuntime {
    type Store = PostgresStore;

    fn connect(&mut self) -> PostgresStore {
        PostgresStore::open(login(&self.runtime), &self.schema).unwrap()
    }

    fn restore_copy(&mut self) -> Self {
        let schema = unique("restored");
        PostgresStore::open(login(&self.owner), &self.schema)
            .unwrap()
            .restore_copy(&schema)
            .unwrap();
        // A restore is an owner command: it grants the copy again.
        assert!(
            roles::apply(&mut login(&self.owner), &schema, &self.names)
                .unwrap()
                .finished()
        );
        Self {
            owner: self.owner.clone(),
            runtime: self.runtime.clone(),
            names: self.names.clone(),
            schema,
        }
    }

    fn lose_outputs(&mut self, commit: &str) {
        login(&self.owner)
            .batch_execute(&format!(
                "DROP TRIGGER IF EXISTS output_no_delete ON \"{schema}\".output;
                 DELETE FROM \"{schema}\".output WHERE commit_id = '{commit}'",
                schema = self.schema
            ))
            .unwrap();
    }

    fn lose_checkpoints(&mut self, run: &str, task: &str) {
        login(&self.owner)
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
fn every_conformance_case_passes_as_a_runtime_member() {
    let owner = owner(true);
    let names = Names::new(&unique("conf")).unwrap();
    // One prefix for every case schema, as a restored copy keeps its source's.
    let mut probe = admin();
    probe
        .batch_execute(&format!(
            "CREATE ROLE \"{}\" NOLOGIN; CREATE ROLE \"{}\" NOLOGIN;",
            names.read, names.runtime
        ))
        .unwrap();
    let runtime = member(&names.runtime);
    let passed = run_every_case(|_| {
        let schema = unique("conformance");
        initialize(&owner, &schema, &names);
        let mut credential = login(&runtime);
        let seen = roles::credential(&mut credential, &schema).unwrap();
        assert!(!seen.acts_as_owner && !seen.superuser, "{seen:?}");
        Harness::new(AsRuntime {
            owner: owner.clone(),
            runtime: runtime.clone(),
            names: names.clone(),
            schema,
        })
    });
    eprintln!("conformance as a runtime member: all {passed} registered cases pass");
}

fn denied(error: &postgres::Error) -> bool {
    error.code() == Some(&SqlState::INSUFFICIENT_PRIVILEGE)
}

#[test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
fn neither_role_can_remove_a_guard_and_the_guard_binds_runtime() {
    let owner = owner(true);
    let schema = unique("guards");
    let names = Names::new(&schema).unwrap();
    initialize(&owner, &schema, &names);
    let runtime = member(&names.runtime);
    let reader = member(&names.read);
    // One attempt row, written through the engine as runtime.
    let mut engine = Engine::open(PostgresStore::open(login(&runtime), &schema).unwrap()).unwrap();
    let run = engine
        .submit(&PlanSpec::new(vec![task("a")]), &request("guarded"))
        .unwrap();
    let worker = engine.register_worker("node", "host").unwrap();
    let id = InvocationId {
        run: run.run.clone(),
        revision: run.revision.clone(),
        task: "a".into(),
    };
    let admitted = engine
        .claim(&worker, &Selector::only(&id), LEASE)
        .unwrap()
        .unwrap();
    engine
        .complete(&Envelope {
            fence: admitted.fence.clone(),
            commit: "commit-a".into(),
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
        })
        .unwrap();
    drop(engine);
    for user in [&runtime, &reader] {
        let mut session = login(user);
        for statement in [
            format!("TRUNCATE \"{schema}\".attempt"),
            format!("TRUNCATE \"{schema}\".once_admission, \"{schema}\".deployment_incarnation"),
            format!("ALTER TABLE \"{schema}\".attempt DISABLE TRIGGER ALL"),
            format!("DROP TRIGGER attempt_no_delete ON \"{schema}\".attempt"),
            format!("CREATE TABLE \"{schema}\".extra (x int)"),
            format!("DROP TABLE \"{schema}\".attempt"),
            format!("DROP SCHEMA \"{schema}\" CASCADE"),
        ] {
            let refused = session.batch_execute(&statement).unwrap_err();
            assert!(denied(&refused), "{user}: {statement}: {refused:?}");
        }
    }
    // A runtime member may delete, but the schema's trigger refuses an
    // attempt of a run that is not expiring.
    let refused = login(&runtime)
        .batch_execute(&format!("DELETE FROM \"{schema}\".attempt"))
        .unwrap_err();
    assert_eq!(
        refused.code(),
        Some(&SqlState::RAISE_EXCEPTION),
        "{refused:?}"
    );
    assert!(format!("{refused:?}").contains("rejected"), "{refused:?}");
    let refused = login(&reader)
        .batch_execute(&format!("DELETE FROM \"{schema}\".attempt"))
        .unwrap_err();
    assert!(denied(&refused), "{refused:?}");
    // The owner's grants are untouched and the rows are still there.
    let rows: i64 = login(&owner)
        .query_one(&format!("SELECT count(*) FROM \"{schema}\".attempt"), &[])
        .unwrap()
        .get(0);
    assert_eq!(rows, 1);
}

#[test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
fn a_read_member_reads_and_every_write_is_a_named_denial() {
    let owner = owner(true);
    let schema = unique("reader");
    let names = Names::new(&schema).unwrap();
    initialize(&owner, &schema, &names);
    let runtime = member(&names.runtime);
    let mut writer = Engine::open(PostgresStore::open(login(&runtime), &schema).unwrap()).unwrap();
    writer
        .submit(&PlanSpec::new(vec![task("a")]), &request("first"))
        .unwrap();
    drop(writer);
    let reader = member(&names.read);
    let mut engine = Engine::open(PostgresStore::open(login(&reader), &schema).unwrap()).unwrap();
    assert_eq!(engine.runs(None, 10).unwrap().len(), 1);
    engine.maintenance().unwrap();
    engine.project_status().unwrap();
    let refused = engine
        .submit(&PlanSpec::new(vec![task("b")]), &request("second"))
        .unwrap_err();
    let Error::Store(StoreError::Denied(message)) = &refused else {
        panic!("submit: {refused:?}");
    };
    assert!(
        message.starts_with("permission denied for table "),
        "{message}"
    );
    let refused = engine.register_worker("node", "host").unwrap_err();
    assert!(
        matches!(&refused, Error::Store(StoreError::Denied(message)) if message.contains("permission denied for table")),
        "{refused:?}"
    );
    assert_eq!(engine.runs(None, 10).unwrap().len(), 1);
    // A login that is no member cannot even open the deployment, by name.
    let stranger = unique("stranger");
    admin()
        .batch_execute(&format!("CREATE ROLE \"{stranger}\" LOGIN"))
        .unwrap();
    let refused = PostgresStore::open(login(&stranger), &schema)
        .err()
        .unwrap();
    assert!(
        matches!(&refused, StoreError::Denied(message) if message.contains(&schema)),
        "{refused:?}"
    );
}

/// An administrator creates the schema empty for an owner without CREATE on
/// the database; the owner initialises it and its group roles work as on a
/// schema the owner created.
#[test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
fn group_roles_work_on_an_adopted_empty_schema() {
    let owner = unique("adopter");
    let schema = unique("adopted");
    let mut admin = admin();
    admin
        .batch_execute(&format!(
            "CREATE ROLE \"{owner}\" LOGIN CREATEROLE;
             CREATE SCHEMA \"{schema}\" AUTHORIZATION \"{owner}\";"
        ))
        .unwrap();
    let may_create: bool = admin
        .query_one(
            "SELECT has_database_privilege($1, current_database(), 'CREATE')",
            &[&owner],
        )
        .unwrap()
        .get(0);
    assert!(!may_create);
    let names = Names::new(&schema).unwrap();
    initialize(&owner, &schema, &names);
    let runtime = member(&names.runtime);
    let mut writer = Engine::open(PostgresStore::open(login(&runtime), &schema).unwrap()).unwrap();
    writer
        .submit(&PlanSpec::new(vec![task("a")]), &request("first"))
        .unwrap();
    drop(writer);
    let reader = member(&names.read);
    let mut engine = Engine::open(PostgresStore::open(login(&reader), &schema).unwrap()).unwrap();
    assert_eq!(engine.runs(None, 10).unwrap().len(), 1);
    let refused = engine
        .submit(&PlanSpec::new(vec![task("b")]), &request("second"))
        .unwrap_err();
    assert!(
        matches!(&refused, Error::Store(StoreError::Denied(_))),
        "{refused:?}"
    );
    // The owner is never locked out of what it adopted.
    let mut session = login(&owner);
    let [read, runtime] = roles::inspect(&mut session, &schema, &names).unwrap();
    assert!(read.current() && runtime.current());
    let mut engine = Engine::open(PostgresStore::open(session, &schema).unwrap()).unwrap();
    assert_eq!(engine.runs(None, 10).unwrap().len(), 1);
}

#[test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
fn apply_is_idempotent_and_an_owner_without_createrole_grants_what_exists() {
    let owner = owner(false);
    let schema = unique("plain");
    let names = Names::new(&schema).unwrap();
    drop(PostgresStore::initialize(login(&owner), &schema, "deployment").unwrap());
    let mut session = login(&owner);
    let [read, runtime] = roles::inspect(&mut session, &schema, &names).unwrap();
    assert!(!read.exists && !runtime.exists && !read.current() && !runtime.current());
    // No CREATEROLE: nothing is created or granted, and both are reported.
    let applied = roles::apply(&mut session, &schema, &names).unwrap();
    assert!(!applied.finished());
    assert_eq!(
        applied.not_created,
        [names.read.clone(), names.runtime.clone()]
    );
    assert!(applied.created.is_empty() && applied.granted.is_empty());
    // An administrator creates the roles from the script's first part; the
    // owner then grants them.
    admin()
        .batch_execute(&format!(
            "CREATE ROLE \"{}\" NOLOGIN; CREATE ROLE \"{}\" NOLOGIN;",
            names.read, names.runtime
        ))
        .unwrap();
    for _ in 0..2 {
        let applied = roles::apply(&mut session, &schema, &names).unwrap();
        assert!(
            applied.finished() && applied.created.is_empty(),
            "{applied:?}"
        );
        assert_eq!(applied.granted, [names.read.clone(), names.runtime.clone()]);
        let [read, runtime] = roles::inspect(&mut session, &schema, &names).unwrap();
        assert!(read.current() && runtime.current(), "{read:?} {runtime:?}");
        assert!(!read.member && !runtime.member && !read.can_login);
    }
    // A table the owner adds later is reported until it is granted again.
    session
        .batch_execute(&format!("CREATE TABLE \"{schema}\".later (x int)"))
        .unwrap();
    let [read, runtime] = roles::inspect(&mut session, &schema, &names).unwrap();
    assert_eq!(read.missing, ["later:SELECT"]);
    assert_eq!(runtime.missing.len(), 4, "{:?}", runtime.missing);
    roles::apply(&mut session, &schema, &names).unwrap();
    let [read, runtime] = roles::inspect(&mut session, &schema, &names).unwrap();
    assert!(read.current() && runtime.current());
    // The script itself is idempotent when an administrator runs it.
    let script = roles::script(&schema, &names);
    let mut administrator = admin();
    administrator.batch_execute(&script).unwrap();
    administrator.batch_execute(&script).unwrap();
    // The owner is the owner; a runtime member is not and may not grant.
    let credential = roles::credential(&mut session, &schema).unwrap();
    assert!(credential.acts_as_owner && !credential.superuser && !credential.create_role);
    let runtime_login = member(&names.runtime);
    let mut other = login(&runtime_login);
    let credential = roles::credential(&mut other, &schema).unwrap();
    assert!(!credential.acts_as_owner && credential.owner == owner);
    let [_, runtime] = roles::inspect(&mut other, &schema, &names).unwrap();
    assert!(runtime.member);
    assert!(matches!(
        roles::apply(&mut other, &schema, &names),
        Err(roles::Error::NotOwner(_))
    ));
    // With CREATEROLE the owner creates both roles itself.
    let creator = self::owner(true);
    let schema = unique("created");
    let names = Names::new(&schema).unwrap();
    drop(PostgresStore::initialize(login(&creator), &schema, "deployment").unwrap());
    let applied = roles::apply(&mut login(&creator), &schema, &names).unwrap();
    assert_eq!(applied.created, [names.read.clone(), names.runtime.clone()]);
    assert!(applied.finished());
    let applied = roles::apply(&mut login(&creator), &schema, &names).unwrap();
    assert!(applied.created.is_empty() && applied.finished());
    assert!(matches!(
        roles::apply(&mut login(&creator), "absent_schema", &names),
        Err(roles::Error::NoSchema)
    ));
}
