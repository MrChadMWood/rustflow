//! The engine conformance suite and the SQLite-specific boundaries of the v2
//! store: the format marker, the rendered schema's own guards, index use and
//! a real two-connection claim race on the writer lock.

use flow_engine::conformance::{Backend, Harness, faults, run_every_case};
use flow_engine::{
    Engine, Error, PlanSpec, RunRequest, Selector, SlotContract, TaskSpec, Verdict, Wait,
    WriteScope,
};
use flow_model::identity::blob_digest;
use flow_model::native_task::{InvocationId, LossPolicy};
use flow_store::v2::SqliteStore;
use flow_store_api::read::{Dialect, Param};
use flow_store_api::{RunOrder, RunQuery, StoreError, TriggerRule, run_list, schema};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::mpsc;
use std::time::Duration;

struct Scratch(PathBuf);

impl Scratch {
    fn new(label: &str) -> Self {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let path = std::env::temp_dir().join(format!(
            "flow-v2-{label}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::SeqCst)
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn database(&self) -> PathBuf {
        self.0.join("tasks.db")
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
}

struct Sqlite(Scratch);

impl Backend for Sqlite {
    type Store = SqliteStore;

    fn connect(&mut self) -> SqliteStore {
        SqliteStore::open(&self.0.database()).unwrap()
    }

    fn restore_copy(&mut self) -> Self {
        let copy = Scratch::new("restored");
        SqliteStore::open(&self.0.database())
            .unwrap()
            .restore_copy(&copy.database())
            .unwrap();
        // A restored copy is as private as a fresh deployment.
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(copy.database())
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600);
        Self(copy)
    }

    fn lose_outputs(&mut self, commit: &str) {
        let store = SqliteStore::open(&self.0.database()).unwrap();
        store
            .connection()
            .execute_batch("DROP TRIGGER IF EXISTS output_no_delete")
            .unwrap();
        store
            .connection()
            .execute("DELETE FROM output WHERE commit_id = ?1", [commit])
            .unwrap();
    }

    fn lose_checkpoints(&mut self, run: &str, task: &str) {
        let store = SqliteStore::open(&self.0.database()).unwrap();
        store
            .connection()
            .execute_batch("DROP TRIGGER IF EXISTS checkpoint_no_delete")
            .unwrap();
        store
            .connection()
            .execute(
                "DELETE FROM checkpoint WHERE (run, task) = (?1, ?2)",
                [run, task],
            )
            .unwrap();
    }
}

#[test]
fn sqlite_store_passes_every_conformance_case() {
    run_every_case(|_| {
        let scratch = Scratch::new("conformance");
        drop(SqliteStore::initialize(&scratch.database(), "deployment").unwrap());
        Harness::new(Sqlite(scratch))
    });
}

/// Publication ordering under faults: no committed output names missing
/// bytes and no orphan is published, with the same cases as the other stores.
#[test]
fn sqlite_store_passes_every_publication_fault_case() {
    let all = flow_artifacts::conformance::cases::<Sqlite>();
    assert_eq!(all.len(), 6);
    for (name, case) in all {
        eprintln!("artifact case: {name}");
        let scratch = Scratch::new("artifacts");
        drop(SqliteStore::initialize(&scratch.database(), "deployment").unwrap());
        case(&mut Harness::new(Sqlite(scratch)));
    }
}

#[test]
fn sqlite_runs_the_artifact_journey_on_a_local_store() {
    use flow_artifacts::conformance::{damage_local, journey};
    let scratch = Scratch::new("journey");
    drop(SqliteStore::initialize(&scratch.database(), "deployment").unwrap());
    let store = flow_artifacts::LocalCas::open(&scratch.0.join("objects")).unwrap();
    let mut damage = damage_local(&store);
    journey(
        &mut Harness::new(Sqlite(scratch)),
        std::sync::Arc::new(store),
        &mut damage,
    );
}

/// SQLite with an S3 bucket: `RUSTFLOW_TEST_S3` names a store configuration.
#[test]
#[ignore = "requires an S3-compatible endpoint"]
fn sqlite_runs_the_artifact_journey_on_s3() {
    use flow_artifacts::conformance::{journey, s3_fixture};
    let store = std::sync::Arc::new(
        s3_fixture(std::env::var_os("RUSTFLOW_TEST_S3")).expect("RUSTFLOW_TEST_S3 is required"),
    );
    let scratch = Scratch::new("journey-s3");
    drop(SqliteStore::initialize(&scratch.database(), "deployment").unwrap());
    let damaged = store.clone();
    journey(
        &mut Harness::new(Sqlite(scratch)),
        store,
        &mut |artifact, fault| damaged.damage(artifact, fault),
    );
}

/// The protected-path fault corpus: the same list as the in-memory run.
#[test]
fn sqlite_store_never_duplicates_an_effect_across_the_fault_corpus() {
    let scratch = Scratch::new("faults");
    drop(SqliteStore::initialize(&scratch.database(), "deployment").unwrap());
    let report = faults::run_all(&mut Harness::new(Sqlite(scratch)));
    eprintln!("fault corpus on sqlite: {report:?}");
    assert_eq!(report.scenarios, faults::EXPECTED_SCENARIOS);
}

fn plan(tasks: &[&str]) -> PlanSpec {
    PlanSpec {
        tasks: tasks
            .iter()
            .map(|name| TaskSpec {
                task: (*name).into(),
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
            })
            .collect(),
        code: None,
        placement: Default::default(),
        structure: Default::default(),
        codecs: Default::default(),
        assets: Default::default(),
        evaluator: None,
        requires: Default::default(),
        order: Default::default(),
        partitions: Default::default(),
        sources: Default::default(),
        expand: Default::default(),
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

#[test]
fn only_the_v2_format_marker_opens_and_refusal_names_what_was_found() {
    let scratch = Scratch::new("format");
    let path = scratch.database();
    assert!(
        SqliteStore::open(&path).is_err(),
        "a missing file is not created"
    );
    assert!(!path.exists());
    drop(SqliteStore::initialize(&path, "deployment").unwrap());
    assert!(
        SqliteStore::initialize(&path, "deployment").is_err(),
        "never adopted"
    );
    let raw = rusqlite::Connection::open(&path).unwrap();
    let marker = |name: &str| -> i64 { raw.pragma_query_value(None, name, |r| r.get(0)).unwrap() };
    assert_eq!(marker("user_version"), schema::FORMAT);
    assert_eq!(
        marker("application_id"),
        i64::from(schema::SQLITE_APPLICATION_ID)
    );

    // The route-based native store's current marker, and a foreign application.
    for (pragma, value, expected) in [
        ("user_version", 106, "format 106"),
        ("application_id", 7, "application id 0x7"),
    ] {
        let before = marker(pragma);
        raw.pragma_update(None, pragma, value).unwrap();
        match SqliteStore::open(&path) {
            Err(error @ StoreError::Format { .. }) => {
                let text = error.to_string();
                assert!(text.contains(expected), "{text}");
                let current = format!("execution format {}", flow_store_api::schema::FORMAT);
                assert!(text.contains(&current), "{text}");
            }
            other => panic!("expected a format refusal, got {:?}", other.err()),
        }
        assert_eq!(marker(pragma), value, "a refused file is left as found");
        raw.pragma_update(None, pragma, before).unwrap();
    }
    // The marker inside the deployment row is checked by every command.
    let mut engine = Engine::open(SqliteStore::open(&path).unwrap()).unwrap();
    raw.execute_batch("DROP TRIGGER deployment_immutable; UPDATE deployment SET format = 199")
        .unwrap();
    assert!(matches!(
        engine.submit(&plan(&["a"]), &request("run")),
        Err(Error::Store(StoreError::Format { .. }))
    ));
    assert!(matches!(
        Engine::open(SqliteStore::open(&path).unwrap()),
        Err(Error::Store(StoreError::Format { .. }))
    ));
}

#[test]
fn every_table_refuses_deletes_but_propagation_and_unreferenced_workers() {
    let scratch = Scratch::new("deletes");
    let path = scratch.database();
    let mut engine = Engine::open(SqliteStore::initialize(&path, "deployment").unwrap()).unwrap();
    engine.submit(&plan(&["a", "b"]), &request("run")).unwrap();
    let worker = engine.register_worker("worker", "host").unwrap();
    let idle = engine.register_worker("idle", "host").unwrap();
    engine
        .claim(&worker, &Selector::default(), 60_000)
        .unwrap()
        .unwrap();
    let raw = rusqlite::Connection::open(&path).unwrap();
    let mut exercised = Vec::new();
    for table in schema::TABLES {
        let rows: i64 = raw
            .query_row(
                &format!("SELECT count(*) FROM \"{}\"", table.name),
                [],
                |r| r.get(0),
            )
            .unwrap();
        if rows == 0 || matches!(table.deletable, schema::Deletion::Always) {
            continue;
        }
        let sql = match table.deletable {
            // The idle registration is not referenced: only the others are tried.
            schema::Deletion::Unreferenced(_) if table.name == "worker" => format!(
                "DELETE FROM \"{}\" WHERE incarnation <> '{idle}'",
                table.name
            ),
            // Every plan revision here is named by the run.
            _ => format!("DELETE FROM \"{}\"", table.name),
        };
        let refused = raw
            .execute_batch(&format!("BEGIN; {sql}; COMMIT"))
            .unwrap_err();
        assert!(refused.to_string().contains("rejected"), "{sql}: {refused}");
        raw.execute_batch("ROLLBACK").unwrap();
        exercised.push(table.name);
    }
    for required in [
        "deployment",
        "deployment_incarnation",
        "run",
        "invocation",
        "attempt",
        "worker",
        "plan",
        "maintenance_job",
    ] {
        assert!(exercised.contains(&required), "{required}: {exercised:?}");
    }
    // The referenced registration stays; the unreferenced one may go.
    assert!(
        raw.execute("DELETE FROM worker WHERE incarnation = ?1", [&worker])
            .is_err()
    );
    assert_eq!(
        raw.execute("DELETE FROM worker WHERE incarnation = ?1", [&idle])
            .unwrap(),
        1
    );
}

#[test]
fn rendered_schema_guards_its_own_invariants_and_serves_claims_from_the_index() {
    let scratch = Scratch::new("schema");
    let path = scratch.database();
    let mut engine = Engine::open(SqliteStore::initialize(&path, "deployment").unwrap()).unwrap();
    let run = engine.submit(&plan(&["a", "b"]), &request("run")).unwrap();
    let worker = engine.register_worker("worker", "host").unwrap();
    let admitted = engine
        .claim(&worker, &Selector::default(), 60_000)
        .unwrap()
        .unwrap();
    let raw = rusqlite::Connection::open(&path).unwrap();
    for refused in [
        // Immutable columns, generated from the description's annotation.
        "UPDATE invocation SET inputs = 'changed'",
        "UPDATE attempt SET epoch = 9",
        "UPDATE run SET revision = 'changed'",
        "UPDATE deployment SET namespace = 'other'",
        // History is never deleted.
        "DELETE FROM attempt",
        "DELETE FROM invocation",
        "DELETE FROM worker",
        // Closed vocabularies and one outcome per invocation.
        "UPDATE invocation SET state = 'claimed'",
        "UPDATE attempt SET state = 'dispatch'",
        "INSERT INTO acceptance VALUES ('c1', 'run', 'a', 1, 'x', 'succeeded', 'o', 0);
         INSERT INTO acceptance VALUES ('c2', 'run', 'a', 1, 'x', 'succeeded', 'o', 0)",
    ] {
        assert!(
            raw.execute_batch(&format!("BEGIN; {refused}; COMMIT"))
                .is_err(),
            "{refused}"
        );
        raw.execute_batch("ROLLBACK").unwrap();
    }
    raw.execute_batch("DELETE FROM propagation").unwrap();

    let uses = |sql: &str, index: &str| {
        let detail: Vec<String> = raw
            .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
            .unwrap()
            .query_map([], |row| row.get(3))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert!(
            detail.iter().any(|step| step.contains(index)),
            "{index}: {detail:?}"
        );
    };
    // The store's own discovery query walks the claim index in order: no
    // scan of the invocation table and no sort.
    let discovery = flow_store::v2::claim_candidate_sql()
        .replace("?1", "NULL")
        .replace("?2", "NULL")
        .replace("?3", "NULL")
        .replace("?4", "'[]'")
        .replace("?5", "0");
    uses(&discovery, "invocation_claimable");
    let steps: Vec<String> = raw
        .prepare(&format!("EXPLAIN QUERY PLAN {discovery}"))
        .unwrap()
        .query_map([], |row| row.get(3))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert!(
        !steps.iter().any(|step| step.contains("TEMP B-TREE")
            || step.contains("SCAN i ") && !step.contains("INDEX")),
        "{steps:?}"
    );
    uses(
        "SELECT count(*) FROM invocation WHERE run = 'run' AND state IN ('running')",
        "invocation_running",
    );
    uses(
        "SELECT a.task FROM attempt a WHERE a.state IN ('running') ORDER BY a.lease_until_ms LIMIT 1",
        "attempt_lease",
    );
    // `rflow runs list --newest` (with `--flow NAME`), first and later
    // pages, walks its creation-order index: no sort, no scan of the runs.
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
        let (statement, params) = run_list::statement(&Dialect::Sqlite, &query);
        let sql = params
            .iter()
            .enumerate()
            .rev()
            .fold(statement.sql, |sql, (at, param)| {
                let literal = match param {
                    Param::Text(text) => format!("'{text}'"),
                    Param::Int(number) => number.to_string(),
                    other => panic!("unexpected parameter {other:?}"),
                };
                sql.replace(&format!("?{}", at + 1), &literal)
            });
        uses(&sql, index);
        let steps: Vec<String> = raw
            .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
            .unwrap()
            .query_map([], |row| row.get(3))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert!(
            !steps.iter().any(|step| step.contains("TEMP B-TREE")
                || step.starts_with("SCAN r") && !step.contains("INDEX")),
            "{index}: {steps:?}"
        );
    }
    assert_eq!(admitted.invocation.id.run, run.run);
}

thread_local! {
    static BLOCKED: std::cell::RefCell<Option<mpsc::Sender<()>>> = const { std::cell::RefCell::new(None) };
}

/// Busy handler of the losing connection: report the first real
/// `SQLITE_BUSY`, then keep waiting for the writer lock.
fn report_blocked(_: i32) -> bool {
    BLOCKED.with(|slot| {
        if let Some(blocked) = slot.borrow_mut().take() {
            let _ = blocked.send(());
        }
    });
    std::thread::sleep(Duration::from_millis(1));
    true
}

/// R32-P01 at the real SQLite claim boundary. The winner's claim is paused
/// inside its COMMIT while it holds the writer lock; the loser's claim is
/// released only after it has really waited on that lock.
#[test]
fn two_connections_claiming_one_invocation_have_one_winner() {
    let scratch = Scratch::new("race");
    let path = scratch.database();
    let mut setup = Engine::open(SqliteStore::initialize(&path, "deployment").unwrap()).unwrap();
    let run = setup
        .submit(&plan(&["contended", "independent"]), &request("run"))
        .unwrap();
    let contended = InvocationId {
        run: run.run.clone(),
        revision: run.revision.clone(),
        task: "contended".into(),
    };
    let mut winner = Engine::open(SqliteStore::open(&path).unwrap()).unwrap();
    let mut loser = Engine::open(SqliteStore::open(&path).unwrap()).unwrap();
    let winner_worker = winner.register_worker("first", "host").unwrap();
    let loser_worker = loser.register_worker("second", "host").unwrap();

    let wait = Duration::from_secs(10);
    let (in_commit, winner_in_commit) = mpsc::channel();
    let (blocked, loser_is_blocked) = mpsc::channel::<()>();
    winner
        .store_mut()
        .connection()
        .commit_hook(Some(move || {
            // Returning true would roll the claim back; only a broken fixture does.
            in_commit.send(()).is_err() || loser_is_blocked.recv_timeout(wait).is_err()
        }))
        .unwrap();
    let (won, lost) = std::thread::scope(|scope| {
        let target = contended.clone();
        let claim = scope.spawn(move || {
            let admitted = winner.claim(&winner_worker, &Selector::only(&target), 60_000);
            (admitted, winner)
        });
        winner_in_commit.recv_timeout(wait).unwrap();
        // The loser's BEGIN IMMEDIATE now meets SQLITE_BUSY; report it once,
        // which lets the winner's commit finish, then keep waiting for the lock.
        BLOCKED.with(|slot| slot.replace(Some(blocked)));
        loser
            .store_mut()
            .connection()
            .busy_handler(Some(report_blocked))
            .unwrap();
        let lost = loser
            .claim(&loser_worker, &Selector::only(&contended), 60_000)
            .unwrap();
        let (won, winner) = claim.join().unwrap();
        (won.unwrap().map(|admission| (admission, winner)), lost)
    });
    let (won, mut winner) = won.expect("the paused claim commits its admission");
    assert!(
        lost.is_none(),
        "the waiting claim must not admit a second attempt"
    );
    assert!(
        BLOCKED.with(|slot| slot.borrow().is_none()),
        "the loser really waited on the lock"
    );
    assert_eq!(won.fence.epoch, 1);
    // The loser refreshes and takes the other task.
    let other = loser
        .claim(&loser_worker, &Selector::default(), 60_000)
        .unwrap()
        .unwrap();
    assert_eq!(other.invocation.id.task, "independent");
    let attempts: i64 = winner
        .store_mut()
        .connection()
        .query_row(
            "SELECT count(*) FROM attempt WHERE task = 'contended'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(attempts, 1);
}

thread_local! {
    static TURN_BLOCKED: std::cell::RefCell<Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>> =
        const { std::cell::RefCell::new(None) };
}

/// Busy handler of the waiting connection: at its first `SQLITE_BUSY`,
/// report it and wait until the busy writer has asked for its next write;
/// then retry the lock at once.
fn report_blocked_until_asked(_: i32) -> bool {
    TURN_BLOCKED.with(|slot| {
        if let Some((blocked, asked)) = slot.borrow_mut().take() {
            let _ = blocked.send(());
            let _ = asked.recv();
        }
    });
    true
}

/// `sqlite_write_starvation`: a writer that commits and at once writes
/// again (a busy worker) does not pass over a write waiting for the lock.
/// The busy connection's first write is paused inside its COMMIT until the
/// waiting write has met the lock; the busy connection then asks for its
/// next write before the waiting one retries. The waiting write commits
/// first: the writers take turns, not whoever retries soonest.
#[test]
fn a_waiting_write_goes_before_a_busy_writer_writes_again() {
    use std::sync::{Arc, Mutex};
    let scratch = Scratch::new("turns");
    let path = scratch.database();
    let mut busy = Engine::open(SqliteStore::initialize(&path, "deployment").unwrap()).unwrap();
    let mut waiting = Engine::open(SqliteStore::open(&path).unwrap()).unwrap();
    let commits = Arc::new(Mutex::new(Vec::<&str>::new()));
    let second = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (in_commit, busy_in_commit) = mpsc::channel();
    let (blocked, waiting_is_blocked) = mpsc::channel::<()>();
    let (asked, busy_asked) = mpsc::channel::<()>();
    {
        let (commits, second) = (commits.clone(), second.clone());
        let mut paused = Some((in_commit, waiting_is_blocked));
        busy.store_mut()
            .connection()
            .commit_hook(Some(move || {
                let again = second.load(Ordering::SeqCst);
                commits
                    .lock()
                    .unwrap()
                    .push(if again { "busy again" } else { "busy" });
                if let Some((in_commit, waiting_is_blocked)) = paused.take() {
                    // Returning true would roll the write back; only a
                    // broken fixture does.
                    return in_commit.send(()).is_err() || waiting_is_blocked.recv().is_err();
                }
                false
            }))
            .unwrap();
    }
    {
        let commits = commits.clone();
        waiting
            .store_mut()
            .connection()
            .commit_hook(Some(move || {
                commits.lock().unwrap().push("waiting");
                false
            }))
            .unwrap();
    }
    std::thread::scope(|scope| {
        let writer = scope.spawn(|| {
            busy.register_worker("busy", "host").unwrap();
            second.store(true, Ordering::SeqCst);
            asked.send(()).unwrap();
            busy.register_worker("busy-again", "host").unwrap();
        });
        busy_in_commit.recv().unwrap();
        TURN_BLOCKED.with(|slot| slot.replace(Some((blocked, busy_asked))));
        waiting
            .store_mut()
            .connection()
            .busy_handler(Some(report_blocked_until_asked))
            .unwrap();
        waiting.register_worker("waiting", "host").unwrap();
        writer.join().unwrap();
    });
    assert!(
        TURN_BLOCKED.with(|slot| slot.borrow().is_none()),
        "the waiting write really met the lock"
    );
    assert_eq!(
        *commits.lock().unwrap(),
        ["busy", "waiting", "busy again"],
        "the waiting write takes its turn before the busy writer writes again"
    );
}

/// Inside a commit group each transaction is a savepoint: one that fails
/// or is dropped keeps nothing and leaves the group's other writes, which
/// other connections see only once the group commits. An abandoned group
/// keeps nothing, and a read-only store does not group.
#[test]
fn a_commit_group_keeps_each_transaction_atomic_as_a_savepoint() {
    use flow_store_api::{Intent, Mutation, Store, Tx};
    let scratch = Scratch::new("group-savepoints");
    let path = scratch.database();
    let mut engine = Engine::open(SqliteStore::initialize(&path, "deployment").unwrap()).unwrap();
    let mut other = Engine::open(SqliteStore::open(&path).unwrap()).unwrap();
    let names = |engine: &mut Engine<SqliteStore>| -> Vec<String> {
        let mut names: Vec<String> = engine
            .workers(None, 10)
            .unwrap()
            .into_iter()
            .map(|row| row.logical_id)
            .collect();
        names.sort();
        names
    };
    assert!(engine.group().unwrap());
    let kept = engine.register_worker("kept", "host").unwrap();
    let row = engine.worker(&kept).unwrap().expect("read in the group");
    // A write that fails (an existing key) keeps nothing.
    {
        let mut tx = engine.store_mut().begin(Intent::Write).unwrap();
        let error = tx
            .apply(vec![Mutation::InsertWorker(row.clone())])
            .unwrap_err();
        assert!(matches!(error, StoreError::Conflict(_)), "{error:?}");
    }
    // A transaction dropped without commit keeps nothing either.
    {
        let mut tx = engine.store_mut().begin(Intent::Write).unwrap();
        let mut dropped = row.clone();
        dropped.incarnation = "f".repeat(32);
        dropped.logical_id = "dropped".into();
        tx.apply(vec![Mutation::InsertWorker(dropped)]).unwrap();
    }
    engine.register_worker("after", "host").unwrap();
    assert_eq!(names(&mut engine), ["after", "kept"]);
    assert!(
        names(&mut other).is_empty(),
        "nothing is visible before the group commits"
    );
    engine.commit_group().unwrap();
    assert_eq!(names(&mut other), ["after", "kept"]);
    // Abandoned: nothing of it is kept, and the next command commits alone.
    assert!(engine.group().unwrap());
    engine.register_worker("abandoned", "host").unwrap();
    engine.abandon_group().unwrap();
    engine.register_worker("alone", "host").unwrap();
    assert_eq!(names(&mut other), ["after", "alone", "kept"]);
    // A group that wrote nothing commits nothing; a dropped handle loses
    // its open group.
    assert!(engine.group().unwrap());
    engine.commit_group().unwrap();
    assert!(engine.group().unwrap());
    engine.register_worker("lost", "host").unwrap();
    drop(engine);
    assert_eq!(names(&mut other), ["after", "alone", "kept"]);
    // SQLite rolled the group's transaction back on its own (as after an
    // I/O error): no later command runs outside it, and its commit is
    // unknown, so each command is resolved by identity.
    let mut engine = Engine::open(SqliteStore::open(&path).unwrap()).unwrap();
    assert!(engine.group().unwrap());
    engine.register_worker("rolled-back", "host").unwrap();
    engine
        .store_mut()
        .connection()
        .execute_batch("ROLLBACK")
        .unwrap();
    let error = engine.register_worker("outside", "host").unwrap_err();
    assert!(
        matches!(error, Error::Store(StoreError::Transient(_))),
        "{error:?}"
    );
    assert!(matches!(engine.commit_group(), Err(Error::CommitUnknown)));
    assert_eq!(names(&mut other), ["after", "alone", "kept"]);
    engine.register_worker("next", "host").unwrap();
    assert_eq!(names(&mut other), ["after", "alone", "kept", "next"]);
    let mut reader = Engine::open(SqliteStore::open_read_only(&path).unwrap()).unwrap();
    assert!(!reader.group().unwrap());
    assert_eq!(names(&mut reader), ["after", "alone", "kept", "next"]);
}

/// A commit group ([`Engine::group`]) is one turn: its commands commit
/// with one COMMIT, and a write that waited for the lock meanwhile goes
/// before the busy writer's next group, exactly as before its next single
/// write. Its first group holds two commands and is paused inside its
/// COMMIT until the waiting write has met the lock.
#[test]
fn a_waiting_write_goes_before_a_busy_writers_next_commit_group() {
    use std::sync::{Arc, Mutex};
    let scratch = Scratch::new("group-turns");
    let path = scratch.database();
    let mut busy = Engine::open(SqliteStore::initialize(&path, "deployment").unwrap()).unwrap();
    let mut waiting = Engine::open(SqliteStore::open(&path).unwrap()).unwrap();
    let commits = Arc::new(Mutex::new(Vec::<&str>::new()));
    let second = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (in_commit, busy_in_commit) = mpsc::channel();
    let (blocked, waiting_is_blocked) = mpsc::channel::<()>();
    let (asked, busy_asked) = mpsc::channel::<()>();
    {
        let (commits, second) = (commits.clone(), second.clone());
        let mut paused = Some((in_commit, waiting_is_blocked));
        busy.store_mut()
            .connection()
            .commit_hook(Some(move || {
                let again = second.load(Ordering::SeqCst);
                commits
                    .lock()
                    .unwrap()
                    .push(if again { "busy again" } else { "busy" });
                if let Some((in_commit, waiting_is_blocked)) = paused.take() {
                    return in_commit.send(()).is_err() || waiting_is_blocked.recv().is_err();
                }
                false
            }))
            .unwrap();
    }
    {
        let commits = commits.clone();
        waiting
            .store_mut()
            .connection()
            .commit_hook(Some(move || {
                commits.lock().unwrap().push("waiting");
                false
            }))
            .unwrap();
    }
    std::thread::scope(|scope| {
        let writer = scope.spawn(|| {
            assert!(busy.group().unwrap());
            busy.register_worker("busy", "host").unwrap();
            busy.register_worker("busy-too", "host").unwrap();
            busy.commit_group().unwrap();
            second.store(true, Ordering::SeqCst);
            asked.send(()).unwrap();
            assert!(busy.group().unwrap());
            busy.register_worker("busy-again", "host").unwrap();
            busy.commit_group().unwrap();
        });
        busy_in_commit.recv().unwrap();
        TURN_BLOCKED.with(|slot| slot.replace(Some((blocked, busy_asked))));
        waiting
            .store_mut()
            .connection()
            .busy_handler(Some(report_blocked_until_asked))
            .unwrap();
        waiting.register_worker("waiting", "host").unwrap();
        writer.join().unwrap();
    });
    assert!(
        TURN_BLOCKED.with(|slot| slot.borrow().is_none()),
        "the waiting write really met the lock"
    );
    assert_eq!(
        *commits.lock().unwrap(),
        ["busy", "waiting", "busy again"],
        "one COMMIT per group, and the waiting write takes its turn between groups"
    );
    assert_eq!(busy.workers(None, 10).unwrap().len(), 4);
}

/// A writer that holds the turn but never takes the free lock (its process
/// stopped while it waited) is passed: the next write begins.
#[test]
fn a_stopped_turn_holder_does_not_stop_the_other_writers() {
    let scratch = Scratch::new("stalled-turn");
    let path = scratch.database();
    let store = SqliteStore::initialize(&path, "deployment").unwrap();
    let mut turn = path.clone().into_os_string();
    turn.push("-writers");
    let holder = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&turn)
        .unwrap();
    holder.try_lock().unwrap();
    let mut engine = Engine::open(store).unwrap();
    engine.register_worker("passes", "host").unwrap();
    // The turn still held and another write holding the lock: no write
    // commits while this one waits, so it gives up after its bound.
    let raw = rusqlite::Connection::open(&path).unwrap();
    raw.execute_batch("BEGIN IMMEDIATE").unwrap();
    engine
        .store_mut()
        .set_wait_bound(Duration::from_millis(1))
        .unwrap();
    let error = engine.register_worker("waits", "host").unwrap_err();
    assert!(
        matches!(&error, Error::Store(StoreError::Transient(what)) if what.contains("database is locked")),
        "{error:?}"
    );
    raw.execute_batch("ROLLBACK").unwrap();
    holder.unlock().unwrap();
    engine.register_worker("after", "host").unwrap();
}

/// Development measurement, not a gate: `cargo test -p flow-store --test
/// v2_conformance -- --ignored --nocapture measure`.
#[test]
#[ignore = "prints timings"]
fn measure_submit_claim_and_complete_on_a_large_ready_queue() {
    use flow_engine::{Envelope, Status};
    use std::time::Instant;
    let scratch = Scratch::new("measure");
    let mut engine =
        Engine::open(SqliteStore::initialize(&scratch.database(), "deployment").unwrap()).unwrap();
    let names: Vec<String> = (0..20_000).map(|n| format!("task-{n:05}")).collect();
    let mut wide = plan(&names.iter().map(String::as_str).collect::<Vec<_>>());
    // The second half depends on the first half, pairwise.
    for n in 10_000..20_000 {
        wide.tasks[n].after = vec![flow_engine::EdgeSpec::control(&names[n - 10_000])];
    }
    let started = Instant::now();
    let run = engine.submit(&wide, &request("wide")).unwrap();
    println!("submit 20000 tasks, 10000 edges: {:?}", started.elapsed());
    let worker = engine.register_worker("worker", "host").unwrap();
    let cycles = 1_000;
    let (mut claiming, mut completing) = (Duration::ZERO, Duration::ZERO);
    for n in 0..cycles {
        let started = Instant::now();
        let admitted = engine
            .claim(&worker, &Selector::default(), 60_000)
            .unwrap()
            .unwrap();
        claiming += started.elapsed();
        let envelope = Envelope {
            fence: admitted.fence,
            commit: format!("commit-{n}"),
            status: Status::Succeeded,
            outputs: Vec::new(),
            report: Vec::new(),
            checks: Vec::new(),
            evaluation: None,
            empty: Vec::new(),
            paced: Vec::new(),
            capture: None,
            consumption: None,
            expanded: None,
        };
        let started = Instant::now();
        engine.complete(&envelope).unwrap();
        completing += started.elapsed();
    }
    println!(
        "{cycles} cycles with ~20000 claimable or waiting rows: claim {:?}/op, complete (+1 successor) {:?}/op",
        claiming / cycles,
        completing / cycles
    );
    assert_eq!(run.run, "wide");
}

/// A worker's release of an attempt it never started and an expiry recovery
/// of the same attempt: whichever commits first is the one outcome. The
/// first is paused inside its COMMIT; the second really waits on the writer
/// lock, then finds the attempt settled.
#[test]
fn unstarted_release_and_expiry_recovery_have_one_winner() {
    use flow_model::native_task::{Recovery, Rejection};
    use flow_store_api::InvocationState;
    use flow_store_api::testkit::{Controlled, Controls};
    let scratch = Scratch::new("unstarted-race");
    let path = scratch.database();
    let mut setup = Engine::open(SqliteStore::initialize(&path, "deployment").unwrap()).unwrap();
    let run = setup
        .submit(&plan(&["expire-first", "release-first"]), &request("run"))
        .unwrap();
    let target = |task: &str| InvocationId {
        run: run.run.clone(),
        revision: run.revision.clone(),
        task: task.into(),
    };
    let worker = setup.register_worker("worker", "host").unwrap();
    // The recovering connection's clock is past every lease of the worker's.
    let late = Controls::default();
    late.advance(120_000);
    let recovering = || {
        Engine::open(Controlled::new(
            SqliteStore::open(&path).unwrap(),
            late.clone(),
        ))
        .unwrap()
    };
    let state = |task: &str| {
        let mut e = Engine::open(SqliteStore::open(&path).unwrap()).unwrap();
        e.explain(&target(task), "observer")
            .unwrap()
            .unwrap()
            .invocation
            .state
    };
    let wait = Duration::from_secs(10);
    for release_first in [true, false] {
        let task = if release_first {
            "release-first"
        } else {
            "expire-first"
        };
        let fence = setup
            .claim(&worker, &Selector::only(&target(task)), 60_000)
            .unwrap()
            .unwrap()
            .fence;
        let mut releasing = Engine::open(SqliteStore::open(&path).unwrap()).unwrap();
        let mut recovery = recovering();
        let (in_commit, first_in_commit) = mpsc::channel();
        let (blocked, second_is_blocked) = mpsc::channel::<()>();
        let hook =
            move || in_commit.send(()).is_err() || second_is_blocked.recv_timeout(wait).is_err();
        if release_first {
            releasing
                .store_mut()
                .connection()
                .commit_hook(Some(hook))
                .unwrap();
        } else {
            recovery
                .store_mut()
                .inner
                .connection()
                .commit_hook(Some(hook))
                .unwrap();
        }
        let (released, recovered) = std::thread::scope(|scope| {
            BLOCKED.with(|slot| slot.replace(None));
            if release_first {
                let first = scope.spawn(move || releasing.release_unstarted(&fence));
                first_in_commit.recv_timeout(wait).unwrap();
                BLOCKED.with(|slot| slot.replace(Some(blocked)));
                recovery
                    .store_mut()
                    .inner
                    .connection()
                    .busy_handler(Some(report_blocked))
                    .unwrap();
                let recovered = recovery.recover_expired(&target(task));
                (first.join().unwrap(), recovered)
            } else {
                let id = target(task);
                let first = scope.spawn(move || recovery.recover_expired(&id));
                first_in_commit.recv_timeout(wait).unwrap();
                BLOCKED.with(|slot| slot.replace(Some(blocked)));
                releasing
                    .store_mut()
                    .connection()
                    .busy_handler(Some(report_blocked))
                    .unwrap();
                let released = releasing.release_unstarted(&fence);
                (released, first.join().unwrap())
            }
        });
        assert!(
            BLOCKED.with(|slot| slot.borrow().is_none()),
            "the second really waited on the lock"
        );
        if release_first {
            released.unwrap();
            assert_eq!(recovered.unwrap(), Recovery::NotExpired);
            assert_eq!(state(task), InvocationState::Ready);
        } else {
            assert_eq!(recovered.unwrap(), Recovery::Held);
            assert!(matches!(released, Err(Error::Rejected(Rejection::Stale))));
            assert_eq!(state(task), InvocationState::Held);
        }
    }
}

/// Two connections claim different invocations that write one asset. The
/// first is paused inside its COMMIT; the second really waits on the writer
/// lock, then finds the reservation and admits nothing.
#[test]
fn two_connections_claiming_overlapping_scopes_have_one_winner() {
    let scratch = Scratch::new("scope-race");
    let path = scratch.database();
    let mut setup = Engine::open(SqliteStore::initialize(&path, "deployment").unwrap()).unwrap();
    let mut spec = plan(&["writer"]);
    spec.tasks[0].writes = vec![WriteScope::asset("wh:orders", Some("d1"))];
    spec.tasks[0].once = true;
    let mut whole = plan(&["writer"]);
    whole.tasks[0].writes = vec![WriteScope::asset("wh:orders", None)];
    let first = setup.submit(&spec, &request("first")).unwrap();
    let second = setup.submit(&whole, &request("second")).unwrap();
    let target = |run: &flow_engine::Submitted| InvocationId {
        run: run.run.clone(),
        revision: run.revision.clone(),
        task: "writer".into(),
    };
    let (first, second) = (target(&first), target(&second));
    let mut winner = Engine::open(SqliteStore::open(&path).unwrap()).unwrap();
    let mut loser = Engine::open(SqliteStore::open(&path).unwrap()).unwrap();
    let winner_worker = winner.register_worker("first", "host").unwrap();
    let loser_worker = loser.register_worker("second", "host").unwrap();

    let wait = Duration::from_secs(10);
    let (in_commit, winner_in_commit) = mpsc::channel();
    let (blocked, loser_is_blocked) = mpsc::channel::<()>();
    winner
        .store_mut()
        .connection()
        .commit_hook(Some(move || {
            in_commit.send(()).is_err() || loser_is_blocked.recv_timeout(wait).is_err()
        }))
        .unwrap();
    let (won, lost, mut winner) = std::thread::scope(|scope| {
        let target = first.clone();
        let claim = scope.spawn(move || {
            let admitted = winner.claim(&winner_worker, &Selector::only(&target), 60_000);
            (admitted, winner)
        });
        winner_in_commit.recv_timeout(wait).unwrap();
        BLOCKED.with(|slot| slot.replace(Some(blocked)));
        loser
            .store_mut()
            .connection()
            .busy_handler(Some(report_blocked))
            .unwrap();
        let lost = loser
            .claim(&loser_worker, &Selector::only(&second), 60_000)
            .unwrap();
        let (won, winner) = claim.join().unwrap();
        (won.unwrap(), lost, winner)
    });
    assert!(won.is_some(), "the paused claim commits its admission");
    assert!(lost.is_none(), "an overlapping scope admits one writer");
    assert!(
        BLOCKED.with(|slot| slot.borrow().is_none()),
        "the loser really waited on the lock"
    );
    let explained = loser.explain(&second, &loser_worker).unwrap().unwrap();
    assert!(explained.guards.iter().any(|(guard, verdict)| {
        *guard == "10 write scopes"
            && matches!(verdict, Verdict::Wait(Wait::ScopeReserved { run, held: false, .. })
                if *run == first.run)
    }));
    let mut count = |sql: &str| -> i64 {
        winner
            .store_mut()
            .connection()
            .query_row(sql, [], |r| r.get(0))
            .unwrap()
    };
    assert_eq!(count("SELECT count(*) FROM attempt"), 1);
    assert_eq!(
        count("SELECT count(*) FROM reservation WHERE state = 'reserved'"),
        1
    );
    assert_eq!(count("SELECT count(*) FROM once_admission"), 1);
}
