//! The shared v2 reader on PostgreSQL: the reader conformance cases, the
//! history Parquet export of an engine run with a lost acknowledgement, and
//! an exporter that runs while an earlier completion is still uncommitted
//! (R32-P17: no allocation-order watermark skips it), and the version key
//! across a restore and between deployments (R32-G06-5).
//!
//! Every test reads one fresh disposable database from
//! `RUSTFLOW_TEST_POSTGRES` and works in its own schemas.

use flow_engine::conformance::reader::reader_cases;
use flow_engine::conformance::{Backend, Harness};
use flow_engine::{
    Engine, Envelope, Output, PlanSpec, RunRequest, Selector, SlotContract, Status, TaskSpec,
};
use flow_model::identity::blob_digest;
use flow_model::native_task::{InvocationId, LossPolicy};
use flow_store::native_history::{EngineOutbox, HistoryArchive, HistoryOutbox};
use flow_store_api::TriggerRule;
use flow_store_postgres::v2::PostgresStore;
use postgres::{Client, Config, NoTls};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc;
use std::time::Duration;

const LIMIT: Duration = Duration::from_secs(20);

fn session() -> Client {
    let mut config: Config = std::env::var("RUSTFLOW_TEST_POSTGRES")
        .expect("fresh disposable PostgreSQL database required")
        .parse()
        .unwrap();
    config.connect_timeout(Duration::from_secs(5));
    config.options("-c statement_timeout=30000 -c lock_timeout=25000");
    config.connect(NoTls).unwrap()
}

static NEXT: AtomicU64 = AtomicU64::new(0);

fn fresh_schema(label: &str) -> String {
    let schema = format!(
        "v2r_{label}_{}_{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::SeqCst)
    );
    drop(PostgresStore::initialize(session(), &schema, "deployment").unwrap());
    schema
}

fn open(schema: &str) -> PostgresStore {
    PostgresStore::open(session(), schema).unwrap()
}

struct Pg(String);

impl Backend for Pg {
    type Store = PostgresStore;

    fn connect(&mut self) -> PostgresStore {
        open(&self.0)
    }
}

#[test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
fn postgres_store_passes_every_reader_conformance_case() {
    for (name, case) in reader_cases::<Pg>() {
        eprintln!("reader case: {name}");
        case(&mut Harness::new(Pg(fresh_schema("conformance"))));
    }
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

/// Submit `tasks` as independent tasks of `run`; returns their ids.
fn submit(engine: &mut Engine<PostgresStore>, run: &str, tasks: &[&str]) -> Vec<InvocationId> {
    let plan = PlanSpec::new(tasks.iter().map(|t| task(t)).collect());
    let submitted = engine
        .submit(
            &plan,
            &RunRequest {
                run: Some(run.into()),
                parameters: blob_digest(b"p"),
                deadline_at_ms: None,
                max_running: None,
                context: None,
            },
        )
        .unwrap();
    tasks
        .iter()
        .map(|name| InvocationId {
            run: submitted.run.clone(),
            revision: submitted.revision.clone(),
            task: (*name).into(),
        })
        .collect()
}

fn success(engine: &mut Engine<PostgresStore>, worker: &str, id: &InvocationId) -> Envelope {
    let admission = engine
        .claim(worker, &Selector::only(id), 60_000)
        .unwrap()
        .unwrap();
    Envelope {
        fence: admission.fence.clone(),
        commit: format!("{}-{}", id.run, id.task),
        status: Status::Succeeded,
        outputs: vec![Output::inline("return", &blob_digest(b"codec"), *b"1")],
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

struct Archive(PathBuf);

impl Archive {
    fn new(label: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "flow-v2r-{label}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::SeqCst)
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
}

impl Drop for Archive {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
}

#[test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
fn engine_history_on_postgres_replays_a_lost_acknowledgement() {
    let schema = fresh_schema("history");
    let dir = Archive::new("history");
    let archive = HistoryArchive::open(&dir.0).unwrap();
    let mut engine = Engine::open(open(&schema)).unwrap();
    let worker = engine.register_worker("w", "h").unwrap();
    for id in submit(&mut engine, "first", &["a", "b", "c"]) {
        let envelope = success(&mut engine, &worker, &id);
        engine.complete(&envelope).unwrap();
    }
    let mut store = open(&schema);
    let mut outbox = EngineOutbox::new(&mut store);
    let reserved = outbox.reserve_history(2).unwrap().unwrap();
    let durable = archive.publish(&reserved).unwrap();
    // The process that published is gone; a new connection replays.
    let mut store = open(&schema);
    let mut outbox = EngineOutbox::new(&mut store);
    let pin = archive.export_next(&mut outbox, 100).unwrap().unwrap();
    assert_eq!(Some(&pin), durable.batch().manifest.as_ref());
    let (manifest, rows) = archive.read_pinned_batch(&pin).unwrap();
    assert_eq!(manifest.member_ids, ["first-a", "first-b"]);
    assert_eq!(rows, reserved.events);
    let next = archive.export_next(&mut outbox, 100).unwrap().unwrap();
    assert_eq!(
        archive.read_pinned_batch(&next).unwrap().0.member_ids,
        ["first-c"]
    );
    assert!(archive.export_next(&mut outbox, 100).unwrap().is_none());
}

#[test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
fn an_exporter_never_skips_an_event_committed_after_a_later_one() {
    let schema = fresh_schema("watermark");
    let dir = Archive::new("watermark");
    let archive = HistoryArchive::open(&dir.0).unwrap();
    let mut early = Engine::open(open(&schema)).unwrap();
    let mut late = Engine::open(open(&schema)).unwrap();
    let worker = early.register_worker("w", "h").unwrap();
    let ids = submit(&mut early, "race", &["early", "late"]);
    let first = success(&mut early, &worker, &ids[0]);
    let second = success(&mut late, &worker, &ids[1]);

    // `early` allocates its event row first and pauses inside COMMIT.
    let (reached, in_commit) = mpsc::channel();
    let (release, released) = mpsc::channel::<()>();
    early
        .store_mut()
        .pause_before_commit(Some(Box::new(move || {
            reached.send(()).unwrap();
            released.recv_timeout(LIMIT).unwrap();
        })));
    std::thread::scope(|scope| {
        let paused = scope.spawn(|| early.complete(&first).unwrap());
        in_commit
            .recv_timeout(LIMIT)
            .expect("early completion commits");
        // A later completion commits a higher event sequence meanwhile.
        late.complete(&second).unwrap();
        let mut store = open(&schema);
        let mut outbox = EngineOutbox::new(&mut store);
        let pin = archive.export_next(&mut outbox, 100).unwrap().unwrap();
        assert_eq!(
            archive.read_pinned_batch(&pin).unwrap().0.member_ids,
            ["race-late"]
        );
        assert!(archive.export_next(&mut outbox, 100).unwrap().is_none());
        release.send(()).unwrap();
        paused.join().unwrap();
    });
    early.store_mut().pause_before_commit(None);
    // The earlier allocation is exported once it is committed.
    let mut store = open(&schema);
    let mut outbox = EngineOutbox::new(&mut store);
    let pin = archive.export_next(&mut outbox, 100).unwrap().unwrap();
    let (_, rows) = archive.read_pinned_batch(&pin).unwrap();
    assert_eq!(
        rows.iter().map(|e| e.event_id.as_str()).collect::<Vec<_>>(),
        ["race-early"]
    );
    assert!(archive.export_next(&mut outbox, 100).unwrap().is_none());
}

#[test]
#[ignore = "requires a fresh disposable PostgreSQL database"]
fn the_version_key_survives_a_restore_and_activation_and_differs_between_deployments() {
    use flow_store_api::{
        Intent,
        read::{self, VersionKey},
    };
    let key = |schema: &str| -> VersionKey {
        let mut store = open(schema);
        read::session(&mut store, Intent::Read, read::version_key).unwrap()
    };
    let (schema, other) = (fresh_schema("key"), fresh_schema("key"));
    let original = key(&schema);
    assert_ne!(original, key(&other));
    let mut engine = Engine::open(open(&schema)).unwrap();
    engine.deactivate().unwrap();
    let target = format!("{schema}_restored");
    open(&schema).restore_copy(&target).unwrap();
    let mut restored = Engine::open(open(&target)).unwrap();
    restored.validate_restore().unwrap();
    restored.activate_restored().unwrap();
    let digest = blob_digest(b"value");
    assert_eq!(key(&target).id(&digest), original.id(&digest));
    assert_ne!(key(&other).id(&digest), original.id(&digest));
}
