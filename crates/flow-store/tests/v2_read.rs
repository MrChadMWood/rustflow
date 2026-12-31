//! The shared v2 reader on SQLite: the reader conformance cases, and the
//! history Parquet export of an engine run through `HistoryArchive`, with a
//! publication whose acknowledgement is lost and replayed.

use flow_engine::conformance::reader::reader_cases;
use flow_engine::conformance::{Backend, Harness};
use flow_engine::{
    Engine, Envelope, Output, PlanSpec, RunRequest, Selector, SlotContract, Status, TaskSpec,
};
use flow_model::identity::blob_digest;
use flow_model::native_task::LossPolicy;
use flow_store::native_history::{EngineOutbox, HistoryArchive, HistoryOutbox};
use flow_store::v2::SqliteStore;
use flow_store_api::read::{self, Scope};
use flow_store_api::{Intent, StoreError, TriggerRule};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, Ordering};

struct Scratch(PathBuf);

impl Scratch {
    fn new(label: &str) -> Self {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let path = std::env::temp_dir().join(format!(
            "flow-v2-read-{label}-{}-{}",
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
}

#[test]
fn sqlite_store_passes_every_reader_conformance_case() {
    for (name, case) in reader_cases::<Sqlite>() {
        eprintln!("reader case: {name}");
        let scratch = Scratch::new("conformance");
        drop(SqliteStore::initialize(&scratch.database(), "deployment").unwrap());
        case(&mut Harness::new(Sqlite(scratch)));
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

/// Submit and complete `tasks` independent successes in run `run`.
fn run_tasks(engine: &mut Engine<SqliteStore>, run: &str, tasks: &[&str]) {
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
    let worker = engine.register_worker("w", "h").unwrap();
    for name in tasks {
        let id = flow_model::native_task::InvocationId {
            run: submitted.run.clone(),
            revision: submitted.revision.clone(),
            task: (*name).into(),
        };
        let admission = engine
            .claim(&worker, &Selector::only(&id), 60_000)
            .unwrap()
            .unwrap();
        engine
            .complete(&Envelope {
                fence: admission.fence.clone(),
                commit: format!("{run}-{name}"),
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
            })
            .unwrap();
    }
}

#[test]
fn engine_history_exports_parquet_batches_and_replays_a_lost_acknowledgement() {
    let scratch = Scratch::new("history");
    let archive_dir = scratch.0.join("archive");
    std::fs::create_dir(&archive_dir).unwrap();
    let mut engine =
        Engine::open(SqliteStore::initialize(&scratch.database(), "deployment").unwrap()).unwrap();
    run_tasks(&mut engine, "first", &["a", "b", "c"]);
    let archive = HistoryArchive::open(&archive_dir).unwrap();

    // Publish, then lose the acknowledgement.
    let mut store = SqliteStore::open(&scratch.database()).unwrap();
    let mut outbox = EngineOutbox::new(&mut store);
    let reserved = outbox.reserve_history(2).unwrap().unwrap();
    assert_eq!(reserved.events.len(), 2);
    let durable = archive.publish(&reserved).unwrap();
    // A later completion commits meanwhile; it is not part of the replay.
    run_tasks(&mut engine, "second", &["d"]);

    // Replay: the same logical batch is reserved and acknowledged.
    let mut outbox = EngineOutbox::new(&mut store);
    let pin = archive.export_next(&mut outbox, 100).unwrap().unwrap();
    assert_eq!(Some(&pin), durable.batch().manifest.as_ref());
    let stored = outbox.history_batch(&reserved.batch_id).unwrap().unwrap();
    assert_eq!(stored.events, reserved.events);
    assert_eq!(stored.manifest.as_ref(), Some(&pin));
    let (manifest, rows) = archive.read_pinned_batch(&pin).unwrap();
    assert_eq!(manifest.member_ids, ["first-a", "first-b"]);
    assert_eq!(rows, reserved.events);

    // The rest, in one more batch, then nothing.
    let next = archive.export_next(&mut outbox, 100).unwrap().unwrap();
    let (manifest, _) = archive.read_pinned_batch(&next).unwrap();
    assert_eq!(manifest.member_ids, ["first-c", "second-d"]);
    assert!(archive.export_next(&mut outbox, 100).unwrap().is_none());
    let snapshot = read::session(&mut store, Intent::Read, |s| {
        read::snapshot(s, Scope::Deployment, 100)
    })
    .unwrap()
    .unwrap();
    assert!(
        snapshot
            .events
            .iter()
            .all(|e| e.exported && e.batch.is_some())
    );
}

#[test]
fn the_reader_refuses_another_format_and_changes_nothing() {
    let scratch = Scratch::new("format");
    let path = scratch.database();
    drop(SqliteStore::initialize(&path, "deployment").unwrap());
    let mut store = SqliteStore::open(&path).unwrap();
    store
        .connection()
        .execute("DROP TRIGGER deployment_immutable", [])
        .unwrap();
    store
        .connection()
        .execute("UPDATE deployment SET format = 77", [])
        .unwrap();
    let before = std::fs::read(&path).unwrap();
    let refused = read::session(&mut store, Intent::Write, |s| {
        read::reserve_history(s, 10, &[])
    });
    assert!(
        matches!(refused, Err(StoreError::Format { .. })),
        "{refused:?}"
    );
    let refused = read::session(&mut store, Intent::Read, |s| {
        read::snapshot(s, Scope::Deployment, 10)
    });
    assert!(matches!(refused, Err(StoreError::Format { .. })));
    assert_eq!(std::fs::read(&path).unwrap(), before);
}

/// Concurrent first submissions race to create the deployment: an opener
/// never sees a half-initialized file, exactly one initializer links its
/// deployment, the others fail without leaving a file, and every opener
/// then reads that one deployment.
#[test]
fn concurrent_initializers_link_one_whole_deployment() {
    let scratch = Scratch::new("init-race");
    let path = scratch.database();
    let barrier = std::sync::Barrier::new(8);
    let outcomes: Vec<(bool, bool)> = std::thread::scope(|scope| {
        let workers: Vec<_> = (0..8)
            .map(|index| {
                let (path, barrier) = (&path, &barrier);
                scope.spawn(move || {
                    barrier.wait();
                    if index % 2 == 0 {
                        let created = SqliteStore::initialize(path, "deployment").is_ok();
                        (true, created)
                    } else {
                        // An opener that finds a file finds a whole deployment.
                        let opened = !path.exists() || SqliteStore::open_read_only(path).is_ok();
                        (false, opened)
                    }
                })
            })
            .collect();
        workers.into_iter().map(|w| w.join().unwrap()).collect()
    });
    let created = outcomes.iter().filter(|(init, ok)| *init && *ok).count();
    assert_eq!(created, 1, "{outcomes:?}");
    assert!(
        outcomes.iter().all(|(init, ok)| *init || *ok),
        "{outcomes:?}"
    );
    SqliteStore::open(&path).unwrap();
    let left: Vec<_> = std::fs::read_dir(&scratch.0)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .filter(|name| name.to_string_lossy().contains(".init-"))
        .collect();
    assert!(left.is_empty(), "staged files left: {left:?}");
}
