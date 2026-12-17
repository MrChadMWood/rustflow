use super::*;
use crate::test_scratch::Scratch;
use flow_model::identity::blob_digest;

mod bundle;
mod cancellation;
mod claim_race;
mod discovery;
mod placement;

#[cfg(target_os = "linux")]
#[test]
fn checked_scope_ddl_extends_only_the_stock_linux_schema() {
    const FORMER_SCOPE: &str = "CREATE TABLE ordered_capture_scope (
    scope TEXT PRIMARY KEY CHECK (length(scope) = 71),
    source TEXT NOT NULL CHECK (length(source) BETWEEN 1 AND 128),
    policy TEXT NOT NULL CHECK (length(policy) = 71),
    initial_revision INTEGER NOT NULL CHECK (initial_revision > 0),
    initial_commit TEXT NOT NULL REFERENCES source_capture (commit_id)
) STRICT, WITHOUT ROWID";
    const BASE_INTENT: &str = "CREATE TABLE trigger_request_intent (
    position INTEGER PRIMARY KEY AUTOINCREMENT CHECK (position > 0),
    trigger_key TEXT NOT NULL,
    request_key TEXT NOT NULL,
    payload BLOB NOT NULL CHECK (length(payload) BETWEEN 1 AND 4096),
    pending INTEGER NOT NULL DEFAULT 1 CHECK (pending IN (0, 1)),
    UNIQUE (trigger_key, request_key)
) STRICT";
    let ddl = |conn: &Connection, table: &str| -> String {
        conn.query_row(
            "SELECT sql FROM sqlite_schema WHERE name = ?1",
            [table],
            |row| row.get(0),
        )
        .unwrap()
    };
    let base = Connection::open_in_memory().unwrap();
    base.execute_batch(SCHEMA).unwrap(); // Also the non-Linux installer.
    assert_eq!(ddl(&base, "ordered_capture_scope"), FORMER_SCOPE);
    assert_eq!(ddl(&base, "trigger_request_intent"), BASE_INTENT);

    let scratch = Scratch::new("checked-scope-storage-format");
    for (schema, marker) in [
        (NativeSchema::FreshnessFixture, 76),
        (NativeSchema::SensorFixture, 77),
        (NativeSchema::Configured, ORDINARY_FORMAT_VERSION),
    ] {
        let path = scratch.path().join(format!("{marker}.sqlite"));
        drop(SqliteTaskStore::initialize_schema(&path, "deployment", schema).unwrap());
        // Reopening runs the exact owned sqlite_schema comparison.
        let reopened =
            SqliteTaskStore::load_existing_schema(connect(&path).unwrap(), schema).unwrap();
        let actual: i32 = reopened
            .conn
            .pragma_query_value(None, "user_version", |row| row.get(0))
            .unwrap();
        assert_eq!(actual, marker);
        let scope = ddl(&reopened.conn, "ordered_capture_scope");
        let intent = ddl(&reopened.conn, "trigger_request_intent");
        let deployment = ddl(&reopened.conn, "deployment");
        let has_capture_clock: bool = reopened
            .conn
            .query_row(
                "SELECT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'capture_landing_clock')",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            has_capture_clock,
            matches!(schema, NativeSchema::Configured)
        );
        if matches!(schema, NativeSchema::Configured) {
            assert!(deployment.contains("ordinary_input_bindings BLOB"));
            assert!(scope.contains("check_commit TEXT REFERENCES accepted (commit_id)"));
            assert!(scope.contains("check_pin TEXT"));
            assert!(intent.contains("skip_evaluation_id TEXT"));
            assert!(intent.contains("skip_reason TEXT"));
        } else {
            assert!(!deployment.contains("ordinary_input_bindings"));
            assert_eq!(scope, FORMER_SCOPE);
            assert_eq!(intent, BASE_INTENT);
            trigger::validate_schedule_history(&reopened.conn, "deployment").unwrap();
        }
    }

    let former_stock = scratch.path().join("80.sqlite");
    let conn = Connection::open(&former_stock).unwrap();
    let journal: String = conn
        .query_row("PRAGMA journal_mode = WAL", [], |r| r.get(0))
        .unwrap();
    assert_eq!(journal, "wal");
    let schema = ordinary_deferral::schema(SCHEMA.to_owned()).unwrap();
    let schema = mapped_admission::schema(schema).unwrap();
    let schema = ordered_consumption::checked_scope_schema(schema).unwrap();
    conn.execute_batch(&schema).unwrap();
    conn.pragma_update(None, "application_id", APPLICATION_ID)
        .unwrap();
    assert_eq!(ddl(&conn, "trigger_request_intent"), BASE_INTENT);
    for marker in [80, 83, ORDINARY_FORMAT_VERSION] {
        // Even relabelling an old Linux schema as the stock format cannot make it open.
        conn.pragma_update(None, "user_version", marker).unwrap();
        assert!(matches!(
            SqliteTaskStore::open(&former_stock),
            Err(CommandError::Format)
        ));
        assert!(matches!(
            SqliteTaskStore::open_read_only(&former_stock),
            Err(CommandError::Format)
        ));
    }

    let previous = scratch.path().join("81.sqlite");
    let conn = Connection::open(&previous).unwrap();
    assert_eq!(
        conn.query_row("PRAGMA journal_mode = WAL", [], |row| row
            .get::<_, String>(0))
            .unwrap(),
        "wal"
    );
    let schema = trigger::catalog::disposition::schema(schema).unwrap();
    conn.execute_batch(&schema).unwrap();
    conn.pragma_update(None, "application_id", APPLICATION_ID)
        .unwrap();
    for marker in [81, 82, 83, ORDINARY_FORMAT_VERSION] {
        conn.pragma_update(None, "user_version", marker).unwrap();
        assert!(matches!(
            SqliteTaskStore::open(&previous),
            Err(CommandError::Format)
        ));
        assert!(matches!(
            SqliteTaskStore::open_read_only(&previous),
            Err(CommandError::Format)
        ));
    }

    // Format 84 had the same capture envelope, but lacked the committed clock.
    let clockless = scratch.path().join("84.sqlite");
    let conn = Connection::open(&clockless).unwrap();
    conn.execute_batch("PRAGMA journal_mode = WAL;").unwrap();
    conn.execute_batch(&preview_retry::stock_schema(schema).unwrap())
        .unwrap();
    conn.execute_batch(ordinary_inputs::SCHEMA).unwrap();
    conn.pragma_update(None, "application_id", APPLICATION_ID)
        .unwrap();
    for marker in [84, 85, ORDINARY_FORMAT_VERSION] {
        conn.pragma_update(None, "user_version", marker).unwrap();
        assert!(matches!(
            SqliteTaskStore::open_read_only(&clockless),
            Err(CommandError::Format)
        ));
    }
}

#[cfg(target_os = "linux")]
#[test]
fn private_sensor_schema_remains_exact_beside_stock_deferral() {
    if !SqliteTaskStore::SUPPORTS_ORDINARY_DEFERRAL {
        return;
    }
    let scratch = Scratch::new("native-sensor-schema-isolation");
    let path = scratch.path().join("sensor.db");
    let schema = NativeSchema::SensorFixture;
    let fixture = SqliteTaskStore::initialize_schema(&path, "deployment", schema).unwrap();
    assert_eq!(schema.version().unwrap(), 77);
    assert!(
        !fixture
            .conn
            .query_row(
                "SELECT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'ordinary_deferral')",
                [],
                |row| row.get::<_, bool>(0),
            )
            .unwrap()
    );
    assert!(matches!(
        SqliteTaskStore::open(&path),
        Err(CommandError::Format)
    ));
    drop(SqliteTaskStore::load_existing_schema(connect(&path).unwrap(), schema).unwrap());
    fixture
        .conn
        .pragma_update(None, "user_version", FORMAT_VERSION)
        .unwrap();
    assert!(matches!(
        SqliteTaskStore::open(&path),
        Err(CommandError::Format)
    ));
}

#[test]
fn read_only_open_reads_live_wal_and_refuses_task_writes() {
    let scratch = Scratch::new("native-read-only");
    let path = scratch.path().join("tasks.db");
    let mut writer = SqliteTaskStore::initialize(&path, "deployment").unwrap();
    writer
        .conn
        .pragma_update(None, "wal_autocheckpoint", 0)
        .unwrap();
    let persisted = submit(&mut writer, "persisted", LossPolicy::Hold);

    let mut reader = SqliteTaskStore::open_read_only(&path).unwrap();
    assert!(reader.conn.is_readonly(rusqlite::MAIN_DB).unwrap());
    assert_eq!(reader.deployment(), writer.deployment());
    assert_eq!(
        reader.ready(None, 10).unwrap().ready,
        std::slice::from_ref(&persisted.id)
    );

    let mut refused = persisted;
    refused.id.task = "refused".into();
    assert!(matches!(
        reader.submit(&refused),
        Err(CommandError::Sqlite(error)) if error.sqlite_error_code() == Some(rusqlite::ErrorCode::ReadOnly)
    ));
    assert_eq!(writer.ready(None, 10).unwrap().ready.len(), 1);
    writer.submit(&refused).unwrap();
    assert_eq!(reader.ready(None, 10).unwrap().ready[1], refused.id);
}

#[test]
fn read_only_open_rejects_bad_markers_and_non_wal_without_changing_them() {
    let scratch = Scratch::new("native-read-only-format");
    for (name, app, version, mode) in [
        ("foreign-application", 0, FORMAT_VERSION, "wal"),
        // Format 69 has the same SQL schema but may retain named origin v1 pins.
        ("named-origin-v1-format", APPLICATION_ID, 69, "wal"),
        ("rollback-journal", APPLICATION_ID, FORMAT_VERSION, "delete"),
    ] {
        let path = scratch.path().join(name);
        let store = SqliteTaskStore::initialize(&path, "deployment").unwrap();
        store
            .conn
            .pragma_update(None, "application_id", app)
            .unwrap();
        store
            .conn
            .pragma_update(None, "user_version", version)
            .unwrap();
        assert_eq!(
            store
                .conn
                .pragma_update_and_check(None, "journal_mode", mode, |r| r.get::<_, String>(0))
                .unwrap(),
            mode
        );
        drop(store);

        assert!(
            matches!(
                SqliteTaskStore::open_read_only(&path),
                Err(CommandError::Format)
            ),
            "{name}"
        );
        assert!(
            matches!(SqliteTaskStore::open(&path), Err(CommandError::Format)),
            "{name}"
        );
        let conn = Connection::open(&path).unwrap();
        assert_eq!(
            conn.pragma_query_value(None, "application_id", |r| r.get::<_, i32>(0))
                .unwrap(),
            app
        );
        assert_eq!(
            conn.pragma_query_value(None, "user_version", |r| r.get::<_, i32>(0))
                .unwrap(),
            version
        );
        assert_eq!(
            conn.pragma_query_value(None, "journal_mode", |r| r.get::<_, String>(0))
                .unwrap(),
            mode
        );
    }
}

#[test]
fn read_only_open_rejects_missing_database_without_creating_it() {
    let scratch = Scratch::new("native-read-only-missing");
    let path = scratch.path().join("absent.db");
    assert!(matches!(
        SqliteTaskStore::open_read_only(&path),
        Err(CommandError::Sqlite(_))
    ));
    assert_eq!(std::fs::read_dir(scratch.path()).unwrap().count(), 0);
}

#[cfg(unix)]
#[test]
fn read_only_open_rejects_symlink_to_valid_native_database() {
    let scratch = Scratch::new("native-read-only-symlink");
    let path = scratch.path().join("tasks.db");
    let link = scratch.path().join("link.db");
    drop(SqliteTaskStore::initialize(&path, "deployment").unwrap());
    std::os::unix::fs::symlink(&path, &link).unwrap();
    assert!(matches!(
        SqliteTaskStore::open_read_only(&link),
        Err(CommandError::Sqlite(_))
    ));
    assert!(SqliteTaskStore::open_read_only(&path).is_ok());
}

#[test]
fn ready_sweep_bounds_blocked_pages_and_revisits_newly_unblocked_work() {
    let scratch = Scratch::new("ready-sweep");
    let path = scratch.path().join("tasks.db");
    let mut writer = SqliteTaskStore::initialize(&path, "deployment").unwrap();
    let parent = submit(&mut writer, "parent", LossPolicy::Hold);
    let worker = writer.register_worker("producer").unwrap();
    let admitted = writer.claim(&parent.id, &worker, 60_000).unwrap().unwrap();
    let edges = [parent.id.task.clone()];
    for number in 0..96 {
        let mut child = parent.clone();
        child.id.task = format!("blocked-{number:03}");
        writer.submit_after(&child, None, &edges).unwrap();
    }
    let independent = submit(&mut writer, "unrelated", LossPolicy::Hold);
    let observed = SqliteTaskStore::open(&path).unwrap();

    let mut after = None;
    for i in ["blocked-031", "blocked-063", "blocked-095"] {
        let page = observed.ready(after.as_ref(), 32).unwrap();
        assert_eq!(page.scanned, 32);
        assert!(page.ready.is_empty());
        after = page.next;
        assert_eq!(after.as_ref().unwrap().task, i);
    }
    // An acceptance behind our cursor must not force rewinding or hide the tail.
    writer
        .complete(&completion(admitted, "parent-commit"))
        .unwrap();
    let tail = observed.ready(after.as_ref(), 32).unwrap();
    assert_eq!(tail.scanned, 1);
    assert_eq!(tail.ready, [independent.id]);
    assert_eq!(tail.next, None);
    let first = SqliteTaskStore::open(&path)
        .unwrap()
        .ready(None, 32)
        .unwrap();
    assert_eq!(first.scanned, 32);
    assert_eq!(first.ready.len(), 32);
    assert_eq!(first.ready[0].task, "blocked-000");

    let sql = format!("EXPLAIN QUERY PLAN {}", include_str!("ready.sql"));
    let mut plan = observed.conn.prepare(&sql).unwrap();
    let details = plan
        .query_map(params!["", "", "", 32, Option::<&str>::None], |row| {
            row.get::<_, String>(3)
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert!(
        details.iter().any(|step| step.contains("invocation_ready")),
        "{details:?}"
    );
}

#[test]
fn required_success_stays_pinned_across_reopen() {
    let scratch = Scratch::new("native-predecessors");
    let path = scratch.path().join("tasks.db");
    let mut store = SqliteTaskStore::initialize(&path, "deployment").unwrap();
    let parent = submit(&mut store, "parent", LossPolicy::Hold);
    let mut child = parent.clone();
    child.id.task = "child".into();
    let mut other_revision = parent.clone();
    other_revision.id.revision = "v2".into();
    store.submit(&other_revision).unwrap();
    let edges = [parent.id.task.clone()];
    store.submit_after(&child, None, &edges).unwrap();
    store.submit_after(&child, None, &edges).unwrap();
    assert!(matches!(
        store.submit(&child),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        store.submit_after(&parent, None, &edges),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    let worker = store.register_worker("producer").unwrap();
    let different = store
        .claim(&other_revision.id, &worker, 60_000)
        .unwrap()
        .unwrap();
    store.complete(&completion(different, "other")).unwrap();
    let mut observer = SqliteTaskStore::open(&path).unwrap();
    let reader = observer.register_worker("consumer").unwrap();
    assert_eq!(
        observer.ready(None, 2).unwrap().ready,
        std::slice::from_ref(&parent.id)
    );
    assert!(
        observer
            .claim(&child.id, &reader, 60_000)
            .unwrap()
            .is_none()
    );
    let parent = store.claim(&parent.id, &worker, 60_000).unwrap().unwrap();
    let exact = completion(parent, "right");
    store.complete(&exact).unwrap();
    drop(store);
    drop(observer);
    let mut observer = SqliteTaskStore::open(&path).unwrap();
    assert_eq!(
        observer.ready(None, 1).unwrap().ready,
        std::slice::from_ref(&child.id)
    );
    let admitted = observer.claim(&child.id, &reader, 60_000).unwrap().unwrap();
    assert_eq!(admitted.fence.epoch, 1);
    assert_eq!(
        admitted.predecessors,
        [PredecessorEvidence {
            task: "parent".into(),
            commit: exact.commit,
            outcome: exact.outcome
        }]
    );
}

fn submit(store: &mut SqliteTaskStore, task: &str, loss_policy: LossPolicy) -> Invocation {
    let invocation = Invocation {
        id: InvocationId {
            run: "one-run".into(),
            revision: "v1".into(),
            task: task.into(),
        },
        definition: blob_digest(task.as_bytes()),
        inputs: blob_digest(b"pinned-input"),
        output_contract: blob_digest(b"output-contract"),
        loss_policy,
    };
    store.submit(&invocation).unwrap();
    invocation
}

fn completion(admission: Admission, commit: &str) -> Completion {
    Completion {
        fence: admission.fence,
        commit: commit.into(),
        status: OutcomeStatus::Succeeded,
        outcome: blob_digest(b"null"),
    }
}

#[cfg(target_os = "linux")]
#[test]
fn catalog_read_keeps_the_transaction_cut_across_concurrent_acceptance() {
    let scratch = Scratch::new("native-catalog-cut");
    let path = scratch.path().join("tasks.db");
    let mut writer = SqliteTaskStore::initialize(&path, "deployment").unwrap();
    let worker = writer.register_worker("worker").unwrap();
    let mut accepted = Vec::new();
    for task in ["a", "b"] {
        let invocation = submit(&mut writer, task, LossPolicy::Hold);
        let claim = writer
            .claim(&invocation.id, &worker, 60_000)
            .unwrap()
            .unwrap();
        accepted.push(completion(claim, task));
    }
    writer.complete(&accepted[0]).unwrap();
    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    let tx = reader.conn.unchecked_transaction().unwrap();
    require_active(&tx, &reader.deployment).unwrap();
    writer.complete(&accepted[1]).unwrap();
    // The separate connection committed after the read snapshot was pinned.
    let pinned = reader
        .read_accepted_catalog_at(&tx, "one-run", &[], 0)
        .unwrap();
    assert_eq!(pinned.tasks.len(), 1);
    assert_eq!(pinned.tasks[0].receipt.completion, accepted[0]);
    tx.commit().unwrap();
    let fresh = reader.read_accepted_catalog_run("one-run", &[]).unwrap();
    assert_eq!(fresh.tasks.len(), 2);
    assert_eq!(fresh.tasks[1].receipt.completion, accepted[1]);
}

#[cfg(target_os = "linux")]
#[test]
fn catalog_archive_ack_visibility_stays_at_native_read_cut() {
    use crate::native_history::{HistoryArchive, HistoryOutbox};
    let scratch = Scratch::new("catalog-archive-cut");
    let path = scratch.path().join("tasks.db");
    let mut writer = SqliteTaskStore::initialize(&path, "deployment").unwrap();
    let worker = writer.register_worker("worker").unwrap();
    let i = submit(&mut writer, "a", LossPolicy::Hold);
    let claim = writer.claim(&i.id, &worker, 60_000).unwrap().unwrap();
    writer.complete(&completion(claim, "a")).unwrap();
    let reserved = writer.reserve_history(1).unwrap().unwrap();
    let archive = HistoryArchive::open(scratch.path()).unwrap();
    let published = archive.publish(&reserved).unwrap();
    let ids = [reserved.batch_id.clone()];
    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    let tx = reader.conn.unchecked_transaction().unwrap();
    require_active(&tx, &reader.deployment).unwrap();
    let mut pinned = reader
        .read_accepted_catalog_at(&tx, "one-run", &[], 0)
        .unwrap();
    // Exact bytes already exist on disk; ACK is a distinct SQL commit.
    writer.acknowledge_history(&published).unwrap();
    assert!(
        reader
            .read_catalog_batches_at(&tx, &mut pinned, &ids)
            .is_err()
    );
    assert!(pinned.archives.is_empty());
    tx.commit().unwrap();
    let fresh = reader
        .read_accepted_catalog_run_with_batches("one-run", &[], &ids)
        .unwrap();
    assert_eq!(fresh.archives, [published.batch().clone()]);
    assert!(
        !archive
            .read_acknowledged_manifest(&fresh.archives[0])
            .unwrap()
            .is_empty()
    );

    // A wholly valid, acknowledged batch belonging to another run is not
    // evidence for this selection.
    let mut other = i;
    other.id.run = "other-run".into();
    writer.submit(&other).unwrap();
    let claim = writer.claim(&other.id, &worker, 60_000).unwrap().unwrap();
    writer.complete(&completion(claim, "b")).unwrap();
    let foreign = writer.reserve_history(1).unwrap().unwrap();
    writer
        .acknowledge_history(&archive.publish(&foreign).unwrap())
        .unwrap();
    assert!(
        reader
            .read_accepted_catalog_run_with_batches("one-run", &[], &[foreign.batch_id])
            .is_err()
    );
}

#[test]
fn pinned_inputs_and_durable_bounded_discovery() {
    let scratch = Scratch::new("native-discovery");
    let path = scratch.path().join("tasks.db");
    let mut store = SqliteTaskStore::initialize(&path, "deployment").unwrap();
    let a = submit(&mut store, "a", LossPolicy::RetrySafe);
    let b = submit(&mut store, "b", LossPolicy::Hold);
    store.submit(&a).unwrap();
    let mut changed = a.clone();
    changed.inputs = blob_digest(b"different");
    assert!(matches!(
        store.submit(&changed),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    drop(store);

    let mut second = SqliteTaskStore::open(&path).unwrap();
    assert_eq!(
        second.ready(None, 1).unwrap().ready,
        std::slice::from_ref(&a.id)
    );
    assert_eq!(second.ready(Some(&a.id), 1).unwrap().ready, [b.id]);
    let old_worker = second.register_worker("same-name").unwrap();
    let new_worker = second.register_worker("same-name").unwrap();
    assert_ne!(old_worker, new_worker);
    assert!(matches!(
        second.claim(&a.id, "unregistered", 10),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    let admitted = second.claim(&a.id, &new_worker, 60_000).unwrap().unwrap();
    assert_eq!(admitted.invocation, a);
    assert_eq!(admitted.fence.worker_incarnation, new_worker);
}

#[test]
fn completion_rollback_and_exact_receipt_replay() {
    let scratch = Scratch::new("native-atomic");
    let path = scratch.path().join("tasks.db");
    let mut store = SqliteTaskStore::initialize(&path, "deployment").unwrap();
    let invocation = submit(&mut store, "a", LossPolicy::RetrySafe);
    let worker = store.register_worker("worker").unwrap();
    let admitted = store
        .claim(&invocation.id, &worker, 60_000)
        .unwrap()
        .unwrap();
    let request = completion(admitted, "commit-a");
    // Fail after the receipt insert but before the transaction can accept it.
    store
        .conn
        .execute_batch(
            "CREATE TEMP TRIGGER fail_accept BEFORE UPDATE ON invocation
        WHEN new.state = 'accepted' BEGIN SELECT RAISE(ABORT, 'injected failure'); END;",
        )
        .unwrap();
    assert!(matches!(
        store.complete(&request),
        Err(CommandError::Sqlite(_))
    ));
    assert_eq!(store.lookup(&request.commit).unwrap(), None);
    assert!(store.pending_outcomes(1).unwrap().is_empty());
    store.renew(&request.fence, 60_000).unwrap();
    store
        .conn
        .execute_batch("DROP TRIGGER fail_accept")
        .unwrap();
    let _discarded_ack = store.complete(&request).unwrap();
    drop(store);

    let mut reader = SqliteTaskStore::open(&path).unwrap();
    let receipt = reader.lookup(&request.commit).unwrap().unwrap();
    assert_eq!(receipt.completion, request);
    assert_eq!(reader.complete(&request).unwrap(), receipt);
    let mut changed = request.clone();
    changed.outcome = blob_digest(b"false");
    assert!(matches!(
        reader.complete(&changed),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    changed.commit = "new-commit".into();
    assert!(matches!(
        reader.complete(&changed),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert_eq!(reader.lookup(&request.commit).unwrap(), Some(receipt));
}

#[test]
fn pending_outcomes_survive_reopen_and_do_not_use_a_watermark() {
    let scratch = Scratch::new("native-outbox");
    let path = scratch.path().join("tasks.db");
    let mut writer = SqliteTaskStore::initialize(&path, "deployment").unwrap();
    let high = submit(&mut writer, "first", LossPolicy::Hold);
    let low = submit(&mut writer, "second", LossPolicy::Hold);
    let worker = writer.register_worker("worker").unwrap();
    let high = completion(
        writer.claim(&high.id, &worker, 60_000).unwrap().unwrap(),
        "z-first",
    );
    let low = completion(
        writer.claim(&low.id, &worker, 60_000).unwrap().unwrap(),
        "a-second",
    );
    writer.complete(&high).unwrap();
    let mut sink = SqliteTaskStore::open(&path).unwrap();
    assert_eq!(sink.pending_outcomes(1).unwrap(), ["z-first"]);
    writer.complete(&low).unwrap();
    assert!(sink.acknowledge_outcome("z-first").unwrap());
    drop(sink);

    let mut sink = SqliteTaskStore::open(&path).unwrap();
    assert!(sink.acknowledge_outcome("z-first").unwrap());
    assert!(!sink.acknowledge_outcome("never-accepted").unwrap());
    assert_eq!(sink.pending_outcomes(1).unwrap(), ["a-second"]);
    assert_eq!(sink.lookup("a-second").unwrap().unwrap().completion, low);
    assert!(sink.acknowledge_outcome("a-second").unwrap());
    assert_eq!(writer.complete(&high).unwrap().completion, high);
    assert!(
        sink.pending_outcomes(1).unwrap().is_empty(),
        "replay must not re-enqueue delivery"
    );
    assert_eq!(sink.lookup("z-first").unwrap().unwrap().completion, high);
}

#[test]
fn expired_retry_fenced_and_held_work_does_not_block_others() {
    let scratch = Scratch::new("native-recovery");
    let path = scratch.path().join("tasks.db");
    let mut store = SqliteTaskStore::initialize(&path, "deployment").unwrap();
    let retry = submit(&mut store, "retry", LossPolicy::RetrySafe);
    let held = submit(&mut store, "held", LossPolicy::Hold);
    let other = submit(&mut store, "other", LossPolicy::Hold);
    let worker = store.register_worker("lost").unwrap();
    let old = store.claim(&retry.id, &worker, 60_000).unwrap().unwrap();
    store.claim(&held.id, &worker, 60_000).unwrap().unwrap();
    assert_eq!(
        store.recover_expired(&retry.id).unwrap(),
        Recovery::NotExpired
    );
    // Force the time predicate without sleeping or treating process death as proof.
    store
        .conn
        .execute("UPDATE attempt SET deadline = 0", [])
        .unwrap();
    let stale = completion(old.clone(), "old");
    assert!(matches!(
        store.complete(&stale),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    drop(store);

    let mut second = SqliteTaskStore::open(&path).unwrap();
    assert_eq!(second.expired(1).unwrap(), std::slice::from_ref(&held.id));
    assert_eq!(second.recover_expired(&held.id).unwrap(), Recovery::Held);
    assert_eq!(second.expired(1).unwrap(), std::slice::from_ref(&retry.id));
    assert_eq!(second.recover_expired(&retry.id).unwrap(), Recovery::Ready);
    assert!(second.expired(1).unwrap().is_empty());
    let worker = second.register_worker("replacement").unwrap();
    assert_eq!(second.recover_expired(&held.id).unwrap(), Recovery::Held);
    assert!(second.claim(&held.id, &worker, 60_000).unwrap().is_none());
    let replacement = second.claim(&retry.id, &worker, 60_000).unwrap().unwrap();
    assert_eq!(replacement.fence.epoch, old.fence.epoch + 1);
    assert_ne!(replacement.fence.attempt, old.fence.attempt);
    assert!(matches!(
        second.renew(&stale.fence, 60_000),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert!(matches!(
        second.complete(&stale),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    let other = second.claim(&other.id, &worker, 60_000).unwrap().unwrap();
    second.complete(&completion(other, "other")).unwrap();
    let accepted = completion(replacement, "replacement");
    second.complete(&accepted).unwrap();
    assert!(matches!(
        second.complete(&stale),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert_eq!(
        second.lookup("replacement").unwrap().unwrap().completion,
        accepted
    );
}

#[test]
fn corrupt_pins_cannot_authorize_dispatch() {
    let scratch = Scratch::new("native-pins");
    let path = scratch.path().join("tasks.db");
    let mut store = SqliteTaskStore::initialize(&path, "deployment").unwrap();
    let invocation = submit(&mut store, "a", LossPolicy::Hold);
    let worker = store.register_worker("worker").unwrap();
    store
        .conn
        .execute("UPDATE invocation SET inputs = 'not-a-digest'", [])
        .unwrap();
    assert!(matches!(
        store.claim(&invocation.id, &worker, 60_000),
        Err(CommandError::Format)
    ));
    let attempts: i64 = store
        .conn
        .query_row("SELECT count(*) FROM attempt", [], |r| r.get(0))
        .unwrap();
    assert_eq!(attempts, 0);
    store
        .conn
        .execute("UPDATE invocation SET inputs = ?1", [&invocation.inputs])
        .unwrap();
    assert_eq!(
        store
            .claim(&invocation.id, &worker, 60_000)
            .unwrap()
            .unwrap()
            .fence
            .epoch,
        1
    );
}

#[test]
fn independently_opened_handles_recheck_deployment_before_writes() {
    let scratch = Scratch::new("native-deployment");
    let path = scratch.path().join("tasks.db");
    let mut original = SqliteTaskStore::initialize(&path, "deployment").unwrap();
    let invocation = submit(&mut original, "a", LossPolicy::Hold);
    let worker = original.register_worker("worker").unwrap();
    let request = completion(
        original
            .claim(&invocation.id, &worker, 60_000)
            .unwrap()
            .unwrap(),
        "commit-a",
    );
    original.complete(&request).unwrap();
    let mut other = SqliteTaskStore::open(&path).unwrap();
    assert_eq!(
        other
            .conn
            .pragma_query_value(None, "synchronous", |r| r.get::<_, i32>(0))
            .unwrap(),
        2
    );
    assert_eq!(
        other
            .conn
            .pragma_query_value(None, "foreign_keys", |r| r.get::<_, i32>(0))
            .unwrap(),
        1
    );
    original
        .conn
        .execute("UPDATE deployment SET active = 0", [])
        .unwrap();
    assert!(matches!(
        other.register_worker("next"),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));
    assert_eq!(
        other.lookup(&request.commit).unwrap().unwrap().completion,
        request
    );
    original
        .conn
        .execute(
            "UPDATE deployment SET active = 1, incarnation = 'different'",
            [],
        )
        .unwrap();
    assert!(matches!(
        other.submit(&invocation),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));
    let mut fresh = SqliteTaskStore::open(&path).unwrap();
    assert_ne!(fresh.deployment(), other.deployment());
    assert!(matches!(
        fresh.claim(&invocation.id, &worker, 60_000),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
}
