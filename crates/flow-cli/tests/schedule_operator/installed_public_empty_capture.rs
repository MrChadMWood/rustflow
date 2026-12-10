//! Public scheduled completion of a sealed orders window from a matching wheel.

use super::*;
use flow_core::capture_order::InitialBoundary;
use flow_model::native_task::Checkpoint;
use flow_runtime::orders_snapshot::{READER, STREAM, V1, V2, cursor, observe, schema};
use flow_store::{native_artifacts::LocalArtifacts, native_task::ScheduledEmptyCapture};

const NAMESPACE: &str = "workspace:r128:921aff948744423cb1710b8034272dee";
const TRIGGER: &str = "daily";
const KEY: &str = "schedule-tick-v1:86400";
const AFTER: u64 = 4;
const THROUGH: u64 = 7;

#[test]
#[ignore = "requires matching wheel RF_M405_INSTALLED_FLOW"]
fn wheel_installed_public_schedule_accepts_one_exact_empty_poll() {
    let flow = installed_flow();
    let scratch = scratch();
    let directory = scratch.0.clone();
    let source = directory.join("empty-orders.json");
    let changes = json!([{"seq":AFTER,"order":"A-17","quantity":2}]);
    let snapshot = json!({
        "stream":STREAM, "sealed_through":THROUGH, "columns":V2, "changes":changes,
    })
    .to_string();
    let snapshot_sha256 = blob_digest(snapshot.as_bytes());
    write_private(&source, snapshot.as_bytes());
    let predecessor = Checkpoint {
        revision: 1,
        cursor: Some(cursor(AFTER)),
    };
    let observed = observe(&source, &snapshot_sha256, &predecessor, AFTER, THROUGH).unwrap();
    assert!(observed.rows.is_none());
    let capture = observed.capture;
    let fixture = initialize_fixture_with_cut(
        scratch,
        NAMESPACE,
        DailyCivilSpec {
            last_day: 1,
            ..SPEC
        },
        utc_tzif(),
        |deployment| {
            ScheduledEmptyCapture {
                predecessor: &predecessor,
                capture: &capture,
            }
            .cut(
                deployment,
                TRIGGER,
                KEY,
                "capture-orders",
                &blob_digest(READER),
            )
            .unwrap()
        },
    );
    let cas = directory.join("cas");
    fs::DirBuilder::new().mode(0o700).create(&cas).unwrap();
    LocalArtifacts::initialize(&cas, NAMESPACE).unwrap();

    let first_source = directory.join("first-orders.json");
    let first_snapshot = json!({
        "stream":STREAM, "sealed_through":AFTER, "columns":V1, "changes":changes,
    })
    .to_string();
    write_private(&first_source, first_snapshot.as_bytes());
    let first = run(
        &flow,
        "capture",
        "poll",
        &directory,
        &[
            STREAM,
            "--snapshot",
            first_source.to_str().unwrap(),
            "--snapshot-sha256",
            &blob_digest(first_snapshot.as_bytes()),
            "--expect-revision",
            "0",
            "--after",
            "0",
            "--through",
            &AFTER.to_string(),
        ],
        true,
    );
    assert_eq!(first["status"], "accepted");
    assert_eq!(first["revision"], 1);
    assert_eq!(first["schema"], schema(&V1));
    assert_eq!(fixture.store.checkpoint(STREAM).unwrap(), predecessor);
    let backlog = fixture
        .store
        .capture_batches(STREAM, 1, 0, 2)
        .unwrap()
        .batches;
    let [batch] = backlog.as_slice() else {
        panic!("expected one earlier landing");
    };
    assert_eq!(first["commit"], batch.commit);

    let handoff = directory.join("handoff");
    fs::DirBuilder::new().mode(0o700).create(&handoff).unwrap();
    let mut profile = fixture.profile(
        &handoff,
        json!({"observed_utc":DAY,"page_days":1,"after_revision":0,"evaluation_limit":2}),
    );
    profile["empty_orders"] = json!({
        "snapshot":source, "snapshot_sha256":snapshot_sha256,
        "expected_revision":predecessor.revision, "after":AFTER, "through":THROUGH,
        "schema_version":2,
    });
    let path = directory.join("schedule.json");
    write_private(&path, profile.to_string().as_bytes());
    let schedule = |mode, ok| run(&flow, "schedule", mode, &path, &[], ok);
    let db = fixture.db.clone();
    let deployment = fixture.store.deployment().clone();
    let cut = fixture.cut.clone();
    drop(fixture.store);

    let durable = || {
        let [db, wal, journal] = scheduled_capture::durable_bytes(&directory);
        // A read-only SQLite connection can leave an empty WAL for locking.
        [db, wal.filter(|bytes| !bytes.is_empty()), journal]
    };
    let pristine = durable();
    // The decoded rows are identical; the raw snapshot itself must match.
    fs::write(&source, format!("{snapshot}\n")).unwrap();
    schedule("wake-once", false);
    assert_eq!(durable(), pristine);
    assert_eq!(
        schedule("resolve", true),
        json!({
            "acceptance":{"status":"inconclusive","result":null},
            "admission":{"status":"inconclusive","result":null},
            "capture_receipt":null,
        })
    );
    assert_eq!(fs::read_dir(&handoff).unwrap().count(), 0);
    fs::write(&source, &snapshot).unwrap();

    let wake = schedule("wake-once", true);
    assert_eq!(wake["status"], "admitted");
    assert_eq!(wake["evaluation"]["observed_utc"], DAY);
    assert_eq!(wake["selected"]["evaluation_id"], wake["evaluation"]["id"]);
    assert_eq!(wake["selected"]["request_key"], KEY);
    let id: InvocationId = serde_json::from_value(wake["selected"]["invocation"].clone()).unwrap();
    assert_eq!(cut.invocation(&id.run).unwrap().id, id);

    let read = SqliteTaskStore::open_read_only(&db).unwrap();
    let original = read
        .read_catalog_invocation(&id)
        .unwrap()
        .unwrap()
        .accepted
        .unwrap();
    let completion = &original.completion;
    assert_eq!(wake["capture_receipt"], json!(original));
    assert_eq!(completion.fence.invocation, id);
    assert_eq!(completion.fence.deployment, deployment);
    assert_eq!(completion.fence.epoch, 1);
    assert_eq!(completion.outcome, capture.outcome_digest().unwrap());
    assert_eq!(
        read.read_completed_empty_capture(
            STREAM,
            InitialBoundary {
                revision: 2,
                commit: &completion.commit,
            },
            &capture.window,
        )
        .unwrap()
        .as_ref(),
        Some(&original),
    );
    assert!(read.lookup_bundle(&completion.commit).unwrap().is_none());
    assert_eq!(
        read.checkpoint(STREAM).unwrap(),
        Checkpoint {
            revision: 2,
            cursor: Some(cursor(THROUGH)),
        }
    );
    assert_eq!(read.trigger_cursor(TRIGGER).unwrap().revision, 1);
    for revision in [1, 2] {
        assert_eq!(
            read.capture_batches(STREAM, revision, 0, 2)
                .unwrap()
                .batches,
            backlog,
        );
    }
    let accepted = read.read_accepted_catalog_run(&id.run, &[]).unwrap();
    let [task] = accepted.tasks.as_slice() else {
        panic!("expected one scheduled task");
    };
    assert_eq!(task.attempts.len(), 1);
    drop(read);

    let retained_bytes = durable();
    let commands =
        || ["wake.command", "occurrence.command"].map(|name| fs::read(handoff.join(name)).unwrap());
    let original_commands = commands();
    schedule("wake-once", false);
    fs::remove_file(&source).unwrap();
    assert_eq!(
        schedule("resolve", true),
        json!({
            "acceptance":{"status":"retained","result":wake["evaluation"]},
            "admission":{"status":"retained","result":wake["selected"]},
            "capture_receipt":wake["capture_receipt"],
        })
    );
    assert_eq!(durable(), retained_bytes);
    assert_eq!(commands(), original_commands);
}
