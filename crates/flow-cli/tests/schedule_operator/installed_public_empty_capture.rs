//! Public scheduled completion of a sealed orders window from a matching wheel.

use super::*;
use flow_core::capture_order::InitialBoundary;
use flow_model::native_task::Checkpoint;
use flow_runtime::orders_snapshot::{READER, STREAM, V1, V2, cursor, observe, schema};
use flow_store::native_task::ScheduledEmptyCapture;

const TRIGGER: &str = "daily";
const KEY: &str = "schedule-tick-v1:86400";
const AFTER: u64 = 4;
const THROUGH: u64 = 7;

#[test]
#[ignore = "requires matching wheel RF_M405_INSTALLED_FLOW"]
fn wheel_installed_public_schedule_accepts_one_exact_empty_poll() {
    provision_and_poll(&installed_flow(), "schedule");
}

#[test]
fn native_schedule_provisions_and_accepts_one_exact_empty_poll() {
    provision_and_poll(
        Path::new(env!("CARGO_BIN_EXE_flow-local")),
        "__daily_schedule_operator",
    );
}

fn provision_and_poll(flow: &Path, group: &str) {
    let scratch = scratch();
    let directory = scratch.0.join("orders");
    let initialized = run(flow, "capture", "init", &directory, &[], true);
    assert_eq!(initialized["status"], "initialized");
    let db = directory.join("native.sqlite");
    let reader = SqliteTaskStore::open_read_only(&db).unwrap();
    let deployment = reader.deployment().clone();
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
    let cut = ScheduledEmptyCapture {
        predecessor: &predecessor,
        capture: &capture,
    }
    .cut(
        &deployment,
        TRIGGER,
        KEY,
        "capture-orders",
        &blob_digest(READER),
    )
    .unwrap();

    let first_source = directory.join("first-orders.json");
    let first_snapshot = json!({
        "stream":STREAM, "sealed_through":AFTER, "columns":V1, "changes":changes,
    })
    .to_string();
    write_private(&first_source, first_snapshot.as_bytes());
    let digest = blob_digest(first_snapshot.as_bytes());
    let through = AFTER.to_string();
    let source_path = first_source.to_str().unwrap();
    let first = if group == "schedule" {
        run(
            flow,
            "capture",
            "poll",
            &directory,
            &[
                STREAM,
                "--snapshot",
                source_path,
                "--snapshot-sha256",
                &digest,
                "--expect-revision",
                "0",
                "--after",
                "0",
                "--through",
                &through,
            ],
            true,
        )
    } else {
        run(
            flow,
            "capture",
            "poll",
            &directory,
            &[source_path, STREAM, "0", "0", &through, &digest],
            true,
        )
    };
    assert_eq!(first["status"], "accepted");
    assert_eq!(first["revision"], 1);
    assert_eq!(first["schema"], schema(&V1));
    assert_eq!(reader.checkpoint(STREAM).unwrap(), predecessor);
    let backlog = reader.capture_batches(STREAM, 1, 0, 2).unwrap().batches;
    let [batch] = backlog.as_slice() else {
        panic!("expected one earlier landing");
    };
    assert_eq!(first["commit"], batch.commit);

    let handoff = directory.join("handoff");
    fs::DirBuilder::new().mode(0o700).create(&handoff).unwrap();
    let profile = json!({
        "version":1, "native_db":db, "commands_dir":handoff,
        "namespace":deployment.namespace, "incarnation":deployment.incarnation, "trigger":TRIGGER,
        "first_day":1, "last_day":1, "second_of_day":0, "max_lateness_seconds":0,
        "tzif":utc_tzif(), "horizon_start_utc":-DAY, "horizon_end_utc":9*DAY,
        "task":cut.task, "definition":cut.definition,
        "wake":{"observed_utc":DAY,"page_days":1,"after_revision":0,"evaluation_limit":2},
        "empty_orders":{
            "request_key":KEY, "snapshot":source, "snapshot_sha256":snapshot_sha256,
            "expected_revision":predecessor.revision, "after":AFTER, "through":THROUGH,
            "schema_version":2,
        },
    });
    let path = directory.join("schedule.json");
    write_private(&path, profile.to_string().as_bytes());
    let schedule = |mode, ok| run(flow, group, mode, &path, &[], ok);
    let write_profile = |name: &str, profile: &Value| {
        let path = directory.join(name);
        write_private(&path, &serde_json::to_vec(profile).unwrap());
        path
    };

    let durable = || {
        let [db, wal, journal] = scheduled_capture::durable_bytes(&directory);
        // A read-only SQLite connection can leave an empty WAL for locking.
        [db, wal.filter(|bytes| !bytes.is_empty()), journal]
    };
    let before_provision = durable();
    let provision = "provision-empty";
    let mut wrong_key = profile.clone();
    wrong_key["empty_orders"]["request_key"] = json!("schedule-tick-v1:172800");
    run(
        flow,
        group,
        provision,
        &write_profile("wrong-key.json", &wrong_key),
        &[],
        false,
    );
    let mut legacy = profile.clone();
    legacy["empty_orders"]
        .as_object_mut()
        .unwrap()
        .remove("request_key");
    legacy["inputs"] = json!(cut.inputs);
    legacy["output_contract"] = json!(cut.output_contract);
    let legacy_path = write_profile("legacy.json", &legacy);
    run(flow, group, provision, &legacy_path, &[], false);
    let mut wrong_pins = legacy.clone();
    wrong_pins["empty_orders"]["request_key"] = json!(KEY);
    wrong_pins["output_contract"] = json!(blob_digest(b"ordinary output"));
    run(
        flow,
        group,
        provision,
        &write_profile("wrong-pins.json", &wrong_pins),
        &[],
        false,
    );
    assert!(
        durable() == before_provision,
        "invalid profiles changed native bytes"
    );

    fs::remove_file(&source).unwrap();
    let provisioned = schedule(provision, true);
    assert_eq!(
        provisioned,
        json!({
            "status":"provisioned", "request_key":KEY, "catalog_cut_digest":cut.digest().unwrap(),
        })
    );
    let after_provision = durable();
    assert_eq!(schedule(provision, true), provisioned);
    let mut matching_pins = legacy;
    matching_pins["empty_orders"]["request_key"] = json!(KEY);
    let matching_path = write_profile("matching.json", &matching_pins);
    assert_eq!(
        run(flow, group, provision, &matching_path, &[], true),
        provisioned
    );
    let mut conflict = profile.clone();
    conflict["empty_orders"]["snapshot_sha256"] = json!(blob_digest(b"other export"));
    run(
        flow,
        group,
        provision,
        &write_profile("conflict.json", &conflict),
        &[],
        false,
    );
    assert!(
        durable() == after_provision,
        "provision replay or refusal changed native bytes"
    );
    assert_eq!(
        reader.trigger_cursor(TRIGGER).unwrap(),
        TriggerCursor::default()
    );
    assert_eq!(reader.checkpoint(STREAM).unwrap(), predecessor);
    assert!(reader.lookup_trigger_run(TRIGGER, KEY).unwrap().is_none());
    assert!(reader.ready(None, 1).unwrap().ready.is_empty());
    assert_eq!(fs::read_dir(&handoff).unwrap().count(), 0);
    let pristine = durable();
    // The decoded rows are identical; the raw snapshot itself must match.
    fs::write(&source, format!("{snapshot}\n")).unwrap();
    schedule("wake-once", false);
    assert!(
        durable() == pristine,
        "substituted snapshot changed native bytes"
    );
    assert_eq!(
        schedule("resolve", true),
        json!({
            "acceptance":{"status":"inconclusive","result":null},
            "admission":{"status":"inconclusive","result":null},
            "capture_receipt":null,
        })
    );
    assert_eq!(fs::read_dir(&handoff).unwrap().count(), 0);
    drop(reader);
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
    assert_eq!(schedule(provision, true), provisioned);
    let resolved = schedule("resolve", true);
    assert_eq!(
        resolved,
        json!({
            "acceptance":{"status":"retained","result":wake["evaluation"]},
            "admission":{"status":"retained","result":wake["selected"]},
            "capture_receipt":wake["capture_receipt"],
        })
    );
    assert_eq!(
        run(flow, group, "resolve", &legacy_path, &[], true),
        resolved
    );
    assert!(
        durable() == retained_bytes,
        "retained resolution changed native bytes"
    );
    assert_eq!(commands(), original_commands);
}
