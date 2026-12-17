//! W03: an accepted empty poll satisfies only its own scheduled request and
//! exact source interval, never a later poll.

use super::*;
use flow_core::capture_order::InitialBoundary;
use flow_model::native_task::Checkpoint;
use flow_runtime::orders_snapshot::{READER, STREAM, V1, V2, cursor, schema, window};

const FIRST: u64 = 4;
const PRIOR: u64 = 7;
const NEXT: u64 = 10;

#[test]
#[ignore = "requires matching wheel RF_M405_INSTALLED_FLOW"]
fn wheel_installed_public_prior_empty_poll_cannot_satisfy_future_poll() {
    journey(&installed_flow(), "schedule");
}

#[test]
fn native_prior_empty_poll_cannot_satisfy_future_poll() {
    journey(
        Path::new(env!("CARGO_BIN_EXE_flow-local")),
        "__daily_schedule_operator",
    );
}

struct Poll {
    day: i64,
    trigger: &'static str,
    key: &'static str,
    after: u64,
    through: u64,
    expected_revision: i64,
}

const DAY_ONE: Poll = Poll {
    day: 1,
    trigger: "daily-one",
    key: "schedule-tick-v1:86400",
    after: FIRST,
    through: PRIOR,
    expected_revision: 1,
};
const DAY_TWO: Poll = Poll {
    day: 2,
    trigger: "daily-two",
    key: "schedule-tick-v1:172800",
    after: PRIOR,
    through: NEXT,
    expected_revision: 2,
};

fn journey(flow: &Path, group: &str) {
    let scratch = scratch();
    let directory = scratch.0.join("orders");
    let initialized = run(flow, "capture", "init", &directory, &[], true);
    assert_eq!(initialized["status"], "initialized");
    let db = directory.join("native.sqlite");
    let changes = json!([{"seq":FIRST,"order":"A-17","quantity":2}]);
    let export = |through: u64, columns: Value| {
        json!({"stream":STREAM, "sealed_through":through, "columns":columns, "changes":changes})
            .to_string()
    };
    let write_profile = |name: &str, profile: &Value| {
        let path = directory.join(name);
        write_private(&path, &serde_json::to_vec(profile).unwrap());
        path
    };

    // An ordinary earlier batch establishes revision 1 and the backlog.
    let first_source = directory.join("first-orders.json");
    let first = export(FIRST, json!(V1));
    write_private(&first_source, first.as_bytes());
    let digest = blob_digest(first.as_bytes());
    let through = FIRST.to_string();
    let source_path = first_source.to_str().unwrap();
    let selectors: Vec<&str> = if group == "schedule" {
        vec![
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
        ]
    } else {
        vec![source_path, STREAM, "0", "0", &through, &digest]
    };
    let accepted = run(flow, "capture", "poll", &directory, &selectors, true);
    assert_eq!(accepted["status"], "accepted");
    assert_eq!(accepted["revision"], 1);
    assert_eq!(accepted["schema"], schema(&V1));
    let reader = SqliteTaskStore::open_read_only(&db).unwrap();
    let backlog = reader.capture_batches(STREAM, 1, 0, 2).unwrap().batches;
    assert_eq!(backlog.len(), 1);
    drop(reader);

    // Each daily occurrence is a separately pinned request over its own sealed
    // snapshot. Both are empty relative to their predecessor checkpoint.
    let poll_profile = |poll: &Poll, name: &str| {
        let source = directory.join(format!("{name}.json"));
        let snapshot = export(poll.through, json!(V2));
        write_private(&source, snapshot.as_bytes());
        let handoff = directory.join(poll.trigger);
        if !handoff.exists() {
            fs::DirBuilder::new().mode(0o700).create(&handoff).unwrap();
        }
        let sha = blob_digest(snapshot.as_bytes());
        let profile = json!({
            "version":1, "native_db":db, "commands_dir":handoff,
            "namespace":initialized["namespace"], "incarnation":initialized["incarnation"],
            "trigger":poll.trigger, "first_day":poll.day, "last_day":poll.day,
            "second_of_day":0, "max_lateness_seconds":0,
            "tzif":utc_tzif(), "horizon_start_utc":-DAY, "horizon_end_utc":9*DAY,
            "task":"capture-orders", "definition":blob_digest(READER),
            "wake":{"observed_utc":poll.day * DAY,"page_days":1,"after_revision":0,"evaluation_limit":2},
            "empty_orders":{
                "request_key":poll.key, "snapshot":source, "snapshot_sha256":sha,
                "expected_revision":poll.expected_revision, "after":poll.after,
                "through":poll.through, "schema_version":2,
            },
        });
        let window = window(poll.after, poll.through, &sha);
        (
            write_profile(&format!("{name}-profile.json"), &profile),
            window,
        )
    };
    let schedule = |mode, profile: &Path, ok| run(flow, group, mode, profile, &[], ok);
    let inconclusive = json!({
        "acceptance":{"status":"inconclusive","result":null},
        "admission":{"status":"inconclusive","result":null},
        "capture_receipt":null,
    });

    let (one, one_window) = poll_profile(&DAY_ONE, "day-one");
    let (two, two_window) = poll_profile(&DAY_TWO, "day-two");
    assert_ne!(one_window, two_window);
    assert_eq!(
        schedule("provision-empty", &one, true)["status"],
        "provisioned"
    );
    let completed = schedule("wake-once", &one, true);
    assert_eq!(completed["status"], "admitted");
    assert_eq!(completed["selected"]["request_key"], DAY_ONE.key);
    let prior: Receipt = serde_json::from_value(completed["capture_receipt"].clone()).unwrap();
    assert_eq!(prior.completion.status, OutcomeStatus::Succeeded);
    let prior_boundary = InitialBoundary {
        revision: 2,
        commit: &prior.completion.commit,
    };
    let read = SqliteTaskStore::open_read_only(&db).unwrap();
    assert_eq!(
        read.read_completed_empty_capture(STREAM, prior_boundary, &one_window)
            .unwrap(),
        Some(prior.clone())
    );
    assert!(
        read.lookup_bundle(&prior.completion.commit)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        read.checkpoint(STREAM).unwrap(),
        Checkpoint {
            revision: 2,
            cursor: Some(cursor(PRIOR))
        }
    );
    drop(read);

    let durable = || {
        let [db, wal, journal] = scheduled_capture::durable_bytes(&directory);
        // A read-only SQLite connection can leave an empty WAL for locking.
        [db, wal.filter(|bytes| !bytes.is_empty()), journal]
    };
    let outbox = SqliteTaskStore::open_read_only(&db)
        .unwrap()
        .pending_outcomes(8)
        .unwrap();
    assert!(outbox.contains(&prior.completion.commit));
    let unchanged = |reason: &str| {
        let read = SqliteTaskStore::open_read_only(&db).unwrap();
        assert_eq!(
            read.checkpoint(STREAM).unwrap(),
            Checkpoint {
                revision: 2,
                cursor: Some(cursor(PRIOR))
            },
            "{reason}"
        );
        assert_eq!(read.pending_outcomes(8).unwrap(), outbox, "{reason}");
        assert!(read.ready(None, 1).unwrap().ready.is_empty(), "{reason}");
        for (trigger, key) in [
            (DAY_TWO.trigger, DAY_TWO.key),
            ("daily-crossed", DAY_TWO.key),
        ] {
            assert!(
                read.lookup_trigger_run(trigger, key).unwrap().is_none(),
                "{reason}"
            );
        }
    };

    // Before tomorrow's poll runs, today's accepted empty success is neither
    // native evidence for tomorrow's interval nor tomorrow's public result.
    let read = SqliteTaskStore::open_read_only(&db).unwrap();
    assert_eq!(
        read.read_completed_empty_capture(STREAM, prior_boundary, &two_window)
            .unwrap(),
        None
    );
    drop(read);
    let before = durable();
    assert_eq!(schedule("resolve", &two, true), inconclusive);

    // Tomorrow's request cannot be completed by naming today's closed
    // interval: the original empty receipt is never returned for it and
    // admission refuses against the advanced checkpoint without a run.
    let crossed_poll = Poll {
        day: 2,
        trigger: "daily-crossed",
        key: DAY_TWO.key,
        ..DAY_ONE
    };
    let (crossed, crossed_window) = poll_profile(&crossed_poll, "crossed");
    assert_eq!(crossed_window, one_window);
    assert_eq!(schedule("resolve", &crossed, true), inconclusive);
    assert_eq!(
        schedule("provision-empty", &crossed, true)["request_key"],
        DAY_TWO.key
    );
    assert!(
        schedule("wake-once", &crossed, false)
            .as_str()
            .unwrap()
            .ends_with("DAILY_OPERATOR_ADMISSION_UNCONFIRMED")
    );
    let refused = schedule("resolve", &crossed, true);
    assert_eq!(refused["admission"], inconclusive["admission"]);
    assert!(refused["capture_receipt"].is_null());
    unchanged("a crossed request admitted work");

    // Today's request cannot be stretched over tomorrow's interval either.
    let stretched_poll = Poll {
        day: 1,
        trigger: DAY_ONE.trigger,
        key: DAY_ONE.key,
        ..DAY_TWO
    };
    let (stretched, _) = poll_profile(&stretched_poll, "stretched");
    let stretched_bytes = durable();
    for (mode, error) in [
        ("resolve", "DAILY_WAKE_BINDING_MISMATCH"),
        ("provision-empty", "DAILY_OPERATOR_PROVISION_REFUSED"),
        ("wake-once", "SCHEDULE_PIN_MISMATCH"),
    ] {
        assert!(
            schedule(mode, &stretched, false)
                .as_str()
                .unwrap()
                .ends_with(error),
            "{mode}"
        );
    }
    assert!(
        durable() == stretched_bytes,
        "a stretched request changed native bytes"
    );
    unchanged("a stretched request admitted work");
    assert!(
        durable() != before,
        "the crossed evaluation was not retained"
    );

    // Tomorrow's own request runs and records its own empty result.
    assert_eq!(
        schedule("provision-empty", &two, true)["request_key"],
        DAY_TWO.key
    );
    assert_eq!(schedule("resolve", &two, true), inconclusive);
    let next = schedule("wake-once", &two, true);
    assert_eq!(next["status"], "admitted");
    assert_eq!(next["selected"]["request_key"], DAY_TWO.key);
    let later: Receipt = serde_json::from_value(next["capture_receipt"].clone()).unwrap();
    assert_eq!(later.completion.status, OutcomeStatus::Succeeded);
    assert_ne!(later.completion.commit, prior.completion.commit);
    assert_ne!(later.completion.outcome, prior.completion.outcome);
    assert_ne!(
        later.completion.fence.invocation.run,
        prior.completion.fence.invocation.run
    );
    let later_boundary = InitialBoundary {
        revision: 3,
        commit: &later.completion.commit,
    };
    let read = SqliteTaskStore::open_read_only(&db).unwrap();
    assert_eq!(
        read.checkpoint(STREAM).unwrap(),
        Checkpoint {
            revision: 3,
            cursor: Some(cursor(NEXT))
        }
    );
    for (boundary, window, expected) in [
        (later_boundary, &two_window, Some(&later)),
        (later_boundary, &one_window, None),
        (prior_boundary, &one_window, Some(&prior)),
        (prior_boundary, &two_window, None),
    ] {
        assert_eq!(
            read.read_completed_empty_capture(STREAM, boundary, window)
                .unwrap()
                .as_ref(),
            expected
        );
    }
    assert!(
        read.lookup_bundle(&later.completion.commit)
            .unwrap()
            .is_none()
    );
    for revision in [1, 2, 3] {
        assert_eq!(
            read.capture_batches(STREAM, revision, 0, 2)
                .unwrap()
                .batches,
            backlog
        );
    }
    assert!(
        read.lookup_trigger_run("daily-crossed", DAY_TWO.key)
            .unwrap()
            .is_none()
    );
    drop(read);

    // Retained resolution stays exact per request.
    assert_eq!(
        schedule("resolve", &two, true)["capture_receipt"],
        next["capture_receipt"]
    );
    let original = schedule("resolve", &one, true);
    assert_eq!(original["capture_receipt"], completed["capture_receipt"]);
    assert_eq!(original["admission"]["result"], completed["selected"]);
    let refused = schedule("resolve", &crossed, true);
    assert!(refused["capture_receipt"].is_null());
    assert_eq!(refused["admission"], inconclusive["admission"]);
}
