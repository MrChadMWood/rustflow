//! Source-built timer admission and native empty capture on the same attempt.
#[path = "../fixtures/sample_orders.rs"]
pub(super) mod sample_orders;

use super::*;
use flow_core::capture_order::InitialBoundary;
use flow_model::{
    native_task::{Checkpoint, EmptyCapture, Rejection, trigger_run_id},
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};
use flow_store::native_task::CommandError;
use sample_orders::{READER, Refusal, STREAM, V1, cursor, input_pin, observe, schema, window};

const NAMESPACE: &str = "workspace:r128:921aff948744423cb1710b8034272dee";
const KEY: &str = "schedule-tick-v1:86400";
const TASK: &str = "poll-orders";
const GROUP: &str = "__daily_schedule_operator";

#[test]
#[ignore = "requires RF_M405_TIMER_PYTHON (absolute CPython 3.13+ with Linux timerfd)"]
fn timer_admitted_attempt_accepts_exact_empty_capture() {
    journey(0);
    // A separate disposable deployment with a pinned but noncurrent source
    // predecessor. No second run is submitted to manufacture a source race.
    journey(1);
}

fn journey(after: u64) {
    let through = after + 1;
    let source_head = Checkpoint {
        revision: after.try_into().unwrap(),
        cursor: (after != 0).then(|| cursor(after)),
    };
    // The sample snapshot is an independent source input, not a capture
    // descriptor. An empty event list is valid for a sealed source interval.
    let snapshot = serde_json::to_vec(&json!({
        "stream":STREAM,"sealed_through":through,"columns":V1,"changes":[],
    }))
    .unwrap();
    let snapshot_pin = blob_digest(&snapshot);
    let run_id = trigger_run_id(NAMESPACE, "daily", KEY).unwrap();
    // The revision itself is the digest of this cut, so the input pin uses
    // the deterministic run and task, not the not-yet-derived cut revision.
    let cut = CatalogTaskCut {
        task: TASK.into(),
        definition: blob_digest(READER),
        inputs: input_pin(
            &(&run_id, TASK),
            &source_head,
            after,
            through,
            &snapshot_pin,
        ),
        output_contract: EmptyCapture::contract_for(STREAM, source_head.revision).unwrap(),
    };
    let expected = cut.invocation(&run_id).unwrap();
    let fixture = initialize_fixture(
        scratch(),
        NAMESPACE,
        DailyCivilSpec {
            last_day: 1,
            ..SPEC
        },
        utc_tzif(),
        cut,
    );
    let deployment = fixture.store.deployment().clone();
    let source = fixture.scratch.0.join("source.json");
    write_private(&source, &snapshot);
    let flow = timer_shim(&fixture);
    let (owner, handoff) = designate_timer(
        &fixture,
        &flow,
        "poll",
        DAY,
        json!({"page_days":1,"after_revision":0,"evaluation_limit":2,"expected_cursor_revision":0}),
    );
    let profile = owner.join("wake.json");
    let Fixture {
        db, store, scratch, ..
    } = fixture;
    assert!(store.ready(None, 2).unwrap().ready.is_empty());
    assert_eq!(store.trigger_cursor("daily").unwrap().revision, 0);
    drop(store);

    // Drop the timer reply; always select from retained evidence.
    let wake = notify_timer(&owner, DAY, "wake");
    assert!(wake.status.success(), "{:?}", wake.stderr);
    let resolve = || {
        run(
            Path::new(env!("CARGO_BIN_EXE_flow-local")),
            GROUP,
            "resolve",
            &profile,
            &[],
            true,
        )
    };
    let selected = resolve();
    assert_eq!(selected["acceptance"]["status"], "retained");
    assert_eq!(selected["admission"]["status"], "retained");
    let admitted = &selected["admission"]["result"];
    assert_eq!(
        admitted["evaluation_id"],
        selected["acceptance"]["result"]["id"]
    );
    assert_eq!(admitted["request_key"], KEY);
    let id: InvocationId = serde_json::from_value(admitted["invocation"].clone()).unwrap();
    assert_eq!(id, expected.id);

    let mut store = SqliteTaskStore::open(&db).unwrap();
    let original_run = store.lookup_trigger_run("daily", KEY).unwrap().unwrap();
    assert_eq!(original_run.id, id.run);
    assert_eq!(store.trigger_cursor("daily").unwrap().revision, 1);
    assert_eq!(store.checkpoint(STREAM).unwrap(), Checkpoint::default());
    assert_eq!(
        store.ready(None, 2).unwrap().ready,
        std::slice::from_ref(&id)
    );
    let worker = store.register_worker("scheduled-sample-reader").unwrap();
    let claim = store.claim(&id, &worker, 60_000).unwrap().unwrap();
    assert_eq!(claim.invocation, expected);
    assert_eq!(claim.fence.invocation, id);
    assert_eq!(claim.fence.deployment, deployment);
    assert_eq!(claim.fence.worker_incarnation, worker);
    assert_eq!(claim.fence.epoch, 1);
    assert!(claim.predecessors.is_empty());

    let read = || observe(&source, &snapshot_pin, &source_head, after, through);
    if after == 0 {
        fs::write(&source, [snapshot.as_slice(), b"\n"].concat()).unwrap();
        let before = durable_bytes(&scratch.0);
        assert_eq!(read().err(), Some(Refusal::SnapshotSubstitution));
        assert_eq!(durable_bytes(&scratch.0), before);
        fs::write(&source, &snapshot).unwrap();
    }
    // The checked observation runs outside SQLite's completion transaction.
    let observed = read().unwrap();
    assert!(observed.rows.is_none());
    assert_eq!(observed.snapshot_pin, snapshot_pin);
    assert_eq!(observed.columns, V1);
    let capture = observed.capture;
    assert_eq!(capture.source, STREAM);
    assert_eq!(capture.schema, schema(&V1));
    assert_eq!(capture.window, window(after, through, &snapshot_pin));
    assert_eq!(capture.next_cursor, cursor(through));
    assert_eq!(
        capture.contract_digest().as_deref(),
        Some(expected.output_contract.as_str())
    );
    let completion = Completion {
        commit: format!("local:{}", claim.fence.attempt),
        fence: claim.fence,
        status: OutcomeStatus::Succeeded,
        outcome: capture.outcome_digest().unwrap(),
    };
    let pin = InitialBoundary {
        revision: capture.revision().unwrap(),
        commit: &completion.commit,
    };

    if after != 0 {
        let before = durable_bytes(&scratch.0);
        assert!(matches!(
            store.complete_empty_capture(&completion, &capture),
            Err(CommandError::Rejected(Rejection::Stale))
        ));
        assert!(store.lookup(pin.commit).unwrap().is_none());
        assert!(store.pending_outcomes(2).unwrap().is_empty());
        assert_eq!(store.checkpoint(STREAM).unwrap(), Checkpoint::default());
        assert_eq!(durable_bytes(&scratch.0), before);

        // Control only: a generic success can settle a raw catalog root,
        // but even on this exact fence and commit it is NOT source capture.
        let bundle = ResultBundle::new(
            NAMESPACE,
            ProposedOutcome::Succeeded {
                returned: Some(ReturnValue::Bool(false)),
                outputs: vec![],
                checks: vec![],
            },
        )
        .unwrap();
        let scalar = Completion {
            outcome: bundle.outcome_digest(),
            ..completion.clone()
        };
        let receipt = store.complete_bundle(&scalar, &bundle).unwrap();
        assert_eq!(receipt.completion, scalar);
        assert_eq!(
            store
                .read_completed_empty_capture(STREAM, pin, &capture.window)
                .unwrap(),
            None
        );
        assert_eq!(store.checkpoint(STREAM).unwrap(), Checkpoint::default());
        assert!(matches!(
            store.complete_empty_capture(&completion, &capture),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        return;
    }

    // Discard the acceptance reply. No source or new claim is available to
    // recovery; only the original prepared evidence survives in the fixture.
    store.complete_empty_capture(&completion, &capture).unwrap();
    drop(store);
    fs::remove_file(&source).unwrap();
    let retained_commands =
        || ["wake.command", "occurrence.command"].map(|name| fs::read(handoff.join(name)).unwrap());
    let commands = retained_commands();
    let passive = SqliteTaskStore::open_read_only(&db).unwrap();
    let before = durable_bytes(&scratch.0);
    assert_eq!(resolve(), selected);
    assert_eq!(retained_commands(), commands);
    let recovered = passive
        .read_completed_empty_capture(STREAM, pin, &capture.window)
        .unwrap()
        .unwrap();
    assert_eq!(recovered.completion, completion);
    let wrong_window = blob_digest(b"other source window");
    assert_eq!(
        passive
            .read_completed_empty_capture(STREAM, pin, &wrong_window)
            .unwrap(),
        None
    );
    assert_eq!(
        passive.lookup_trigger_run("daily", KEY).unwrap().unwrap(),
        original_run
    );
    assert_eq!(passive.trigger_cursor("daily").unwrap().revision, 1);
    assert_eq!(
        passive.checkpoint(STREAM).unwrap(),
        Checkpoint {
            revision: pin.revision,
            cursor: Some(capture.next_cursor.clone()),
        }
    );
    assert!(
        passive
            .capture_batches(STREAM, pin.revision, 0, 2)
            .unwrap()
            .batches
            .is_empty()
    );
    assert!(passive.lookup_bundle(pin.commit).unwrap().is_none());
    assert_eq!(passive.pending_outcomes(2).unwrap(), [pin.commit]);
    let run = passive.read_accepted_catalog_run(&id.run, &[]).unwrap();
    let [task] = run.tasks.as_slice() else {
        panic!("expected one scheduled task");
    };
    assert_eq!(task.receipt, recovered);
    assert_eq!(task.attempts.len(), 1);
    assert!(passive.ready(None, 2).unwrap().ready.is_empty());
    assert_eq!(durable_bytes(&scratch.0), before);
    drop(passive);

    let mut fresh = SqliteTaskStore::open(&db).unwrap();
    let before = durable_bytes(&scratch.0);
    assert_eq!(
        fresh.complete_empty_capture(&completion, &capture).unwrap(),
        recovered
    );
    let changed_capture = EmptyCapture {
        window: wrong_window,
        ..capture
    };
    let changed = Completion {
        outcome: changed_capture.outcome_digest().unwrap(),
        ..completion.clone()
    };
    assert!(matches!(
        fresh.complete_empty_capture(&changed, &changed_capture),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert_eq!(durable_bytes(&scratch.0), before);
    assert!(fresh.claim(&id, &worker, 60_000).unwrap().is_none());
    timer_refused(&owner, DAY, "wake", "designation spent or interrupted");
}

pub(super) fn durable_bytes(root: &Path) -> [Option<Vec<u8>>; 3] {
    [
        "native.sqlite",
        "native.sqlite-wal",
        "native.sqlite-journal",
    ]
    .map(|name| match fs::read(root.join(name)) {
        Ok(bytes) => Some(bytes),
        Err(e) if name != "native.sqlite" && e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => panic!("{name}: {e}"),
    })
}
