use super::*;
use crate::{
    native_artifacts::LocalArtifacts,
    native_task::{Admission, Completion, OutcomeStatus, Receipt},
    schedule_wake::{OccurrenceCommand, WakeInput, WakeProgress, prepare_wake},
    test_scratch::Scratch,
};
use flow_core::schedule::ScheduleWake;
use flow_model::{
    Limits,
    artifact_ref::ArtifactRef,
    calendar::PinnedCalendar,
    native_task::TaskCommands,
    result_bundle::{Coverage, EmptyOutputSlot, OutputEvidence, ProposedOutcome, ReturnValue},
};
use std::{
    fs,
    io::Read,
    os::unix::fs::DirBuilderExt,
    path::Path,
    time::{Duration, Instant},
};

const NS: &str = "workspace:r128:921aff948744423cb1710b8034272dee";
const TRIGGER: &str = "daily";
const KEY: &str = "schedule-tick-v1:86400";
const TASK: &str = "poll-orders";
const SOURCE: &str = "scheduled-batch-orders";
const SAMPLE: &[u8] = br#"{"sealed_through":1,"rows":[{"order":"A-17","quantity":2,"seq":1}]}"#;
const ROWS: &[u8] = br#"[{"order":"A-17","quantity":2,"seq":1}]"#;
pub(in crate::native_task::trigger::catalog) const LIMITS: Limits = Limits {
    bytes: 1024,
    depth: 16,
    nodes: 1024,
    integer_digits: 20,
};

mod restore;
mod sensor_handoff;

pub(in crate::native_task::trigger::catalog) fn calendar() -> PinnedCalendar {
    let mut tzif = b"TZif\0".to_vec();
    tzif.extend_from_slice(&[0; 15]);
    for n in [0u32, 0, 0, 0, 1, 4] {
        tzif.extend_from_slice(&n.to_be_bytes());
    }
    tzif.extend_from_slice(&[0; 6]);
    tzif.extend_from_slice(b"UTC\0");
    PinnedCalendar::from_tzif(&tzif, 0, 3 * 86_400, LIMITS, &mut |_| Ok(())).unwrap()
}

fn slot() -> EmptyOutputSlot {
    EmptyOutputSlot {
        asset: "landing-orders".into(),
        coordinate: format!("asset_coordinate:{}", blob_digest(b"landing-orders")),
        binding: format!("asset_binding:{}", blob_digest(b"scheduled-orders-v1")),
    }
}

fn capture(snapshot: &[u8]) -> EmptyCapture {
    EmptyCapture {
        source: SOURCE.into(),
        expected_revision: 0,
        next_cursor: blob_digest(b"through-sequence:1"),
        window: blob_digest(&[b"sealed-window:(0,1]\0".as_slice(), snapshot].concat()),
        schema: blob_digest(b"order:string,quantity:uint32,seq:uint64"),
    }
}

fn bundle(rows: &[u8]) -> ResultBundle {
    let slot = slot();
    ResultBundle::new(
        NS,
        ProposedOutcome::Succeeded {
            returned: None,
            checks: vec![],
            outputs: vec![OutputEvidence {
                coordinate: slot.coordinate,
                binding: slot.binding,
                coverage: Coverage::Materialized(
                    ArtifactRef::local(NS, &blob_digest(rows), rows.len() as u64).unwrap(),
                ),
            }],
        },
    )
    .unwrap()
}

fn observe(path: &Path) -> (EmptyCapture, Vec<u8>) {
    let mut bytes = Vec::new();
    fs::File::open(path)
        .unwrap()
        .take(MAX_BYTES + 1)
        .read_to_end(&mut bytes)
        .unwrap();
    assert!(bytes.len() as u64 <= MAX_BYTES);
    let observation: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(observation["sealed_through"], 1);
    let rows = observation["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["seq"], 1);
    assert!(rows[0]["order"].is_string());
    assert!(
        rows[0]["quantity"]
            .as_u64()
            .is_some_and(|n| n <= u32::MAX.into())
    );
    (capture(&bytes), serde_json::to_vec(rows).unwrap())
}

fn checked_completion(
    trusted: &Binding<'_>,
    observed: &Binding<'_>,
    root: &Invocation,
    worker: &str,
    claim: &Admission,
) -> Result<Completion> {
    if &claim.invocation != root
        || claim.fence.invocation != root.id
        || &claim.fence.deployment != trusted.deployment
        || claim.fence.worker_incarnation != worker
        || claim.fence.epoch != 1
        || !claim.predecessors.is_empty()
    {
        return Err(Rejection::Conflict.into());
    }
    observed.check(trusted.deployment, root)?;
    Ok(Completion {
        commit: format!("local:{}", claim.fence.attempt),
        fence: claim.fence.clone(),
        status: OutcomeStatus::Succeeded,
        outcome: observed.outcome()?,
    })
}

fn is_conflict<T>(result: Result<T>) -> bool {
    matches!(result, Err(CommandError::Rejected(Rejection::Conflict)))
}

#[test]
fn stock_batch_refuses_substituted_member_and_preserves_original_expired_hold() {
    use flow_model::native_task::Recovery;
    let scratch = Scratch::new("stock-scheduled-batch-hold");
    let path = scratch.path().join("schedule.db");
    let mut store = SqliteTaskStore::initialize(&path, NS).unwrap();
    let deployment = store.deployment().clone();
    let predecessor = Checkpoint::default();
    let capture = capture(SAMPLE);
    let outputs = MaterializedOutputContract::new(vec![slot()]).unwrap();
    let expected_bundle = bundle(ROWS);
    let batch = BatchOperands {
        predecessor: &predecessor,
        capture: &capture,
        outputs: &outputs,
        bundle: &expected_bundle,
    };
    let cut = batch.cut(&deployment, TRIGGER, KEY, TASK).unwrap();
    let calendar = calendar();
    let schedule = DailyCivilSchedule::new(
        TRIGGER,
        flow_core::schedule::DailyCivilSpec {
            first_day: 1,
            last_day: 1,
            second_of_day: 0,
            max_lateness_seconds: 60,
        },
        &calendar,
        &cut,
        LIMITS,
        &mut |_| Ok(()),
    )
    .unwrap();
    store
        .provision_daily_batch_capture_schedule(&schedule, KEY, &batch, &mut |_| Ok(()))
        .unwrap();
    let cursor = store.trigger_cursor(TRIGGER).unwrap();
    let ScheduleWake::Prepared(page) = schedule
        .prepare(&cursor, 86_400, 1, &mut |_| Ok(()))
        .unwrap()
    else {
        panic!("expected due tick")
    };
    let wake = prepare_wake(
        &deployment,
        &schedule,
        WakeInput {
            original_cursor: &cursor,
            observed_utc: 86_400,
            page_days: 1,
            evaluation_id: Some(&page.evaluation.id),
        },
        &mut |_| Ok(()),
    )
    .unwrap();
    let WakeProgress::Discovery {
        selected: Some(command),
        ..
    } = wake
        .wake(&mut store, &schedule, 0, 1, &mut |_| Ok(()))
        .unwrap()
    else {
        panic!("expected one occurrence")
    };
    let occurrence = command.occurrence();
    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    assert_eq!(
        reader
            .inspect_daily_backfill_member(&schedule, &occurrence.evaluation_id, 1, &mut |_| Ok(()))
            .unwrap(),
        (occurrence.clone(), 86_400)
    );
    assert!(
        reader
            .inspect_daily_backfill_member(&schedule, &occurrence.evaluation_id, 2, &mut |_| Ok(()))
            .is_err()
    );
    drop(reader);
    assert!(is_conflict(store.admit_daily_schedule_occurrence(
        &schedule,
        &occurrence.evaluation_id,
        KEY,
        &mut |_| Ok(()),
    )));
    let ScheduleAdmission::Admitted(id) = store
        .admit_scheduled_batch_capture(&deployment, &schedule, occurrence, &batch, &mut |_| Ok(()))
        .unwrap()
    else {
        panic!("expected a fresh batch admission")
    };
    let worker = store.register_worker("batch-reader").unwrap();
    let claim = store.claim(&id, &worker, 60_000).unwrap().unwrap();
    let cas_dir = scratch.path().join("cas");
    fs::DirBuilder::new().mode(0o700).create(&cas_dir).unwrap();
    let cas = LocalArtifacts::initialize(&cas_dir, NS).unwrap();
    let wrong_rows = br#"[{"order":"A-17","quantity":3,"seq":1}]"#;
    let wrong_bundle = bundle(wrong_rows);
    let deadline = || Instant::now() + Duration::from_secs(5);
    cas.install(wrong_rows.as_slice(), MAX_BYTES, deadline())
        .unwrap();
    let wrong = Completion {
        commit: "wrong-capture".into(),
        fence: claim.fence.clone(),
        status: OutcomeStatus::Succeeded,
        outcome: capture
            .batch_outcome_digest(&wrong_bundle.outcome_digest())
            .unwrap(),
    };
    assert!(is_conflict(store.complete_local_capture_batch(
        &wrong,
        &wrong_bundle,
        &capture,
        &cas,
        MAX_BYTES,
        deadline(),
    )));
    store
        .conn
        .execute(
            "UPDATE attempt SET deadline = 0 WHERE id = ?1",
            [&claim.fence.attempt],
        )
        .unwrap();
    assert_eq!(store.recover_expired(&id).unwrap(), Recovery::Held);
    drop(store);
    fs::remove_dir_all(&cas_dir).unwrap();

    let mut store = SqliteTaskStore::open(&path).unwrap();
    assert_eq!(
        store
            .lookup_scheduled_batch_capture_admission(&deployment, &schedule, occurrence, &batch,)
            .unwrap(),
        Some(id.clone())
    );
    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    let held = reader.read_catalog_invocation(&id).unwrap().unwrap();
    assert!(held.accepted.is_none());
    assert!(held.recovery_hold.is_some());
    assert!(store.claim(&id, &worker, 60_000).unwrap().is_none());
    assert!(is_conflict(store.admit_scheduled_batch_capture(
        &deployment,
        &schedule,
        occurrence,
        &batch,
        &mut |_| Ok(()),
    )));
    assert_eq!(store.checkpoint(SOURCE).unwrap(), predecessor);
    assert!(store.pending_outcomes(2).unwrap().is_empty());
    store.deactivate().unwrap();
    let destination = scratch.path().join("held-copy.sqlite");
    assert!(is_conflict(SqliteTaskStore::restore_inactive(
        &path,
        &destination
    )));
    assert!(!destination.exists());
}

#[test]
fn atomically_admits_and_accepts_one_exact_nonempty_scheduled_batch() {
    let scratch = Scratch::new("scheduled-batch-atomic");
    let path = scratch.path().join("schedule.db");
    let source = scratch.path().join("sample-orders.json");
    let mut store = SqliteTaskStore::initialize(&path, NS).unwrap();
    let deployment = store.deployment().clone();
    let predecessor = store.checkpoint(SOURCE).unwrap();
    assert_eq!(predecessor, Checkpoint::default());
    let capture_pin = capture(SAMPLE);
    let output_pin = MaterializedOutputContract::new(vec![slot()]).unwrap();
    let expected_bundle = bundle(ROWS);
    let binding = Binding {
        deployment: &deployment,
        predecessor: &predecessor,
        capture: &capture_pin,
        outputs: &output_pin,
        bundle: &expected_bundle,
    };
    let run = trigger_run_id(NS, TRIGGER, KEY).unwrap();
    let cut = CatalogTaskCut {
        task: TASK.into(),
        definition: blob_digest(PRIVATE_BATCH_DEFINITION),
        inputs: binding.input_pin(&run, TASK).unwrap(),
        output_contract: output_pin.digest(),
    };
    let root = cut.invocation(&run).unwrap();
    let calendar = calendar();
    let schedule = DailyCivilSchedule::new(
        TRIGGER,
        flow_core::schedule::DailyCivilSpec {
            first_day: 1,
            last_day: 1,
            second_of_day: 0,
            max_lateness_seconds: 60,
        },
        &calendar,
        &cut,
        LIMITS,
        &mut |_| Ok(()),
    )
    .unwrap();
    store.publish_catalog_task_cut(&cut).unwrap();
    store.register_daily_schedule(&schedule).unwrap();
    let cursor = store.trigger_cursor(TRIGGER).unwrap();
    let ScheduleWake::Prepared(page) = schedule
        .prepare(&cursor, 86_400, 1, &mut |_| Ok(()))
        .unwrap()
    else {
        panic!("expected one due tick")
    };
    let wake = prepare_wake(
        &deployment,
        &schedule,
        WakeInput {
            original_cursor: &cursor,
            observed_utc: 86_400,
            page_days: 1,
            evaluation_id: Some(&page.evaluation.id),
        },
        &mut |_| Ok(()),
    )
    .unwrap();
    let admit_with_policy = |store: &mut SqliteTaskStore, binding: &Binding<'_>, allow_replay| {
        store.admit_occurrence(
            &schedule,
            &page.evaluation.id,
            KEY,
            OccurrenceRoot::Batch {
                binding,
                allow_replay,
            },
            &mut |_| Ok(()),
        )
    };
    let admit = |store: &mut SqliteTaskStore, binding: &Binding<'_>| {
        admit_with_policy(store, binding, true)
    };
    assert!(matches!(
        admit(&mut store, &binding),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    let WakeProgress::Discovery {
        selected: Some(command),
        ..
    } = wake
        .wake(&mut store, &schedule, 0, 2, &mut |_| Ok(()))
        .unwrap()
    else {
        panic!("expected the retained occurrence")
    };
    assert_eq!(command.occurrence().request.key, KEY);
    assert!(matches!(
        command.admit(&mut store, &schedule, &mut |_| Ok(())),
        Err(crate::schedule_wake::WakeError::Admission(
            CommandError::Rejected(Rejection::Conflict)
        ))
    ));
    let assert_pending = |store: &SqliteTaskStore| {
        assert_eq!(store.checkpoint(SOURCE).unwrap(), predecessor);
        assert_eq!(store.trigger_cursor(TRIGGER).unwrap().revision, 1);
        assert!(store.lookup_trigger_run(TRIGGER, KEY).unwrap().is_none());
        assert!(store.ready(None, 2).unwrap().ready.is_empty());
        assert_eq!(
            store
                .pending_daily_schedule_occurrences(&schedule, 0, 2, &mut |_| Ok(()))
                .unwrap()
                .occurrences,
            vec![command.occurrence().clone()]
        );
    };
    let changed_capture = EmptyCapture {
        schema: blob_digest(b"other schema"),
        ..capture_pin.clone()
    };
    let changed_binding = Binding {
        capture: &changed_capture,
        ..binding
    };
    let wrong_deployment = Deployment {
        incarnation: "other-incarnation".into(),
        ..deployment.clone()
    };
    assert!(is_conflict(admit(&mut store, &changed_binding)));
    assert!(is_conflict(admit(
        &mut store,
        &Binding {
            deployment: &wrong_deployment,
            ..binding
        }
    )));
    assert_pending(&store);

    // Fault after the native declarations and occurrence admission are staged.
    // A separate connection must see neither a logical run nor a claimable root.
    store.conn.execute_batch(
        "CREATE TEMP TRIGGER abort_batch_ack BEFORE UPDATE OF latest_request ON daily_schedule_registration
         BEGIN
             SELECT CASE WHEN (SELECT count(*) FROM trigger_logical_run) = 1
                 AND (SELECT count(*) FROM invocation WHERE required_outputs IS NOT NULL AND capture_contract IS NOT NULL) = 1
                 AND (SELECT count(*) FROM declared_write) = 1
                 AND (SELECT count(*) FROM daily_schedule_admission) = 1
                 AND (SELECT count(*) FROM trigger_request_intent WHERE pending = 0) = 1
             THEN RAISE(ABORT, 'fixture: scheduled batch staged')
             ELSE RAISE(ABORT, 'fixture: scheduled batch incomplete') END;
         END;",
    ).unwrap();
    assert!(matches!(
        admit(&mut store, &binding),
        Err(CommandError::Sqlite(rusqlite::Error::SqliteFailure(_, Some(message))))
            if message == "fixture: scheduled batch staged"
    ));
    assert_pending(&SqliteTaskStore::open_read_only(&path).unwrap());
    drop(store);

    let mut store = SqliteTaskStore::open(&path).unwrap();
    let expected_admission = ScheduleAdmission::Admitted(root.id.clone());
    assert_eq!(
        admit_with_policy(&mut store, &binding, false).unwrap(),
        expected_admission
    );
    drop(store);
    let mut store = SqliteTaskStore::open(&path).unwrap();
    // A second provisioner that raced the initial read must not treat the
    // already-admitted but still-unclaimed root as a fresh writer result.
    assert!(is_conflict(admit_with_policy(&mut store, &binding, false)));
    assert_eq!(admit(&mut store, &binding).unwrap(), expected_admission);
    assert!(is_conflict(admit(&mut store, &changed_binding)));
    let changed_predecessor = Checkpoint {
        revision: 1,
        cursor: Some(blob_digest(b"different predecessor")),
    };
    assert!(is_conflict(admit(
        &mut store,
        &Binding {
            predecessor: &changed_predecessor,
            capture: &EmptyCapture {
                expected_revision: 1,
                ..capture_pin.clone()
            },
            ..binding
        }
    )));
    let changed_writes = MaterializedOutputContract::new(vec![EmptyOutputSlot {
        asset: "different-landing".into(),
        ..slot()
    }])
    .unwrap();
    assert!(changed_writes.matches(&expected_bundle));
    assert!(is_conflict(admit(
        &mut store,
        &Binding {
            outputs: &changed_writes,
            ..binding
        }
    )));
    assert_eq!(
        store.ready(None, 2).unwrap().ready,
        std::slice::from_ref(&root.id)
    );
    assert_eq!(
        store.lookup_trigger_run(TRIGGER, KEY).unwrap().unwrap().id,
        run
    );
    let worker = store.register_worker("scheduled-batch-worker").unwrap();
    let claim = store.claim(&root.id, &worker, 60_000).unwrap().unwrap();
    let mut crossed = claim.clone();
    crossed.fence.invocation.task = "different-task".into();
    assert!(is_conflict(checked_completion(
        &binding, &binding, &root, &worker, &crossed
    )));

    fs::write(&source, [SAMPLE, b"\n"].concat()).unwrap();
    let (other_window, same_rows) = observe(&source);
    assert_eq!(same_rows, ROWS);
    assert!(is_conflict(checked_completion(
        &binding,
        &Binding {
            capture: &other_window,
            ..binding
        },
        &root,
        &worker,
        &claim,
    )));
    fs::write(&source, SAMPLE).unwrap();
    let (observed_capture, rows) = observe(&source);
    let observed_bundle = bundle(&rows);
    let observed = Binding {
        capture: &observed_capture,
        bundle: &observed_bundle,
        ..binding
    };
    let completion = checked_completion(&binding, &observed, &root, &worker, &claim).unwrap();

    let cas = scratch.path().join("cas");
    fs::DirBuilder::new().mode(0o700).create(&cas).unwrap();
    let artifacts = LocalArtifacts::initialize(&cas, NS).unwrap();
    let deadline = || Instant::now() + Duration::from_secs(5);
    let accept = |store: &mut SqliteTaskStore, completion: &Completion| {
        store.complete_local_capture_batch(
            completion,
            &observed_bundle,
            &observed_capture,
            &artifacts,
            MAX_BYTES,
            deadline(),
        )
    };
    assert!(matches!(
        accept(&mut store, &completion),
        Err(CommandError::Artifact(flow_model::Error(
            "ARTIFACT_UNAVAILABLE"
        )))
    ));
    let artifact = artifacts
        .install(rows.as_slice(), MAX_BYTES, deadline())
        .unwrap();
    assert_eq!(Some(&artifact), expected_bundle.artifacts().next());
    assert_eq!(
        artifacts
            .read_verified(&artifact, MAX_BYTES, deadline())
            .unwrap(),
        ROWS
    );
    let mut stale = completion.clone();
    stale.fence.epoch += 1;
    assert!(matches!(
        accept(&mut store, &stale),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    let wrong_source = EmptyCapture {
        source: "wrong-source".into(),
        ..observed_capture.clone()
    };
    assert!(is_conflict(
        store.complete_local_capture_batch(
            &Completion {
                outcome: wrong_source
                    .batch_outcome_digest(&observed_bundle.outcome_digest())
                    .unwrap(),
                ..completion.clone()
            },
            &observed_bundle,
            &wrong_source,
            &artifacts,
            MAX_BYTES,
            deadline(),
        )
    ));
    let scalar = ResultBundle::new(
        NS,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Bool(false)),
            checks: vec![],
            outputs: vec![],
        },
    )
    .unwrap();
    assert!(is_conflict(store.complete_bundle(
        &Completion {
            outcome: scalar.outcome_digest(),
            ..completion.clone()
        },
        &scalar,
    )));
    assert!(is_conflict(store.complete_empty_capture(
        &Completion {
            outcome: capture_pin.outcome_digest().unwrap(),
            ..completion.clone()
        },
        &capture_pin,
    )));
    assert_eq!(store.checkpoint(SOURCE).unwrap(), predecessor);
    assert!(store.pending_outcomes(2).unwrap().is_empty());

    // Discard the successful completion reply, remove the input and CAS, and
    // recover from the original root and commit without a worker or artifact IO.
    accept(&mut store, &completion).unwrap();
    // The actual original fence no longer authorizes a new commit. Only the
    // original commit can replay it, even if the same CAS bytes are available.
    let second_commit = Completion {
        commit: "another-commit".into(),
        ..completion.clone()
    };
    assert!(matches!(
        accept(&mut store, &second_commit),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert!(store.lookup(&second_commit.commit).unwrap().is_none());
    drop(store);
    fs::remove_file(&source).unwrap();
    fs::remove_dir_all(&cas).unwrap();
    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    let receipt = Receipt {
        completion: completion.clone(),
    };
    let accepted = reader.read_accepted_catalog_run(&run, &[]).unwrap();
    let [task] = accepted.tasks.as_slice() else {
        panic!("expected one original task")
    };
    assert_eq!(task.attempts.len(), 1);
    assert_eq!(task.receipt, receipt);
    assert_eq!(
        reader.lookup(&completion.commit).unwrap(),
        Some(receipt.clone())
    );
    assert_eq!(
        reader.lookup_bundle(&completion.commit).unwrap(),
        Some(expected_bundle.clone())
    );
    assert_eq!(
        reader.pending_outcomes(2).unwrap(),
        std::slice::from_ref(&completion.commit)
    );
    assert_eq!(
        reader.checkpoint(SOURCE).unwrap(),
        Checkpoint {
            revision: 1,
            cursor: Some(capture_pin.next_cursor.clone()),
        }
    );
    let page = reader.capture_batches(SOURCE, 1, 0, 2).unwrap();
    let [batch] = page.batches.as_slice() else {
        panic!("expected one nonempty batch")
    };
    assert_eq!(batch.commit, completion.commit);
    assert_eq!(batch.capture, capture_pin);
    assert_eq!(batch.materializations.len(), 1);
    assert_eq!(
        batch.materializations,
        reader.materializations(&completion.commit).unwrap()
    );
    assert!(is_conflict(validate_schedule_history(&reader.conn, NS)));
    let stock = OccurrenceCommand::from_retained(
        &deployment,
        *schedule.pin(),
        command.occurrence().clone(),
    );
    assert!(matches!(
        stock.resolve_admission(&reader, &schedule),
        Err(crate::schedule_wake::WakeError::Lookup(
            CommandError::Rejected(Rejection::Conflict)
        ))
    ));
    drop(reader);
    let mut store = SqliteTaskStore::open(&path).unwrap();
    assert_eq!(admit(&mut store, &binding).unwrap(), expected_admission);
    assert!(is_conflict(admit(&mut store, &changed_binding)));
    assert_eq!(accept(&mut store, &completion).unwrap(), receipt);
    assert!(is_conflict(accept(&mut store, &stale)));
    assert!(store.claim(&root.id, &worker, 60_000).unwrap().is_none());
}
