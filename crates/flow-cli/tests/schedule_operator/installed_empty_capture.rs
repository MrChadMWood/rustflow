//! Matching-wheel timer admission and private completed-empty handoff.

use super::*;
use flow_core::capture_order::InitialBoundary;
use flow_model::{
    native_task::{Checkpoint, EmptyCapture, Rejection},
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};
use flow_store::native_task::CommandError;
use scheduled_capture::sample_orders::{STREAM, V1, cursor, schema, window};

const GROUP: &str = "__daily_root_wheel_fixture";
const NAMESPACE: &str = "workspace:r128:921aff948744423cb1710b8034272dee";
const KEY: &str = "schedule-tick-v1:86400";
const BINDING: &str = "flow-local: DAILY_ROOT_FIXTURE_BINDING_MISMATCH";
const NOT_CLAIMABLE: &str = "flow-local: DAILY_ROOT_FIXTURE_NOT_CLAIMABLE";
const OBSERVATION: &str = "flow-local: DAILY_EMPTY_FIXTURE_OBSERVATION_REFUSED";

#[test]
#[ignore = "requires matching wheel RF_M405_INSTALLED_FLOW and RF_M405_INSTALLED_FLOW_LOCAL with RF_M405_TIMER_PYTHON"]
fn wheel_installed_timer_accepts_one_exact_empty_poll() {
    let flow = installed_flow();
    let binary = installed_binary();
    assert_eq!(flow.ancestors().nth(2), binary.ancestors().nth(6));
    for case in [
        Case::Accepted,
        Case::SnapshotSubstitution,
        Case::WrongWindow,
        Case::Nonempty,
        Case::Scalar,
        Case::DigestOnly,
        Case::Stale,
    ] {
        journey(&binary, Some(&flow), case);
    }
}

#[test]
#[ignore = "requires RF_M405_TIMER_PYTHON (absolute CPython 3.13+ with Linux timerfd)"]
fn native_timer_checks_private_empty_handoff() {
    for case in [
        Case::Accepted,
        Case::SnapshotSubstitution,
        Case::WrongWindow,
        Case::Nonempty,
        Case::Scalar,
        Case::DigestOnly,
        Case::Stale,
    ] {
        journey(Path::new(env!("CARGO_BIN_EXE_flow-local")), None, case);
    }
}

#[derive(Clone, Copy, Debug)]
enum Case {
    Accepted,
    SnapshotSubstitution,
    WrongWindow,
    Nonempty,
    Scalar,
    DigestOnly,
    Stale,
}

fn journey(binary: &Path, installed_flow: Option<&Path>, case: Case) {
    let scratch = scratch();
    let snapshot = serde_json::to_vec(&json!({
        "stream":STREAM,
        "sealed_through":if matches!(case, Case::WrongWindow) { 2 } else { 1 },
        "columns":V1,
        "changes":if matches!(case, Case::Nonempty) {
            json!([{"seq":1,"order":"A-17","quantity":2}])
        } else {
            json!([])
        }
    }))
    .unwrap();
    let snapshot_digest = blob_digest(&snapshot);
    let poll = scratch.0.join("poll.json");
    let alternative = scratch.0.join("alternative-poll.json");
    let substituted = [snapshot.as_slice(), b"\n"].concat();
    write_private(
        &poll,
        json!({"version":1,"snapshot_digest":snapshot_digest})
            .to_string()
            .as_bytes(),
    );
    write_private(
        &alternative,
        json!({"version":1,"snapshot_digest":blob_digest(&substituted)})
            .to_string()
            .as_bytes(),
    );
    let cut = run(binary, GROUP, "cut-empty", &poll, &[], true);
    let text = |key: &str| cut[key].as_str().unwrap().to_owned();
    let fixture = initialize_fixture(
        scratch,
        NAMESPACE,
        DailyCivilSpec {
            last_day: 1,
            ..SPEC
        },
        utc_tzif(),
        CatalogTaskCut {
            task: text("task"),
            definition: text("definition"),
            inputs: text("inputs"),
            output_contract: text("output_contract"),
        },
    );
    let source = fixture.scratch.0.join("sample-orders.json");
    write_private(
        &source,
        if matches!(case, Case::SnapshotSubstitution) {
            &substituted
        } else {
            &snapshot
        },
    );
    let deployment = fixture.store.deployment().clone();
    let shim;
    let flow = match installed_flow {
        Some(flow) => flow,
        None => {
            shim = timer_shim(&fixture);
            &shim
        }
    };
    let (owner, handoff) = designate_timer(
        &fixture,
        flow,
        "empty-poll",
        DAY,
        json!({"page_days":1,"after_revision":0,"evaluation_limit":2,"expected_cursor_revision":0}),
    );
    let profile = owner.join("wake.json");
    let schedule = DailyCivilSchedule::new(
        "daily",
        fixture.spec,
        &fixture.calendar,
        &fixture.cut,
        LIMITS,
        &mut |_| Ok(()),
    )
    .unwrap();
    let ScheduleWake::Prepared(page) = schedule
        .prepare(&TriggerCursor::default(), DAY, 1, &mut |_| Ok(()))
        .unwrap()
    else {
        panic!("expected one initial occurrence")
    };
    let evaluation_id = page.evaluation.id;
    let provision = |name: &str, field: &str, input: &Path| {
        let path = fixture.scratch.0.join(name);
        write_private(
            &path,
            json!({
                "version":1, "schedule_profile":profile, (field):input,
                "evaluation_id":evaluation_id, "request_key":KEY,
            })
            .to_string()
            .as_bytes(),
        );
        path
    };
    let binding = provision("capture-binding.json", "poll", &poll);
    let alternative = provision("other-binding.json", "poll", &alternative);
    let scalar = if installed_flow.is_some() && matches!(case, Case::Accepted) {
        let input = fixture.scratch.0.join("retained-scalar.json");
        write_private(&input, br#"{"prior":-47}"#);
        Some(provision("scalar-binding.json", "retained_inputs", &input))
    } else {
        None
    };
    let Fixture {
        db,
        store,
        scratch,
        cut,
        ..
    } = fixture;
    assert!(store.ready(None, 2).unwrap().ready.is_empty());
    assert_eq!(store.trigger_cursor("daily").unwrap().revision, 0);
    drop(store);
    // Don't use the wake reply as claim authority.
    let wake = notify_timer(&owner, DAY, "wake");
    assert!(wake.status.success(), "{case:?}: {wake:?}");
    let select = || match installed_flow {
        Some(flow) => run(flow, "schedule", "resolve", &profile, &[], true),
        None => run(
            binary,
            "__daily_schedule_operator",
            "resolve",
            &profile,
            &[],
            true,
        ),
    };
    let selected = select();
    assert_eq!(selected["acceptance"]["status"], "retained");
    assert_eq!(selected["admission"]["status"], "retained");
    assert_eq!(selected["acceptance"]["result"]["id"], evaluation_id);
    let admitted = &selected["admission"]["result"];
    assert_eq!(
        admitted["evaluation_id"],
        selected["acceptance"]["result"]["id"]
    );
    assert_eq!(admitted["request_key"], KEY);
    let id: InvocationId = serde_json::from_value(admitted["invocation"].clone()).unwrap();
    assert_eq!(cut.invocation(&id.run).unwrap().id, id);
    let call = |mode, path: &Path, ok| run(binary, GROUP, mode, path, &[], ok);
    let inconclusive = json!({"status":"inconclusive","invocation":id});
    let observe_db = || SqliteTaskStore::open_read_only(&db).unwrap();
    let before = observe_db();
    let trigger_run = before.lookup_trigger_run("daily", KEY).unwrap().unwrap();
    assert_eq!(trigger_run.id, id.run);
    assert_eq!(
        before.ready(None, 2).unwrap().ready.as_slice(),
        std::slice::from_ref(&id)
    );
    assert_eq!(before.checkpoint(STREAM).unwrap(), Checkpoint::default());
    assert_eq!(call("resolve-empty", &binding, true), inconclusive);
    drop(before);
    let bytes = || {
        scheduled_capture::durable_bytes(&scratch.0).map(|file| file.map(|body| blob_digest(&body)))
    };
    let prior = bytes();
    // The alternative poll plan cannot re-pin the original retained cut.
    assert_eq!(call("launch-empty", &alternative, false), BINDING);
    if let Some(scalar) = scalar {
        assert_eq!(call("launch", &scalar, false), BINDING);
        assert!(!scratch.0.join("scheduled-root.entered").exists());
    }
    assert_eq!(bytes(), prior);

    let capture = EmptyCapture {
        source: STREAM.into(),
        expected_revision: 0,
        next_cursor: cursor(1),
        window: window(0, 1, &snapshot_digest),
        schema: schema(&V1),
    };
    assert_eq!(capture.contract_digest().unwrap(), cut.output_contract);
    match case {
        Case::Accepted => {
            // Discard completion stdout. Reopen without the source and without
            // launching another attempt; find the original native receipt.
            assert!(
                Command::new(binary)
                    .args([GROUP, "launch-empty"])
                    .arg(&binding)
                    .env_remove("PYTHONPATH")
                    .stdout(Stdio::null())
                    .status()
                    .unwrap()
                    .success()
            );
            fs::remove_file(&source).unwrap();
            let commands = || {
                ["wake.command", "occurrence.command"]
                    .map(|name| fs::read(handoff.join(name)).unwrap())
            };
            let command_bytes = commands();
            let store = observe_db();
            let durable = bytes();
            let original = store
                .read_catalog_invocation(&id)
                .unwrap()
                .unwrap()
                .accepted
                .unwrap();
            let completion = &original.completion;
            let pin = InitialBoundary {
                revision: 1,
                commit: &completion.commit,
            };
            assert_eq!(
                call("resolve-empty", &binding, true),
                json!({"status":"accepted_empty","receipt":original})
            );
            assert_eq!(select(), selected);
            assert_eq!(commands(), command_bytes);
            assert_eq!(call("launch-empty", &binding, false), NOT_CLAIMABLE);
            assert_eq!(call("resolve-empty", &alternative, false), BINDING);
            assert_eq!(completion.fence.invocation, id);
            assert_eq!(completion.fence.deployment, deployment);
            assert_eq!(completion.fence.epoch, 1);
            assert_eq!(completion.outcome, capture.outcome_digest().unwrap());
            assert_eq!(
                completion.commit,
                format!("local:{}", completion.fence.attempt)
            );
            assert_eq!(
                store
                    .read_completed_empty_capture(STREAM, pin, &capture.window)
                    .unwrap(),
                Some(original.clone())
            );
            assert_eq!(
                store
                    .read_completed_empty_capture(STREAM, pin, &window(0, 2, &snapshot_digest))
                    .unwrap(),
                None
            );
            assert_eq!(
                store.checkpoint(STREAM).unwrap(),
                Checkpoint {
                    revision: 1,
                    cursor: Some(cursor(1))
                }
            );
            assert!(
                store
                    .capture_batches(STREAM, 1, 0, 2)
                    .unwrap()
                    .batches
                    .is_empty()
            );
            assert!(store.lookup_bundle(pin.commit).unwrap().is_none());
            assert_eq!(store.pending_outcomes(2).unwrap(), [pin.commit]);
            let accepted = store.read_accepted_catalog_run(&id.run, &[]).unwrap();
            let [task] = accepted.tasks.as_slice() else {
                panic!("expected one scheduled task")
            };
            assert_eq!(task.receipt, original);
            assert_eq!(task.attempts.len(), 1);
            assert_eq!(bytes(), durable);
        }
        Case::SnapshotSubstitution | Case::WrongWindow | Case::Nonempty => {
            assert_eq!(call("launch-empty", &binding, false), OBSERVATION);
            assert_eq!(call("resolve-empty", &binding, true), inconclusive);
            let read = observe_db();
            assert!(read.ready(None, 2).unwrap().ready.is_empty());
            assert!(read.pending_outcomes(2).unwrap().is_empty());
            assert_eq!(read.checkpoint(STREAM).unwrap(), Checkpoint::default());
        }
        Case::Scalar | Case::DigestOnly | Case::Stale => {
            // Trusted native test writer only. A raw catalog cut doesn't set
            // the store capture-contract guard; the private consumer still
            // must never interpret the resulting ordinary receipt as capture.
            let mut writer = SqliteTaskStore::open(&db).unwrap();
            let worker = writer.register_worker("control").unwrap();
            let claim = writer.claim(&id, &worker, 60_000).unwrap().unwrap();
            let mut completion = Completion {
                commit: format!("local:{}", claim.fence.attempt),
                fence: claim.fence,
                status: OutcomeStatus::Succeeded,
                outcome: capture.outcome_digest().unwrap(),
            };
            match case {
                Case::Scalar => {
                    let bundle = ResultBundle::new(
                        NAMESPACE,
                        ProposedOutcome::Succeeded {
                            returned: Some(ReturnValue::Bool(false)),
                            outputs: vec![],
                            checks: vec![],
                        },
                    )
                    .unwrap();
                    completion.outcome = bundle.outcome_digest();
                    writer.complete_bundle(&completion, &bundle).unwrap();
                    assert_eq!(
                        call("resolve-empty", &binding, false),
                        "flow-local: DAILY_EMPTY_FIXTURE_NOT_CAPTURE"
                    );
                }
                Case::DigestOnly => {
                    // A bare success with the right digest but no atomic
                    // source_capture row is also not completed-empty evidence.
                    writer.complete(&completion).unwrap();
                    assert_eq!(
                        call("resolve-empty", &binding, false),
                        "flow-local: DAILY_EMPTY_FIXTURE_NOT_CAPTURE"
                    );
                }
                Case::Stale => {
                    assert_eq!(writer.cancel(&id).unwrap(), Cancellation::HeldForRecovery);
                    assert!(matches!(
                        writer.complete_empty_capture(&completion, &capture),
                        Err(CommandError::Rejected(Rejection::Stale))
                    ));
                    assert_eq!(call("resolve-empty", &binding, true), inconclusive);
                }
                _ => unreachable!(),
            }
            drop(writer);
            // First read-only open may create an empty WAL coordination
            // sidecar after the last writer closes. Keep a stable reader for
            // the durable-byte comparison, not a change to the write path.
            let store = observe_db();
            let durable = bytes();
            assert_eq!(call("launch-empty", &binding, false), NOT_CLAIMABLE);
            assert_eq!(bytes(), durable);
            assert_eq!(
                store
                    .read_completed_empty_capture(
                        STREAM,
                        InitialBoundary {
                            revision: 1,
                            commit: &completion.commit,
                        },
                        &capture.window
                    )
                    .unwrap(),
                None
            );
            assert_eq!(store.checkpoint(STREAM).unwrap(), Checkpoint::default());
        }
    }
    let store = observe_db();
    assert_eq!(
        store.lookup_trigger_run("daily", KEY).unwrap().unwrap(),
        trigger_run
    );
    assert_eq!(store.trigger_cursor("daily").unwrap().revision, 1);
    timer_refused(&owner, DAY, "wake", "designation spent or interrupted");
}
