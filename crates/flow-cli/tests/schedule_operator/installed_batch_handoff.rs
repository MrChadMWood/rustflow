//! Stock admission refusals and the separate private typed provisioner.
use super::*;
use flow_core::capture_order::InitialBoundary;
use flow_model::{
    Error,
    artifact_ref::ArtifactRef,
    native_task::{Checkpoint, EmptyCapture, Rejection, trigger_run_id},
    result_bundle::{
        Coverage, EmptyOutputSlot, MaterializedOutputContract, OutputEvidence, ProposedOutcome,
        ResultBundle, ReturnValue,
    },
};
use flow_store::{native_artifacts::LocalArtifacts, native_task::CommandError};
use scheduled_capture::sample_orders::{
    LIMIT, READER, Refusal, STREAM, V1, cursor, input_pin, observe, schema, window,
};
use std::time::{Duration, Instant};

#[cfg(feature = "operator-scheduled-batch")]
#[path = "installed_batch_recovery.rs"]
mod recovery;

const NAMESPACE: &str = "workspace:r128:921aff948744423cb1710b8034272dee";
const KEY: &str = "schedule-tick-v1:86400";
const TASK: &str = "poll-orders";
const SNAPSHOT: &[u8] = br#"{"stream":"sample-orders-v1","sealed_through":1,
"columns":[["seq","uint64"],["order","string"],["quantity","uint32"]],
"changes":[{"seq":1,"order":"A-17","quantity":2}]}"#;
const ROWS: &[u8] = br#"[{"seq":1,"order":"A-17","quantity":2}]"#;

fn batch_operands(
    snapshot_pin: &str,
) -> (
    EmptyCapture,
    MaterializedOutputContract,
    ResultBundle,
    ArtifactRef,
) {
    let capture = EmptyCapture {
        source: STREAM.into(),
        expected_revision: 0,
        next_cursor: cursor(1),
        window: window(0, 1, snapshot_pin),
        schema: schema(&V1),
    };
    let slot = EmptyOutputSlot {
        asset: "scheduled-order-landing".into(),
        coordinate: format!(
            "asset_coordinate:{}",
            blob_digest(b"scheduled-order-landing")
        ),
        binding: format!("asset_binding:{}", blob_digest(READER)),
    };
    let outputs = MaterializedOutputContract::new(vec![slot.clone()]).unwrap();
    let reference = ArtifactRef::local(NAMESPACE, &blob_digest(ROWS), ROWS.len() as u64).unwrap();
    let bundle = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: None,
            checks: vec![],
            outputs: vec![OutputEvidence {
                coordinate: slot.coordinate,
                binding: slot.binding,
                coverage: Coverage::Materialized(reference.clone()),
            }],
        },
    )
    .unwrap();
    assert!(outputs.matches(&bundle));
    (capture, outputs, bundle, reference)
}

// Mirror the test-only native pin format without importing or exposing its
// admission capability. This produces a cut, not an admission credential.
fn reserved_cut(
    deployment: &Deployment,
    run: &str,
    head: &Checkpoint,
    capture: &EmptyCapture,
    outputs: &MaterializedOutputContract,
    bundle: &ResultBundle,
) -> CatalogTaskCut {
    CatalogTaskCut {
        task: TASK.into(),
        definition: blob_digest(b"rustflow/private-scheduled-batch-reader/v1"),
        inputs: blob_digest(
            &serde_json::to_vec(&(
                "rustflow/private-scheduled-batch-inputs/v1",
                &deployment.namespace,
                &deployment.incarnation,
                run,
                TASK,
                head.revision,
                &head.cursor,
                capture
                    .batch_outcome_digest(&bundle.outcome_digest())
                    .unwrap(),
            ))
            .unwrap(),
        ),
        output_contract: outputs.digest(),
    }
}

#[test]
#[ignore = "requires a matching stock wheel, separately installed typed provisioner, and Linux user namespaces"]
fn wheel_timer_and_private_provisioner_accept_original_batch_once() {
    exercise_installed_batch(Followup::Accept);
}

#[test]
#[ignore = "requires the installed timer/provisioner pair and an exact-built Linux flow-store unit test executable"]
fn wheel_timer_original_batch_reaches_read_only_sensor_selection() {
    let probe = PathBuf::from(
        std::env::var_os("RF_M405_INSTALLED_CAPTURE_SENSOR_PROBE")
            .expect("flow-store unit test executable required"),
    );
    assert!(probe.is_absolute() && probe.is_file());
    exercise_installed_batch(Followup::Sensor(&probe));
}

#[test]
#[ignore = "requires the matching stock wheel, typed provisioner, and private timer inputs"]
fn wheel_timer_batch_then_scheduled_empty_preserves_exact_backlog() {
    exercise_installed_batch(Followup::Joined);
}

#[test]
#[ignore = "requires the separately built typed provisioner and private timer inputs"]
fn native_timer_batch_then_scheduled_empty_preserves_exact_backlog() {
    exercise_batch(
        Path::new(env!("CARGO_BIN_EXE_flow-local")),
        None,
        Followup::Joined,
    );
}

enum Followup<'a> {
    Accept,
    Sensor(&'a Path),
    Joined,
    #[cfg(feature = "operator-scheduled-batch")]
    Interrupt(recovery::Boundary),
}

fn exercise_installed_batch(followup: Followup<'_>) {
    let flow = installed_flow();
    let stock = installed_binary();
    assert_eq!(flow.ancestors().nth(2), stock.ancestors().nth(6));
    exercise_batch(&stock, Some(&flow), followup);
}

fn exercise_batch(stock: &Path, installed_flow: Option<&Path>, followup: Followup<'_>) {
    const PREFIX: &str = "flow-scheduled-batch-provisioner: ";
    let provisioner = PathBuf::from(
        std::env::var_os("RF_M405_PRIVATE_BATCH_PROVISIONER").expect("separate installed binary"),
    );
    assert!(provisioner.is_absolute() && provisioner.is_file());
    assert_ne!(
        stock.canonicalize().unwrap(),
        provisioner.canonicalize().unwrap()
    );
    if installed_flow.is_some() {
        assert!(
            !stock
                .with_file_name("flow-scheduled-batch-provisioner")
                .exists(),
            "stock wheel must not install the provisioner"
        );
    }
    let scratch = scratch();
    let source = scratch.0.join("sample-orders.json");
    let cas = scratch.0.join("cas");
    let binding_path = scratch.0.join("owner-binding.json");
    write_private(&source, SNAPSHOT);
    fs::DirBuilder::new().mode(0o700).create(&cas).unwrap();
    let artifacts = LocalArtifacts::initialize(&cas, NAMESPACE).unwrap();
    let head = Checkpoint::default();
    let snapshot_pin = blob_digest(SNAPSHOT);
    let (capture, outputs, bundle, reference) = batch_operands(&snapshot_pin);
    let run_id = trigger_run_id(NAMESPACE, "daily", KEY).unwrap();
    let spec = DailyCivilSpec {
        last_day: 1,
        ..SPEC
    };
    let fixture = initialize_fixture_with_cut(scratch, NAMESPACE, spec, utc_tzif(), |deployment| {
        reserved_cut(deployment, &run_id, &head, &capture, &outputs, &bundle)
    });
    let schedule = DailyCivilSchedule::new(
        "daily",
        spec,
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
        panic!("fixture did not independently prepare the designated evaluation");
    };
    let evaluation = page.evaluation;
    let expected = fixture.cut.invocation(&run_id).unwrap();
    let shim;
    let (flow, schedule_cli, schedule_group) = if let Some(flow) = installed_flow {
        (flow, flow, "schedule")
    } else {
        shim = timer_shim(&fixture);
        (shim.as_path(), stock, "__daily_schedule_operator")
    };
    let (owner, handoff) = designate_timer(
        &fixture,
        flow,
        "batch",
        DAY,
        json!({"page_days":1,"after_revision":0,"evaluation_limit":2,"expected_cursor_revision":0}),
    );
    let profile = owner.join("wake.json");
    let binding = json!({
        "version":1,
        "schedule_profile":profile,
        "evaluation_id":evaluation.id,
        "snapshot_digest":snapshot_pin,
        "member_digest":blob_digest(ROWS),
        "member_length":ROWS.len(),
    });
    write_private(&binding_path, &serde_json::to_vec(&binding).unwrap());
    let write_binding =
        |data: &Value| fs::write(&binding_path, serde_json::to_vec(data).unwrap()).unwrap();
    let run_private = |action: &str| {
        Command::new(&provisioner)
            .arg(action)
            .arg(&binding_path)
            .current_dir(&fixture.scratch.0)
            .env_remove("RUSTFLOW_SCHEDULED_BATCH_OWNER_UID")
            .output()
            .unwrap()
    };
    let assert_refused = |output: Output, error: &str| {
        assert!(!output.status.success());
        assert!(output.stdout.is_empty());
        assert_eq!(
            String::from_utf8(output.stderr).unwrap().trim(),
            format!("{PREFIX}{error}")
        );
    };
    let decode = |output: Output| -> Value {
        assert!(output.status.success(), "{output:?}");
        assert!(output.stderr.is_empty());
        serde_json::from_slice(&output.stdout).unwrap()
    };
    let deployment = fixture.store.deployment().clone();
    drop(fixture.store);
    timer_refused(
        &owner,
        DAY,
        "wake",
        "flow-local: DAILY_OPERATOR_ADMISSION_UNCONFIRMED",
    );
    let durable = || {
        scheduled_capture::durable_bytes(&fixture.scratch.0).map(|f| f.filter(|b| !b.is_empty()))
    };
    let commands =
        || ["wake.command", "occurrence.command"].map(|n| fs::read(handoff.join(n)).unwrap());
    let retained_commands = commands();
    let before = durable();
    let stock_resolve = |ok| run(schedule_cli, schedule_group, "resolve", &profile, &[], ok);
    assert_eq!(stock_resolve(true)["admission"]["status"], "inconclusive");
    assert_eq!(
        decode(run_private("resolve")),
        json!({"status":"inconclusive","receipt":null})
    );
    let wrong_owner = |action: &str| {
        Command::new("unshare")
            .args(["--user", "--map-root-user", "--"])
            .arg(&provisioner)
            .arg(action)
            .arg(&binding_path)
            .env("RUSTFLOW_SCHEDULED_BATCH_OWNER_UID", "0")
            .output()
            .unwrap()
    };
    assert_refused(wrong_owner("accept"), "SCHEDULED_BATCH_WRONG_OWNER");
    fs::set_permissions(&binding_path, fs::Permissions::from_mode(0o644)).unwrap();
    assert_refused(run_private("accept"), "INVALID_SCHEDULED_BATCH_CONFIG");
    fs::set_permissions(&binding_path, fs::Permissions::from_mode(0o600)).unwrap();
    let mut crossed = binding.clone();
    crossed["evaluation_id"] = json!(format!(
        "{SCHEDULE_EVALUATION_ID_PREFIX}{}",
        blob_digest(b"crossed evaluation")
    ));
    write_binding(&crossed);
    assert_refused(run_private("accept"), "SCHEDULED_BATCH_HANDOFF_REFUSED");
    let mut crossed_member = binding.clone();
    crossed_member["member_digest"] = json!(blob_digest(b"other output bytes"));
    write_binding(&crossed_member);
    assert_refused(run_private("accept"), "SCHEDULED_BATCH_BINDING_MISMATCH");
    let stale_profile = fixture.scratch.0.join("stale-profile.json");
    let mut stale: Value = serde_json::from_slice(&fs::read(&profile).unwrap()).unwrap();
    stale["incarnation"] = json!("old-incarnation");
    write_private(&stale_profile, &serde_json::to_vec(&stale).unwrap());
    let mut rebound = binding.clone();
    rebound["schedule_profile"] = json!(stale_profile);
    write_binding(&rebound);
    assert_refused(run_private("accept"), "SCHEDULED_BATCH_BINDING_MISMATCH");
    write_binding(&binding);
    fs::write(&source, [SNAPSHOT, b"\n"].concat()).unwrap();
    assert_refused(run_private("accept"), "SCHEDULED_BATCH_OBSERVATION_REFUSED");
    fs::write(&source, SNAPSHOT).unwrap();
    assert_refused(run_private("accept"), "SCHEDULED_BATCH_MEMBER_REFUSED");
    assert_eq!(durable(), before);
    {
        let reader = SqliteTaskStore::open_read_only(&fixture.db).unwrap();
        assert!(reader.lookup_trigger_run("daily", KEY).unwrap().is_none());
        assert!(
            reader
                .read_catalog_invocation(&expected.id)
                .unwrap()
                .is_none()
        );
        assert_eq!(reader.checkpoint(STREAM).unwrap(), head);
        assert!(reader.pending_outcomes(2).unwrap().is_empty());
    }

    let observed = observe(&source, &snapshot_pin, &head, 0, 1).unwrap();
    assert_eq!(observed.capture, capture);
    let rows = observed.rows.as_deref().unwrap().as_bytes();
    assert_eq!(rows, ROWS);
    let deadline = || Instant::now() + Duration::from_secs(5);
    assert_eq!(
        artifacts.install(rows, LIMIT, deadline()).unwrap(),
        reference
    );
    assert_eq!(
        artifacts
            .read_verified(&reference, LIMIT, deadline())
            .unwrap(),
        ROWS
    );
    drop(artifacts);

    #[cfg(feature = "operator-scheduled-batch")]
    if let Followup::Interrupt(boundary) = followup {
        let pins = recovery::Pins {
            db: &fixture.db,
            handoff: &handoff,
            schedule: &schedule,
            evaluation: &evaluation,
            expected: &expected,
            deployment: &deployment,
            operands: flow_store::schedule_wake::BatchOperands {
                predecessor: &head,
                capture: &capture,
                outputs: &outputs,
                bundle: &bundle,
            },
        };
        pins.check(recovery::State::Unadmitted);
        let profile_bytes = fs::read(&profile).unwrap();
        recovery::kill_at(boundary, &provisioner, &binding_path);
        let state = match boundary {
            recovery::Boundary::BeforeReserve => recovery::State::Queued,
            recovery::Boundary::AfterReserve => recovery::State::Claimed,
        };
        let check_refusals = |state| {
            let prior = durable();
            pins.check(state);
            assert_refused(wrong_owner("accept"), "SCHEDULED_BATCH_WRONG_OWNER");
            assert_refused(wrong_owner("resolve"), "SCHEDULED_BATCH_WRONG_OWNER");
            assert_refused(run_private("accept"), "SCHEDULED_BATCH_RESOLVE_ONLY");
            // The current private wire does NOT equate a missing receipt
            // with no admission. The exact native point above distinguishes
            // the states; this command continues to refuse any retry.
            assert_eq!(
                decode(run_private("resolve")),
                json!({"status":"inconclusive","receipt":null})
            );
            for (changed, error) in [
                (&crossed, "SCHEDULED_BATCH_HANDOFF_REFUSED"),
                (&rebound, "SCHEDULED_BATCH_BINDING_MISMATCH"),
                (&crossed_member, "SCHEDULED_BATCH_BINDING_MISMATCH"),
            ] {
                write_binding(changed);
                assert_refused(run_private("resolve"), error);
                assert_refused(run_private("accept"), error);
            }
            write_binding(&binding);
            assert_eq!(
                stock_resolve(false),
                "flow-local: DAILY_OPERATOR_RESOLUTION_FAILED"
            );
            timer_refused(&owner, DAY, "wake", "designation spent or interrupted");
            pins.check(state);
            assert_eq!(commands(), retained_commands);
            assert_eq!(fs::read(&profile).unwrap(), profile_bytes);
            assert_eq!(durable(), prior);
        };
        check_refusals(state);
        fs::remove_file(&source).unwrap();
        fs::remove_dir_all(&cas).unwrap();
        check_refusals(state);
        println!(
            "ORIGINAL_TYPED_BATCH {state:?} evaluation={} request={KEY} root={} receipt=NONE retry=REFUSED",
            evaluation.id, expected.id.run
        );
        if state == recovery::State::Claimed {
            pins.settle_expiry_as_hold();
            check_refusals(recovery::State::Held);
            println!(
                "ORIGINAL_TYPED_BATCH Held evaluation={} request={KEY} root={} receipt=NONE retry=REFUSED",
                evaluation.id, expected.id.run
            );
        }
        return;
    }

    let launched = decode(run_private("accept"));
    assert_eq!(launched["status"], "retained");
    // Drop the first caller's reply as an authority input and independently
    // recover durable acceptance without the source. Only the joined case
    // keeps the original CAS available for a subsequent consumer.
    fs::remove_file(&source).unwrap();
    if !matches!(followup, Followup::Joined) {
        fs::remove_dir_all(&cas).unwrap();
    }
    let after = durable();
    let replay = decode(run_private("resolve"));
    assert_eq!(replay, launched);
    assert_eq!(decode(run_private("resolve")), replay);
    assert_refused(run_private("accept"), "SCHEDULED_BATCH_RESOLVE_ONLY");
    assert_eq!(
        stock_resolve(false),
        "flow-local: DAILY_OPERATOR_RESOLUTION_FAILED"
    );
    timer_refused(&owner, DAY, "wake", "designation spent or interrupted");

    let reader = SqliteTaskStore::open_read_only(&fixture.db).unwrap();
    let receipt: Receipt = serde_json::from_value(replay["receipt"].clone()).unwrap();
    let completion = &receipt.completion;
    assert_eq!(completion.fence.invocation, expected.id);
    assert_eq!(completion.fence.deployment, deployment);
    assert_eq!(completion.fence.epoch, 1);
    assert_eq!(completion.status, OutcomeStatus::Succeeded);
    assert_eq!(
        completion.commit,
        format!("local:{}", completion.fence.attempt)
    );
    assert_eq!(
        completion.outcome,
        capture
            .batch_outcome_digest(&bundle.outcome_digest())
            .unwrap()
    );
    assert_eq!(replay["evaluation_id"], evaluation.id);
    let evaluation_id = evaluation.id.clone();
    assert_eq!(replay["request_key"], KEY);
    assert_eq!(
        replay["capture"],
        json!({
            "source":STREAM, "revision":1, "cursor":capture.next_cursor,
        "window":capture.window, "schema":capture.schema, "member":reference.to_value()
        })
    );
    assert_eq!(
        reader.lookup_trigger_run("daily", KEY).unwrap().unwrap().id,
        run_id
    );
    assert_eq!(
        reader
            .lookup_trigger_evaluation("daily", &evaluation.id)
            .unwrap(),
        Some(evaluation)
    );
    assert_eq!(reader.trigger_cursor("daily").unwrap().revision, 1);
    assert_eq!(
        reader.checkpoint(STREAM).unwrap(),
        Checkpoint {
            revision: 1,
            cursor: Some(capture.next_cursor.clone())
        }
    );
    assert_eq!(
        reader.lookup(&completion.commit).unwrap(),
        Some(receipt.clone())
    );
    assert_eq!(
        reader.lookup_bundle(&completion.commit).unwrap(),
        Some(bundle)
    );
    let history = reader.capture_batches(STREAM, 1, 0, 2).unwrap();
    let [batch] = history.batches.as_slice() else {
        panic!("expected exactly one accepted batch")
    };
    assert_eq!(batch.commit, completion.commit);
    assert_eq!(batch.capture, capture);
    assert_eq!(
        batch.materializations,
        reader.materializations(&completion.commit).unwrap()
    );
    assert_eq!(batch.materializations.len(), 1);
    assert_eq!(
        reader.pending_outcomes(2).unwrap(),
        std::slice::from_ref(&completion.commit)
    );
    let accepted = reader.read_accepted_catalog_run(&run_id, &[]).unwrap();
    let [task] = accepted.tasks.as_slice() else {
        panic!("expected one original task")
    };
    assert_eq!(task.receipt, receipt);
    assert_eq!(task.attempts.len(), 1);
    assert!(reader.ready(None, 2).unwrap().ready.is_empty());
    if let Followup::Sensor(probe) = followup {
        check_sensor_selection(probe, &fixture.db, &reader, &evaluation_id, &receipt, batch);
    }
    assert_eq!(commands(), retained_commands);
    assert_eq!(durable(), after);
    if matches!(followup, Followup::Joined) {
        drop(reader);
        check_empty_successor(
            stock,
            schedule_cli,
            schedule_group,
            &profile,
            &receipt,
            batch,
        );
        assert_eq!(commands(), retained_commands);
        assert_eq!(decode(run_private("resolve")), replay);
    }
}

fn check_empty_successor(
    stock: &Path,
    schedule_cli: &Path,
    schedule_group: &str,
    original_profile: &Path,
    original: &Receipt,
    batch: &flow_model::native_task::AcceptedCaptureBatch,
) {
    const GROUP: &str = "__daily_root_wheel_fixture";
    const TRIGGER: &str = "daily-empty-after-batch";
    const TICK: i64 = 2 * DAY;
    const EMPTY_KEY: &str = "schedule-tick-v1:172800";
    let mut profile: Value = serde_json::from_slice(&fs::read(original_profile).unwrap()).unwrap();
    let db = PathBuf::from(profile["native_db"].as_str().unwrap());
    let root = db.parent().unwrap();
    let source = root.join("sample-orders.json");
    let snapshot = serde_json::to_vec(&json!({
        "stream":STREAM, "sealed_through":2, "columns":V1,
        "changes":[{"seq":1,"order":"A-17","quantity":2}],
    }))
    .unwrap();
    write_private(&source, &snapshot);
    let snapshot_digest = blob_digest(&snapshot);
    let poll = root.join("successor-poll.json");
    write_private(
        &poll,
        json!({
            "version":2, "snapshot_digest":snapshot_digest, "predecessor_commit":batch.commit,
        })
        .to_string()
        .as_bytes(),
    );
    let call = |mode, path: &Path, ok| run(stock, GROUP, mode, path, &[], ok);
    let pins = call("cut-empty", &poll, true);
    let text = |key: &str| pins[key].as_str().unwrap().to_owned();
    let cut = CatalogTaskCut {
        task: text("task"),
        definition: text("definition"),
        inputs: text("inputs"),
        output_contract: text("output_contract"),
    };
    let handoff = root.join("successor-commands");
    fs::DirBuilder::new().mode(0o700).create(&handoff).unwrap();
    let successor_profile = root.join("successor-profile.json");
    profile["commands_dir"] = json!(handoff);
    profile["trigger"] = json!(TRIGGER);
    profile["first_day"] = json!(2);
    profile["last_day"] = json!(2);
    profile["wake"]["observed_utc"] = json!(TICK);
    for name in ["task", "definition", "inputs", "output_contract"] {
        profile[name] = pins[name].clone();
    }
    write_private(&successor_profile, profile.to_string().as_bytes());

    let tzif = utc_tzif();
    let calendar =
        PinnedCalendar::from_tzif(&tzif, -DAY, 9 * DAY, LIMITS, &mut |_| Ok(())).unwrap();
    let spec = DailyCivilSpec {
        first_day: 2,
        last_day: 2,
        ..SPEC
    };
    let schedule =
        DailyCivilSchedule::new(TRIGGER, spec, &calendar, &cut, LIMITS, &mut |_| Ok(())).unwrap();
    let ScheduleWake::Prepared(page) = schedule
        .prepare(&TriggerCursor::default(), TICK, 1, &mut |_| Ok(()))
        .unwrap()
    else {
        panic!("expected the designated second occurrence");
    };
    let evaluation = page.evaluation;
    let deployment = &original.completion.fence.deployment;
    let empty_run = trigger_run_id(&deployment.namespace, TRIGGER, EMPTY_KEY).unwrap();
    let id = cut.invocation(&empty_run).unwrap().id;
    assert_ne!(id.run, original.completion.fence.invocation.run);
    let binding = root.join("successor-binding.json");
    write_private(
        &binding,
        json!({
            "version":1, "schedule_profile":successor_profile, "poll":poll,
            "evaluation_id":evaluation.id, "request_key":EMPTY_KEY,
        })
        .to_string()
        .as_bytes(),
    );
    let mut writer = SqliteTaskStore::open(&db).unwrap();
    writer.publish_catalog_task_cut(&cut).unwrap();
    writer.register_daily_schedule(&schedule).unwrap();
    assert_eq!(writer.trigger_cursor(TRIGGER).unwrap().revision, 0);
    drop(writer);
    run(
        schedule_cli,
        schedule_group,
        "wake-once",
        &successor_profile,
        &[],
        true,
    );
    let reopened = SqliteTaskStore::open_read_only(&db).unwrap();
    assert_eq!(
        reopened
            .lookup_trigger_evaluation(TRIGGER, &evaluation.id)
            .unwrap(),
        Some(evaluation)
    );
    assert_eq!(
        reopened
            .lookup_trigger_run(TRIGGER, EMPTY_KEY)
            .unwrap()
            .unwrap()
            .id,
        empty_run
    );
    assert_eq!(reopened.checkpoint(STREAM).unwrap().revision, 1);
    drop(reopened);
    assert_eq!(
        call("resolve-empty", &binding, true),
        json!({"status":"inconclusive","invocation":id})
    );

    // Replacing only the predecessor refuses before a claim, even with a
    // valid sealed empty snapshot and a ready invocation.
    let good_poll = fs::read(&poll).unwrap();
    let mut crossed: Value = serde_json::from_slice(&good_poll).unwrap();
    crossed["predecessor_commit"] = json!("other-commit");
    fs::write(&poll, crossed.to_string()).unwrap();
    assert_eq!(
        call("launch-empty", &binding, false),
        "flow-local: DAILY_ROOT_FIXTURE_BINDING_MISMATCH"
    );
    fs::write(&poll, good_poll).unwrap();
    call("launch-empty", &binding, true);
    fs::remove_file(&source).unwrap();
    let durable = || scheduled_capture::durable_bytes(root).map(|f| f.filter(|b| !b.is_empty()));
    let after = durable();
    let replay = call("resolve-empty", &binding, true);
    assert_eq!(replay["status"], "accepted_empty");
    let receipt: Receipt = serde_json::from_value(replay["receipt"].clone()).unwrap();
    let completion = &receipt.completion;
    assert_eq!(completion.fence.invocation, id);
    assert_eq!(completion.fence.deployment, *deployment);
    assert_eq!(completion.fence.epoch, 1);
    assert_ne!(completion.commit, original.completion.commit);
    let reader = SqliteTaskStore::open_read_only(&db).unwrap();
    assert_eq!(reader.trigger_cursor(TRIGGER).unwrap().revision, 1);
    assert_eq!(reader.trigger_cursor("daily").unwrap().revision, 1);
    assert_eq!(
        reader.checkpoint(STREAM).unwrap(),
        Checkpoint {
            revision: 2,
            cursor: Some(cursor(2))
        }
    );
    assert_eq!(
        reader.lookup(&original.completion.commit).unwrap().as_ref(),
        Some(original)
    );
    assert_eq!(
        reader
            .read_completed_empty_capture(
                STREAM,
                InitialBoundary {
                    revision: 2,
                    commit: &completion.commit
                },
                &window(1, 2, &snapshot_digest),
            )
            .unwrap(),
        Some(receipt.clone())
    );
    assert!(
        reader
            .materializations(&completion.commit)
            .unwrap()
            .is_empty()
    );
    let accepted = reader.read_accepted_catalog_run(&empty_run, &[]).unwrap();
    let [task] = accepted.tasks.as_slice() else {
        panic!("expected one successor task");
    };
    assert_eq!(task.receipt, receipt);
    assert_eq!(task.attempts.len(), 1);
    assert!(reader.ready(None, 2).unwrap().ready.is_empty());
    drop(reader);

    let mut selection = json!({
        "version":1, "native_db":db, "namespace":deployment.namespace,
        "incarnation":deployment.incarnation, "source":STREAM, "cut":1, "after":0,
        "limit":4, "consumer":"installed-capture-sensor-probe", "target":"warehouse",
        "target_incarnation":"warehouse-v1", "generation":1,
        "policy":blob_digest(b"fixture exact scheduled capture sensor selection"),
        "readers":[{"schema":batch.capture.schema,"reader":blob_digest(READER)}],
    });
    let selection_path = root.join("successor-backlog.json");
    write_private(&selection_path, selection.to_string().as_bytes());
    for cut in [1, 2] {
        selection["cut"] = json!(cut);
        fs::write(&selection_path, selection.to_string()).unwrap();
        let page = run(
            stock,
            "operator-inbox-delivery",
            "pending",
            &selection_path,
            &[],
            true,
        );
        assert_eq!(page["cut"], cut);
        assert_eq!(
            page["batches"],
            json!([{
                "revision":1, "commit":batch.commit, "schema":batch.capture.schema,
                "reader":blob_digest(READER), "materializations":[batch.materializations[0].id],
            }])
        );
    }
    assert_eq!(
        call("launch-empty", &binding, false),
        "flow-local: DAILY_ROOT_FIXTURE_NOT_CLAIMABLE"
    );
    assert_eq!(durable(), after);
}

fn check_sensor_selection(
    probe: &Path,
    db: &Path,
    reader: &SqliteTaskStore,
    occurrence: &str,
    receipt: &Receipt,
    batch: &flow_model::native_task::AcceptedCaptureBatch,
) {
    use flow_model::native_selection::{CaptureSelectionRequest, ExactCaptureRequest};
    use std::{collections::BTreeMap, num::NonZeroU64};

    let [material] = batch.materializations.as_slice() else {
        panic!("expected one original materialization");
    };
    // This reader pin comes from the separately provisioned fixture's reader
    // contract, not the latest schema or a reader inferred from native rows.
    let schema = schema(&V1);
    let reader_pin = blob_digest(READER);
    assert_eq!(batch.capture.schema, schema);
    assert_eq!(material.binding, format!("asset_binding:{reader_pin}"));
    let cut = batch.capture.revision().unwrap();
    assert_eq!(cut, 1);
    let request = CaptureSelectionRequest {
        consumer: "installed-capture-sensor-probe",
        target: "warehouse",
        target_incarnation: "warehouse-v1",
        generation: NonZeroU64::MIN,
        policy: &blob_digest(b"fixture exact scheduled capture sensor selection"),
        source: STREAM,
        cut,
        after: 0,
        limit: 1,
        readers: &BTreeMap::from([(schema, reader_pin.clone())]),
        exact_inputs: Some(std::slice::from_ref(&material.id)),
    };
    let recipe = ExactCaptureRequest::from_request(&request).unwrap();
    let pinned = reader.plan_capture_inputs(&request).unwrap();
    let [selected] = pinned.batches() else {
        panic!("expected one input on the original installed source");
    };
    assert_eq!(&selected.batch, batch);
    assert_eq!(selected.reader, reader_pin);

    // Pass only trusted harness metadata. The selector must reopen the same
    // path and verify the pins against native history, not import that history.
    const CASE: &str = "native_task::trigger::journey::selected::installed_capture::read_original_format70_capture";
    let output = Command::new(probe)
        .args(["--exact", CASE, "--ignored", "--nocapture"])
        .env("RUSTFLOW_TEST_INSTALLED_CAPTURE_DB", db)
        .env(
            "RUSTFLOW_TEST_INSTALLED_CAPTURE_PINS",
            serde_json::to_string(&(
                occurrence,
                receipt,
                recipe.canonical_json(),
                pinned.digest(),
            ))
            .unwrap(),
        )
        .output()
        .unwrap();
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(
        output.status.success(),
        "{stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let report = format!(
        "ORIGINAL_FORMAT70_SELECTION occurrence={} commit={} cut={} materialization={} schema={} reader={} selection={} same_store=FORMAT_REFUSED",
        occurrence,
        batch.commit,
        cut,
        material.id,
        batch.capture.schema,
        reader_pin,
        pinned.digest()
    );
    assert!(stdout.lines().any(|line| line == report), "{stdout}");
    println!("{report}");
}

#[test]
#[ignore = "requires matching RF_M405_INSTALLED_FLOW and RF_M405_INSTALLED_FLOW_LOCAL with RF_M405_TIMER_PYTHON"]
fn wheel_retains_exact_reserved_batch_occurrence_without_admitting_it() {
    let flow = installed_flow();
    let binary = installed_binary();
    assert_eq!(flow.ancestors().nth(2), binary.ancestors().nth(6));
    let scratch = scratch();
    let source = scratch.0.join("sample-orders.json");
    write_private(&source, SNAPSHOT);
    let cas = scratch.0.join("cas");
    fs::DirBuilder::new().mode(0o700).create(&cas).unwrap();
    let artifacts = LocalArtifacts::initialize(&cas, NAMESPACE).unwrap();
    let head = Checkpoint::default();
    let snapshot_pin = blob_digest(SNAPSHOT);
    let (capture, outputs, bundle, reference) = batch_operands(&snapshot_pin);
    let observed = observe(&source, &snapshot_pin, &head, 0, 1).unwrap();
    assert_eq!(observed.capture, capture);
    let rows = observed.rows.as_deref().unwrap().as_bytes();
    assert_eq!(rows, ROWS);
    let deadline = || Instant::now() + Duration::from_secs(5);
    assert_eq!(
        artifacts.install(rows, LIMIT, deadline()).unwrap(),
        reference
    );
    assert_eq!(
        artifacts
            .read_verified(&reference, LIMIT, deadline())
            .unwrap(),
        ROWS
    );

    let run_id = trigger_run_id(NAMESPACE, "daily", KEY).unwrap();
    let spec = DailyCivilSpec {
        last_day: 1,
        ..SPEC
    };
    let fixture = initialize_fixture_with_cut(scratch, NAMESPACE, spec, utc_tzif(), |deployment| {
        reserved_cut(deployment, &run_id, &head, &capture, &outputs, &bundle)
    });
    let (owner, handoff) = designate_timer(
        &fixture,
        &flow,
        "reserved-batch",
        DAY,
        json!({"page_days":1,"after_revision":0,"evaluation_limit":2,"expected_cursor_revision":0}),
    );
    let profile = owner.join("wake.json");
    let Fixture {
        db,
        mut store,
        calendar,
        cut,
        scratch,
        ..
    } = fixture;
    let schedule =
        DailyCivilSchedule::new("daily", spec, &calendar, &cut, LIMITS, &mut |_| Ok(())).unwrap();
    let ScheduleWake::Prepared(page) = schedule
        .prepare(&TriggerCursor::default(), DAY, 1, &mut |_| Ok(()))
        .unwrap()
    else {
        panic!("expected the one reserved occurrence");
    };
    let evaluation = page.evaluation;
    let expected = cut.invocation(&run_id).unwrap();
    // Even a provisioner with exact capture and CAS evidence cannot attach
    // the declaration through the standalone batch route.
    assert!(matches!(
        store.submit_capture_batch(&expected, &outputs, STREAM, head.revision),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    assert!(store.ready(None, 2).unwrap().ready.is_empty());
    drop(store);
    timer_refused(
        &owner,
        DAY,
        "wake",
        "flow-local: DAILY_OPERATOR_ADMISSION_UNCONFIRMED",
    );

    let commands =
        || ["wake.command", "occurrence.command"].map(|n| fs::read(handoff.join(n)).unwrap());
    let retained_commands = commands();
    let durable_digests = || {
        // A read-only SQLite reopen can create an empty WAL for coordination.
        // Ignore that distinction, but pin every nonempty sidecar and the DB.
        scheduled_capture::durable_bytes(&scratch.0).map(|file| {
            file.filter(|bytes| !bytes.is_empty())
                .map(|bytes| blob_digest(&bytes))
        })
    };
    let prior = durable_digests();
    let assert_pending = || {
        let reader = SqliteTaskStore::open_read_only(&db).unwrap();
        assert_eq!(
            reader
                .lookup_trigger_evaluation("daily", &evaluation.id)
                .unwrap(),
            Some(evaluation.clone())
        );
        assert_eq!(reader.trigger_cursor("daily").unwrap().revision, 1);
        let pending = reader
            .pending_daily_schedule_occurrences(&schedule, 0, 2, &mut |_| Ok(()))
            .unwrap();
        let [occurrence] = pending.occurrences.as_slice() else {
            panic!("expected the one still pending occurrence");
        };
        assert_eq!(occurrence.evaluation_id, evaluation.id);
        assert_eq!(occurrence.request, evaluation.requests[0]);
        assert_eq!(occurrence.request.key, KEY);
        assert!(reader.lookup_trigger_run("daily", KEY).unwrap().is_none());
        assert!(
            reader
                .read_catalog_invocation(&expected.id)
                .unwrap()
                .is_none()
        );
        assert!(reader.ready(None, 2).unwrap().ready.is_empty());
        assert!(reader.pending_outcomes(2).unwrap().is_empty());
        assert_eq!(reader.checkpoint(STREAM).unwrap(), head);
        assert!(
            reader
                .capture_batches(STREAM, 0, 0, 2)
                .unwrap()
                .batches
                .is_empty()
        );
    };
    let resolve = || run(&flow, "schedule", "resolve", &profile, &[], true);
    let selection = json!({
        "acceptance":{"status":"retained","result":{"id":evaluation.id,"observed_utc":DAY}},
        "admission":{"status":"inconclusive","result":null},
    });
    assert_pending();
    assert_eq!(resolve(), selection);
    assert_eq!(
        run(
            &flow,
            "schedule",
            "inspect",
            &profile,
            &[&evaluation.id, KEY],
            true
        ),
        json!({
            "evaluation_id": evaluation.id, "request_key": KEY, "observed_utc": DAY,
            "catalog_cut_digest": cut.digest().unwrap(),
            "target": {
                "task": cut.task, "definition": cut.definition, "inputs": cut.inputs,
                "output_contract": cut.output_contract,
            },
        })
    );
    // The public library equivalent refuses the very same occurrence; it
    // cannot reinterpret its pending command as a raw catalog root.
    let mut writer = SqliteTaskStore::open(&db).unwrap();
    assert!(matches!(
        writer.admit_daily_schedule_occurrence(&schedule, &evaluation.id, KEY, &mut |_| Ok(())),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    drop(writer);
    fs::remove_file(&source).unwrap();
    fs::remove_dir_all(&cas).unwrap();
    assert_eq!(resolve(), selection);
    assert_pending();
    assert_eq!(commands(), retained_commands);
    assert_eq!(durable_digests(), prior);
    timer_refused(&owner, DAY, "wake", "designation spent or interrupted");
}

#[test]
#[ignore = "requires matching RF_M405_INSTALLED_FLOW and RF_M405_INSTALLED_FLOW_LOCAL with RF_M405_TIMER_PYTHON"]
fn wheel_scheduled_batch_requires_native_admission_binding() {
    let flow = installed_flow();
    let binary = installed_binary();
    assert_eq!(flow.ancestors().nth(2), binary.ancestors().nth(6));

    // This older raw-root cut is not the newly reserved private definition.
    let head = Checkpoint::default();
    let snapshot_pin = blob_digest(SNAPSHOT);
    let run_id = trigger_run_id(NAMESPACE, "daily", KEY).unwrap();
    let (capture, outputs, bundle, reference) = batch_operands(&snapshot_pin);
    let batch_outcome = capture
        .batch_outcome_digest(&bundle.outcome_digest())
        .unwrap();
    let cut = CatalogTaskCut {
        task: TASK.into(),
        definition: blob_digest(READER),
        inputs: blob_digest(
            &serde_json::to_vec(&(
                "private-scheduled-batch-intent-v1",
                input_pin(&(&run_id, TASK), &head, 0, 1, &snapshot_pin),
                &batch_outcome,
            ))
            .unwrap(),
        ),
        output_contract: outputs.digest(),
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
    let source = fixture.scratch.0.join("sample-orders.json");
    write_private(&source, SNAPSHOT);
    let cas = fixture.scratch.0.join("cas");
    fs::DirBuilder::new().mode(0o700).create(&cas).unwrap();
    let artifacts = LocalArtifacts::initialize(&cas, NAMESPACE).unwrap();
    let (owner, handoff) = designate_timer(
        &fixture,
        &flow,
        "batch-handoff",
        DAY,
        json!({"page_days":1,"after_revision":0,"evaluation_limit":2,"expected_cursor_revision":0}),
    );
    let profile = owner.join("wake.json");
    let Fixture {
        db, store, scratch, ..
    } = fixture;
    assert!(store.ready(None, 2).unwrap().ready.is_empty());
    assert_eq!(store.checkpoint(STREAM).unwrap(), head);
    assert_eq!(store.trigger_cursor("daily").unwrap().revision, 0);
    drop(store);
    // Drop the wheel timer response; select the original retained occurrence.
    let wake = notify_timer(&owner, DAY, "wake");
    assert!(wake.status.success(), "{wake:?}");
    let resolve = || run(&flow, "schedule", "resolve", &profile, &[], true);
    let selected = resolve();
    assert_eq!(selected["acceptance"]["status"], "retained");
    assert_eq!(selected["admission"]["status"], "retained");
    let admitted = &selected["admission"]["result"];
    assert_eq!(
        admitted["evaluation_id"],
        selected["acceptance"]["result"]["id"]
    );
    assert_eq!(admitted["request_key"], KEY);
    assert_eq!(admitted["invocation"], json!(expected.id));
    let commands =
        || ["wake.command", "occurrence.command"].map(|n| fs::read(handoff.join(n)).unwrap());
    let retained_commands = commands();
    let bytes = || scheduled_capture::durable_bytes(&scratch.0);
    let mut writer = SqliteTaskStore::open(&db).unwrap();
    let prior = bytes();
    assert_eq!(
        writer.lookup_trigger_run("daily", KEY).unwrap().unwrap().id,
        run_id
    );
    assert_eq!(writer.trigger_cursor("daily").unwrap().revision, 1);
    assert_eq!(writer.checkpoint(STREAM).unwrap(), head);
    assert_eq!(
        writer.ready(None, 2).unwrap().ready,
        std::slice::from_ref(&expected.id)
    );
    for (action, field, input) in [
        ("launch", "retained_inputs", json!({"prior":-47})),
        (
            "launch-empty",
            "poll",
            json!({"version":1,"snapshot_digest":snapshot_pin}),
        ),
    ] {
        let input_path = scratch.0.join(format!("{action}-input.json"));
        write_private(&input_path, &serde_json::to_vec(&input).unwrap());
        let binding = scratch.0.join(format!("{action}-binding.json"));
        write_private(
            &binding,
            &serde_json::to_vec(&json!({
                "version":1, "schedule_profile":profile, (field):input_path,
                "evaluation_id":admitted["evaluation_id"], "request_key":KEY,
            }))
            .unwrap(),
        );
        assert_eq!(
            run(
                &binary,
                "__daily_root_wheel_fixture",
                action,
                &binding,
                &[],
                false
            ),
            "flow-local: DAILY_ROOT_FIXTURE_BINDING_MISMATCH"
        );
    }
    assert!(!scratch.0.join("scheduled-root.entered").exists());
    // The existing trusted batch planner cannot attach the contract to the
    // reserved trigger root. Do not submit another invocation or patch rows.
    assert!(matches!(
        writer.submit_capture_batch(&expected, &outputs, STREAM, head.revision),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    assert_eq!(bytes(), prior);

    // The test alone claims the exact installed timer root to probe native
    // acceptance. No shipped batch launcher is being exercised or enabled.
    let worker = writer.register_worker("scheduled-batch-probe").unwrap();
    let claim = writer
        .claim(&expected.id, &worker, 60_000)
        .unwrap()
        .unwrap();
    assert_eq!(claim.invocation, expected);
    assert_eq!(claim.fence.deployment, deployment);
    assert_eq!(claim.fence.invocation, expected.id);
    assert_eq!(claim.fence.worker_incarnation, worker);
    assert_eq!(claim.fence.epoch, 1);
    assert!(claim.predecessors.is_empty());
    let prior = bytes();
    fs::write(&source, [SNAPSHOT, b"\n"].concat()).unwrap();
    let read = || observe(&source, &snapshot_pin, &head, 0, 1);
    assert_eq!(read().err(), Some(Refusal::SnapshotSubstitution));
    assert_eq!(bytes(), prior);
    fs::write(&source, SNAPSHOT).unwrap();
    let observed = read().unwrap();
    assert_eq!(observed.capture, capture);
    let rows = observed.rows.as_deref().unwrap().as_bytes();
    assert_eq!(rows, ROWS);

    let completion = Completion {
        commit: format!("local:{}", claim.fence.attempt),
        fence: claim.fence,
        status: OutcomeStatus::Succeeded,
        outcome: batch_outcome,
    };
    let deadline = || Instant::now() + Duration::from_secs(5);
    let mut accept_batch = || {
        writer.complete_local_capture_batch(
            &completion,
            &bundle,
            &observed.capture,
            &artifacts,
            LIMIT,
            deadline(),
        )
    };
    assert!(matches!(
        accept_batch(),
        Err(CommandError::Artifact(Error("ARTIFACT_UNAVAILABLE")))
    ));
    assert_eq!(
        artifacts.install(rows, LIMIT, deadline()).unwrap(),
        reference
    );
    assert_eq!(
        artifacts
            .read_verified(&reference, LIMIT, deadline())
            .unwrap(),
        ROWS
    );
    // With the exact object present this now reaches the atomic acceptance
    // guard. Matching the digest is not enough to supply required_outputs,
    // the write set or capture_contract in the scheduled invocation row.
    assert!(matches!(
        accept_batch(),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let empty = Completion {
        outcome: capture.outcome_digest().unwrap(),
        ..completion.clone()
    };
    assert!(matches!(
        writer.complete_empty_capture(&empty, &capture),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert_eq!(bytes(), prior);
    assert!(writer.lookup(&completion.commit).unwrap().is_none());
    assert!(writer.lookup_bundle(&completion.commit).unwrap().is_none());
    assert!(writer.pending_outcomes(2).unwrap().is_empty());
    assert_eq!(writer.checkpoint(STREAM).unwrap(), head);

    // Negative control: the same raw catalog root still permits scalar
    // acceptance by a trusted native writer. This is NOT batch success or
    // fallback execution. Drop this reply and recover the scalar as such.
    let scalar_bundle = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Bool(false)),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    let scalar = Completion {
        outcome: scalar_bundle.outcome_digest(),
        ..completion.clone()
    };
    writer.complete_bundle(&scalar, &scalar_bundle).unwrap();
    drop(writer);
    fs::remove_file(&source).unwrap();
    fs::remove_dir_all(&cas).unwrap();
    let reader = SqliteTaskStore::open_read_only(&db).unwrap();
    let prior = bytes();
    assert_eq!(resolve(), selected);
    assert_eq!(commands(), retained_commands);
    let receipt = reader
        .read_catalog_invocation(&expected.id)
        .unwrap()
        .unwrap()
        .accepted
        .unwrap();
    assert_eq!(receipt.completion, scalar);
    assert_eq!(
        reader.lookup(&scalar.commit).unwrap(),
        Some(receipt.clone())
    );
    assert_eq!(
        reader.lookup_bundle(&scalar.commit).unwrap(),
        Some(scalar_bundle)
    );
    assert_eq!(
        reader.pending_outcomes(2).unwrap(),
        std::slice::from_ref(&scalar.commit)
    );
    assert!(reader.materializations(&scalar.commit).unwrap().is_empty());
    assert_eq!(
        reader
            .read_completed_empty_capture(
                STREAM,
                InitialBoundary {
                    revision: 1,
                    commit: &scalar.commit
                },
                &capture.window,
            )
            .unwrap(),
        None
    );
    assert_eq!(reader.checkpoint(STREAM).unwrap(), head);
    assert!(
        reader
            .capture_batches(STREAM, 0, 0, 2)
            .unwrap()
            .batches
            .is_empty()
    );
    let run = reader.read_accepted_catalog_run(&run_id, &[]).unwrap();
    let [task] = run.tasks.as_slice() else {
        panic!("expected one scheduled task")
    };
    assert_eq!(task.receipt, receipt);
    assert_eq!(task.attempts.len(), 1);
    assert!(reader.ready(None, 2).unwrap().ready.is_empty());
    assert_eq!(bytes(), prior);
    timer_refused(&owner, DAY, "wake", "designation spent or interrupted");
}
