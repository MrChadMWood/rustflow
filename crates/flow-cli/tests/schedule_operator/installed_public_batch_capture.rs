//! One public nonempty occurrence, followed by an independent empty occurrence.
use super::*;
use flow_model::native_task::Checkpoint;
use flow_runtime::orders_snapshot::{READER, STREAM, V1, V2, cursor, schema};

const ROWS: &[u8] = br#"[{"seq":4,"order":"A-17","quantity":2}]"#;

#[test]
#[ignore = "requires matching wheel RF_M405_INSTALLED_FLOW"]
fn wheel_installed_public_schedule_batch_then_empty() {
    journey(&installed_flow(), "schedule", false, false);
}

#[test]
#[ignore = "requires matching wheel RF_M405_INSTALLED_FLOW"]
fn wheel_installed_schedule_backfill_batch_then_empty() {
    journey(&installed_flow(), "schedule", false, true);
}

#[test]
#[ignore = "requires matching wheel RF_M405_INSTALLED_FLOW"]
fn wheel_installed_schedule_backfill_capture_cancel_and_restore() {
    use flow_runtime::orders_snapshot::READER;

    let engine = installed_flow();
    let scratch = scratch();
    let workspace = scratch.0.join("orders");
    let initialized = run(&engine, "capture", "init", &workspace, &[], true);
    let db = workspace.join("native.sqlite");
    let make = |trigger: &str, day: i64, batch: bool, after: u64, through: u64| {
        let handoff = workspace.join(trigger);
        fs::DirBuilder::new().mode(0o700).create(&handoff).unwrap();
        let source = handoff.join("export.json");
        let export = json!({
            "stream": STREAM, "sealed_through": through, "columns": V1,
            "changes": [{"seq":4,"order":"A-17","quantity":2}],
        });
        let export = serde_json::to_vec(&export).unwrap();
        write_private(&source, &export);
        let mut orders = json!({
            "request_key":format!("schedule-tick-v1:{}", day * DAY),
            "snapshot":source,"snapshot_sha256":blob_digest(&export),
            "expected_revision":match after { 0 => 0, 4 => 1, 7 => 2, _ => unreachable!() },
            "after":after,"through":through,"schema_version":1,
        });
        let (kind, definition, provision) = if batch {
            orders["member"] = json!({"sha256":blob_digest(ROWS),"bytes":ROWS.len()});
            (
                "batch_orders",
                blob_digest(b"rustflow/scheduled-orders-batch-reader/v1"),
                "provision-batch",
            )
        } else {
            ("empty_orders", blob_digest(READER), "provision-empty")
        };
        let profile = json!({
            "version":1,"native_db":db,"commands_dir":handoff,
            "namespace":initialized["namespace"],"incarnation":initialized["incarnation"],
            "trigger":trigger,"first_day":day,"last_day":day,
            "second_of_day":0,"max_lateness_seconds":0,
            "tzif":utc_tzif(),"horizon_start_utc":-DAY,"horizon_end_utc":9*DAY,
            "task":"capture-orders","definition":definition,(kind):orders,
            "wake":{"observed_utc":day * DAY,"page_days":1,"after_revision":0,"evaluation_limit":2},
        });
        let path = workspace.join(format!("{trigger}.json"));
        write_private(&path, &serde_json::to_vec(&profile).unwrap());
        run(&engine, "schedule", provision, &path, &[], true);
        let selection = select(&engine, &path, &source, &day.to_string());
        (path, selection, source)
    };
    let (original, selected, source) = make("cancelled-original", 1, true, 0, 4);
    let (later, later_selection, _) = make("later", 2, false, 4, 7);
    let reader = SqliteTaskStore::open_read_only(&db).unwrap();
    let original_page = reader.trigger_cursor("cancelled-original").unwrap();
    let [file, pin, _] = selected.args();
    let reason = "Delay the original source poll";
    let offline = source.with_extension("offline");
    fs::rename(&source, &offline).unwrap();
    selected.cancel(&engine, &later, reason, false);
    assert_eq!(
        selected.inspect(&engine, &original)["progress"][0]["execution"]["status"],
        "not_observed_admitted"
    );
    let discarded = Command::new(&engine)
        .args(["schedule", "backfill-cancel"])
        .arg(&original)
        .args([file, pin, "--reason", reason])
        .stdout(Stdio::null())
        .output()
        .unwrap();
    assert!(discarded.status.success(), "{discarded:?}");
    assert_eq!(
        selected.cancel(&engine, &original, reason, true)["status"],
        "cancelled"
    );
    assert_eq!(
        selected.cancel(&engine, &original, "Different reason", false),
        "flow-local: DAILY_BACKFILL_CANCEL_REFUSED"
    );
    let cancelled = json!({"status":"cancelled","invocation":null,"reason":reason});
    assert_eq!(selected.launch(&engine, &original), cancelled);
    run(
        &engine,
        "schedule",
        "backfill-launch",
        &later,
        &later_selection.args(),
        false,
    );
    assert_eq!(reader.checkpoint(STREAM).unwrap(), Checkpoint::default());
    assert!(reader.pending_outcomes(4).unwrap().is_empty());
    assert!(
        reader
            .capture_batches(STREAM, 0, 0, 2)
            .unwrap()
            .batches
            .is_empty()
    );
    assert_eq!(
        reader.trigger_cursor("cancelled-original").unwrap(),
        original_page
    );
    assert!(
        reader
            .lookup_trigger_run("cancelled-original", "schedule-tick-v1:86400")
            .unwrap()
            .is_none()
    );
    fs::rename(offline, &source).unwrap();

    let (replacement, recovery_selection, recovered_source) =
        make("reissued-source", 1, true, 0, 4);
    assert_eq!(
        fs::read(&source).unwrap(),
        fs::read(recovered_source).unwrap()
    );
    let batch = recovery_selection.launch(&engine, &replacement);
    assert_eq!(batch["status"], "accepted");
    let empty = later_selection.launch(&engine, &later);
    assert_eq!(empty["status"], "accepted");
    let previous_head = reader.checkpoint(STREAM).unwrap();
    let (empty_profile, empty_selection, _) = make("cancelled-empty", 3, false, 7, 8);
    assert_eq!(
        empty_selection.cancel(&engine, &empty_profile, reason, true)["status"],
        "cancelled"
    );
    assert_eq!(reader.checkpoint(STREAM).unwrap(), previous_head);
    assert_eq!(reader.pending_outcomes(4).unwrap().len(), 2);
    assert_eq!(
        selected.cancel(&engine, &original, reason, true)["status"],
        "cancelled"
    );
    assert_eq!(
        recovery_selection.cancel(&engine, &replacement, reason, false),
        "flow-local: DAILY_BACKFILL_CANCEL_REFUSED"
    );

    let target = scratch.0.join("copied.sqlite");
    let old = initialized["incarnation"].as_str().unwrap();
    let cas = workspace.join("cas");
    run(
        &engine,
        "recovery-deactivate",
        "--db",
        &db,
        &["--expect-incarnation", old],
        true,
    );
    run(
        &engine,
        "recovery-copy",
        "--db",
        &db,
        &[
            "--expect-incarnation",
            old,
            "--target-db",
            target.to_str().unwrap(),
            "--artifact-root",
            cas.to_str().unwrap(),
        ],
        true,
    );
    let recovery_args = [
        "--expect-incarnation",
        old,
        "--artifact-root",
        cas.to_str().unwrap(),
    ];
    run(
        &engine,
        "recovery-validate",
        "--db",
        &target,
        &recovery_args,
        true,
    );
    let copied_profile = |profile: &Path| {
        let mut retained: Value = serde_json::from_slice(&fs::read(profile).unwrap()).unwrap();
        retained["native_db"] = json!(target);
        let path = profile.with_extension("copied.json");
        write_private(&path, &serde_json::to_vec(&retained).unwrap());
        path
    };
    let old_profile = copied_profile(&original);
    assert_eq!(
        selected.inspect(&engine, &old_profile)["progress"][0]["execution"],
        cancelled
    );
    assert_eq!(
        empty_selection.inspect(&engine, &copied_profile(&empty_profile))["progress"][0]["execution"],
        cancelled
    );
    let restored = SqliteTaskStore::open_read_only(&target).unwrap();
    assert_eq!(restored.checkpoint(STREAM).unwrap(), previous_head);
    assert_eq!(
        restored.trigger_cursor("cancelled-original").unwrap(),
        original_page
    );
    for accepted in [batch, empty] {
        let receipt: Receipt = serde_json::from_value(accepted["receipt"].clone()).unwrap();
        assert_eq!(
            restored.lookup(&receipt.completion.commit).unwrap(),
            Some(receipt)
        );
    }
    let new = run(
        &engine,
        "recovery-activate",
        "--db",
        &target,
        &recovery_args,
        true,
    );
    assert_ne!(new["incarnation"], old);
    selected.cancel(&engine, &old_profile, reason, false);
    let mut crossed: Value = serde_json::from_slice(&fs::read(&old_profile).unwrap()).unwrap();
    crossed["incarnation"] = new["incarnation"].clone();
    let fresh = workspace.join("crossed-cancelled-trigger.json");
    write_private(&fresh, &serde_json::to_vec(&crossed).unwrap());
    run(&engine, "schedule", "provision-batch", &fresh, &[], false);
    selected.cancel(&engine, &fresh, reason, false);

    let mut resumed: Value = serde_json::from_slice(&fs::read(&empty_profile).unwrap()).unwrap();
    let commands = workspace.join("restored-commands");
    fs::DirBuilder::new().mode(0o700).create(&commands).unwrap();
    resumed["native_db"] = json!(target);
    resumed["commands_dir"] = json!(commands);
    resumed["incarnation"] = new["incarnation"].clone();
    resumed["trigger"] = json!("restored-empty");
    let source = PathBuf::from(resumed["empty_orders"]["snapshot"].as_str().unwrap());
    let profile = workspace.join("restored-empty.json");
    write_private(&profile, &serde_json::to_vec(&resumed).unwrap());
    run(&engine, "schedule", "provision-empty", &profile, &[], true);
    let recovered = select(&engine, &profile, &source, "3");
    assert_eq!(recovered.launch(&engine, &profile)["status"], "accepted");
    assert_eq!(
        SqliteTaskStore::open_read_only(&target)
            .unwrap()
            .checkpoint(STREAM)
            .unwrap()
            .revision,
        previous_head.revision + 1
    );
    assert_eq!(reader.checkpoint(STREAM).unwrap(), previous_head);
}

#[test]
#[ignore = "requires matching wheel RF_M405_INSTALLED_FLOW"]
fn wheel_installed_scheduled_capture_named_check() {
    journey(&installed_flow(), "schedule", true, false);
}

#[test]
fn native_schedule_batch_then_empty_uses_ordinary_capture_workspace() {
    journey(
        Path::new(env!("CARGO_BIN_EXE_flow-local")),
        "__daily_schedule_operator",
        false,
        false,
    );
}

#[test]
fn native_scheduled_capture_named_check() {
    journey(
        Path::new(env!("CARGO_BIN_EXE_flow-local")),
        "__daily_schedule_operator",
        true,
        false,
    );
}

fn journey(engine: &Path, group: &str, evaluate_check: bool, backfill: bool) {
    let scratch = scratch();
    let workspace = scratch.0.join("orders");
    let initialized = run(engine, "capture", "init", &workspace, &[], true);
    let db = workspace.join("native.sqlite");
    let write_profile = |name: &str, profile: &Value| {
        let path = workspace.join(name);
        write_private(&path, &serde_json::to_vec(profile).unwrap());
        path
    };
    let profile = |day: i64, trigger: &str, definition: &str| {
        let handoff = workspace.join(trigger);
        fs::DirBuilder::new().mode(0o700).create(&handoff).unwrap();
        json!({
            "version":1, "native_db":db, "commands_dir":handoff,
            "namespace":initialized["namespace"], "incarnation":initialized["incarnation"],
            "trigger":trigger, "first_day":day, "last_day":day,
            "second_of_day":0, "max_lateness_seconds":0,
            "tzif":utc_tzif(), "horizon_start_utc":-DAY, "horizon_end_utc":9*DAY,
            "task":"capture-orders", "definition":definition,
            "wake":{"observed_utc":day * DAY,"page_days":1,"after_revision":0,"evaluation_limit":2},
        })
    };
    let batch_def = blob_digest(b"rustflow/scheduled-orders-batch-reader/v1");
    let source = workspace.join("batch.json");
    let changes = json!([{"seq":4,"order":"A-17","quantity":2}]);
    let export = json!({
        "stream":STREAM, "sealed_through":4, "columns":V1, "changes":changes,
    })
    .to_string();
    let mut batch = profile(1, "daily-batch", &batch_def);
    batch["batch_orders"] = json!({
        "request_key":"schedule-tick-v1:86400", "snapshot":source,
        "snapshot_sha256":blob_digest(export.as_bytes()), "expected_revision":0,
        "after":0, "through":4, "schema_version":1,
        "member":{"sha256":blob_digest(ROWS),"bytes":ROWS.len()},
    });
    let path = write_profile("batch-profile.json", &batch);
    let schedule = |mode, profile: &Path, ok| run(engine, group, mode, profile, &[], ok);
    for (name, cadence) in [
        ("weekly", json!({"kind":"weekly","weekday":"friday"})),
        ("monthly", json!({"kind":"monthly","day":2})),
    ] {
        let mut non_daily_capture = batch.clone();
        non_daily_capture["cadence"] = cadence;
        let path = write_profile(
            &format!("unsupported-{name}-capture.json"),
            &non_daily_capture,
        );
        assert!(
            schedule("provision-batch", &path, false)
                .as_str()
                .unwrap()
                .ends_with("INVALID_DAILY_OPERATOR_CONFIG")
        );
    }
    schedule("provision-empty", &path, false);
    let provisioned = schedule("provision-batch", &path, true);
    assert_eq!(provisioned["status"], "provisioned");
    assert_eq!(schedule("provision-batch", &path, true), provisioned);
    run(engine, "recovery-status", "--db", &db, &[], false);
    write_private(&source, export.as_bytes());

    let mut wrong = batch.clone();
    wrong["batch_orders"]["member"]["sha256"] = json!(blob_digest(b"substituted rows"));
    let wrong = write_profile("wrong-member.json", &wrong);
    assert!(
        schedule("wake-once", &wrong, false)
            .as_str()
            .unwrap()
            .ends_with("DAILY_OPERATOR_INVALID_BATCH_ORDERS")
    );
    let read = SqliteTaskStore::open_read_only(&db).unwrap();
    assert_eq!(read.checkpoint(STREAM).unwrap(), Checkpoint::default());
    assert_eq!(
        read.trigger_cursor("daily-batch").unwrap(),
        TriggerCursor::default()
    );
    assert!(read.pending_outcomes(2).unwrap().is_empty());
    assert_eq!(
        fs::read_dir(workspace.join("daily-batch")).unwrap().count(),
        0
    );
    drop(read);

    let batch_selection = backfill.then(|| select(engine, &path, &source, "1"));
    let admitted = if let Some(selection) = &batch_selection {
        selection.race_launch(engine, &path)
    } else {
        schedule("wake-once", &path, true)
    };
    let receipt_key = if backfill {
        "receipt"
    } else {
        "capture_receipt"
    };
    assert_eq!(
        admitted["status"],
        if backfill { "accepted" } else { "admitted" }
    );
    let original: Receipt = serde_json::from_value(admitted[receipt_key].clone()).unwrap();
    if let Some(selection) = &batch_selection {
        assert_eq!(
            selection.cancel(engine, &path, "Already admitted", false),
            "flow-local: DAILY_BACKFILL_CANCEL_REFUSED"
        );
    }
    let commit = &original.completion.commit;
    let read = SqliteTaskStore::open_read_only(&db).unwrap();
    let before = read.capture_batches(STREAM, 1, 0, 2).unwrap().batches;
    let [batch] = before.as_slice() else {
        panic!("expected one scheduled landing")
    };
    assert_eq!(batch.commit, *commit);
    assert_eq!(batch.capture.schema, schema(&V1));
    assert_eq!(batch.capture.next_cursor, cursor(4));
    let [member] = batch.materializations.as_slice() else {
        panic!("expected a singleton landing")
    };
    let repair = |workspace: &Path, revision: &str, commit: &str, backup: &Path, ok| {
        let backup = backup.to_str().unwrap();
        let selectors = if group == "schedule" {
            vec![
                STREAM,
                "--revision",
                revision,
                "--commit",
                commit,
                "--materialization",
                &member.id,
                "--file",
                backup,
            ]
        } else {
            vec![backup, STREAM, revision, commit, &member.id]
        };
        run(
            engine,
            "capture",
            "repair-landing",
            workspace,
            &selectors,
            ok,
        )
    };
    assert_eq!(member.artifact.blob_digest(), blob_digest(ROWS));
    assert_eq!(member.artifact.byte_count(), ROWS.len() as u64);
    let id = &original.completion.fence.invocation;
    let accepted = read.read_accepted_catalog_run(&id.run, &[]).unwrap();
    assert_eq!(accepted.tasks[0].receipt, original);
    assert_eq!(accepted.tasks[0].attempts.len(), 1);
    drop(read);

    let empty_source = workspace.join("empty.json");
    let export = json!({
        "stream":STREAM, "sealed_through":7, "columns":V2, "changes":changes,
    })
    .to_string();
    write_private(&empty_source, export.as_bytes());
    let mut empty = profile(2, "daily-empty", &blob_digest(READER));
    empty["empty_orders"] = json!({
        "request_key":"schedule-tick-v1:172800", "snapshot":empty_source,
        "snapshot_sha256":blob_digest(export.as_bytes()), "expected_revision":1,
        "after":4, "through":7, "schema_version":2,
    });
    let empty_path = write_profile("empty-profile.json", &empty);
    schedule("provision-batch", &empty_path, false);
    schedule("provision-empty", &empty_path, true);
    let backup = scratch.0.join("landing-backup");
    write_private(&backup, ROWS);
    repair(&workspace, "1", commit, &backup, false);
    let empty_selection = backfill.then(|| select(engine, &empty_path, &empty_source, "2"));
    let completed_empty = if let Some(selection) = &empty_selection {
        selection.launch(engine, &empty_path)
    } else {
        schedule("wake-once", &empty_path, true)
    };
    assert_eq!(completed_empty["status"], admitted["status"]);
    let read = SqliteTaskStore::open_read_only(&db).unwrap();
    assert_eq!(
        read.checkpoint(STREAM).unwrap(),
        Checkpoint {
            revision: 2,
            cursor: Some(cursor(7))
        }
    );
    assert_eq!(
        read.capture_batches(STREAM, 2, 0, 2).unwrap().batches,
        before
    );
    assert_eq!(read.trigger_cursor("daily-batch").unwrap().revision, 1);
    assert_eq!(read.trigger_cursor("daily-empty").unwrap().revision, 1);
    drop(read);

    let mut fetch = Command::new(engine);
    fetch.args(["capture", "fetch"]).arg(&workspace).arg(STREAM);
    if group == "schedule" {
        fetch.args([
            "--revision",
            "1",
            "--commit",
            commit,
            "--materialization",
            &member.id,
        ]);
    } else {
        fetch.args(["1", commit, &member.id]);
    }
    let bytes = fetch.output().unwrap();
    assert!(bytes.status.success(), "{bytes:?}");
    assert_eq!(bytes.stdout, ROWS);

    schedule("wake-once", &path, false);
    fs::remove_file(source).unwrap();
    fs::remove_file(empty_source).unwrap();
    fs::rename(workspace.join("cas"), workspace.join("offline-cas")).unwrap();
    if let (Some(batch), Some(empty)) = (&batch_selection, &empty_selection) {
        for (selection, profile, original) in [
            (batch, &path, &admitted),
            (empty, &empty_path, &completed_empty),
        ] {
            assert_eq!(
                &selection.inspect(engine, profile)["progress"][0]["execution"],
                original
            );
            assert_eq!(&selection.launch(engine, profile), original);
        }
        run(
            engine,
            "schedule",
            "backfill-inspect",
            &empty_path,
            &batch.args()[..2],
            false,
        );
        run(
            engine,
            "schedule",
            "backfill-inspect",
            &wrong,
            &batch.args()[..2],
            false,
        );
    } else {
        let resolved = schedule("resolve", &path, true);
        assert_eq!(resolved["capture_receipt"], admitted["capture_receipt"]);
        assert_eq!(resolved["admission"]["result"], admitted["selected"]);
        assert_eq!(
            schedule("resolve", &empty_path, true)["capture_receipt"],
            completed_empty["capture_receipt"]
        );
    }
    schedule("resolve", &wrong, false);
    assert!(!workspace.join("cas").exists());
    let inspect_subject = |db: &Path, commit: &str, ok: bool| {
        if group == "schedule" {
            return run(
                engine,
                "catalog",
                "check-sqlite",
                db,
                &[commit, &member.id, "quality-evaluation"],
                ok,
            );
        }
        let result = Command::new(env!("CARGO_BIN_EXE_flow"))
            .args(["catalog", "check-sqlite"])
            .arg(db)
            .args([commit, &member.id, "quality-evaluation", "--json"])
            .output()
            .unwrap();
        let report: Value = serde_json::from_slice(&result.stdout).unwrap();
        assert_eq!(result.status.success(), ok, "{report}");
        if ok {
            report["data"].clone()
        } else {
            report["error"]["code"].clone()
        }
    };
    let approval = inspect_subject(&db, commit, true);
    assert_eq!(approval["stock_capture"]["producer"], json!(original));
    assert_eq!(
        approval["stock_capture"]["asset"],
        format!(
            "landing:{}",
            blob_digest(format!("local-preview-inbox-capture-v1\0landing\0{STREAM}").as_bytes())
        )
    );
    assert_eq!(approval["subject"], json!(member.check_subject()));
    assert!(approval["checks"].is_null());
    assert!(approval["evaluation_materializations"].is_null());
    let crossed = completed_empty[receipt_key]["completion"]["commit"]
        .as_str()
        .unwrap();
    let refused = inspect_subject(&db, crossed, false);
    assert!(
        refused
            .as_str()
            .unwrap()
            .ends_with("CATALOG_VERSION_UNAVAILABLE")
    );
    if evaluate_check {
        let (console, bin) = if group == "schedule" {
            let locate = Command::new(engine.with_file_name("python"))
                .args(["-I", "-c", "from pathlib import Path; import flow_sdk; print(Path(flow_sdk.__file__).resolve().parent / '_bin')"])
                .output().unwrap();
            assert!(locate.status.success(), "{locate:?}");
            (
                engine.to_path_buf(),
                PathBuf::from(String::from_utf8(locate.stdout).unwrap().trim()),
            )
        } else {
            let bin = workspace.join("flow_sdk/_bin");
            fs::create_dir_all(&bin).unwrap();
            let binary = bin.join("flow-local");
            crate::executable::copy_executable(engine, &binary);
            (binary, bin)
        };
        let config = bin.join(".check");
        fs::DirBuilder::new().mode(0o700).create(&config).unwrap();
        let cas = workspace.join("cas");
        write_private(
            &config.join("reference.json"),
            &serde_json::to_vec(&json!({
                "version": 1, "name": "landing-quality",
                "owner_uid": rustix::process::getuid().as_raw(),
                "native_db": db, "artifact_root": cas,
                "asset": approval["stock_capture"]["asset"], "producer": original,
                "evaluation_commit": "quality-evaluation", "subject": approval["subject"],
                "definition": {
                    "kind": flow_model::check::CONTRACT_KIND, "revision": "local-artifact-utf8-v1",
                    "subjects": ["payload"],
                    "predicate": {"kind":"VALUE_EQUALS", "subject":"payload",
                        "expected":{"tag":"text", "value":std::str::from_utf8(ROWS).unwrap()}},
                },
                "report_output": {
                    "asset": "landing-quality-report",
                    "coordinate": format!("asset_coordinate:{}", blob_digest(b"landing-quality")),
                    "binding": format!("asset_binding:{}", blob_digest(b"landing-quality")),
                },
            }))
            .unwrap(),
        );
        let evaluate = || {
            Command::new(&console)
                .args(["check", "evaluate", "landing-quality"])
                .output()
                .unwrap()
        };
        let result = evaluate();
        assert!(!result.status.success(), "{result:?}");
        let pending = inspect_subject(&db, commit, true);
        assert_eq!(pending["capture_evaluation_state"], "PENDING");
        assert!(pending["checks"].is_null());
        fs::rename(workspace.join("offline-cas"), &cas).unwrap();
        let result = evaluate();
        assert!(result.status.success(), "{result:?}");
        let accepted: Value = serde_json::from_slice(&result.stdout).unwrap();
        let receipt: Receipt = serde_json::from_value(accepted["receipt"].clone()).unwrap();
        let expected = initialized["incarnation"].as_str().unwrap();
        repair(&workspace, "1", commit, &backup, false);
        run(
            engine,
            "recovery-deactivate",
            "--db",
            &db,
            &["--expect-incarnation", expected],
            true,
        );
        fs::rename(&cas, workspace.join("offline-cas")).unwrap();
        let replay = evaluate();
        assert!(replay.status.success(), "{replay:?}");
        assert_eq!(
            serde_json::from_slice::<Value>(&replay.stdout).unwrap(),
            accepted
        );
        let detail = inspect_subject(&db, commit, true);
        assert_eq!(detail["capture_evaluation_state"], "ACCEPTED");
        assert_eq!(detail["checks"][0]["verdict"], "PASS");
        assert_eq!(
            detail["evaluation_attempt"]["id"],
            receipt.completion.fence.attempt
        );
        assert_eq!(
            detail["evaluation_materializations"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        fs::rename(workspace.join("offline-cas"), &cas).unwrap();
        let blob = cas
            .join(member.artifact.workspace_id())
            .join(member.artifact.local_blob_name().unwrap());
        fs::remove_file(&blob).unwrap();
        let copy = scratch.0.join("checked-copy.sqlite");
        let copy_args = [
            "--expect-incarnation",
            expected,
            "--target-db",
            copy.to_str().unwrap(),
            "--artifact-root",
            cas.to_str().unwrap(),
        ];
        run(engine, "recovery-copy", "--db", &db, &copy_args, false);
        assert!(!copy.exists());
        let native_before = fs::read(&db).unwrap();
        let restored = repair(&workspace, "1", commit, &backup, true);
        assert_eq!(restored["artifact"], member.artifact.to_value());
        assert_eq!(fs::read(&blob).unwrap(), ROWS);
        assert!(fs::read(&db).unwrap() == native_before);
        run(engine, "recovery-copy", "--db", &db, &copy_args, true);
        assert_eq!(inspect_subject(&copy, commit, true), detail);
        let validate_args = [
            "--expect-incarnation",
            expected,
            "--artifact-root",
            cas.to_str().unwrap(),
        ];
        run(
            engine,
            "recovery-validate",
            "--db",
            &copy,
            &validate_args,
            true,
        );
        run(
            engine,
            "recovery-activate",
            "--db",
            &copy,
            &validate_args,
            false,
        );
        fs::remove_file(config.join("reference.json")).unwrap();
        fs::remove_dir(config).unwrap();
        return;
    }
    let policy = blob_digest(b"orders reader policy");
    let reader_pin = blob_digest(READER);
    let mapping = format!("{}={reader_pin}", schema(&V1));
    let pending_at = |workspace: &Path, cut: &str| {
        if group == "schedule" {
            run(
                engine,
                "capture",
                "pending",
                workspace,
                &[
                    STREAM,
                    "--cut",
                    cut,
                    "--consumer",
                    "loader",
                    "--target",
                    "warehouse",
                    "--target-incarnation",
                    "target-v1",
                    "--policy",
                    &policy,
                    "--reader",
                    &mapping,
                ],
                true,
            )
        } else {
            run(
                engine,
                "capture",
                "pending",
                workspace,
                &[
                    STREAM,
                    cut,
                    "0",
                    "32",
                    "loader",
                    "warehouse",
                    "target-v1",
                    &policy,
                    &mapping,
                ],
                true,
            )
        }
    };
    let pending = pending_at(&workspace, "2");
    assert_eq!(
        pending["batches"],
        json!([{
            "revision":1, "commit":commit, "schema":schema(&V1),
            "reader":reader_pin, "materializations":[member.id],
        }])
    );
    let read = SqliteTaskStore::open_read_only(&db).unwrap();
    assert_eq!(read.pending_outcomes(3).unwrap().len(), 2);

    let restored = scratch.0.join("restored");
    fs::DirBuilder::new().mode(0o700).create(&restored).unwrap();
    let target = restored.join("native.sqlite");
    let source_cas = workspace.join("cas");
    let cas = restored.join("cas");
    let old = initialized["incarnation"].as_str().unwrap();
    let expect = ["--expect-incarnation", old];
    let recover = |op, db: &Path, args: &[&str], ok| run(engine, op, "--db", db, args, ok);
    let copy = |ok| {
        recover(
            "recovery-copy",
            &db,
            &[
                expect[0],
                expect[1],
                "--target-db",
                target.to_str().unwrap(),
                "--artifact-root",
                source_cas.to_str().unwrap(),
            ],
            ok,
        )
    };
    let retained = [
        expect[0],
        expect[1],
        "--artifact-root",
        cas.to_str().unwrap(),
    ];
    fs::rename(workspace.join("offline-cas"), &source_cas).unwrap();
    assert_eq!(recover("recovery-status", &db, &[], true)["active"], true);
    copy(false);
    let inactive = recover("recovery-deactivate", &db, &expect, true);
    assert_eq!(inactive["active"], false);
    if let Some(selection) = &batch_selection {
        run(
            engine,
            "schedule",
            "backfill-inspect",
            &path,
            &selection.args()[..2],
            false,
        );
    }
    let blob = source_cas
        .join(initialized["namespace"].as_str().unwrap())
        .join(member.artifact.local_blob_name().unwrap());
    drop(read);
    let native_bytes = || {
        (
            fs::read(&db).unwrap(),
            fs::read(db.with_extension("sqlite-wal")).unwrap_or_default(),
        )
    };
    let native_before = native_bytes();
    fs::remove_file(&blob).unwrap();
    copy(false);
    assert!(!target.exists());
    repair(&workspace, "2", crossed, &backup, false);
    repair(&workspace, "1", crossed, &backup, false);
    repair(&workspace, "3", commit, &backup, false);
    if group == "schedule" {
        for (name, sql) in [
            (
                "held",
                "UPDATE attempt SET state = 'held' WHERE run =
                       (SELECT run FROM accepted WHERE commit_id = ?)",
            ),
            (
                "missing-admission",
                "DELETE FROM daily_schedule_admission
                                  WHERE trigger_key = 'daily-batch' AND ? IS NOT NULL",
            ),
        ] {
            let damaged = scratch.0.join(name);
            fs::DirBuilder::new().mode(0o700).create(&damaged).unwrap();
            let damaged_db = damaged.join("native.sqlite");
            let result = Command::new(engine.with_file_name("python"))
                .args([
                    "-I",
                    "-c",
                    r#"
import os, sqlite3, sys
from pathlib import Path
source, destination, sql, commit = sys.argv[1:]
os.umask(0o077)
with sqlite3.connect(Path(source).as_uri() + "?mode=ro", uri=True) as reader:
    with sqlite3.connect(destination) as copy:
        reader.backup(copy)
        copy.execute("PRAGMA journal_mode=WAL")
        assert copy.execute(sql, [commit]).rowcount == 1
"#,
                ])
                .args([
                    db.as_os_str(),
                    damaged_db.as_os_str(),
                    sql.as_ref(),
                    commit.as_ref(),
                ])
                .output()
                .unwrap();
            assert!(result.status.success(), "{result:?}");
            fs::rename(&source_cas, damaged.join("cas")).unwrap();
            run(engine, "capture", "checkpoint", &damaged, &[STREAM], true);
            repair(&damaged, "1", commit, &backup, false);
            fs::rename(damaged.join("cas"), &source_cas).unwrap();
            assert!(!blob.exists());
        }
    }
    let wrong = scratch.0.join("wrong-backup");
    write_private(&wrong, &[b'x'; ROWS.len()]);
    repair(&workspace, "1", commit, &wrong, false);
    assert!(!blob.exists());
    write_private(&blob, &[b'x'; ROWS.len()]);
    fs::set_permissions(&blob, fs::Permissions::from_mode(0o400)).unwrap();
    repair(&workspace, "1", commit, &backup, false);
    assert_eq!(fs::read(&blob).unwrap(), [b'x'; ROWS.len()]);
    fs::remove_file(&blob).unwrap();
    let report = repair(&workspace, "1", commit, &backup, true);
    assert_eq!(
        report,
        json!({"version":1,"source":STREAM,"revision":1,"commit":commit,
               "materialization":member.id,"artifact":member.artifact.to_value()})
    );
    assert_eq!(fs::read(&blob).unwrap(), ROWS);
    assert_eq!(pending_at(&workspace, "2"), pending);
    assert!(
        native_bytes() == native_before,
        "repair altered source metadata"
    );
    assert_eq!(copy(true), inactive);
    fs::rename(&source_cas, &cas).unwrap();
    assert_eq!(inspect_subject(&target, commit, true), approval);
    assert_eq!(
        recover("recovery-validate", &target, &retained, true),
        inactive
    );

    let blob = cas
        .join(initialized["namespace"].as_str().unwrap())
        .join(member.artifact.local_blob_name().unwrap());
    let moved = restored.join("offline-member");
    fs::rename(&blob, &moved).unwrap();
    write_private(&blob, &[b'x'; ROWS.len()]);
    recover("recovery-activate", &target, &retained, false);
    assert_eq!(recover("recovery-status", &target, &[], true), inactive);
    fs::rename(&moved, &blob).unwrap();
    let active = recover("recovery-activate", &target, &retained, true);
    assert_eq!(active["active"], true);
    assert_eq!(active["namespace"], initialized["namespace"]);
    assert_ne!(active["incarnation"], old);
    assert_eq!(inspect_subject(&target, commit, true), approval);
    recover("recovery-deactivate", &target, &expect, false);
    assert_eq!(recover("recovery-status", &db, &[], true), inactive);
    assert_eq!(pending_at(&restored, "1")["batches"], pending["batches"]);
    assert_eq!(pending_at(&restored, "2"), pending);
    let read = SqliteTaskStore::open_read_only(&target).unwrap();
    for receipt in [
        admitted[receipt_key].clone(),
        completed_empty[receipt_key].clone(),
    ] {
        let receipt: Receipt = serde_json::from_value(receipt).unwrap();
        assert_eq!(
            read.lookup(&receipt.completion.commit).unwrap(),
            Some(receipt)
        );
    }
    drop(read);

    let source = restored.join("next.json");
    let export = json!({
        "stream":STREAM, "sealed_through":8, "columns":V2, "changes":changes,
    })
    .to_string();
    write_private(&source, export.as_bytes());
    let mut next = profile(3, "daily-after-restore", &blob_digest(READER));
    next["native_db"] = json!(target);
    next["empty_orders"] = json!({
        "request_key":"schedule-tick-v1:259200", "snapshot":source,
        "snapshot_sha256":blob_digest(export.as_bytes()), "expected_revision":2,
        "after":7, "through":8, "schema_version":2,
    });
    let stale_profile = write_profile("stale-profile.json", &next);
    schedule("provision-empty", &stale_profile, false);
    next["incarnation"] = active["incarnation"].clone();
    let fresh_profile = write_profile("fresh-profile.json", &next);
    schedule("provision-empty", &fresh_profile, true);
    assert_eq!(
        schedule("wake-once", &fresh_profile, true)["status"],
        "admitted"
    );
    assert_eq!(pending_at(&restored, "3")["batches"], pending["batches"]);
    if backfill {
        let mut missed = profile(4, "daily-missed", &blob_digest(READER));
        missed["native_db"] = next["native_db"].clone();
        missed["incarnation"] = active["incarnation"].clone();
        missed["wake"]["observed_utc"] = json!(4 * DAY + 1);
        missed["empty_orders"] = next["empty_orders"].clone();
        missed["empty_orders"]["request_key"] = json!("schedule-tick-v1:345600");
        let missed = write_profile("missed-profile.json", &missed);
        schedule("provision-empty", &missed, true);
        let wake = run(
            engine,
            "schedule",
            "wake-once",
            &missed,
            &["--evaluate-only"],
            true,
        );
        let selector = format!("{}:4", wake["evaluation"]["id"].as_str().unwrap());
        run(
            engine,
            "schedule",
            "backfill-select",
            &missed,
            &[&selector],
            false,
        );
        recover("recovery-status", &target, &[], false);
    }
}

struct Selection {
    file: PathBuf,
    pin: String,
    day: String,
}

impl Selection {
    fn args(&self) -> [&str; 3] {
        [self.file.to_str().unwrap(), &self.pin, &self.day]
    }

    fn inspect(&self, engine: &Path, profile: &Path) -> Value {
        run(
            engine,
            "schedule",
            "backfill-inspect",
            profile,
            &self.args()[..2],
            true,
        )
    }

    fn launch(&self, engine: &Path, profile: &Path) -> Value {
        run(
            engine,
            "schedule",
            "backfill-launch",
            profile,
            &self.args(),
            true,
        )
    }

    fn cancel(&self, engine: &Path, profile: &Path, reason: &str, ok: bool) -> Value {
        let [file, pin, _] = self.args();
        run(
            engine,
            "schedule",
            "backfill-cancel",
            profile,
            &[file, pin, "--reason", reason],
            ok,
        )
    }

    fn race_launch(&self, engine: &Path, profile: &Path) -> Value {
        let start = || {
            Command::new(engine)
                .args(["schedule", "backfill-launch"])
                .arg(profile)
                .args(self.args())
                .env_remove("PYTHONPATH")
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap()
        };
        let racers = [start(), start()];
        let mut accepted = None;
        for child in racers {
            let output = child.wait_with_output().unwrap();
            if output.status.success() {
                let reply: Value = serde_json::from_slice(&output.stdout).unwrap();
                if reply["status"] == "accepted" {
                    assert!(accepted.as_ref().is_none_or(|earlier| earlier == &reply));
                    accepted = Some(reply);
                } else {
                    assert_eq!(reply["status"], "inconclusive");
                }
            } else {
                assert!(
                    String::from_utf8_lossy(&output.stderr)
                        .contains("DAILY_OPERATOR_BATCH_CAPTURE_UNCONFIRMED"),
                    "{output:?}"
                );
            }
        }
        accepted.expect("the fresh caller must complete the original capture")
    }
}

fn select(engine: &Path, profile: &Path, source: &Path, day: &str) -> Selection {
    let offline = source.with_extension("offline");
    fs::rename(source, &offline).unwrap();
    let wake = run(
        engine,
        "schedule",
        "wake-once",
        profile,
        &["--evaluate-only"],
        true,
    );
    assert_eq!(wake["status"], "evaluated");
    assert!(wake["selected"].is_null() && wake["capture_receipt"].is_null());
    let resolved = run(engine, "schedule", "resolve", profile, &[], true);
    assert_eq!(resolved["acceptance"]["result"], wake["evaluation"]);
    assert_eq!(resolved["admission"]["status"], "inconclusive");
    let id = wake["evaluation"]["id"].as_str().unwrap();
    let selector = format!("{id}:{day}");
    let selected = run(
        engine,
        "schedule",
        "backfill-select",
        profile,
        &[&selector],
        true,
    );
    assert_eq!(
        selected["selection"]["members"][0]["due_utc"],
        day.parse::<i64>().unwrap() * DAY
    );
    run(
        engine,
        "schedule",
        "backfill-select",
        profile,
        &[&selector, &selector],
        false,
    );
    let file = profile.with_extension("selection.json");
    write_private(&file, &serde_json::to_vec(&selected).unwrap());
    let selection = Selection {
        file,
        pin: selected["pin"].as_str().unwrap().into(),
        day: day.into(),
    };
    let [path, pin, day] = selection.args();
    assert_eq!(
        selection.inspect(engine, profile)["progress"][0]["execution"]["status"],
        "not_observed_admitted"
    );
    run(
        engine,
        "schedule",
        "backfill-launch",
        profile,
        &[path, "wrong-pin", day],
        false,
    );
    run(
        engine,
        "schedule",
        "backfill-launch",
        profile,
        &[path, pin, "0"],
        false,
    );
    let skip = run(
        engine,
        "schedule",
        "backfill-skip",
        profile,
        &[path, pin, day, "--reason", "maintenance"],
        false,
    );
    assert!(
        skip.as_str()
            .unwrap()
            .ends_with("DAILY_OPERATOR_SKIP_REFUSED")
    );
    run(
        engine,
        "schedule",
        "backfill-launch",
        profile,
        &selection.args(),
        false,
    );
    assert_eq!(
        selection.inspect(engine, profile)["progress"][0]["execution"]["status"],
        "not_observed_admitted"
    );
    fs::rename(offline, source).unwrap();
    selection
}
