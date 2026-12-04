#![cfg(target_os = "linux")]

use flow_core::schedule::{
    DailyCivilSchedule, DailyCivilSpec, SCHEDULE_EVALUATION_ID_PREFIX, ScheduleWake,
};
use flow_model::{
    Limits,
    calendar::PinnedCalendar,
    identity::blob_digest,
    native_task::TaskCommands,
    native_trigger::{CatalogTaskCut, TriggerCursor},
};
use flow_store::native_task::SqliteTaskStore;
use serde_json::{Value, json};
use std::{
    fs,
    io::Write,
    os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    process::Command,
};

const DAY: i64 = 86_400;
const LIMITS: Limits = Limits {
    bytes: 16 * 1024,
    depth: 32,
    nodes: 4096,
    integer_digits: 64,
};

struct Scratch(PathBuf);
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn run(binary: &Path, group: &str, mode: &str, path: &Path, selector: &[&str], ok: bool) -> Value {
    let output = Command::new(binary)
        .args([group, mode])
        .arg(path)
        .args(selector)
        .current_dir(path.parent().unwrap())
        .env_remove("PYTHONPATH")
        .output()
        .unwrap();
    assert_eq!(
        output.status.success(),
        ok,
        "{} {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    if ok {
        assert!(output.stderr.is_empty());
        serde_json::from_slice(&output.stdout).unwrap()
    } else {
        assert!(output.stdout.is_empty());
        Value::String(String::from_utf8(output.stderr).unwrap().trim().to_owned())
    }
}

#[test]
fn provisioned_operator_wake_and_read_only_resolution() {
    operator_journey(
        Path::new(env!("CARGO_BIN_EXE_flow-local")),
        "__daily_schedule_operator",
    );
}

#[test]
#[ignore = "requires the independently verified wheel-installed flow-local executable"]
fn wheel_installed_operator_wake_and_read_only_resolution() {
    operator_journey(&installed_binary(), "__daily_schedule_operator");
}

#[test]
#[ignore = "requires the wheel-installed public flow console script"]
fn wheel_installed_public_manual_schedule_handoff() {
    let script = PathBuf::from(
        std::env::var_os("RF_M405_INSTALLED_FLOW")
            .expect("wheel-installed console script required"),
    );
    assert!(script.is_absolute() && script.ends_with("bin/flow"));
    assert!(fs::symlink_metadata(&script).unwrap().is_file());
    operator_journey(&script, "schedule");
}

fn installed_binary() -> PathBuf {
    let binary = PathBuf::from(
        std::env::var_os("RF_M405_INSTALLED_FLOW_LOCAL")
            .expect("exact wheel-installed executable required"),
    );
    assert!(binary.is_absolute());
    assert!(binary.ends_with("flow_sdk/_bin/flow-local"));
    assert!(fs::symlink_metadata(&binary).unwrap().is_file());
    assert_ne!(
        binary.canonicalize().unwrap(),
        Path::new(env!("CARGO_BIN_EXE_flow-local"))
            .canonicalize()
            .unwrap()
    );
    binary
}

const SPEC: DailyCivilSpec = DailyCivilSpec {
    first_day: 1,
    last_day: 3,
    second_of_day: 0,
    max_lateness_seconds: 0,
};

struct Fixture {
    db: PathBuf,
    store: SqliteTaskStore,
    tzif: Vec<u8>,
    calendar: PinnedCalendar,
    cut: CatalogTaskCut,
    spec: DailyCivilSpec,
    scratch: Scratch,
}

fn fixture(spec: DailyCivilSpec) -> Fixture {
    let scratch = (0..)
        .find_map(|n| {
            let p = std::env::temp_dir()
                .join(format!("rf-schedule-operator-{}-{n}", std::process::id()));
            match fs::DirBuilder::new().mode(0o700).create(&p) {
                Ok(()) => Some(Scratch(p)),
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => None,
                Err(e) => panic!("fixture directory: {e}"),
            }
        })
        .unwrap();
    let db = scratch.0.join("native.sqlite");
    let mut store = SqliteTaskStore::initialize(&db, "operator-test").unwrap();
    let mut tzif = b"TZif\0".to_vec();
    tzif.extend_from_slice(&[0u8; 15]);
    for n in [0u32, 0, 0, 2, 1, 4] {
        tzif.extend_from_slice(&n.to_be_bytes());
    }
    for n in [-2 * DAY, 10 * DAY] {
        tzif.extend_from_slice(&(n as i32).to_be_bytes());
    }
    tzif.extend_from_slice(&[0u8; 8]); // Two transition indices and one UTC type.
    tzif.extend_from_slice(b"UTC\0");
    let mut charge = |_| Ok(());
    let calendar = PinnedCalendar::from_tzif(&tzif, -DAY, 9 * DAY, LIMITS, &mut charge).unwrap();
    let cut = CatalogTaskCut {
        task: "task".into(),
        definition: blob_digest(b"def"),
        inputs: blob_digest(b"in"),
        output_contract: blob_digest(b"out"),
    };
    let schedule =
        DailyCivilSchedule::new("daily", spec, &calendar, &cut, LIMITS, &mut charge).unwrap();
    store.publish_catalog_task_cut(&cut).unwrap();
    store.register_daily_schedule(&schedule).unwrap();
    Fixture {
        db,
        store,
        tzif,
        calendar,
        cut,
        spec,
        scratch,
    }
}

impl Fixture {
    fn write_profile(&self, name: &str, handoff: &str, observed_utc: i64) -> (PathBuf, PathBuf) {
        let dir = self.scratch.0.join(handoff);
        fs::DirBuilder::new().mode(0o700).create(&dir).unwrap();
        let path = self.scratch.0.join(name);
        let profile = self.profile(
            &dir,
            json!({"observed_utc":observed_utc,"page_days":1,"after_revision":0,"evaluation_limit":2}),
        );
        write_private(&path, &serde_json::to_vec(&profile).unwrap());
        (path, dir)
    }

    fn profile(&self, handoff: &Path, wake: Value) -> Value {
        let deployment = self.store.deployment();
        let cut = &self.cut;
        let spec = &self.spec;
        json!({"version":1,"native_db":self.db,"commands_dir":handoff,
            "namespace": deployment.namespace, "incarnation": deployment.incarnation, "trigger":"daily",
            "first_day":spec.first_day,"last_day":spec.last_day,"second_of_day":spec.second_of_day,
            "max_lateness_seconds":spec.max_lateness_seconds,
            "tzif":self.tzif,"horizon_start_utc":-DAY,"horizon_end_utc":9*DAY,
            "task":cut.task,"definition":cut.definition,"inputs":cut.inputs,"output_contract":cut.output_contract,
            "wake":wake})
    }
}

fn write_private(path: &Path, bytes: &[u8]) {
    fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(path)
        .unwrap()
        .write_all(bytes)
        .unwrap();
}

#[test]
#[ignore = "requires RF_M405_TIMER_PYTHON (absolute CPython 3.13+ with Linux timerfd)"]
fn private_timer_wakes_sqlite_once_and_refuses_stale_designations() {
    let python = PathBuf::from(std::env::var_os("RF_M405_TIMER_PYTHON").unwrap());
    assert!(python.is_absolute());
    let mut fixture = fixture(SPEC);
    let binary = Path::new(env!("CARGO_BIN_EXE_flow-local"));
    let flow = fixture.scratch.0.join("flow");
    // Test-only shim; equivalent schedule operands reach the real source-built
    // native command. The separate wheel tests cover the actual public shim.
    write_private(
        &flow,
        b"#!/bin/sh\n[ \"$1\" = schedule ] || exit 99\nshift\nexec \"$TIMER_TEST_NATIVE\" __daily_schedule_operator \"$@\"\n",
    );
    fs::set_permissions(&flow, fs::Permissions::from_mode(0o700)).unwrap();
    let run_timer = |owner: &Path, cut: i64, mode: &str| {
        Command::new(&python)
            .args(["-I", "-B", "-c"])
            .arg(
                r#"
import os
import sys
import time
from pathlib import Path
sys.path.insert(0, sys.argv[1])
from schedule_timer_owner import Refused, revoke, wake_on_notification
owner = Path(sys.argv[2])
if sys.argv[4] == "revoke":
    revoke(owner)
fd = os.timerfd_create(time.CLOCK_MONOTONIC)
try:
    os.timerfd_settime_ns(fd, initial=1)
    assert int.from_bytes(os.read(fd, 8), sys.byteorder) == 1
finally:
    os.close(fd)
try:
    # Taken at notification handling, deliberately unrelated to the monotonic timer.
    sys.exit(wake_on_notification(owner, lambda: int(sys.argv[3]) * 10**9 + 999).returncode)
except Refused as exc:
    sys.exit(str(exc))
"#,
            )
            .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tools"))
            .arg(owner)
            .arg(cut.to_string())
            .arg(mode)
            .env("TIMER_TEST_NATIVE", binary)
            .output()
            .unwrap()
    };
    let designate = |name: &str, day| {
        let owner = fixture.scratch.0.join(name);
        let handoff = fixture.scratch.0.join(format!("{name}-handoff"));
        for dir in [&owner, &handoff] {
            fs::DirBuilder::new().mode(0o700).create(dir).unwrap();
        }
        let profile = fixture.profile(
            &handoff,
            json!({"page_days":1,"after_revision":0,"evaluation_limit":2,
                "expected_cursor_revision":0}),
        );
        write_private(
            &owner.join("designation.json"),
            &serde_json::to_vec(&json!({
                "flow": flow, "not_before_utc": day, "not_after_utc": day, "profile": profile,
            }))
            .unwrap(),
        );
        (owner, handoff)
    };
    let (winner, handoff) = designate("winner", DAY);
    let (stale, stale_handoff) = designate("stale", 2 * DAY);
    let (late, late_handoff) = designate("late", DAY);
    let (revoked, revoked_handoff) = designate("revoked", 2 * DAY);
    assert_eq!(fixture.store.trigger_cursor("daily").unwrap().revision, 0);
    let output = run_timer(&winner, DAY, "wake");
    assert!(output.status.success(), "{:?}", output);
    let wake: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(wake["status"], "admitted");
    assert_eq!(wake["evaluation"]["observed_utc"], DAY);
    let id = wake["evaluation"]["id"].as_str().unwrap();
    let key = "schedule-tick-v1:86400";
    assert_eq!(wake["selected"]["request_key"], key);
    let ready = fixture.store.ready(None, 8).unwrap().ready;
    assert_eq!(ready.len(), 1);
    fixture.store.cancel(&ready[0]).unwrap(); // The next tick would have a free slot.

    for (owner, cut, mode, error) in [
        (&winner, 2 * DAY, "wake", "designation spent or interrupted"),
        (&late, 2 * DAY, "wake", "designation expired"),
        (&revoked, 2 * DAY, "revoke", "designation revoked"),
        (
            &stale,
            2 * DAY,
            "wake",
            "flow-local: DAILY_OPERATOR_STALE_CURSOR",
        ),
    ] {
        let output = run_timer(owner, cut, mode);
        assert!(!output.status.success());
        assert!(output.stdout.is_empty());
        assert_eq!(String::from_utf8(output.stderr).unwrap().trim(), error);
    }
    for dir in [stale_handoff, late_handoff, revoked_handoff] {
        assert_eq!(fs::read_dir(dir).unwrap().count(), 0);
    }
    assert!(!late.join("wake.json").exists());
    assert!(!revoked.join("wake.json").exists());

    let commands =
        || ["wake.command", "occurrence.command"].map(|name| fs::read(handoff.join(name)).unwrap());
    let retained_commands = commands();
    let profile = winner.join("wake.json");
    let inspect = run(
        binary,
        "__daily_schedule_operator",
        "inspect",
        &profile,
        &[id, key],
        true,
    );
    assert_eq!(inspect["observed_utc"], DAY);
    assert_eq!(inspect["catalog_cut_digest"], fixture.cut.digest().unwrap());
    assert_eq!(
        run(
            binary,
            "__daily_schedule_operator",
            "resolve",
            &profile,
            &[],
            true
        ),
        json!({
            "acceptance": {"status":"retained", "result":wake["evaluation"]},
            "admission": {"status":"retained", "result":wake["selected"]},
        })
    );
    assert_eq!(commands(), retained_commands);
    let reopened = SqliteTaskStore::open_read_only(&fixture.db).unwrap();
    assert_eq!(reopened.trigger_cursor("daily").unwrap().revision, 1);
    assert!(reopened.lookup_trigger_run("daily", key).unwrap().is_some());
    assert!(
        reopened
            .lookup_trigger_run("daily", "schedule-tick-v1:172800")
            .unwrap()
            .is_none()
    );
    assert_eq!(reopened.ready(None, 8).unwrap().scanned, 0);
}

fn operator_journey(binary: &Path, group: &str) {
    let invoke = |mode, path: &Path, ok| run(binary, group, mode, path, &[], ok);
    let inspect = |path: &Path, evaluation: &str, request: &str, ok| {
        run(binary, group, "inspect", path, &[evaluation, request], ok)
    };
    let mut fixture = fixture(SPEC);
    let write = |name, dir, day| fixture.write_profile(name, dir, day * DAY);
    let (config, dir) = write("wake.json", "handoff", 1);
    let (wrong, wrong_dir) = write("wrong.json", "wrong-handoff", 2);
    let (next, next_dir) = write("next.json", "next-handoff", 2);
    let (duplicate, duplicate_dir) = write("duplicate.json", "duplicate-handoff", 1);
    let (invalid, _) = write("invalid.json", "invalid-handoff", 2);
    let (lost_reply, _) = write("lost-reply.json", "lost-reply-handoff", 2);
    let (pinned, pinned_dir) = write("pinned.json", "pinned-handoff", 2);
    let mut pinned_profile: Value = serde_json::from_slice(&fs::read(&pinned).unwrap()).unwrap();
    pinned_profile["wake"]["expected_cursor_revision"] = json!(2);
    fs::write(&pinned, serde_json::to_vec(&pinned_profile).unwrap()).unwrap();
    let Fixture {
        db,
        store,
        calendar,
        cut,
        ..
    } = &mut fixture;
    let deployment = store.deployment().clone();
    let mut charge = |_| Ok(());
    let schedule =
        DailyCivilSchedule::new("daily", SPEC, calendar, cut, LIMITS, &mut charge).unwrap();
    let inconclusive = json!({"status": "inconclusive", "result": null});
    let retained = |result: &Value| json!({"status": "retained", "result": result});
    let miss = invoke("resolve", &config, true);
    assert_eq!(
        miss,
        json!({"acceptance": inconclusive, "admission": inconclusive})
    );
    assert_eq!(fs::read_dir(&dir).unwrap().count(), 0);
    assert_eq!(store.trigger_cursor("daily").unwrap().revision, 0);
    fs::set_permissions(&config, fs::Permissions::from_mode(0o644)).unwrap();
    assert_eq!(
        invoke("wake-once", &config, false),
        "flow-local: INVALID_DAILY_OPERATOR_CONFIG"
    );
    assert_eq!(store.trigger_cursor("daily").unwrap().revision, 0);
    fs::set_permissions(&config, fs::Permissions::from_mode(0o600)).unwrap();
    let wake = invoke("wake-once", &config, true);
    let ScheduleWake::Prepared(expected) = schedule
        .prepare(&TriggerCursor::default(), DAY, 1, &mut charge)
        .unwrap()
    else {
        panic!("expected the first daily tick")
    };
    let evaluation = expected.evaluation;
    let request = &evaluation.requests[0];
    let reopened = SqliteTaskStore::open_read_only(db).unwrap();
    assert_eq!(
        reopened
            .lookup_trigger_evaluation("daily", &evaluation.id)
            .unwrap()
            .as_ref(),
        Some(&evaluation)
    );
    assert_eq!(
        reopened
            .resolve_schedule_occurrence_target(
                &schedule,
                &evaluation.id,
                &request.key,
                &mut charge
            )
            .unwrap(),
        Some(cut.clone())
    );
    let run_binding = reopened
        .lookup_trigger_run("daily", &request.key)
        .unwrap()
        .unwrap();
    assert_eq!(&run_binding.request, request);
    let root = cut.invocation(&run_binding.id).unwrap();
    assert_eq!(
        reopened.ready(None, 8).unwrap().ready,
        std::slice::from_ref(&root.id)
    );
    assert_eq!(
        wake,
        json!({
            "status": "admitted", "evaluation": {"id": evaluation.id, "observed_utc": DAY},
            "selected": {
                "evaluation_id": evaluation.id, "request_key": request.key,
                "invocation": {"run": root.id.run, "revision": root.id.revision, "task": root.id.task},
            },
            "next": null,
        })
    );
    let observed = inspect(
        &config,
        wake["selected"]["evaluation_id"].as_str().unwrap(),
        wake["selected"]["request_key"].as_str().unwrap(),
        true,
    );
    assert_eq!(
        observed,
        json!({
            "evaluation_id": evaluation.id, "request_key": request.key,
            "observed_utc": DAY, "catalog_cut_digest": cut.digest().unwrap(),
            "target": {
                "task": cut.task, "definition": cut.definition, "inputs": cut.inputs,
                "output_contract": cut.output_contract,
            },
        })
    );
    drop(reopened);
    let before = store.ready(None, 8).unwrap().ready;
    assert_eq!(before.len(), 1);
    let commands =
        || ["wake.command", "occurrence.command"].map(|name| fs::read(dir.join(name)).unwrap());
    let command_bytes = commands();
    assert_eq!(
        invoke("wake-once", &config, false),
        "flow-local: DAILY_CALLER_COMMAND_ALREADY_RETAINED"
    );
    assert_eq!(
        invoke("wake-once", &duplicate, true),
        json!({"status":"no_candidate","evaluation":null,"selected":null,"next":null})
    );
    assert_eq!(fs::read_dir(duplicate_dir).unwrap().count(), 0);
    // An operator can reopen with just the original binding and handoff path.
    let mut resolve_profile: Value = serde_json::from_slice(&fs::read(&config).unwrap()).unwrap();
    resolve_profile.as_object_mut().unwrap().remove("wake");
    fs::write(&config, serde_json::to_vec(&resolve_profile).unwrap()).unwrap();
    let resolved = invoke("resolve", &config, true);
    assert_eq!(
        resolved,
        json!({"acceptance":retained(&wake["evaluation"]),"admission":retained(&wake["selected"])})
    );
    let recovered = &resolved["admission"]["result"];
    assert_eq!(
        inspect(
            &config,
            recovered["evaluation_id"].as_str().unwrap(),
            recovered["request_key"].as_str().unwrap(),
            true
        ),
        observed
    );
    assert_eq!(commands(), command_bytes);
    let mut rejected: Value = serde_json::from_slice(&fs::read(&invalid).unwrap()).unwrap();
    rejected["trigger"] = json!("daily-typo");
    fs::write(&invalid, serde_json::to_vec(&rejected).unwrap()).unwrap();
    assert_eq!(
        invoke("wake-once", &invalid, false),
        "flow-local: DAILY_OPERATOR_ACCEPTANCE_UNCONFIRMED"
    );
    assert_eq!(
        store.trigger_cursor("daily-typo").unwrap(),
        TriggerCursor::default()
    );
    rejected["trigger"] = json!("daily");
    rejected["wake"] = json!({"page_days":1,"after_revision":0,"evaluation_limit":2});
    fs::write(&invalid, serde_json::to_vec(&rejected).unwrap()).unwrap();
    assert_eq!(
        invoke("wake-once", &invalid, false),
        "flow-local: INVALID_DAILY_OPERATOR_CONFIG"
    );
    rejected["wake"]["observed_utc"] = json!(DAY - 1);
    fs::write(&invalid, serde_json::to_vec(&rejected).unwrap()).unwrap();
    assert_eq!(
        invoke("wake-once", &invalid, false),
        "flow-local: SCHEDULE_WAKE_REGRESSED"
    );
    let mut mismatched: Value = serde_json::from_slice(&fs::read(&wrong).unwrap()).unwrap();
    mismatched["incarnation"] = json!("different-incarnation");
    fs::write(&wrong, serde_json::to_vec(&mismatched).unwrap()).unwrap();
    assert_eq!(
        invoke("wake-once", &wrong, false),
        "flow-local: INVALID_DAILY_OPERATOR_CONFIG"
    );
    assert_eq!(fs::read_dir(wrong_dir).unwrap().count(), 0);
    assert_eq!(store.trigger_cursor("daily").unwrap().revision, 1);
    mismatched["incarnation"] = json!(deployment.incarnation);
    mismatched["max_lateness_seconds"] = json!(1);
    fs::write(&wrong, serde_json::to_vec(&mismatched).unwrap()).unwrap();
    assert_eq!(
        invoke("wake-once", &wrong, false),
        "flow-local: SCHEDULE_PIN_MISMATCH"
    );
    assert_eq!(store.trigger_cursor("daily").unwrap().revision, 1);
    assert_eq!(store.ready(None, 8).unwrap().ready, before);
    let waiting = invoke("wake-once", &next, true);
    assert_eq!(waiting["status"], "waiting");
    assert_eq!(waiting["evaluation"]["observed_utc"], 2 * DAY);
    assert_eq!(
        waiting["selected"]["evaluation_id"],
        waiting["evaluation"]["id"]
    );
    assert_eq!(
        waiting["selected"]["request_key"],
        "schedule-tick-v1:172800"
    );
    assert!(waiting["selected"]["invocation"].is_null());
    assert_eq!(
        inspect(&config, &evaluation.id, "schedule-tick-v1:172800", false),
        "flow-local: DAILY_OPERATOR_INSPECTION_FAILED"
    );
    let next_commands = || {
        ["wake.command", "occurrence.command"].map(|name| fs::read(next_dir.join(name)).unwrap())
    };
    let next_command_bytes = next_commands();
    let waiting_resolution =
        json!({"acceptance":retained(&waiting["evaluation"]),"admission":inconclusive});
    assert_eq!(invoke("resolve", &next, true), waiting_resolution);
    assert_eq!(store.trigger_cursor("daily").unwrap().revision, 2);
    assert_eq!(store.ready(None, 8).unwrap().ready, before);
    store.cancel(&before[0]).unwrap();
    assert_eq!(invoke("resolve", &next, true), waiting_resolution);
    assert_eq!(next_commands(), next_command_bytes);
    assert!(
        store
            .lookup_trigger_run("daily", "schedule-tick-v1:172800")
            .unwrap()
            .is_none()
    );
    assert_eq!(store.ready(None, 8).unwrap().scanned, 0);
    // A revision-pinned no-page wake does not use an advisory cursor read
    // to select the pending tick, even though the slot is now free.
    assert_eq!(
        invoke("wake-once", &pinned, true),
        json!({"status":"no_candidate","evaluation":null,"selected":null,"next":null})
    );
    assert_eq!(fs::read_dir(pinned_dir).unwrap().count(), 0);
    // A later intentional wake with a new handoff can select the original
    // pending occurrence. Discard the reply before reading either result.
    let lost = Command::new(binary)
        .args([group, "wake-once"])
        .arg(&lost_reply)
        .current_dir(lost_reply.parent().unwrap())
        .env_remove("PYTHONPATH")
        .stdout(std::process::Stdio::null())
        .status()
        .unwrap();
    assert!(lost.success());
    let reopened = SqliteTaskStore::open_read_only(db).unwrap();
    let second_run = reopened
        .lookup_trigger_run("daily", "schedule-tick-v1:172800")
        .unwrap()
        .unwrap();
    let second_root = cut.invocation(&second_run.id).unwrap();
    let mut second_selection = waiting["selected"].clone();
    second_selection["invocation"] = json!({
        "run": second_root.id.run, "revision": second_root.id.revision, "task": second_root.id.task,
    });
    assert_eq!(
        invoke("resolve", &lost_reply, true),
        json!({"acceptance":inconclusive,"admission":retained(&second_selection)})
    );
    assert_eq!(reopened.trigger_cursor("daily").unwrap().revision, 2);
    assert_eq!(reopened.ready(None, 8).unwrap().ready, [second_root.id]);
}

#[test]
fn operator_inspects_exact_pending_occurrence_without_admitting_it() {
    inspect_occurrence_journey(Path::new(env!("CARGO_BIN_EXE_flow-local")));
}

#[test]
#[ignore = "requires the independently verified wheel-installed flow-local executable"]
fn wheel_installed_operator_inspects_exact_pending_occurrence_without_admitting_it() {
    inspect_occurrence_journey(&installed_binary());
}

fn inspect_occurrence_journey(binary: &Path) {
    let run = |mode, profile: &Path, selector: &[&str], ok| {
        run(
            binary,
            "__daily_schedule_operator",
            mode,
            profile,
            selector,
            ok,
        )
    };
    let spec = DailyCivilSpec {
        max_lateness_seconds: 120,
        ..SPEC
    };
    let second_observed_utc = 2 * DAY + 37;
    let fixture = fixture(spec);
    let (first, _) = fixture.write_profile("first.json", "first-handoff", DAY);
    let (second, second_handoff) =
        fixture.write_profile("second.json", "second-handoff", second_observed_utc);
    let (profile, unused_handoff) =
        fixture.write_profile("inspect.json", "unused-handoff", 3 * DAY);
    // Inspection neither needs a wake input nor opens the configured handoff.
    fs::remove_dir(&unused_handoff).unwrap();
    let mut config: Value = serde_json::from_slice(&fs::read(&profile).unwrap()).unwrap();
    config.as_object_mut().unwrap().remove("wake");
    fs::write(&profile, serde_json::to_vec(&config).unwrap()).unwrap();

    let Fixture {
        db,
        mut store,
        calendar,
        cut,
        scratch: _scratch,
        ..
    } = fixture;
    let other_cut = CatalogTaskCut {
        output_contract: blob_digest(b"other-output"),
        ..cut.clone()
    };
    store.publish_catalog_task_cut(&other_cut).unwrap();
    let mut charge = |_| Ok(());
    let schedule =
        DailyCivilSchedule::new("daily", spec, &calendar, &cut, LIMITS, &mut charge).unwrap();
    let prepare = |cursor: &TriggerCursor, utc| {
        let ScheduleWake::Prepared(page) =
            schedule.prepare(cursor, utc, 1, &mut |_| Ok(())).unwrap()
        else {
            panic!("expected a daily schedule evaluation");
        };
        page.evaluation
    };
    let first_evaluation = prepare(&TriggerCursor::default(), DAY);
    assert_eq!(run("wake-once", &first, &[], true)["status"], "admitted");
    let second_evaluation = prepare(&store.trigger_cursor("daily").unwrap(), second_observed_utc);
    assert_eq!(run("wake-once", &second, &[], true)["status"], "waiting");
    let ready = store.ready(None, 8).unwrap().ready;
    assert_eq!(ready.len(), 1);
    store.cancel(&ready[0]).unwrap();
    assert_eq!(store.ready(None, 8).unwrap().scanned, 0);
    let key = &second_evaluation.requests[0].key;
    assert_eq!(key, "schedule-tick-v1:172800");
    drop(store);

    // Both wakes have exited and the provisioning writer is closed.
    let store = SqliteTaskStore::open_read_only(&db).unwrap();
    assert!(store.lookup_trigger_run("daily", key).unwrap().is_none());
    let cursor = store.trigger_cursor("daily").unwrap();
    let pending = |store: &SqliteTaskStore| {
        store
            .pending_daily_schedule_occurrences(&schedule, 0, 2, &mut |_| Ok(()))
            .unwrap()
    };
    let before_pending = pending(&store);
    assert_eq!(before_pending.occurrences.len(), 1);
    assert_eq!(
        before_pending.occurrences[0].evaluation_id,
        second_evaluation.id
    );
    let database_bytes = || {
        [
            "native.sqlite",
            "native.sqlite-wal",
            "native.sqlite-journal",
        ]
        .map(|name| match fs::read(db.with_file_name(name)) {
            Ok(bytes) => Some(bytes),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => panic!("{name}: {error}"),
        })
    };
    let command_bytes = || {
        ["wake.command", "occurrence.command"]
            .map(|name| fs::read(second_handoff.join(name)).unwrap())
    };
    let before_db = database_bytes();
    let before_commands = command_bytes();

    let inspect =
        |evaluation: &str, request: &str, ok| run("inspect", &profile, &[evaluation, request], ok);
    let expected = |evaluation_id: &str, request_key: &str, observed_utc| {
        json!({
            "evaluation_id": evaluation_id,
            "request_key": request_key,
            "observed_utc": observed_utc,
            "catalog_cut_digest": cut.digest().unwrap(),
            "target": {
                "task": cut.task, "definition": cut.definition,
                "inputs": cut.inputs, "output_contract": cut.output_contract,
            },
        })
    };
    assert_eq!(
        inspect(&second_evaluation.id, key, true),
        expected(&second_evaluation.id, key, second_observed_utc)
    );
    let first_key = &first_evaluation.requests[0].key;
    // The historical page keeps its own observation even after a later wake.
    assert_eq!(
        inspect(&first_evaluation.id, first_key, true),
        expected(&first_evaluation.id, first_key, DAY)
    );
    let absent = format!("{SCHEDULE_EVALUATION_ID_PREFIX}{}", blob_digest(b"missing"));
    let failed = "flow-local: DAILY_OPERATOR_INSPECTION_FAILED";
    assert_eq!(inspect(&absent, key, false), failed);
    assert_eq!(inspect(&first_evaluation.id, key, false), failed);
    assert_eq!(inspect(&second_evaluation.id, first_key, false), failed);
    assert_eq!(
        run("inspect", &profile, &[&second_evaluation.id], false),
        "flow-local: INVALID_ARGUMENTS"
    );

    let mut unapproved = config.clone();
    unapproved["incarnation"] = json!("different-incarnation");
    fs::write(&profile, serde_json::to_vec(&unapproved).unwrap()).unwrap();
    assert_eq!(
        inspect(&second_evaluation.id, key, false),
        "flow-local: INVALID_DAILY_OPERATOR_CONFIG"
    );
    config["output_contract"] = json!(other_cut.output_contract);
    fs::write(&profile, serde_json::to_vec(&config).unwrap()).unwrap();
    assert_eq!(inspect(&second_evaluation.id, key, false), failed);

    assert!(!unused_handoff.exists());
    assert_eq!(database_bytes(), before_db);
    assert_eq!(command_bytes(), before_commands);
    assert_eq!(store.trigger_cursor("daily").unwrap(), cursor);
    assert_eq!(pending(&store), before_pending);
    assert!(store.lookup_trigger_run("daily", key).unwrap().is_none());
    assert_eq!(store.ready(None, 8).unwrap().scanned, 0);
}
