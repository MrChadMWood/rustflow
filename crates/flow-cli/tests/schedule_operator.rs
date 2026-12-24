#![cfg(target_os = "linux")]

#[path = "schedule_operator/installed_batch_handoff.rs"]
mod installed_batch_handoff;
#[path = "schedule_operator/installed_empty_capture.rs"]
mod installed_empty_capture;
#[path = "schedule_operator/installed_public_batch_capture.rs"]
mod installed_public_batch_capture;
#[path = "schedule_operator/installed_public_empty_capture.rs"]
mod installed_public_empty_capture;
#[path = "schedule_operator/installed_public_future_poll.rs"]
mod installed_public_future_poll;
#[path = "schedule_operator/ordinary_catchup.rs"]
mod ordinary_catchup;
#[path = "schedule_operator/scheduled_capture.rs"]
mod scheduled_capture;
#[path = "schedule_operator/scheduled_once.rs"]
mod scheduled_once;

use flow_core::schedule::{
    DailyCivilSchedule, DailyCivilSpec, SCHEDULE_EVALUATION_ID_PREFIX, ScheduleWake, TickDecision,
};
use flow_model::{
    Limits,
    calendar::PinnedCalendar,
    identity::blob_digest,
    native_task::{
        Cancellation, Completion, Deployment, InvocationId, OutcomeStatus, Receipt, TaskCommands,
    },
    native_trigger::{CatalogTaskCut, TriggerCursor},
};
use flow_store::native_task::SqliteTaskStore;
use serde_json::{Value, json};
use std::{
    fs,
    io::Write,
    os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    process::{Command, Output, Stdio},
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
    reply(output, ok)
}

/// The private completed-empty capture fixture. It is a separate test-only
/// binary: neither the wheel nor its `flow-local` contains it.
const DAILY_ROOT_FIXTURE: &str = env!("CARGO_BIN_EXE_flow-daily-root-fixture");

fn run_fixture(mode: &str, path: &Path, ok: bool) -> Value {
    let output = Command::new(DAILY_ROOT_FIXTURE)
        .arg(mode)
        .arg(path)
        .current_dir(path.parent().unwrap())
        .env_remove("PYTHONPATH")
        .output()
        .unwrap();
    reply(output, ok)
}

fn reply(output: std::process::Output, ok: bool) -> Value {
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
    operator_journey(&installed_flow(), "schedule");
}

fn installed_flow() -> PathBuf {
    let script = PathBuf::from(
        std::env::var_os("RF_M405_INSTALLED_FLOW")
            .expect("wheel-installed console script required"),
    );
    assert!(script.is_absolute() && script.ends_with("bin/flow"));
    assert!(fs::symlink_metadata(&script).unwrap().is_file());
    script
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
    fixture_with_tzif(
        spec,
        utc_tzif(),
        CatalogTaskCut {
            task: "task".into(),
            definition: blob_digest(b"def"),
            inputs: blob_digest(b"in"),
            output_contract: blob_digest(b"out"),
        },
    )
}

fn utc_tzif() -> Vec<u8> {
    utc_tzif_until(10 * DAY)
}

fn utc_tzif_until(end_utc: i64) -> Vec<u8> {
    let mut tzif = b"TZif\0".to_vec();
    tzif.extend_from_slice(&[0u8; 15]);
    for n in [0u32, 0, 0, 2, 1, 4] {
        tzif.extend_from_slice(&n.to_be_bytes());
    }
    for n in [-2 * DAY, end_utc] {
        tzif.extend_from_slice(&(n as i32).to_be_bytes());
    }
    tzif.extend_from_slice(&[0u8; 8]); // Two transition indices and one UTC type.
    tzif.extend_from_slice(b"UTC\0");
    tzif
}

fn scratch() -> Scratch {
    (0..)
        .find_map(|n| {
            let p = std::env::temp_dir()
                .join(format!("rf-schedule-operator-{}-{n}", std::process::id()));
            match fs::DirBuilder::new().mode(0o700).create(&p) {
                Ok(()) => Some(Scratch(p)),
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => None,
                Err(e) => panic!("fixture directory: {e}"),
            }
        })
        .unwrap()
}

fn fixture_with_tzif(spec: DailyCivilSpec, tzif: Vec<u8>, cut: CatalogTaskCut) -> Fixture {
    initialize_fixture(scratch(), "operator-test", spec, tzif, cut)
}

fn initialize_fixture(
    scratch: Scratch,
    namespace: &str,
    spec: DailyCivilSpec,
    tzif: Vec<u8>,
    cut: CatalogTaskCut,
) -> Fixture {
    initialize_fixture_with_cut(scratch, namespace, spec, tzif, |_| cut)
}

fn initialize_fixture_with_cut(
    scratch: Scratch,
    namespace: &str,
    spec: DailyCivilSpec,
    tzif: Vec<u8>,
    cut: impl FnOnce(&Deployment) -> CatalogTaskCut,
) -> Fixture {
    let db = scratch.0.join("native.sqlite");
    let mut store = SqliteTaskStore::initialize(&db, namespace).unwrap();
    let cut = cut(store.deployment());
    let mut charge = |_| Ok(());
    let calendar = PinnedCalendar::from_tzif(&tzif, -DAY, 9 * DAY, LIMITS, &mut charge).unwrap();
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

fn assert_ordinary_launch_refuses_capture(
    flow: &Path,
    capture_profile: &Path,
    evaluation: &str,
    key: &str,
    root: &Path,
) {
    let plan = root.join("crossed-ordinary-plan.json");
    let source = r#"from flow_sdk.local import task

@task
def work():
    from pathlib import Path
    Path("scheduled-root.entered").touch()
    return False
"#;
    write_private(
        &plan,
        &serde_json::to_vec(&json!({
            "version":1,"source":source,"tasks":[{"name":"work","inputs":{}}]
        }))
        .unwrap(),
    );
    let inputs = root.join("crossed-ordinary-inputs.json");
    write_private(&inputs, b"{}");
    let mut crossed: Value = serde_json::from_slice(&fs::read(capture_profile).unwrap()).unwrap();
    for field in ["definition", "inputs", "output_contract"] {
        crossed.as_object_mut().unwrap().remove(field);
    }
    crossed["task"] = json!("work");
    crossed["ordinary_root"] = json!({"plan":plan,"retained_inputs":inputs});
    let profile = root.join("crossed-ordinary.json");
    write_private(&profile, &serde_json::to_vec(&crossed).unwrap());
    assert_eq!(
        run(
            flow,
            "schedule",
            "launch-task",
            &profile,
            &[evaluation, key],
            false
        ),
        "flow-local: DAILY_WAKE_BINDING_MISMATCH"
    );
    assert!(!root.join("scheduled-root.entered").exists());
}

fn timer_shim(fixture: &Fixture) -> PathBuf {
    let flow = fixture.scratch.0.join("flow");
    // Test-only shim; equivalent schedule operands reach the real source-built
    // native command. The owner starts it with an empty environment.
    let native = env!("CARGO_BIN_EXE_flow-local").replace('\'', "'\\''");
    let script = format!(
        "#!/bin/sh\n[ \"$1\" = schedule ] || exit 99\nshift\nexec '{native}' __daily_schedule_operator \"$@\"\n"
    );
    write_private(&flow, script.as_bytes());
    fs::set_permissions(&flow, fs::Permissions::from_mode(0o700)).unwrap();
    flow
}

fn notify_timer(owner: &Path, cut: i64, mode: &str) -> Output {
    // On the installed lane use the wheel's venv for both the SDK and CLI.
    // The fixture supplies only the controlled clock implementation.
    let (python, source) = if std::env::var_os("RF_M405_INSTALLED_FLOW").is_some() {
        (installed_flow().with_file_name("python"), PathBuf::new())
    } else {
        (
            PathBuf::from(std::env::var_os("RF_M405_TIMER_PYTHON").unwrap()),
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../python"),
        )
    };
    assert!(python.is_absolute());
    Command::new(python)
        .args(["-I", "-B", "-c"])
        .arg(
            r#"
import os
import sys
import time
from pathlib import Path
if sys.argv[1]:
    sys.path.insert(0, sys.argv[1])
from flow_sdk import schedule_timer
if not sys.argv[1]:
    assert Path(schedule_timer.__file__).is_relative_to(sys.prefix)
owner = Path(sys.argv[2])
if sys.argv[4] == "revoke":
    schedule_timer.revoke(owner)
fd = os.timerfd_create(time.CLOCK_MONOTONIC)
try:
    os.timerfd_settime_ns(fd, initial=1)
    assert int.from_bytes(os.read(fd, 8), sys.byteorder) == 1
finally:
    os.close(fd)
try:
    # Taken at notification handling, deliberately unrelated to the monotonic timer.
    def clock():
        return None if sys.argv[4] == "unhealthy" else int(sys.argv[3]) * 10**9 + 999

    sys.exit(schedule_timer.wake_on_notification(owner, clock).returncode)
except schedule_timer.Refused as exc:
    sys.exit(str(exc))
"#,
        )
        .arg(source)
        .arg(owner)
        .arg(cut.to_string())
        .arg(mode)
        .current_dir(owner)
        .env_clear()
        .output()
        .unwrap()
}

fn designate_timer(
    fixture: &Fixture,
    flow: &Path,
    name: &str,
    cut: i64,
    wake: Value,
) -> (PathBuf, PathBuf) {
    let owner = fixture.scratch.0.join(name);
    let handoff = fixture.scratch.0.join(format!("{name}-handoff"));
    for dir in [&owner, &handoff] {
        fs::DirBuilder::new().mode(0o700).create(dir).unwrap();
    }
    let profile = fixture.profile(&handoff, wake);
    write_private(
        &owner.join("designation.json"),
        &serde_json::to_vec(&json!({
            "flow": flow, "not_before_utc": cut, "not_after_utc": cut, "profile": profile,
        }))
        .unwrap(),
    );
    (owner, handoff)
}

fn timer_refused(owner: &Path, cut: i64, mode: &str, error: &str) {
    let output = notify_timer(owner, cut, mode);
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    assert_eq!(String::from_utf8(output.stderr).unwrap().trim(), error);
}

#[test]
#[ignore = "requires RF_M405_INSTALLED_FLOW in a CPython 3.13+ Linux wheel installation"]
fn wheel_installed_timer_launches_original_daily_root_once() {
    const KEY: &str = "schedule-tick-v1:86400";
    let flow = installed_flow();
    let scratch = scratch();
    let root = scratch.0.clone();
    let marker = scratch.0.join("scheduled-root.entered");
    let plan = root.join("daily-plan.json");
    let source = r#"from flow_sdk.local import task

@task
def prior():
    raise AssertionError("retained inputs must not be recomputed")

@task(inputs={"value": "prior"})
def work(value):
    from pathlib import Path
    with Path("scheduled-root.entered").open("x") as marker:
        marker.write(str(value))
    assert value == -47
    return False
"#;
    let plan_bytes = |source: &str| {
        serde_json::to_vec(&json!({
            "version":1, "source":source, "tasks":[
                {"name":"prior","inputs":{}},
                {"name":"work","inputs":{"value":"prior"}}
            ]
        }))
        .unwrap()
    };
    write_private(&plan, &plan_bytes(source));
    let wrong_plan = root.join("wrong-plan.json");
    write_private(
        &wrong_plan,
        &plan_bytes(&source.replace("return False", "return True")),
    );
    let retained = scratch.0.join("retained.json");
    let wrong_inputs = scratch.0.join("wrong-inputs.json");
    write_private(&retained, br#"{"prior":-47}"#);
    write_private(&wrong_inputs, br#"{"prior":47}"#);
    let ordinary = json!({"plan":plan,"retained_inputs":retained});
    let fixture = initialize_fixture_with_cut(
        scratch,
        "workspace:r128:d269128d3f14aedfba3918389c27d79c",
        DailyCivilSpec {
            last_day: 1,
            ..SPEC
        },
        utc_tzif(),
        |deployment| {
            let handoff = root.join("provision-handoff");
            fs::DirBuilder::new().mode(0o700).create(&handoff).unwrap();
            let profile = root.join("provision.json");
            write_private(&profile, &serde_json::to_vec(&json!({
                "version":1, "native_db":root.join("native.sqlite"), "commands_dir":handoff,
                "namespace":deployment.namespace, "incarnation":deployment.incarnation,
                "trigger":"daily","first_day":1,"last_day":1,"second_of_day":0,"max_lateness_seconds":0,
                "tzif":utc_tzif(),"horizon_start_utc":-DAY,"horizon_end_utc":9*DAY,
                "task":"work","ordinary_root":ordinary
            })).unwrap());
            let provisioned = run(&flow, "schedule", "provision-task", &profile, &[], true);
            assert_eq!(provisioned["status"], "provisioned");
            let text = |key: &str| provisioned["target"][key].as_str().unwrap().to_owned();
            CatalogTaskCut {
                task: text("task"),
                definition: text("definition"),
                inputs: text("inputs"),
                output_contract: text("output_contract"),
            }
        },
    );
    assert!(!marker.exists());
    let mut charge = |_| Ok(());
    let schedule = DailyCivilSchedule::new(
        "daily",
        fixture.spec,
        &fixture.calendar,
        &fixture.cut,
        LIMITS,
        &mut charge,
    )
    .unwrap();
    let ScheduleWake::Prepared(page) = schedule
        .prepare(&TriggerCursor::default(), DAY, 1, &mut charge)
        .unwrap()
    else {
        panic!("expected the one original occurrence");
    };
    let deployment = fixture.store.deployment().clone();
    let wake =
        json!({"page_days":1,"after_revision":0,"evaluation_limit":2,"expected_cursor_revision":0});
    let (owner, handoff) = designate_timer(&fixture, &flow, "winner", DAY, wake.clone());
    let (stale_owner, stale_handoff) = designate_timer(&fixture, &flow, "stale", DAY, wake.clone());
    for dir in [&owner, &stale_owner] {
        let path = dir.join("designation.json");
        let mut designation: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        designation["profile"]["ordinary_root"] = ordinary.clone();
        fs::write(path, serde_json::to_vec(&designation).unwrap()).unwrap();
    }
    let profile = owner.join("wake.json");
    let bound_profile = |name: &str, config: Value| {
        let path = root.join(name);
        write_private(&path, &serde_json::to_vec(&config).unwrap());
        path
    };
    let mut config = fixture.profile(&handoff, Value::Null);
    config["ordinary_root"] = ordinary;
    let early = bound_profile("early-profile.json", config.clone());
    let keys = [page.evaluation.id.as_str(), KEY];
    assert_eq!(
        run(&flow, "schedule", "launch-task", &early, &keys, false),
        "flow-local: DAILY_TASK_NOT_CLAIMABLE"
    );
    assert!(fixture.store.ready(None, 8).unwrap().ready.is_empty());
    let mut wrong_input = config.clone();
    wrong_input["ordinary_root"]["retained_inputs"] = json!(wrong_inputs);
    let wrong_input = bound_profile("wrong-input.json", wrong_input);
    let mut changed_source = config.clone();
    changed_source["ordinary_root"]["plan"] = json!(wrong_plan);
    let changed_source = bound_profile("changed-source.json", changed_source);
    let mut stale_profile = config.clone();
    stale_profile["incarnation"] = json!("previous-incarnation");
    let wrong_incarnation = bound_profile("stale-profile.json", stale_profile);
    let mut wrong_output = config;
    wrong_output["output_contract"] = json!(blob_digest(b"unrelated output"));
    let wrong_output = bound_profile("wrong-output-profile.json", wrong_output);

    let Fixture {
        db, store, scratch, ..
    } = fixture;
    drop(store);
    // Discard the timer's reply. The owner process exits and subsequent
    // processes use the original private command files, not its JSON output.
    assert!(notify_timer(&owner, DAY, "wake").status.success());
    let selection = run(&flow, "schedule", "resolve", &profile, &[], true);
    assert_eq!(selection["acceptance"]["result"]["id"], page.evaluation.id);
    assert_eq!(
        selection["admission"]["result"]["evaluation_id"],
        page.evaluation.id
    );
    assert_eq!(selection["admission"]["result"]["request_key"], KEY);
    let id: InvocationId =
        serde_json::from_value(selection["admission"]["result"]["invocation"].clone()).unwrap();
    let before = SqliteTaskStore::open_read_only(&db).unwrap();
    let original_run = before.lookup_trigger_run("daily", KEY).unwrap().unwrap();
    assert_eq!(original_run.id, id.run);
    assert_eq!(
        before.ready(None, 8).unwrap().ready.as_slice(),
        std::slice::from_ref(&id)
    );
    assert_eq!(before.trigger_cursor("daily").unwrap().revision, 1);
    drop(before);

    let db_files = || {
        [
            "native.sqlite",
            "native.sqlite-wal",
            "native.sqlite-journal",
        ]
        .map(|name| match fs::read(scratch.0.join(name)) {
            Ok(bytes) => Some(bytes),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(e) => panic!("{e}"),
        })
    };
    let unchanged = db_files();
    for (path, error) in [
        (&wrong_input, "INVALID_DAILY_OPERATOR_CONFIG"),
        (&changed_source, "INVALID_DAILY_OPERATOR_CONFIG"),
        (&wrong_incarnation, "INVALID_DAILY_OPERATOR_CONFIG"),
        (&wrong_output, "INVALID_DAILY_OPERATOR_CONFIG"),
    ] {
        assert_eq!(
            run(&flow, "schedule", "launch-task", path, &keys, false),
            format!("flow-local: {error}")
        );
    }
    assert_eq!(
        run(
            &flow,
            "schedule",
            "launch-task",
            &profile,
            &["other-evaluation", KEY],
            false
        ),
        "flow-local: DAILY_TASK_BINDING_MISMATCH"
    );
    assert_eq!(
        run(&flow, "schedule", "resolve-task", &profile, &keys, true),
        json!({"status":"inconclusive","invocation":id})
    );
    assert_eq!(db_files(), unchanged);
    assert!(!marker.exists());

    // Lose the launch reply at the caller boundary after it commits.
    let launch = Command::new(&flow)
        .args(["schedule", "launch-task"])
        .arg(&profile)
        .args(keys)
        .env_clear()
        .stdout(Stdio::null())
        .output()
        .unwrap();
    assert!(launch.status.success(), "{launch:?}");
    assert_eq!(fs::read_to_string(&marker).unwrap(), "-47");
    let resolved = run(&flow, "schedule", "resolve-task", &profile, &keys, true);
    assert_eq!(resolved["status"], "accepted");
    assert_eq!(resolved["returned"], false);
    let receipt: Receipt = serde_json::from_value(resolved["receipt"].clone()).unwrap();
    let fence = &receipt.completion.fence;
    assert_eq!(fence.deployment, deployment);
    assert_eq!(fence.invocation, id);
    assert_eq!(fence.epoch, 1);
    assert_eq!(receipt.completion.status, OutcomeStatus::Succeeded);
    assert_eq!(
        receipt.completion.commit,
        format!("local:{}", fence.attempt)
    );
    assert_eq!(
        run(&flow, "schedule", "launch-task", &profile, &keys, false),
        "flow-local: DAILY_TASK_NOT_CLAIMABLE"
    );
    timer_refused(&owner, DAY, "wake", "designation spent or interrupted");
    timer_refused(
        &stale_owner,
        DAY,
        "wake",
        "flow-local: DAILY_OPERATOR_STALE_CURSOR",
    );
    assert!(!stale_handoff.join("occurrence.command").exists());
    assert_eq!(
        run(&flow, "schedule", "resolve", &profile, &[], true),
        selection
    );
    assert_eq!(
        run(&flow, "schedule", "resolve-task", &profile, &keys, true),
        resolved
    );
    assert_eq!(fs::read_to_string(marker).unwrap(), "-47");

    let read = SqliteTaskStore::open_read_only(&db).unwrap();
    assert_eq!(
        read.lookup_trigger_run("daily", KEY).unwrap().unwrap(),
        original_run
    );
    let accepted = read.read_accepted_catalog_run(&id.run, &[]).unwrap();
    assert_eq!(accepted.tasks.len(), 1);
    assert_eq!(accepted.tasks[0].receipt, receipt);
    assert_eq!(accepted.tasks[0].attempts.len(), 1);
    assert_eq!(
        read.pending_outcomes(8).unwrap(),
        [receipt.completion.commit]
    );
    assert_eq!(read.trigger_cursor("daily").unwrap().revision, 1);
    assert!(read.ready(None, 8).unwrap().ready.is_empty());
}

#[test]
#[ignore = "requires RF_M405_TIMER_PYTHON (absolute CPython 3.13+ with Linux timerfd)"]
fn private_timer_wakes_sqlite_once_and_refuses_stale_designations() {
    let mut fixture = fixture(SPEC);
    let binary = Path::new(env!("CARGO_BIN_EXE_flow-local"));
    let flow = timer_shim(&fixture);
    let designate = |name, cut| {
        designate_timer(
            &fixture,
            &flow,
            name,
            cut,
            json!({"page_days":1,"after_revision":0,"evaluation_limit":2,
                "expected_cursor_revision":0}),
        )
    };
    let (winner, handoff) = designate("winner", DAY);
    let (stale, stale_handoff) = designate("stale", 2 * DAY);
    let (late, late_handoff) = designate("late", DAY);
    let (revoked, revoked_handoff) = designate("revoked", 2 * DAY);
    assert_eq!(fixture.store.trigger_cursor("daily").unwrap().revision, 0);
    let output = notify_timer(&winner, DAY, "wake");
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
        timer_refused(owner, cut, mode, error);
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

#[test]
#[ignore = "requires RF_M405_TIMER_PYTHON (absolute CPython 3.13+ with Linux timerfd)"]
fn timer_restart_catches_up_exact_fold_once_and_leaves_later_tick_pending() {
    timer_restart_journey(None);
}

#[test]
#[ignore = "requires RF_M405_INSTALLED_FLOW in a CPython 3.13+ Linux wheel installation"]
fn wheel_installed_schedule_timer_restart() {
    timer_restart_journey(Some(&installed_flow()));
}

fn timer_restart_journey(installed: Option<&Path>) {
    const LABEL: i64 = 9_000; // 02:30 local
    const FOLD_LABEL: i64 = 4 * DAY + LABEL;
    const FOLD_DUE: i64 = FOLD_LABEL - 3_600;
    const FIRST: &str = "schedule-tick-v1:95400";
    const GAP: &str = "schedule-tick-v1:181800";
    const MISS: &str = "schedule-tick-v1:268200";
    const FOLD: &str = "schedule-tick-v1:354600";
    const LATER: &str = "schedule-tick-v1:441000";
    const TASK: &str = "printf 'scheduled:%s\\n' \"$1\"";
    const INPUT: &str = "pinned";
    const EXPECTED_OUTPUT: &[u8] = b"scheduled:pinned\n";

    let spec = DailyCivilSpec {
        first_day: 1,
        last_day: 6,
        second_of_day: LABEL as u32,
        max_lateness_seconds: 3_600,
    };
    // The supplied calendar jumps from UTC to +01:00 on day 2 at 02:00Z
    // and back on day 4 at 02:00Z. No system timezone or wall clock is read.
    let mut tzif = b"TZif\0".to_vec();
    tzif.extend_from_slice(&[0; 15]);
    for value in [0u32, 0, 0, 4, 2, 8] {
        tzif.extend_from_slice(&value.to_be_bytes());
    }
    for utc in [-2 * DAY, 2 * DAY + 7_200, 4 * DAY + 7_200, 10 * DAY] {
        tzif.extend_from_slice(&(utc as i32).to_be_bytes());
    }
    tzif.extend_from_slice(&[0, 1, 0, 0]); // Transition type indices.
    tzif.extend_from_slice(&0i32.to_be_bytes());
    tzif.extend_from_slice(&[0, 0]); // Standard time, abbreviation at byte 0.
    tzif.extend_from_slice(&3_600i32.to_be_bytes());
    tzif.extend_from_slice(&[1, 4]); // Daylight time, abbreviation at byte 4.
    tzif.extend_from_slice(b"STD\0DST\0");
    let fixture = fixture_with_tzif(
        spec,
        tzif,
        CatalogTaskCut {
            task: "task".into(),
            definition: blob_digest(TASK.as_bytes()),
            inputs: blob_digest(INPUT.as_bytes()),
            output_contract: blob_digest(EXPECTED_OUTPUT),
        },
    );
    let source_shim;
    let (flow, binary, group) = match installed {
        Some(flow) => (flow, flow, "schedule"),
        None => {
            source_shim = timer_shim(&fixture);
            (
                source_shim.as_path(),
                Path::new(env!("CARGO_BIN_EXE_flow-local")),
                "__daily_schedule_operator",
            )
        }
    };
    let operator =
        |mode, profile: &Path, keys: &[&str], ok| run(binary, group, mode, profile, keys, ok);
    let (first_profile, _) = fixture.write_profile("first.json", "first-handoff", DAY + LABEL);
    let (resumed_profile, _) =
        fixture.write_profile("resumed.json", "resumed-handoff", 5 * DAY + LABEL);
    let mut timer_wake = json!({
        "page_days":3,"after_revision":0,"evaluation_limit":3,"expected_cursor_revision":1,
    });
    let (owner, handoff) =
        designate_timer(&fixture, flow, "catch-up", FOLD_LABEL, timer_wake.clone());
    let (stale, stale_handoff) =
        designate_timer(&fixture, flow, "stale", FOLD_LABEL, timer_wake.clone());
    timer_wake["expected_cursor_revision"] = json!(2);
    let (pinned, pinned_handoff) =
        designate_timer(&fixture, flow, "pinned", FOLD_LABEL, timer_wake.clone());
    let (revoked, revoked_handoff) = designate_timer(
        &fixture,
        flow,
        "revoked",
        5 * DAY + LABEL,
        timer_wake.clone(),
    );
    timer_wake["expected_cursor_revision"] = json!(3);
    let (inactive, inactive_handoff) =
        designate_timer(&fixture, flow, "inactive", 6 * DAY + LABEL, timer_wake);
    let Fixture {
        db,
        store,
        calendar,
        cut,
        scratch: _scratch,
        ..
    } = fixture;
    let schedule =
        DailyCivilSchedule::new("daily", spec, &calendar, &cut, LIMITS, &mut |_| Ok(())).unwrap();
    let prepare = |cursor: &TriggerCursor, utc, days| {
        let ScheduleWake::Prepared(page) = schedule
            .prepare(cursor, utc, days, &mut |_| Ok(()))
            .unwrap()
        else {
            panic!("expected a prepared page");
        };
        page
    };
    let cursor = |store: &SqliteTaskStore| store.trigger_cursor("daily").unwrap();
    let pending = |store: &SqliteTaskStore| {
        store
            .pending_daily_schedule_occurrences(&schedule, 0, 4, &mut |_| Ok(()))
            .unwrap()
            .occurrences
    };
    let first_page = prepare(&TriggerCursor::default(), DAY + LABEL, 1);
    let first_reply = operator("wake-once", &first_profile, &[], true);
    assert_eq!(first_reply["status"], "admitted");
    assert_eq!(first_reply["selected"]["request_key"], FIRST);
    let first_run = store.lookup_trigger_run("daily", FIRST).unwrap().unwrap();
    let first_root = cut.invocation(&first_run.id).unwrap();
    let first_cursor = cursor(&store);
    assert_eq!(first_cursor.revision, 1);
    assert_eq!(first_cursor.value, first_page.evaluation.next_cursor);
    let folded_page = prepare(&first_cursor, FOLD_LABEL, 3);
    assert_eq!(
        folded_page.decisions,
        [
            TickDecision::CivilGap {
                settled_utc: 2 * DAY + LABEL
            },
            TickDecision::MissedDeadline {
                due_utc: 3 * DAY + LABEL - 3_600
            },
            TickDecision::Request { due_utc: FOLD_DUE },
        ]
    );
    assert_eq!(folded_page.evaluation.requests.len(), 1);
    let folded = &folded_page.evaluation.requests[0];
    let folded_id = &folded_page.evaluation.id;
    assert_eq!(folded.key, FOLD);
    drop(store);

    // All-off through the gap and the expired day: the owner has a designation
    // but has not received a hint. Startup/read-back cannot prepare or admit.
    let read = SqliteTaskStore::open_read_only(&db).unwrap();
    assert_eq!(cursor(&read), first_cursor);
    assert!(pending(&read).is_empty());
    assert!(
        read.lookup_trigger_evaluation("daily", folded_id)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        read.ready(None, 8).unwrap().ready,
        std::slice::from_ref(&first_root.id)
    );
    assert!(!owner.join("wake.json").exists());
    assert_eq!(fs::read_dir(&handoff).unwrap().count(), 0);
    drop(read);
    timer_refused(&owner, FOLD_LABEL, "unhealthy", "unhealthy clock");
    timer_refused(
        &owner,
        FOLD_LABEL - 1,
        "wake",
        "outside designated wake window",
    );
    assert!(!owner.join("wake.json").exists());
    assert_eq!(fs::read_dir(&handoff).unwrap().count(), 0);

    // A new owner process samples the later fold instant, also the inclusive
    // deadline for the earlier chosen instant. The prior root still owns
    // the SQLite overlap slot, so acceptance commits but admission waits.
    let reply = notify_timer(&owner, FOLD_LABEL, "wake");
    assert!(reply.status.success(), "{reply:?}");
    let waiting: Value = serde_json::from_slice(&reply.stdout).unwrap();
    assert_eq!(waiting["status"], "waiting");
    assert_eq!(
        waiting["evaluation"],
        json!({"id":folded_id,"observed_utc":FOLD_LABEL})
    );
    assert_eq!(
        waiting["selected"],
        json!({"evaluation_id":folded_id,"request_key":FOLD,"invocation":null})
    );
    let profile = owner.join("wake.json");
    let commands =
        || ["wake.command", "occurrence.command"].map(|name| fs::read(handoff.join(name)).unwrap());
    let command_bytes = commands();
    let inspect = || operator("inspect", &profile, &[folded_id, FOLD], true);
    let inspected = inspect();
    assert_eq!(
        inspected,
        json!({
            "evaluation_id":folded_id,"request_key":FOLD,"observed_utc":FOLD_LABEL,
            "catalog_cut_digest":cut.digest().unwrap(),
            "target":{"task":cut.task,"definition":cut.definition,"inputs":cut.inputs,
                "output_contract":cut.output_contract},
        })
    );
    let waiting_resolution = json!({
        "acceptance":{"status":"retained","result":waiting["evaluation"]},
        "admission":{"status":"inconclusive","result":null},
    });
    assert_eq!(operator("resolve", &profile, &[], true), waiting_resolution);
    let mut reopened = SqliteTaskStore::open(&db).unwrap();
    let second_cursor = cursor(&reopened);
    assert_eq!(second_cursor.revision, 2);
    assert_eq!(second_cursor.value, folded_page.evaluation.next_cursor);
    let backlog = pending(&reopened);
    assert_eq!(backlog.len(), 1);
    assert_eq!(&backlog[0].evaluation_id, folded_id);
    assert_eq!(&backlog[0].request, folded);
    assert_eq!(
        reopened.cancel(&first_root.id).unwrap(),
        Cancellation::CancelledBeforeDispatch
    );
    drop(reopened);

    // After restart with a free slot, resolve and duplicate/stale notifications
    // cannot substitute a fresh selection for the original inconclusive write.
    assert_eq!(operator("resolve", &profile, &[], true), waiting_resolution);
    timer_refused(
        &owner,
        FOLD_LABEL,
        "wake",
        "designation spent or interrupted",
    );
    timer_refused(
        &stale,
        FOLD_LABEL,
        "wake",
        "flow-local: DAILY_OPERATOR_STALE_CURSOR",
    );
    let no_page = notify_timer(&pinned, FOLD_LABEL, "wake");
    assert!(no_page.status.success(), "{no_page:?}");
    assert_eq!(
        serde_json::from_slice::<Value>(&no_page.stdout).unwrap(),
        json!({"status":"no_candidate","evaluation":null,"selected":null,"next":null})
    );
    // Revocation wins before an otherwise due notification and persists
    // across a second process. It may not consume day five's due occurrence.
    timer_refused(&revoked, 5 * DAY + LABEL, "revoke", "designation revoked");
    timer_refused(&revoked, 5 * DAY + LABEL, "wake", "designation revoked");
    assert!(!revoked.join("wake.json").exists());
    for dir in [&stale_handoff, &pinned_handoff, &revoked_handoff] {
        assert_eq!(fs::read_dir(dir).unwrap().count(), 0);
    }
    assert_eq!(commands(), command_bytes);
    let read = SqliteTaskStore::open_read_only(&db).unwrap();
    assert_eq!(cursor(&read), second_cursor);
    assert_eq!(pending(&read), backlog);
    assert_eq!(read.ready(None, 8).unwrap().scanned, 0);
    assert!(read.lookup_trigger_run("daily", FOLD).unwrap().is_none());
    drop(read);

    // Separately authorized manual wake: accept day 5, discover only the first
    // two evaluations, and admit the original day-4 request, now past its
    // preparation deadline. Lose the reply after both commits.
    let later_page = prepare(&second_cursor, 5 * DAY + LABEL, 1);
    let status = Command::new(binary)
        .args([group, "wake-once"])
        .arg(&resumed_profile)
        .current_dir(resumed_profile.parent().unwrap())
        .env_remove("PYTHONPATH")
        .stdout(Stdio::null())
        .status()
        .unwrap();
    assert!(status.success());
    let mut reopened = SqliteTaskStore::open(&db).unwrap();
    let run = reopened.lookup_trigger_run("daily", FOLD).unwrap().unwrap();
    assert_eq!(&run.request, folded);
    let root = cut.invocation(&run.id).unwrap();
    assert_ne!(root.id, first_root.id);
    let retained_admission = json!({"status":"retained","result":{
        "evaluation_id":folded_id,"request_key":FOLD,
        "invocation":{"run":root.id.run,"revision":root.id.revision,"task":root.id.task},
    }});
    assert_eq!(
        operator("resolve", &resumed_profile, &[], true),
        json!({
            "acceptance":{"status":"retained","result":{
                "id":later_page.evaluation.id,"observed_utc":5 * DAY + LABEL}},
            "admission":retained_admission,
        })
    );
    // The original resolve can now see admission of the same exact pair.
    // It does not claim which handoff eventually drove that admission.
    assert_eq!(
        operator("resolve", &profile, &[], true),
        json!({
            "acceptance":waiting_resolution["acceptance"],
            "admission":retained_admission,
        })
    );
    assert_eq!(inspect(), inspected);
    assert_eq!(
        reopened.ready(None, 8).unwrap().ready,
        std::slice::from_ref(&root.id)
    );
    let worker = reopened.register_worker("schedule-fixture-worker").unwrap();
    let grant = reopened.claim(&root.id, &worker, 60_000).unwrap().unwrap();
    assert_eq!(grant.invocation, root);
    assert_eq!(grant.fence.epoch, 1);
    assert!(reopened.claim(&root.id, &worker, 60_000).unwrap().is_none());
    // An independent fixture worker runs only the exact catalog definition and
    // input authorized by the grant. This is not an installed Python launcher.
    let output = Command::new("/bin/sh")
        .args(["-c", TASK, "schedule-fixture", INPUT])
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    assert_eq!(output.stdout, EXPECTED_OUTPUT);
    let completion = Completion {
        fence: grant.fence,
        commit: "scheduled-fold-result".into(),
        status: OutcomeStatus::Succeeded,
        outcome: blob_digest(&output.stdout),
    };
    let receipt = reopened.complete(&completion).unwrap();
    drop(reopened);

    // No hint or owner loop to drain the later request after settlement.
    assert_eq!(
        operator("wake-once", &resumed_profile, &[], false),
        "flow-local: DAILY_CALLER_COMMAND_ALREADY_RETAINED"
    );
    let mut reopened = SqliteTaskStore::open(&db).unwrap();
    assert_eq!(reopened.lookup(&completion.commit).unwrap(), Some(receipt));
    assert!(reopened.claim(&root.id, &worker, 60_000).unwrap().is_none());
    assert_eq!(reopened.ready(None, 8).unwrap().scanned, 0);
    assert_eq!(cursor(&reopened).revision, 3);
    assert_eq!(cursor(&reopened).value, later_page.evaluation.next_cursor);
    for page in [&first_page, &folded_page, &later_page] {
        assert_eq!(
            reopened
                .lookup_trigger_evaluation("daily", &page.evaluation.id)
                .unwrap(),
            Some(page.evaluation.clone())
        );
    }
    assert_eq!(
        reopened.lookup_trigger_run("daily", FIRST).unwrap(),
        Some(first_run)
    );
    assert_eq!(
        reopened.lookup_trigger_run("daily", FOLD).unwrap(),
        Some(run)
    );
    assert_eq!(
        operator("resolve", &first_profile, &[], true),
        json!({
            "acceptance":{"status":"retained","result":first_reply["evaluation"]},
            "admission":{"status":"retained","result":first_reply["selected"]},
        })
    );
    for key in [GAP, MISS, LATER] {
        assert!(
            reopened.lookup_trigger_run("daily", key).unwrap().is_none(),
            "{key}"
        );
    }
    let deferred = pending(&reopened);
    assert_eq!(deferred.len(), 1);
    assert_eq!(deferred[0].evaluation_id, later_page.evaluation.id);
    assert_eq!(deferred[0].request.key, LATER);
    assert_eq!(deferred[0].request, later_page.evaluation.requests[0]);
    assert_eq!(commands(), command_bytes);

    // Even a fresh designation, healthy clock and due page carry no authority
    // to advance an inactive deployment.
    let sixth_page = prepare(&cursor(&reopened), 6 * DAY + LABEL, 1);
    assert_eq!(sixth_page.evaluation.requests.len(), 1);
    reopened.deactivate().unwrap();
    drop(reopened);
    timer_refused(
        &inactive,
        6 * DAY + LABEL,
        "wake",
        "flow-local: DAILY_OPERATOR_ACCEPTANCE_UNCONFIRMED",
    );
    assert!(inactive_handoff.join("wake.command").exists());
    assert!(!inactive_handoff.join("occurrence.command").exists());
    let read = SqliteTaskStore::open_read_only(&db).unwrap();
    assert_eq!(cursor(&read).revision, 3);
    assert!(
        read.lookup_trigger_evaluation("daily", &sixth_page.evaluation.id)
            .unwrap()
            .is_none()
    );
    assert!(
        read.lookup_trigger_run("daily", &sixth_page.evaluation.requests[0].key)
            .unwrap()
            .is_none()
    );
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
