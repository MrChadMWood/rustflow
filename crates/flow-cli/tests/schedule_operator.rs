#![cfg(target_os = "linux")]

use flow_core::schedule::{DailyCivilSchedule, DailyCivilSpec, ScheduleWake};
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

fn run(binary: &Path, mode: &str, path: &Path, ok: bool) -> Value {
    let output = Command::new(binary)
        .args(["__daily_schedule_operator", mode])
        .arg(path)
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
    operator_journey(Path::new(env!("CARGO_BIN_EXE_flow-local")));
}

#[test]
#[ignore = "requires the independently verified wheel-installed flow-local executable"]
fn wheel_installed_operator_wake_and_read_only_resolution() {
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
    operator_journey(&binary);
}

fn operator_journey(binary: &Path) {
    let run = |mode, path: &Path, ok| run(binary, mode, path, ok);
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
    let deployment = store.deployment().clone();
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
    let cal = PinnedCalendar::from_tzif(&tzif, -DAY, 9 * DAY, LIMITS, &mut charge).unwrap();
    let spec = DailyCivilSpec {
        first_day: 1,
        last_day: 3,
        second_of_day: 0,
        max_lateness_seconds: 0,
    };
    let cut = CatalogTaskCut {
        task: "task".into(),
        definition: blob_digest(b"def"),
        inputs: blob_digest(b"in"),
        output_contract: blob_digest(b"out"),
    };
    let schedule = DailyCivilSchedule::new("daily", spec, &cal, &cut, LIMITS, &mut charge).unwrap();
    store.publish_catalog_task_cut(&cut).unwrap();
    store.register_daily_schedule(&schedule).unwrap();
    let write = |name: &str, dir: &str, day| {
        let dir = scratch.0.join(dir);
        fs::DirBuilder::new().mode(0o700).create(&dir).unwrap();
        let path = scratch.0.join(name);
        let cfg = json!({"version":1,"native_db":db,"commands_dir":dir,
            "namespace": deployment.namespace, "incarnation": deployment.incarnation, "trigger":"daily",
            "first_day":1,"last_day":3,"second_of_day":0,"max_lateness_seconds":0,
            "tzif":tzif,"horizon_start_utc":-DAY,"horizon_end_utc":9*DAY,
            "task":cut.task,"definition":cut.definition,"inputs":cut.inputs,"output_contract":cut.output_contract,
            "wake":{"observed_utc":day*DAY,"page_days":1,"after_revision":0,"evaluation_limit":2}});
        fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(&path)
            .unwrap()
            .write_all(&serde_json::to_vec(&cfg).unwrap())
            .unwrap();
        (path, dir)
    };
    let (config, dir) = write("wake.json", "handoff", 1);
    let miss = run("resolve", &config, true);
    assert_eq!(
        miss,
        json!({"acceptance":"inconclusive","admission":"inconclusive"})
    );
    assert_eq!(fs::read_dir(&dir).unwrap().count(), 0);
    assert_eq!(store.trigger_cursor("daily").unwrap().revision, 0);
    fs::set_permissions(&config, fs::Permissions::from_mode(0o644)).unwrap();
    assert_eq!(
        run("wake-once", &config, false),
        "flow-local: INVALID_DAILY_OPERATOR_CONFIG"
    );
    assert_eq!(store.trigger_cursor("daily").unwrap().revision, 0);
    fs::set_permissions(&config, fs::Permissions::from_mode(0o600)).unwrap();
    assert_eq!(run("wake-once", &config, true)["status"], "admitted");
    let ScheduleWake::Prepared(expected) = schedule
        .prepare(&TriggerCursor::default(), DAY, 1, &mut charge)
        .unwrap()
    else {
        panic!("expected the first daily tick")
    };
    let evaluation = expected.evaluation;
    let request = &evaluation.requests[0];
    let reopened = SqliteTaskStore::open_read_only(&db).unwrap();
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
    assert_eq!(reopened.ready(None, 8).unwrap().ready, [root.id]);
    drop(reopened);
    let before = store.ready(None, 8).unwrap().ready;
    assert_eq!(before.len(), 1);
    let commands =
        || ["wake.command", "occurrence.command"].map(|name| fs::read(dir.join(name)).unwrap());
    let retained = commands();
    assert_eq!(
        run("wake-once", &config, false),
        "flow-local: DAILY_CALLER_COMMAND_ALREADY_RETAINED"
    );
    assert_eq!(
        run("resolve", &config, true),
        json!({"acceptance":"retained","admission":"retained"})
    );
    assert_eq!(commands(), retained);
    let (wrong, wrong_dir) = write("wrong.json", "wrong-handoff", 2);
    let mut mismatched: Value = serde_json::from_slice(&fs::read(&wrong).unwrap()).unwrap();
    mismatched["incarnation"] = json!("different-incarnation");
    fs::write(&wrong, serde_json::to_vec(&mismatched).unwrap()).unwrap();
    assert_eq!(
        run("wake-once", &wrong, false),
        "flow-local: INVALID_DAILY_OPERATOR_CONFIG"
    );
    assert_eq!(fs::read_dir(wrong_dir).unwrap().count(), 0);
    assert_eq!(store.trigger_cursor("daily").unwrap().revision, 1);
    mismatched["incarnation"] = json!(deployment.incarnation);
    mismatched["max_lateness_seconds"] = json!(1);
    fs::write(&wrong, serde_json::to_vec(&mismatched).unwrap()).unwrap();
    assert_eq!(
        run("wake-once", &wrong, false),
        "flow-local: SCHEDULE_PIN_MISMATCH"
    );
    assert_eq!(store.trigger_cursor("daily").unwrap().revision, 1);
    assert_eq!(store.ready(None, 8).unwrap().ready, before);
    let (next, _) = write("next.json", "next-handoff", 2);
    assert_eq!(run("wake-once", &next, true)["status"], "waiting");
    assert_eq!(
        run("resolve", &next, true),
        json!({"acceptance":"retained","admission":"inconclusive"})
    );
    assert_eq!(store.trigger_cursor("daily").unwrap().revision, 2);
    assert_eq!(store.ready(None, 8).unwrap().ready, before);
    store.cancel(&before[0]).unwrap();
    assert_eq!(
        run("resolve", &next, true),
        json!({"acceptance":"retained","admission":"inconclusive"})
    );
    assert!(
        store
            .lookup_trigger_run("daily", "schedule-tick-v1:172800")
            .unwrap()
            .is_none()
    );
    assert_eq!(store.ready(None, 8).unwrap().scanned, 0);
}
