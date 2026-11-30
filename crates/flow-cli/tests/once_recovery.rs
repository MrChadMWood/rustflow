#![cfg(target_os = "linux")]

use flow_model::{
    identity::blob_digest,
    native_dispatch_gate::SealDispatchGate,
    native_repeat::RepeatRisk,
    native_task::{Cancellation, Invocation, InvocationId, LossPolicy, TaskCommands},
    once_recovery::{OnceRecoveryAction, OnceRecoveryRequest},
    protected_admission::{StableKey, WriteScope, WriteSet},
};
use flow_store::native_task::SqliteTaskStore;
use serde_json::{Value, json};
use std::{
    ffi::OsStr,
    fs,
    os::unix::fs::DirBuilderExt,
    path::{Path, PathBuf},
    process::Command,
};

const SPACE: &str = "once-cli-fixture";
const LEASE_MS: u32 = 60_000;

struct Scratch(PathBuf);

impl Scratch {
    fn new(case: &str) -> Self {
        let preferred = PathBuf::from("/tmp/opencode");
        let parent = if preferred.is_dir() {
            preferred
        } else {
            std::env::temp_dir()
        };
        let dir = parent.join(format!("rustflow-cli-once-{}-{case}", std::process::id()));
        fs::DirBuilder::new().mode(0o700).create(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn key(s: &str) -> StableKey {
    StableKey::new(s).unwrap()
}

fn invocation_id(run: &str, revision: &str, task: &str) -> InvocationId {
    InvocationId {
        run: run.into(),
        revision: revision.into(),
        task: task.into(),
    }
}

fn invocation(id: &InvocationId) -> Invocation {
    Invocation {
        id: id.clone(),
        definition: blob_digest(b"definition"),
        inputs: blob_digest(b"inputs"),
        output_contract: blob_digest(b"output"),
        loss_policy: LossPolicy::Hold,
    }
}

fn read(db: &Path, id: &InvocationId, success: bool) -> Value {
    let output = Command::new(env!("CARGO_BIN_EXE_flow"))
        .args(["recovery", "once-recovery"])
        .arg(db)
        .args([&id.run, &id.revision, &id.task])
        .arg("--json")
        .output()
        .unwrap();
    assert_eq!(
        output.status.success(),
        success,
        "stdout: {}; stderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
    assert!(output.stderr.is_empty(), "{:?}", output.stderr);
    serde_json::from_slice(&output.stdout).unwrap()
}

fn assert_miss(db: &Path, id: &InvocationId) {
    assert_eq!(
        read(db, id, true)["data"],
        json!({"invocation":id,"found":false,"record":null}),
    );
}

#[test]
fn sqlite_once_recovery_reads_exact_non_start_and_seal_evidence() {
    history_journey("non_start", true, None);
}

#[test]
fn sqlite_once_recovery_reads_exact_repeat_and_duplicate_effects_risk() {
    history_journey("deliberate_repeat", false, None);
}

#[test]
#[ignore = "requires RUSTFLOW_TEST_PYTHON pointing to Python 3.13"]
fn sdk_reads_once_recovery_history_through_native_cli() {
    let python = std::env::var_os("RUSTFLOW_TEST_PYTHON").expect("set RUSTFLOW_TEST_PYTHON");
    history_journey("non_start", true, Some(&python));
    history_journey("deliberate_repeat", false, Some(&python));
}

fn assert_sdk_history(python: &OsStr, db: &Path, expected_record: &Value) {
    let output = Command::new(python)
        .args([
            "-I",
            "-B",
            "-c",
            r#"
import json
from pathlib import Path
import sys

sdk, flow, db, expected = sys.argv[1:]
assert sys.version_info[:2] == (3, 13), sys.version
sys.path.insert(0, sdk)
from flow_sdk import NativeCommandError, once_recovery_history

db = Path(db)
flow = Path(flow)
expected = json.loads(expected)
original = expected["original"]["summary"]["invocation"]
record = once_recovery_history(db, **original, native_executable=flow)
assert record == expected, (record, expected)

for field in ("run", "revision", "task"):
    wrong = {**original, field: "missing-" + field}
    assert once_recovery_history(db, **wrong, native_executable=flow) is None, wrong
assert once_recovery_history(db, **expected["replacement"], native_executable=flow) is None

absent = db.with_name("absent.sqlite")
try:
    once_recovery_history(absent, **original, native_executable=flow)
except NativeCommandError as error:
    assert str(error) == "READ_FAILED", error
else:
    raise AssertionError("a database read failure must not be returned as a miss")
assert not absent.exists()
"#,
        ])
        .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../python"))
        .arg(env!("CARGO_BIN_EXE_flow"))
        .arg(db)
        .arg(expected_record.to_string())
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "SDK audit {}: stdout: {}; stderr: {}",
        expected_record["action"],
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
}

fn history_journey(action_label: &str, non_start: bool, python: Option<&OsStr>) {
    let case = if python.is_some() {
        format!("sdk-{action_label}")
    } else {
        action_label.to_owned()
    };
    let scratch = Scratch::new(&case);
    let db = scratch.0.join("native store.sqlite");
    let mut store = SqliteTaskStore::initialize(&db, SPACE).unwrap();
    let authority = store.deployment().clone();
    let worker = store.register_worker("worker").unwrap();
    let original = invocation_id("original-run", "original-rev", "original-task");
    let replacement = invocation_id("replacement-run", "replacement-rev", "replacement-task");
    let scopes = WriteSet::new(
        key(SPACE),
        &[
            WriteScope::Asset {
                asset: key("orders"),
                partition: Some(key("today")),
            },
            WriteScope::Resource(key("export")),
        ],
    )
    .unwrap();
    store
        .submit_gated_once(&invocation(&original), &scopes)
        .unwrap();
    store
        .submit_gated_once(&invocation(&replacement), &scopes)
        .unwrap();
    let fence = store
        .reserve_gated_once(&original, &worker, LEASE_MS)
        .unwrap()
        .unwrap();
    if !non_start {
        assert!(store.authorize_gated_dispatch(&fence).unwrap());
    }
    assert_eq!(
        store.cancel(&original).unwrap(),
        Cancellation::HeldForRecovery
    );
    let hold = store.inspect_hold(&original).unwrap().unwrap();
    let original_view = json!({
        "summary":{
            "invocation":original,"attempt":fence.attempt,"epoch":fence.epoch,
            "generation":hold.summary.generation.to_string(),
            "reason":{"kind":"cancelled_after_admission"}
        },
        "namespace":SPACE,
        "scopes":[{"kind":"asset","asset":"orders","partition":"today"},
                  {"kind":"resource","name":"export"}]
    });
    let (action, evidence) = if non_start {
        let seal = SealDispatchGate {
            authority: authority.clone(),
            hold: hold.clone(),
            actor: key("seal-operator"),
            reason: key("never-authorized"),
        };
        assert!(store.seal_dispatch_without_authorization(&seal).unwrap());
        let retained = store.lookup_dispatch_gate_seal(&original).unwrap().unwrap();
        (
            OnceRecoveryAction::NonStart {
                seal: Box::new(retained),
            },
            json!({"authority":authority,"original":original_view,
                   "actor":"seal-operator","reason":"never-authorized"}),
        )
    } else {
        (
            OnceRecoveryAction::DeliberateRepeat {
                risk: RepeatRisk::AcceptPossibleOverlapAndDuplicateEffects,
            },
            json!({"risk":"possible_overlap_and_duplicate_effects"}),
        )
    };

    // A live hold (and any non-start seal) is not itself a recovery decision.
    assert_miss(&db, &original);
    let decision = OnceRecoveryRequest {
        authority: authority.clone(),
        original: hold.clone(),
        replacement: replacement.clone(),
        actor: key("recovery-operator"),
        reason: key("operator-reviewed"),
        action,
    };
    assert!(store.record_once_recovery(&decision).unwrap());
    let expected = json!({"invocation":original,"found":true,"record":{
        "authority":authority,"original":original_view,"replacement":replacement,
        "actor":"recovery-operator","reason":"operator-reviewed",
        "action":action_label,"evidence":evidence
    }});
    assert_eq!(read(&db, &original, true)["data"], expected);
    for wrong in [
        invocation_id("other-run", &original.revision, &original.task),
        invocation_id(&original.run, "other-rev", &original.task),
        invocation_id(&original.run, &original.revision, "other-task"),
        replacement.clone(),
    ] {
        assert_miss(&db, &wrong);
    }
    if let Some(python) = python {
        assert_sdk_history(python, &db, &expected["record"]);
    }

    // Reading the audit neither releases the hold nor gives an ordinary
    // reservation permission to start. The trusted command can still spend it.
    assert_eq!(store.inspect_hold(&original).unwrap(), Some(hold));
    assert_eq!(store.lookup_hold_release(&original).unwrap(), None);
    assert!(
        store
            .reserve_gated_once(&replacement, &worker, LEASE_MS)
            .unwrap()
            .is_none()
    );
    let replacement_fence = store
        .reserve_once_recovery(&decision, &worker, LEASE_MS)
        .unwrap()
        .unwrap();
    assert_eq!(replacement_fence.invocation, replacement);
    assert_eq!(store.inspect_hold(&original).unwrap(), None);
    assert_eq!(read(&db, &original, true)["data"], expected);
}

#[test]
fn sqlite_once_recovery_reports_read_failure_without_creating_database() {
    let scratch = Scratch::new("read-failure");
    let db = scratch.0.join("absent.sqlite");
    let result = read(&db, &invocation_id("run", "rev", "task"), false);
    assert_eq!(result["error"]["code"], "READ_FAILED");
    assert!(result["data"].is_null(), "{result}");
    assert!(!result.to_string().contains("absent.sqlite"));
    assert!(!db.exists());
}
