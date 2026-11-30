#![cfg(target_os = "linux")]

use flow_model::{
    identity::blob_digest,
    native_hold::{HeldResolutionAction, HeldResolutionRequest, StoppedAndAssessed},
    native_task::{Invocation, InvocationId, LossPolicy, TaskCommands},
    protected_admission::{StableKey, WriteScope, WriteSet},
};
use flow_store::native_task::SqliteTaskStore;
use serde_json::Value;
use std::{path::Path, process::Command};

fn read(db: &Path, action: &str, args: &[&str]) -> (bool, Value) {
    let output = Command::new(env!("CARGO_BIN_EXE_flow"))
        .args(["recovery", action])
        .arg(db)
        .args(args)
        .arg("--json")
        .output()
        .unwrap();
    (
        output.status.success(),
        serde_json::from_slice(&output.stdout).unwrap(),
    )
}

#[cfg(unix)]
#[test]
fn postgres_recovery_refuses_non_socket_and_credential_inputs() {
    for (dir, port, role) in [
        ("127.0.0.1", "5432", "operator"),
        ("/unused", "0", "operator"),
        ("/unused", "5432", "operator password=private-fixture"),
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_flow"))
            .args([
                "recovery",
                "list",
                "--postgres-socket",
                dir,
                port,
                "native",
                role,
                "space",
                "current",
                "--limit",
                "1",
                "--json",
            ])
            .output()
            .unwrap();
        assert!(!output.status.success());
        let result: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(result["error"]["code"], "INVALID_ARGUMENTS");
        assert!(!result.to_string().contains("private-fixture"));
        assert!(output.stderr.is_empty());
    }
}

#[test]
fn native_recovery_reads_do_not_resolve_holds() {
    recovery_history(false);
}

#[test]
#[ignore = "requires RUSTFLOW_TEST_PYTHON pointing to Python 3.13"]
fn sdk_reads_held_resolution_history_through_native_cli() {
    recovery_history(true);
}

fn recovery_history(sdk: bool) {
    let scratch = std::env::temp_dir().join(format!(
        "rustflow-cli-recovery-{}-{sdk}",
        std::process::id()
    ));
    std::fs::create_dir(&scratch).unwrap();
    let db = scratch.join("native.sqlite");
    let mut store = SqliteTaskStore::initialize(&db, "space").unwrap();
    let key = |s| StableKey::new(s).unwrap();
    let writes = WriteSet::new(key("space"), &[WriteScope::Resource(key("target"))]).unwrap();
    let id = InvocationId {
        run: "run".into(),
        revision: "rev".into(),
        task: "load".into(),
    };
    store
        .submit_scoped(
            &Invocation {
                id: id.clone(),
                definition: blob_digest(b"definition"),
                inputs: blob_digest(b"inputs"),
                output_contract: blob_digest(b"output"),
                loss_policy: LossPolicy::Hold,
            },
            &writes,
        )
        .unwrap();
    let worker = store.register_worker("worker").unwrap();
    store.claim(&id, &worker, 60_000).unwrap().unwrap();
    let (ok, page) = read(&db, "list", &["--limit", "1"]);
    assert!(ok, "{page}");
    assert_eq!(page["data"]["holds"], serde_json::json!([]));
    assert_eq!(page["data"]["next"], "1");
    let (ok, page) = read(&db, "list", &["--limit", "1", "--after", "1"]);
    assert!(ok, "{page}");
    assert_eq!(page["data"]["scanned"], 0);
    assert!(page["data"]["next"].is_null());
    store.cancel(&id).unwrap();
    let exact = ["run", "rev", "load"];
    let (ok, hold) = read(&db, "hold", &exact);
    assert!(ok, "{hold}");
    assert_eq!(
        hold["data"]["record"]["summary"]["reason"]["kind"],
        "cancelled_after_admission"
    );
    assert_eq!(hold["data"]["record"]["scopes"][0]["name"], "target");
    let (ok, missing) = read(&db, "reconciliation", &exact);
    assert!(ok, "{missing}");
    assert_eq!(missing["data"]["found"], false);
    let (ok, seal) = read(&db, "seal", &exact);
    assert!(ok, "{seal}");
    assert_eq!(seal["data"]["found"], false);
    assert!(seal["data"]["record"].is_null());
    let (ok, eligibility) = read(&db, "eligibility", &exact);
    assert!(ok, "{eligibility}");
    assert_eq!(eligibility["data"]["found"], false);
    assert!(eligibility["data"]["record"].is_null());
    let held = store.inspect_hold(&id).unwrap().unwrap();
    let (ok, empty) = read(&db, "held-resolutions", &exact);
    assert!(ok, "{empty}");
    assert_eq!(
        empty["data"],
        serde_json::json!({"invocation":id,"records":[]})
    );
    let decision = HeldResolutionRequest {
        authority: store.deployment().clone(),
        hold: held.clone(),
        action: HeldResolutionAction::KeepHeld,
        actor: key("operator"),
        reason: key("keep-uncertain"),
    };
    let kept = store.record_held_resolution(&decision).unwrap();
    let abandoned = store
        .record_held_resolution(&HeldResolutionRequest {
            action: HeldResolutionAction::Abandon,
            actor: key("supervisor"),
            reason: key("cancel-future"),
            ..decision.clone()
        })
        .unwrap();
    assert!(abandoned > kept && kept > held.summary.generation);
    let expected = serde_json::json!({"invocation":id,"records":[
        {"authority":decision.authority,"hold":hold["data"]["record"],"action":"keep_held",
         "actor":"operator","reason":"keep-uncertain","audit_generation":kept.to_string()},
        {"authority":decision.authority,"hold":hold["data"]["record"],"action":"abandon",
         "actor":"supervisor","reason":"cancel-future","audit_generation":abandoned.to_string()}
    ]});
    let (ok, history) = read(&db, "held-resolutions", &exact);
    assert!(ok, "{history}");
    assert_eq!(history["data"], expected);
    assert_eq!(store.inspect_hold(&id).unwrap(), Some(held.clone()));
    store
        .release_stopped_and_assessed(
            &StoppedAndAssessed {
                deployment: store.deployment().clone(),
                hold: held,
                actor: key("operator"),
                reason: key("verified"),
                evidence: blob_digest(b"private fixture evidence"),
            },
            |_| true,
        )
        .unwrap();
    let (ok, released) = read(&db, "release", &exact);
    assert!(ok, "{released}");
    assert_eq!(released["data"]["record"]["actor"], "operator");
    assert!(!released.to_string().contains("private fixture evidence"));
    store.deactivate().unwrap();
    let restored = scratch.join("restored.sqlite");
    SqliteTaskStore::restore_inactive(&db, &restored).unwrap();
    let (ok, restored_release) = read(&restored, "release", &exact);
    assert!(ok, "{restored_release}");
    assert_eq!(restored_release["data"], released["data"]);
    let (ok, restored_history) = read(&restored, "held-resolutions", &exact);
    assert!(ok, "{restored_history}");
    assert_eq!(restored_history["data"], expected);
    if sdk {
        let python = std::env::var_os("RUSTFLOW_TEST_PYTHON").expect("set RUSTFLOW_TEST_PYTHON");
        let output = Command::new(python)
            .args([
                "-I",
                "-B",
                "-c",
                r#"
import json, sys
sdk, flow, db = sys.argv[1:]
sys.path.insert(0, sdk)
from flow_sdk import held_resolution_history
assert held_resolution_history(db, 'run', 'rev', 'missing', native_executable=flow) == []
print(json.dumps(held_resolution_history(db, 'run', 'rev', 'load', native_executable=flow)))
"#,
            ])
            .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../python"))
            .arg(env!("CARGO_BIN_EXE_flow"))
            .arg(&restored)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&output.stdout).unwrap(),
            expected["records"]
        );
    }
    assert!(!read(&db, "list", &["--limit", "0"]).0);
    assert!(!read(&db, "resolve", &exact).0);
    let absent = scratch.join("absent.sqlite");
    let (ok, failure) = read(&absent, "list", &["--limit", "1"]);
    assert!(!ok);
    assert_eq!(failure["error"]["code"], "READ_FAILED");
    assert!(!failure.to_string().contains("absent.sqlite"));
    assert!(!absent.exists());
    let foreign = scratch.join("foreign.sqlite");
    std::fs::write(&foreign, b"not a native database").unwrap();
    assert!(!read(&foreign, "list", &["--limit", "1"]).0);
    assert_eq!(std::fs::read(&foreign).unwrap(), b"not a native database");
    drop(store);
    std::fs::remove_dir_all(scratch).unwrap();
}
