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
fn combined_history_does_not_open_a_postgres_connection() {
    let (ok, result) = read(
        Path::new("--postgres-socket"),
        "combined-reconciliation",
        &[
            "/unused", "5432", "native", "reader", "space", "current", "run", "rev", "task",
        ],
    );
    assert!(!ok);
    assert_eq!(
        result["error"]["code"],
        "UNSUPPORTED_COMBINED_RECONCILIATION"
    );
    assert!(result["data"].is_null());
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

#[test]
#[ignore = "requires RUSTFLOW_TEST_PYTHON pointing to Python 3.13"]
fn sdk_discovers_and_inspects_live_holds_through_native_cli() {
    let python = std::env::var_os("RUSTFLOW_TEST_PYTHON").expect("set RUSTFLOW_TEST_PYTHON");
    let scratch = std::env::temp_dir().join(format!(
        "rustflow-cli-hold-discovery-{}",
        std::process::id()
    ));
    std::fs::create_dir(&scratch).unwrap();
    let db = scratch.join("native store.sqlite");
    let mut store = SqliteTaskStore::initialize(&db, "space").unwrap();
    let worker = store.register_worker("worker").unwrap();
    let key = |s| StableKey::new(s).unwrap();
    // The middle reservation is still active: it consumes a scan slot without
    // yielding a hold and must not hide the later hold.
    for (run, revision, target, held) in [
        ("run", "rev1", "first", true),
        ("run", "rev2", "active", false),
        ("other-run", "rev1", "last", true),
    ] {
        let id = InvocationId {
            run: run.into(),
            revision: revision.into(),
            task: "load".into(),
        };
        let writes = WriteSet::new(
            key("space"),
            &[
                WriteScope::Resource(key(target)),
                WriteScope::Asset {
                    asset: key("target"),
                    partition: Some(key(target)),
                },
            ],
        )
        .unwrap();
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
        store.claim(&id, &worker, 60_000).unwrap().unwrap();
        if held {
            store.cancel(&id).unwrap();
        }
    }

    let output = Command::new(python)
        .args([
            "-I",
            "-B",
            "-c",
            r#"
import json, sqlite3, subprocess, sys
from pathlib import Path

assert sys.version_info[:2] == (3, 13), sys.version
sdk, flow, db = map(Path, sys.argv[1:])
sys.path.insert(0, str(sdk))
from flow_sdk import NativeCommandError, inspect_recovery_hold, list_recovery_holds

def cli(action, *args):
    return json.loads(subprocess.check_output([flow, 'recovery', action, db, *args, '--json']))['data']

def page(after=None):
    result = list_recovery_holds(db, limit=1, after=after, native_executable=flow)
    args = [] if after is None else ['--after', after]
    assert result == cli('list', '--limit', '1', *args), result
    return result

# A single observer connection's data_version changes if another connection
# commits writes, including SQLite WAL commits that leave the main file intact.
observer = sqlite3.connect(db.as_uri() + '?mode=ro', uri=True)
version = observer.execute('PRAGMA data_version').fetchone()
first = page()
empty = page(first['next'])
last = page(empty['next'])
assert page(last['next']) == {'holds': [], 'scanned': 0, 'next': None}
assert empty['holds'] == [] and empty['scanned'] == 1, empty
assert all(type(p['next']) is str and p['next'].isascii() and p['next'].isdecimal()
           for p in (first, empty, last))
assert 0 < int(first['next']) < int(empty['next']) < int(last['next'])

for p, selector, target in [
    (first, ('run', 'rev1', 'load'), 'first'),
    (last, ('other-run', 'rev1', 'load'), 'last'),
]:
    assert p['scanned'] == 1 and len(p['holds']) == 1, p
    summary = p['holds'][0]
    assert summary['invocation'] == dict(zip(('run', 'revision', 'task'), selector)), summary
    assert summary['reason'] == {'kind': 'cancelled_after_admission'}, summary
    assert summary['generation'] == p['next'], summary
    details = inspect_recovery_hold(db, *selector, native_executable=flow)
    assert details == cli('hold', *selector)['record'], details
    assert details == {
        'summary': summary,
        'namespace': 'space',
        'scopes': [
            {'kind': 'asset', 'asset': 'target', 'partition': target},
            {'kind': 'resource', 'name': target},
        ],
    }, details

for selector in [('run', 'rev2', 'load'), ('missing', 'rev1', 'load'), ('run', 'rev1', 'missing')]:
    assert inspect_recovery_hold(db, *selector, native_executable=flow) is None, selector

missing_db = db.with_name('absent.sqlite')
for read in (
    lambda: list_recovery_holds(missing_db, limit=1, native_executable=flow),
    lambda: inspect_recovery_hold(missing_db, 'run', 'rev1', 'load', native_executable=flow),
):
    try:
        read()
    except NativeCommandError as exc:
        assert str(exc) == 'READ_FAILED', exc
    else:
        raise AssertionError('read failure must not be reported as absence')
assert not missing_db.exists()
assert observer.execute('PRAGMA data_version').fetchone() == version
observer.close()
"#,
        ])
        .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../python"))
        .arg(env!("CARGO_BIN_EXE_flow"))
        .arg(&db)
        .output()
        .unwrap();
    drop(store);
    std::fs::remove_dir_all(scratch).unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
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
