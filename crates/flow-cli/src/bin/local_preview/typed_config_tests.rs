use super::*;
use crate::runner::{OutcomeStatus, Plan, Scalar, child, failed_outcome};
use flow_store::native_task::local_preview::TaskState;
use serde_json::{Value, json};
use std::{
    env,
    fs::{self, DirBuilder, File},
    io::{Read, Write},
    os::unix::fs::DirBuilderExt,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    time::Duration,
};

const BATCH: &str = "-58293173";

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        let root = env::temp_dir().join(format!("flow-native-typed-config-{}", std::process::id()));
        DirBuilder::new().mode(0o700).create(&root).unwrap();
        Self(root)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

// Fixed system interpreter, no env selector, install, network or mutable
// global Python state. Stage only the checkout's reviewed SDK in a fresh venv.
fn stage_venv(root: &Path) -> PathBuf {
    let venv = root.join("venv");
    assert!(
        Command::new("/usr/bin/python3.14")
            .env_clear()
            .args(["-I", "-B", "-m", "venv", "--without-pip"])
            .arg(&venv)
            .status()
            .unwrap()
            .success()
    );
    let installed = venv.join("lib/python3.14/site-packages/flow_sdk");
    fs::create_dir(&installed).unwrap();
    let checkout = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../python/flow_sdk");
    for entry in fs::read_dir(checkout).unwrap() {
        let entry = entry.unwrap();
        if entry
            .path()
            .extension()
            .is_some_and(|suffix| suffix == "py")
        {
            fs::copy(entry.path(), installed.join(entry.file_name())).unwrap();
        }
    }
    venv.join("bin/python3.14")
}

fn author(python: &Path, source: &str) -> Vec<u8> {
    let mut child = Command::new(python)
        .env_clear()
        .args([
            "-I",
            "-B",
            "-c",
            "import sys; from flow_sdk._local_config import _encode_plan; \
             sys.stdout.buffer.write(_encode_plan(sys.stdin.read()))",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(source.as_bytes())
        .unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success());
    output.stdout
}

fn assert_no_values(bytes: &[u8], token: &str) {
    for forbidden in [
        token,
        BATCH,
        &blob_digest(token.as_bytes()),
        &blob_digest(BATCH.as_bytes()),
    ] {
        assert!(
            !bytes
                .windows(forbidden.len())
                .any(|part| part == forbidden.as_bytes()),
            "resolved value or digest in framework bytes"
        );
    }
}

fn fresh(path: &Path) -> SqliteTaskStore {
    SqliteTaskStore::initialize(path, NAMESPACE).unwrap()
}

fn single_snapshot(store: &SqliteTaskStore) -> TaskState {
    let mut tasks = store.local_preview_snapshot().unwrap();
    assert_eq!(tasks.len(), 1);
    let task = tasks.pop().unwrap();
    assert_eq!(task.name, "work");
    assert!(task.predecessors.is_empty() && task.terminal_rule.is_none());
    task.state
}

#[test]
#[ignore = "offline private fixture: fixed /usr/bin/python3.14 and source SDK"]
fn fixed_config_native_receipt_and_refusals() {
    let scratch = Scratch::new();
    let root = &scratch.0;
    let python = stage_venv(root);
    let witness = root.join("entered");
    let source = format!(
        r#"from flow_sdk.local import task

@task
def work(*, batch_size: ("i64", "RUSTFLOW_CONFIG_BATCH_SIZE"),
         token: ("secret_utf8", "RUSTFLOW_SECRET_CONFIG_TOKEN")):
    import os, sys
    from pathlib import Path
    with Path({}).open("x"):
        pass
    assert type(batch_size) is int and batch_size < -100
    assert type(token) is str and token.startswith("synthetic-") and token.endswith("é")
    assert token != "synthetic-ambient-é"
    assert token == os.environ["RUSTFLOW_SECRET_CONFIG_TOKEN"]
    assert set(os.environ) <= {{"RUSTFLOW_CONFIG_BATCH_SIZE", "RUSTFLOW_SECRET_CONFIG_TOKEN", "LC_CTYPE"}}
    print(token)
    print(token, file=sys.stderr)
    return batch_size > 0
"#,
        serde_json::to_string(witness.to_str().unwrap()).unwrap(),
    );
    let retained = root.join("owner-plan.json");
    let frame = author(&python, &source);
    fs::write(&retained, &frame).unwrap();
    assert!(!witness.exists());
    let plan_bytes = fs::read(&retained).unwrap();
    let plan = BoundPlan::bind(&plan_bytes, &frame).unwrap();
    let wire: Value = serde_json::from_slice(&frame).unwrap();
    assert_eq!(
        wire,
        json!({"version": 1, "source": source, "task": "work", "config": {
            "batch_size": {"type": "i64", "env": CONFIG_BATCH},
            "token": {"type": "secret_utf8", "env": CONFIG_TOKEN}
        }})
    );

    // Other authority, value/extra fields, and loss of the closed metadata
    // fail even if both ends offer the same altered frame.
    for (path, value) in [
        ("/config/token/env", json!("HOME")),
        ("/config/token/type", json!("str")),
        ("/config/token", json!(["secret_utf8", CONFIG_TOKEN])),
        ("/config", json!({})),
    ] {
        let mut changed = wire.clone();
        *changed.pointer_mut(path).unwrap() = value;
        let bytes = serde_json::to_vec(&changed).unwrap();
        assert!(BoundPlan::bind(&plan_bytes, &bytes).is_err());
        assert!(BoundPlan::bind(&bytes, &bytes).is_err());
    }
    for key in ["module", "interpreter", "inputs", "values"] {
        let mut changed = wire.clone();
        changed[key] = json!("not authority");
        let bytes = serde_json::to_vec(&changed).unwrap();
        assert!(BoundPlan::bind(&bytes, &bytes).is_err());
    }
    let mut changed = wire.clone();
    changed["config"]["token"]["value"] = json!("not provision");
    let bytes = serde_json::to_vec(&changed).unwrap();
    assert!(BoundPlan::bind(&bytes, &bytes).is_err());
    let mut duplicate = b"{\"version\":1,".to_vec();
    duplicate.extend_from_slice(&frame[1..]);
    assert!(BoundPlan::bind(&duplicate, &duplicate).is_err());

    // The author can produce a different valid plan, but cannot substitute it
    // against the retained original or against the original's native claim.
    let pin_db = root.join("pin.sqlite");
    let mut pin_store = fresh(&pin_db);
    pin_store
        .submit_local_preview_plan(&plan.submission())
        .unwrap();
    let worker = pin_store.register_worker("pin-control").unwrap();
    let claim = pin_store
        .claim(&plan.invocation.id, &worker, LEASE_MS)
        .unwrap()
        .unwrap();
    assert_eq!(plan.admitted_frame(&claim).unwrap(), frame);
    for other in [
        author(&python, &format!("{source}\n")),
        author(&python, &source.replace("def work(", "def other(")),
    ] {
        assert!(BoundPlan::bind(&plan_bytes, &other).is_err());
        let other = BoundPlan::bind(&other, &other).unwrap();
        assert!(other.admitted_frame(&claim).is_err());
        assert!(
            pin_store
                .verify_local_preview_plan(&other.submission())
                .is_err()
        );
    }
    assert_eq!(
        pin_store.cancel(&plan.invocation.id).unwrap(),
        Cancellation::HeldForRecovery
    );
    assert!(!witness.exists());
    drop(pin_store);

    assert!(Plan::read(&frame[..]).is_err());
    let until = Instant::now() + Duration::from_secs(5);
    assert!(
        child::exchange(
            child::Launch::Direct(&python),
            "flow_sdk._local_worker",
            &frame,
            Vec::new(),
            || Instant::now() < until,
            None,
        )
        .is_err()
    );
    assert!(!witness.exists());

    let db = root.join("success.sqlite");
    let mut store = fresh(&db);
    let mut randomness = [0; 24];
    File::open("/dev/urandom")
        .unwrap()
        .read_exact(&mut randomness)
        .unwrap();
    let token = format!("synthetic-{}é", blob_digest(&randomness));
    assert_no_values(&plan_bytes, &token);
    let launch = ConfigLauncher::new(&python, BATCH.as_ref(), token.as_ref()).unwrap();

    // A closed transport record cannot trick the exact child into accepting
    // an inconsistent declaration, even if retained and natively claimed.
    let mut mismatched = wire.clone();
    mismatched["source"] = json!(source.replace(CONFIG_TOKEN, "OTHER_TOKEN"));
    let mismatched = serde_json::to_vec(&mismatched).unwrap();
    let mismatched = BoundPlan::bind(&mismatched, &mismatched).unwrap();
    let mut bad = fresh(&root.join("declaration.sqlite"));
    assert!(matches!(
        mismatched.run_fresh(&mut bad, &launch),
        Err(Error::Child)
    ));
    assert!(matches!(single_snapshot(&bad), TaskState::Held));
    assert!(bad.pending_outcomes(2).unwrap().is_empty());
    assert!(bad.ready(None, 1).unwrap().ready.is_empty());
    assert!(!witness.exists());
    drop(bad);

    // Empty/invalid provisioning is not filled from ambient variables or
    // defaults. Only a clean failed reply from the fixed child is definitive.
    for (name, batch, secret) in [("missing", BATCH, ""), ("invalid", "-0", token.as_str())] {
        let db = root.join(format!("{name}.sqlite"));
        let mut refused = fresh(&db);
        let launch = ConfigLauncher::new(&python, batch.as_ref(), secret.as_ref()).unwrap();
        plan.run_fresh(&mut refused, &launch).unwrap();
        assert!(matches!(
            single_snapshot(&refused),
            TaskState::Failed { .. }
        ));
        let [commit]: [String; 1] = refused.pending_outcomes(2).unwrap().try_into().unwrap();
        let receipt = refused.lookup(&commit).unwrap().unwrap();
        assert_eq!(receipt.completion.status, OutcomeStatus::Failed);
        assert_eq!(receipt.completion.outcome, failed_outcome());
        assert_eq!(receipt.completion.fence.epoch, 1);
        assert!(refused.ready(None, 1).unwrap().ready.is_empty());
        assert!(!witness.exists());
    }

    // Real task starts, then exits without a reply. Its attempt is held rather
    // than classified as a definitive failure or retried.
    let loss = author(
        &python,
        &source.replace("return batch_size > 0", "os._exit(0)"),
    );
    let lost = BoundPlan::bind(&loss, &loss).unwrap();
    let mut lost_store = fresh(&root.join("loss.sqlite"));
    assert!(matches!(
        lost.run_fresh(&mut lost_store, &launch),
        Err(Error::Child)
    ));
    assert!(witness.is_file());
    fs::remove_file(&witness).unwrap();
    assert!(matches!(single_snapshot(&lost_store), TaskState::Held));
    assert!(lost_store.pending_outcomes(2).unwrap().is_empty());
    assert!(lost_store.ready(None, 1).unwrap().ready.is_empty());
    assert!(lost.run_fresh(&mut lost_store, &launch).is_err());
    assert!(!witness.exists());
    drop(lost_store);

    plan.run_fresh(&mut store, &launch).unwrap();
    assert!(witness.is_file());
    let [commit]: [String; 1] = store.pending_outcomes(2).unwrap().try_into().unwrap();
    let receipt = store.lookup(&commit).unwrap().unwrap();
    let bundle = store
        .lookup_bundle(&receipt.completion.commit)
        .unwrap()
        .unwrap();
    assert_eq!(receipt.completion.status, OutcomeStatus::Succeeded);
    assert_eq!(receipt.completion.fence.epoch, 1);
    assert_eq!(receipt.completion.fence.invocation, plan.invocation.id);
    assert_eq!(receipt.completion.outcome, bundle.outcome_digest());
    assert_eq!(Scalar::from_bundle(&bundle).unwrap(), Scalar::Bool(false));
    assert_no_values(bundle.canonical_bytes(), &token);
    assert!(plan.run_fresh(&mut store, &launch).is_err());
    drop(store);

    // Passive store has neither the launcher nor its SDK nor the retained
    // plaintext plan. History only needs the original native pins and bundle.
    fs::remove_dir_all(root.join("venv")).unwrap();
    fs::remove_file(retained).unwrap();
    fs::remove_file(witness).unwrap();
    let reader = SqliteTaskStore::open_read_only(&db).unwrap();
    assert_eq!(
        reader.lookup(&receipt.completion.commit).unwrap(),
        Some(receipt)
    );
    assert!(
        matches!(single_snapshot(&reader), TaskState::Succeeded { bundle, .. }
        if Scalar::from_bundle(&bundle).unwrap() == Scalar::Bool(false))
    );
    assert!(!root.join("entered").exists());

    // No artifact/CAS path was used. Check all SQLite files still present,
    // including sidecars, without printing bytes on failure.
    for entry in fs::read_dir(root).unwrap() {
        let file = entry.unwrap().path();
        assert!(file.is_file());
        assert_no_values(&fs::read(file).unwrap(), &token);
    }
}
