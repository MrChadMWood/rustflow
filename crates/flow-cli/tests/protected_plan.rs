#![cfg(target_os = "linux")]

use flow_model::{
    identity::blob_digest,
    native_task::{
        Completion, Deployment, Invocation, InvocationId, LossPolicy, OutcomeStatus, TaskCommands,
    },
    protected_admission::{StableKey, WriteScope, WriteSet},
};
use flow_runtime::native_worker::{GatedOncePlan, run_gated_once};
use flow_store::native_task::SqliteTaskStore;
use serde_json::{Value, json};
use std::{
    fs,
    io::{ErrorKind, Write},
    os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    process::Command,
};

const NAMESPACE: &str = "protected-plan-fixture";
const LEASE_MS: u32 = 60_000;
const INVALID_CONFIG: &str = "INVALID_PROTECTED_PLAN_CONFIG";

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        let preferred = Path::new("/tmp/opencode");
        let parent = if preferred.is_dir() {
            preferred.to_owned()
        } else {
            std::env::temp_dir()
        };
        for nonce in 0.. {
            let dir = parent.join(format!("rustflow-cli-plan-{}-{nonce}", std::process::id()));
            match fs::DirBuilder::new().mode(0o700).create(&dir) {
                Ok(()) => return Self(dir.canonicalize().unwrap()),
                Err(error) if error.kind() == ErrorKind::AlreadyExists => (),
                Err(error) => panic!("create protected plan fixture: {error}"),
            }
        }
        unreachable!()
    }

    fn config(&self, name: &str, content: &Value) -> PathBuf {
        let path = self.0.join(name);
        fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)
            .unwrap()
            .write_all(&serde_json::to_vec(content).unwrap())
            .unwrap();
        path
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn invocation(task: &str, loss_policy: LossPolicy) -> Invocation {
    Invocation {
        id: InvocationId {
            run: "publish-run".into(),
            revision: "publish-revision".into(),
            task: task.into(),
        },
        definition: blob_digest(task.as_bytes()),
        inputs: blob_digest(b"exact-inputs"),
        output_contract: blob_digest(b"exact-output-contract"),
        loss_policy,
    }
}

fn config(db: &Path, deployment: &Deployment, task: &Invocation) -> Value {
    json!({
        "version": 1,
        "native_db": db,
        "namespace": deployment.namespace,
        "incarnation": deployment.incarnation,
        "run": task.id.run,
        "revision": task.id.revision,
        "task": task.id.task,
        "definition": task.definition,
        "inputs": task.inputs,
        "output_contract": task.output_contract,
        "predecessors": ["prepare"],
        "writes": [
            {"kind":"asset","name":"orders","partition":"today"},
            {"kind":"asset","name":"export-summary"},
            {"kind":"resource","name":"export"},
        ],
    })
}

fn call(action: &str, config: &Path, error: Option<&str>) -> Value {
    let output = Command::new(env!("CARGO_BIN_EXE_rflow"))
        .args(["protected-plan", action])
        .arg(config)
        .arg("--json")
        .output()
        .unwrap();
    assert_eq!(
        output.status.success(),
        error.is_none(),
        "{action} {config:?}: stdout: {}; stderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
    assert!(output.stderr.is_empty(), "{:?}", output.stderr);
    let reply: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(reply["schema_version"], 1);
    assert_eq!(
        reply["operation_status"] == "OK",
        error.is_none(),
        "{reply}"
    );
    if let Some(code) = error {
        assert_eq!(reply["error"]["code"], code, "{action} {config:?}: {reply}");
    }
    reply
}

#[test]
fn submitted_plan_survives_reopen_and_runs_only_through_the_gated_once_worker() {
    let scratch = Scratch::new();
    let db = scratch.0.join("native.sqlite");
    let mut store = SqliteTaskStore::initialize(&db, NAMESPACE).unwrap();
    let predecessor = invocation("prepare", LossPolicy::RetrySafe);
    let task = invocation("publish", LossPolicy::Hold);
    store.submit(&predecessor).unwrap();
    let path = scratch.config("plan.json", &config(&db, store.deployment(), &task));
    drop(store);

    assert_eq!(call("check", &path, None)["data"], json!({"matched":false}));
    for _ in 0..2 {
        assert_eq!(
            call("submit", &path, None)["data"],
            json!({"submitted":true})
        );
    }
    assert_eq!(call("check", &path, None)["data"], json!({"matched":true}));

    let mut store = SqliteTaskStore::open(&db).unwrap();
    let key = |value| StableKey::new(value).unwrap();
    let writes = WriteSet::new(
        key(NAMESPACE),
        &[
            WriteScope::Asset {
                asset: key("orders"),
                partition: Some(key("today")),
            },
            WriteScope::Asset {
                asset: key("export-summary"),
                partition: None,
            },
            WriteScope::Resource(key("export")),
        ],
    )
    .unwrap();
    let plan = GatedOncePlan::recover(
        &store,
        &task,
        std::slice::from_ref(&predecessor.id.task),
        &writes,
    )
    .unwrap()
    .expect("CLI submission must recover with the exact native pins");
    let worker = store.register_worker("worker").unwrap();
    assert!(
        store
            .reserve_gated_once(&task.id, &worker, LEASE_MS)
            .unwrap()
            .is_none()
    );

    let prerequisite = store
        .claim(&predecessor.id, &worker, LEASE_MS)
        .unwrap()
        .unwrap();
    store
        .complete(&Completion {
            fence: prerequisite.fence,
            commit: "prepare-result".into(),
            status: OutcomeStatus::Succeeded,
            outcome: blob_digest(b"prepared"),
        })
        .unwrap();

    // If submit/check had already reserved or dispatched, the plan would not
    // be discoverable as ready for its first attempt now.
    assert_eq!(
        store.ready_gated_once(None, 16).unwrap().ready.as_slice(),
        std::slice::from_ref(&task.id)
    );
    assert!(store.inspect_hold(&task.id).unwrap().is_none());
    assert!(store.ready(None, 16).unwrap().ready.is_empty());
    assert!(store.claim(&task.id, &worker, LEASE_MS).unwrap().is_none());
    assert!(
        store
            .claim_once(&task.id, &worker, LEASE_MS)
            .unwrap()
            .is_none()
    );

    let result = run_gated_once(
        &mut store,
        &plan,
        &worker,
        LEASE_MS,
        |pinned| {
            assert_eq!(pinned, &task);
            true
        },
        |fence| {
            assert_eq!(fence.invocation, task.id);
            assert_eq!(fence.epoch, 1);
            // The fresh grant must already be durable before the body runs.
            let mut peer = SqliteTaskStore::open(&db).unwrap();
            assert!(!peer.authorize_gated_dispatch(fence).unwrap());
            false
        },
        |value| Ok::<_, ()>(serde_json::to_vec(value).unwrap()),
    )
    .unwrap()
    .expect("dedicated worker must execute a freshly authorized first attempt");
    assert!(!result.value);
    assert_eq!(result.receipt.completion.status, OutcomeStatus::Succeeded);
    assert_eq!(result.receipt.completion.outcome, blob_digest(b"false"));
    assert!(store.inspect_hold(&task.id).unwrap().is_none());
    drop(store);

    assert_eq!(call("check", &path, None)["data"], json!({"matched":true}));
    let mut store = SqliteTaskStore::open(&db).unwrap();
    assert_eq!(
        store.lookup(&result.receipt.completion.commit).unwrap(),
        Some(result.receipt)
    );
    assert!(
        store
            .reserve_gated_once(&task.id, &worker, LEASE_MS)
            .unwrap()
            .is_none()
    );
}

#[test]
fn tampered_configs_and_pins_do_not_change_a_submitted_plan() {
    let scratch = Scratch::new();
    let db = scratch.0.join("native.sqlite");
    let store = SqliteTaskStore::initialize(&db, NAMESPACE).unwrap();
    let other_db = scratch.0.join("other.sqlite");
    let other = SqliteTaskStore::initialize(&other_db, NAMESPACE).unwrap();
    assert_ne!(store.deployment(), other.deployment());
    let task = invocation("publish", LossPolicy::Hold);
    let mut original = config(&db, store.deployment(), &task);
    original["predecessors"] = json!([]);
    let path = scratch.config("plan.json", &original);
    drop((store, other));
    assert_eq!(
        call("submit", &path, None)["data"],
        json!({"submitted":true})
    );
    // With no predecessors, submit leaves an immediately ready plan, not a
    // reservation, dispatch, or hold.
    let store = SqliteTaskStore::open(&db).unwrap();
    assert_eq!(
        store.ready_gated_once(None, 16).unwrap().ready.as_slice(),
        std::slice::from_ref(&task.id)
    );
    assert!(store.inspect_hold(&task.id).unwrap().is_none());

    let mut different_partition = original["writes"].clone();
    different_partition[0]["partition"] = json!("tomorrow");
    let without_resource = json!(&original["writes"].as_array().unwrap()[..2]);

    for (index, (field, value)) in [
        ("definition", json!(blob_digest(b"changed-code"))),
        ("inputs", json!(blob_digest(b"changed-inputs"))),
        ("output_contract", json!(blob_digest(b"changed-outcome"))),
        ("predecessors", json!(["prepare"])),
        ("writes", different_partition),
        ("writes", without_resource),
    ]
    .into_iter()
    .enumerate()
    {
        let mut changed = original.clone();
        changed[field] = value;
        let changed = scratch.config(&format!("pin-{index}-{field}.json"), &changed);
        for action in ["check", "submit"] {
            call(action, &changed, Some("PLAN_CONFLICT"));
        }
    }

    for (index, (field, value)) in [
        ("version", json!(2)),
        ("native_db", json!("native.sqlite")),
        ("native_db", json!(other_db)),
        ("namespace", json!("unrelated-namespace")),
        ("inputs", json!("not-a-digest")),
        ("predecessors", json!(["publish"])),
        ("writes", json!([{"kind":"resource","name":"export"}])),
        ("unexpected", json!(true)),
    ]
    .into_iter()
    .enumerate()
    {
        let mut changed = original.clone();
        changed[field] = value;
        let changed = scratch.config(&format!("invalid-{index}-{field}.json"), &changed);
        for action in ["check", "submit"] {
            call(action, &changed, Some(INVALID_CONFIG));
        }
    }

    let public = scratch.config("public.json", &original);
    fs::set_permissions(&public, fs::Permissions::from_mode(0o644)).unwrap();
    let link = scratch.0.join("symlink.json");
    std::os::unix::fs::symlink(&path, &link).unwrap();
    for config in [&public, &link] {
        for action in ["check", "submit"] {
            call(action, config, Some(INVALID_CONFIG));
        }
    }
    assert_eq!(call("check", &path, None)["data"], json!({"matched":true}));
    assert_eq!(store.ready_gated_once(None, 16).unwrap().ready, [task.id]);
}
