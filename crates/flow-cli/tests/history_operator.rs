#![cfg(target_os = "linux")]

use flow_model::{
    identity::blob_digest,
    native_history::{BatchManifest, ObjectPin},
    native_task::{Completion, Invocation, InvocationId, LossPolicy, OutcomeStatus, TaskCommands},
};
use flow_store::{
    native_history::{ExportError, HistoryArchive, HistoryOutbox},
    native_task::{
        SqliteTaskStore,
        history_scope::{Locators, ScopeGuard, UnregisteredGuard},
    },
};
use serde_json::{Value, json};
use std::{
    fs,
    io::{self, Read, Write},
    os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    process::Command,
};

struct Scratch(PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

#[test]
fn native_history_operator_enrolls_and_exports_one_batch() {
    journey(Path::new(env!("CARGO_BIN_EXE_flow-local")));
}

#[test]
#[ignore = "requires the wheel-installed public flow console script"]
fn wheel_installed_history_operator_enrolls_and_exports_one_batch() {
    let flow = PathBuf::from(std::env::var_os("RF_M503_INSTALLED_FLOW").unwrap());
    assert!(flow.is_absolute() && flow.ends_with("bin/rflow") && flow.is_file());
    journey(&flow);
}

fn journey(flow: &Path) {
    let mut nonce = [0; 16];
    fs::File::open("/dev/urandom")
        .unwrap()
        .read_exact(&mut nonce)
        .unwrap();
    let root = Scratch(std::env::temp_dir().canonicalize().unwrap().join(format!(
        "flow-operator-history-{}",
        flow_model::identity::hex(&nonce)
    )));
    fs::DirBuilder::new().mode(0o700).create(&root.0).unwrap();
    let workspace = root.0.join("capture");
    let init = Command::new(flow)
        .args(["capture", "init"])
        .arg(&workspace)
        .output()
        .unwrap();
    assert!(init.status.success(), "{init:?}");
    let init: Value = serde_json::from_slice(&init.stdout).unwrap();
    let paths = Locators {
        native: workspace.join("native.sqlite"),
        archive: root.0.join("archive"),
        destination: root.0.join("destination"),
        control: root.0.join("control"),
    };
    for directory in [&paths.archive, &paths.destination, &paths.control] {
        fs::DirBuilder::new().mode(0o700).create(directory).unwrap();
    }
    let profile = root.0.join("profile.json");
    let mut pins = json!({
        "version": 1, "namespace": init["namespace"], "incarnation": init["incarnation"],
        "native_db": paths.native, "archive": paths.archive,
        "destination": paths.destination, "control": paths.control,
    });
    let write_profile = |pins: &Value| {
        let mut file = fs::OpenOptions::new()
            .write(true)
            .truncate(true)
            .create(true)
            .mode(0o600)
            .open(&profile)
            .unwrap();
        file.write_all(&serde_json::to_vec(pins).unwrap()).unwrap();
    };
    let run = |operation: &str, options: &[&str], error: Option<&str>| -> Value {
        let output = Command::new(flow)
            .args(["history", operation])
            .arg(&profile)
            .args(options)
            .current_dir(&root.0)
            .env_remove("PYTHONPATH")
            .output()
            .unwrap();
        if let Some(error) = error {
            assert!(
                !output.status.success() && output.stdout.is_empty(),
                "{output:?}"
            );
            assert!(
                String::from_utf8_lossy(&output.stderr).contains(error),
                "{output:?}"
            );
            Value::Null
        } else {
            assert!(
                output.status.success() && output.stderr.is_empty(),
                "{output:?}"
            );
            serde_json::from_slice(&output.stdout).unwrap()
        }
    };
    write_profile(&pins);
    fs::set_permissions(&profile, fs::Permissions::from_mode(0o644)).unwrap();
    run("enroll", &[], Some("INVALID_HISTORY_PROFILE"));
    fs::set_permissions(&profile, fs::Permissions::from_mode(0o600)).unwrap();
    assert!(fs::read_dir(&paths.destination).unwrap().next().is_none());
    let enrolled = run("enroll", &[], None);
    assert_eq!(enrolled["status"], "enrolled");
    let scope = enrolled["scope"].as_str().unwrap();
    run("enroll", &[], Some("HISTORY_ENROLL_UNCONFIRMED"));
    pins["scope"] = json!(scope);
    let mut native = SqliteTaskStore::open(&paths.native).unwrap();
    let deployment = native.deployment().clone();
    let export = |limit, error| run("export-next", &["--limit", limit], error);
    pins["incarnation"] = json!("stale");
    write_profile(&pins);
    export("1", Some("HISTORY_SCOPE_UNAVAILABLE"));
    pins["incarnation"] = json!(deployment.incarnation);
    write_profile(&pins);
    export("257", Some("INVALID_HISTORY_PROFILE"));
    let guard = ScopeGuard::acquire(paths.clone(), scope, &deployment).unwrap();
    export("1", Some("HISTORY_SCOPE_UNAVAILABLE"));
    drop(guard);
    assert_eq!(export("1", None), json!({"status":"no_work"}));
    assert!(UnregisteredGuard::acquire(&paths.destination).is_err());

    let worker = native.register_worker("history-worker").unwrap();
    for (run, task) in [
        ("run", "second"),
        ("other", "0-unrelated"),
        ("run", "first"),
    ] {
        let id = InvocationId {
            run: run.into(),
            revision: "revision".into(),
            task: task.into(),
        };
        native
            .submit(&Invocation {
                id: id.clone(),
                definition: blob_digest(b"definition"),
                inputs: blob_digest(b"inputs"),
                output_contract: blob_digest(b"contract"),
                loss_policy: LossPolicy::Hold,
            })
            .unwrap();
        let fence = native.claim(&id, &worker, 60_000).unwrap().unwrap().fence;
        native
            .complete(&Completion {
                fence,
                commit: task.into(),
                status: OutcomeStatus::Succeeded,
                outcome: blob_digest(task.as_bytes()),
            })
            .unwrap();
    }
    let archive = HistoryArchive::open(&paths.archive).unwrap();
    assert!(matches!(
        archive.export_next(&mut native, 1),
        Err(ExportError::Archive(error)) if error.kind() == io::ErrorKind::PermissionDenied
    ));
    let scoped = |limit| run("export-next", &["--limit", limit, "--run", "run"], None);
    let selected = scoped("8");
    assert_eq!(selected["run"], "run");
    assert_eq!(scoped("1"), json!({"status":"no_work", "run":"run"}));
    let remaining = export("8", None);
    assert!(remaining.get("run").is_none());
    for (receipt, members) in [
        (selected, ["first", "second"].as_slice()),
        (remaining, ["0-unrelated"].as_slice()),
    ] {
        assert_eq!(receipt["status"], "acknowledged");
        let pin: ObjectPin = serde_json::from_value(receipt["manifest"].clone()).unwrap();
        let manifest =
            BatchManifest::decode_pinned(&pin, &fs::read(paths.archive.join(&pin.path)).unwrap())
                .unwrap();
        assert_eq!(manifest.member_ids.as_slice(), members);
        let batch = native.history_batch(&manifest.batch_id).unwrap().unwrap();
        assert!(manifest.matches(&batch));
        assert_eq!(batch.manifest.as_ref(), Some(&pin));
        let parquet = fs::read(paths.archive.join(&manifest.parquet.path)).unwrap();
        assert!(parquet.starts_with(b"PAR1") && parquet.ends_with(b"PAR1"));
        assert_eq!(blob_digest(&parquet), manifest.parquet.sha256);
        assert_eq!(parquet.len() as u64, manifest.parquet.size);
    }
    assert_eq!(export("2", None), json!({"status":"no_work"}));
    assert!(!paths.destination.join("catalog-v1.json").exists());
}
