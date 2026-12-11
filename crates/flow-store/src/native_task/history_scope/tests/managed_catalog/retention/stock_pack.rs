use super::*;
use rustix::process::{Signal, getpid, kill_process};
use std::{
    collections::BTreeMap,
    os::unix::{
        fs::{MetadataExt, OpenOptionsExt},
        process::ExitStatusExt,
    },
    process::Command,
};

const CHILD_ENV: &str = "RUSTFLOW_TEST_STOCK_PACK_CHILD";
const CHILD_TEST: &str =
    "native_task::history_scope::tests::managed_catalog::retention::stock_pack::stock_pack_child";

#[test]
#[ignore = "stock pack interruption child"]
fn stock_pack_child() {
    let (root, scope, acks, after_link): (PathBuf, String, Vec<ObjectPin>, bool) =
        serde_json::from_str(&std::env::var(CHILD_ENV).unwrap()).unwrap();
    let paths = Locators {
        native: root.join("native.sqlite"),
        archive: root.join("archive"),
        destination: root.join("catalog"),
        control: root.join("control"),
    };
    let source = SqliteTaskStore::open_read_only(&paths.native).unwrap();
    let guard = ScopeGuard::acquire(paths, &scope, source.deployment()).unwrap();
    let mut links = 0;
    let stop = if after_link {
        ExportBoundary::LinkInstalled
    } else {
        ExportBoundary::BeforeLink
    };
    guard
        .pack_history_with(&acks, |boundary| {
            if boundary == ExportBoundary::BeforeLink {
                links += 1;
            }
            if links == 2 && boundary == stop {
                kill_process(getpid(), Signal::KILL).unwrap();
                unreachable!("SIGKILL returned");
            }
            Ok(())
        })
        .unwrap();
    panic!("stock pack did not reach the requested boundary");
}

#[test]
fn stock_pack_retries_on_both_sides_of_the_layout_link() {
    exercise_stock_pack_restart(None);
}

#[test]
#[ignore = "requires RF_M503_INSTALLED_FLOW with the public history commands"]
fn wheel_installed_stock_pack_resumes_after_link_loss() {
    let flow = PathBuf::from(std::env::var_os("RF_M503_INSTALLED_FLOW").unwrap());
    assert!(flow.is_absolute() && flow.ends_with("bin/flow") && flow.is_file());
    exercise_stock_pack_restart(Some(&flow));
}

fn exercise_stock_pack_restart(installed: Option<&Path>) {
    for (count, after_link) in [(2, false), (2, true), (4, false), (4, true)] {
        let f = Fixture::new();
        let scope = f.enroll().unwrap();
        let export_run = |run| {
            let result = f
                .acquire(&scope)
                .unwrap()
                .export_next_for_run(2, run)
                .unwrap();
            let RunHistoryExport::Acknowledged(pin) = result else {
                panic!("expected ACK: {result:?}");
            };
            pin
        };
        f.accept("known-first");
        f.accept("known-second");
        let first = export_run("run");
        f.accept_in_run("other", "other-run");
        let second = export_run("other");
        let mut acks = vec![second, first.clone()];
        for (run, task) in [("third", "third-run"), ("fourth", "fourth-run")]
            .into_iter()
            .take(count - 2)
        {
            f.accept_in_run(run, task);
            acks.push(export_run(run));
        }
        let first_batch =
            BatchManifest::decode_pinned(&first, &assert_pin(&f.paths.archive, &first))
                .unwrap()
                .batch_id;
        let head = publish(&f, &scope, &request("original", &first_batch, None));
        let pending = stop_before_ack(&f, &scope);
        let archive = HistoryArchive::open(&f.paths.archive).unwrap();
        let pending_ref = archive.read_batch_references(&pending).unwrap().unwrap();
        drop(archive);

        let files = || {
            fs::read_dir(&f.paths.archive)
                .unwrap()
                .filter_map(|entry| {
                    let entry = entry.unwrap();
                    // The killed installer can leave its own private stage.
                    if entry.file_name().to_string_lossy().starts_with(".stage-") {
                        return None;
                    }
                    Some((entry.path(), entry.metadata().unwrap().ino()))
                })
                .collect::<BTreeMap<_, _>>()
        };
        let before = files();
        let mut guard = f.acquire(&scope).unwrap();
        let mut unacknowledged = acks.clone();
        unacknowledged[0] = pending_ref.manifest.clone();
        assert!(guard.pack_history(&unacknowledged).is_err());
        assert_eq!(files(), before);
        drop(guard);
        let child = Command::new(std::env::current_exe().unwrap())
            .args(["--ignored", "--exact", CHILD_TEST])
            .env(
                CHILD_ENV,
                json!([f.root.path(), scope, acks, after_link]).to_string(),
            )
            .output()
            .unwrap();
        assert_eq!(
            child.status.signal(),
            Some(Signal::KILL.as_raw()),
            "{child:?}"
        );
        let interrupted = files();
        assert_eq!(
            interrupted.len() - before.len(),
            if after_link { 2 } else { 1 }
        );

        let packed = if let Some(flow) = installed {
            let profile = f.root.path().join("history.json");
            let pins = f.root.path().join("ack-pins.json");
            write_private_json(
                &profile,
                json!({
                    "version": 1, "namespace": f.deployment.namespace,
                    "incarnation": f.deployment.incarnation, "scope": scope,
                    "native_db": f.paths.native, "archive": f.paths.archive,
                    "destination": f.paths.destination, "control": f.paths.control,
                }),
            );
            write_private_json(&pins, json!({"manifests": acks}));
            let output = Command::new(flow)
                .args(["history", if count == 2 { "pack-two" } else { "pack" }])
                .arg(&profile)
                .arg(&pins)
                .env_remove("PYTHONPATH")
                .output()
                .unwrap();
            assert!(
                output.status.success() && output.stderr.is_empty(),
                "{output:?}"
            );
            let receipt: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
            assert_eq!(receipt["status"], "packed");
            PackedHistoryReferences {
                layout: serde_json::from_value(receipt["layout"].clone()).unwrap(),
                parquet: serde_json::from_value(receipt["parquet"].clone()).unwrap(),
            }
        } else {
            f.acquire(&scope).unwrap().pack_history(&acks).unwrap()
        };
        let [layout, parquet] = [&packed.layout, &packed.parquet];
        for (path, ino) in &interrupted {
            assert_eq!(fs::metadata(path).unwrap().ino(), *ino, "{path:?}");
        }
        assert_eq!(files().len() - before.len(), 2);
        assert_eq!(observed_head(&f, "original"), head);
        let native = SqliteTaskStore::open_read_only(&f.paths.native).unwrap();
        assert_eq!(
            native.history_batch(&pending.batch_id).unwrap(),
            Some(pending)
        );
        assert_pin(&f.paths.archive, &pending_ref.manifest);
        assert_pin(&f.paths.archive, &pending_ref.parquet);

        let offline = Scratch::new("stock-pack-offline");
        let detached = Scratch::in_dir(offline.path(), "stock-detached");
        for pin in [layout, parquet] {
            fs::write(
                detached.path().join(&pin.path),
                assert_pin(&f.paths.archive, pin),
            )
            .unwrap();
        }
        let reader = HistoryArchive::open(detached.path()).unwrap();
        let groups = reader.read_pinned_pack(layout, &acks).unwrap();
        assert_eq!(groups.len(), count);
        for group in &groups {
            let batch = native
                .history_batch(&group.manifest.batch_id)
                .unwrap()
                .unwrap();
            assert_eq!(group.events, batch.events);
            assert!(group.manifest.matches(&batch));
        }
        assert_eq!(
            groups.iter().map(|group| group.events.len()).sum::<usize>(),
            count + 1
        );
        if let Some(flow) = installed {
            let expected: Vec<_> = groups
                .into_iter()
                .map(|group| {
                    json!({
                        "batch_id": group.manifest.batch_id,
                        "namespace": group.manifest.namespace,
                        "reserved_incarnation": group.manifest.reserved_incarnation,
                        "batch_member_count": group.manifest.member_ids.len(),
                        "events": group.events.into_iter()
                            .filter(|event| event.invocation.run == "run")
                            .collect::<Vec<_>>(),
                    })
                })
                .collect();
            assert_eq!(
                expected
                    .iter()
                    .filter(|group| group["events"] == json!([]))
                    .count(),
                count - 1,
            );
            let profile_root = f.root.path().to_path_buf();
            drop(native);
            drop(f);
            assert!(!profile_root.exists());
            let layout_pin = offline.path().join("layout-pin.json");
            let ack_pins = offline.path().join("ack-pins.json");
            write_private_json(&layout_pin, json!(layout));
            write_private_json(&ack_pins, json!({"manifests": acks}));
            let output = Command::new(flow)
                .args(["history", "inspect-pack"])
                .arg(detached.path())
                .arg(layout_pin)
                .arg(ack_pins)
                .args(["--run", "run"])
                .env_remove("PYTHONPATH")
                .output()
                .unwrap();
            assert!(
                output.status.success() && output.stderr.is_empty(),
                "{output:?}"
            );
            let actual: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
            assert_eq!(
                actual,
                json!({
                    "format": "rustflow.history-pack-inspection/1",
                    "status": "verified", "layout": layout, "run": "run", "groups": expected,
                })
            );
        }
    }
}

fn write_private_json(path: &Path, value: serde_json::Value) {
    let file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .unwrap();
    serde_json::to_writer(file, &value).unwrap();
}
