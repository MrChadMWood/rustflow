use super::*;
use rustix::process::{Signal, getpid, kill_process};
use std::{
    collections::BTreeSet,
    os::unix::{
        fs::{MetadataExt, OpenOptionsExt},
        process::ExitStatusExt,
    },
    process::Command,
};

const CHILD_ROOT: &str = "RUSTFLOW_TEST_EXPORT_RESTART_ROOT";
const CHILD_SCOPE: &str = "RUSTFLOW_TEST_EXPORT_RESTART_SCOPE";
const CHILD_LINK: &str = "RUSTFLOW_TEST_EXPORT_RESTART_LINK";
const CHILD_TEST: &str = "native_task::history_scope::tests::managed_catalog::retention::export_restart::export_link_loss_child";

#[test]
#[ignore = "subprocess invoked by managed_export_reopens_after_link_loss"]
fn export_link_loss_child() {
    let root = PathBuf::from(std::env::var_os(CHILD_ROOT).unwrap());
    let paths = Locators {
        native: root.join("native.sqlite"),
        archive: root.join("archive"),
        destination: root.join("catalog"),
        control: root.join("control"),
    };
    let store = SqliteTaskStore::open_read_only(&paths.native).unwrap();
    let guard = ScopeGuard::acquire(
        paths,
        &std::env::var(CHILD_SCOPE).unwrap(),
        store.deployment(),
    )
    .unwrap();
    let stop_after: usize = std::env::var(CHILD_LINK).unwrap().parse().unwrap();
    let mut linked = 0;
    let _ = guard.export(2, |at| {
        if at == ExportBoundary::LinkInstalled {
            linked += 1;
            if linked == stop_after {
                // No transaction, stage, or lock destructors run.
                kill_process(getpid(), Signal::KILL).unwrap();
                unreachable!("SIGKILL returned");
            }
        }
        Ok(())
    });
    panic!("export did not reach the requested link");
}

fn entries(dir: &Path) -> BTreeSet<PathBuf> {
    fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect()
}

#[test]
fn managed_export_reopens_after_link_loss() {
    exercise_restart(None);
}

#[test]
#[ignore = "requires RF_M503_INSTALLED_FLOW with the public history commands"]
fn wheel_installed_history_resumes_after_link_loss() {
    let flow = PathBuf::from(std::env::var_os("RF_M503_INSTALLED_FLOW").unwrap());
    assert!(flow.is_absolute() && flow.ends_with("bin/flow") && flow.is_file());
    exercise_restart(Some(&flow));
}

fn exercise_restart(installed: Option<&Path>) {
    for stop_after in [1, 2] {
        let s = Switched::new(|_, _| {});
        let f = &s.fixture;
        let reader = s.read().unwrap();
        let before = entries(&f.paths.archive);
        f.accept("z-reserved");
        f.accept("y-reserved");
        let child = Command::new(std::env::current_exe().unwrap())
            .args(["--ignored", "--exact", CHILD_TEST])
            .env(CHILD_ROOT, f.root.path())
            .env(CHILD_SCOPE, &s.scope)
            .env(CHILD_LINK, stop_after.to_string())
            .output()
            .unwrap();
        assert_eq!(
            child.status.signal(),
            Some(Signal::KILL.as_raw()),
            "{child:?}"
        );

        let after_loss = entries(&f.paths.archive);
        let new: Vec<_> = after_loss.difference(&before).collect();
        assert_eq!(new.len(), stop_after + 1); // final links and the interrupted stage
        let parquet = new
            .iter()
            .copied()
            .find(|path| path.extension().is_some_and(|e| e == "parquet"))
            .unwrap();
        let stage = new
            .iter()
            .copied()
            .find(|path| {
                path.file_name()
                    .unwrap()
                    .to_str()
                    .unwrap()
                    .starts_with(".stage-")
            })
            .unwrap();
        let parquet_bytes = fs::read(parquet).unwrap();
        let parquet_inode = fs::metadata(parquet).unwrap().ino();
        let stage_inode = fs::metadata(stage).unwrap().ino();

        let (reserved, published) = match s.read().unwrap().pending_export {
            PendingExport::Indeterminate {
                batch: Some(batch),
                cause: CommandError::Io(error),
            } if stop_after == 1 && error.kind() == io::ErrorKind::NotFound => {
                assert_eq!(stage_inode, parquet_inode);
                (batch, None)
            }
            PendingExport::Pinned { batch, archive } if stop_after == 2 => {
                assert_eq!(
                    stage_inode,
                    fs::metadata(f.paths.archive.join(&archive.manifest.path))
                        .unwrap()
                        .ino()
                );
                assert_eq!(&f.paths.archive.join(&archive.parquet.path), parquet);
                (batch, Some(archive))
            }
            other => panic!("unexpected evidence after link {stop_after}: {other:?}"),
        };
        assert_eq!(reserved.source, f.deployment);
        assert_eq!(reserved.member_ids(), ["y-reserved", "z-reserved"]);
        assert!(reserved.manifest.is_none());

        // The later acceptance sorts before both original members. A smaller
        // export limit must still resume the whole original reservation.
        let native = f.accept("a-late");
        let ack = if let Some(flow) = installed {
            let profile = f.root.path().join("history.json");
            let mut file = fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&profile)
                .unwrap();
            serde_json::to_writer(
                &mut file,
                &serde_json::json!({
                    "version": 1, "scope": s.scope, "namespace": f.deployment.namespace,
                    "incarnation": f.deployment.incarnation, "native_db": f.paths.native,
                    "archive": f.paths.archive, "destination": f.paths.destination,
                    "control": f.paths.control,
                }),
            )
            .unwrap();
            drop(file);
            let export = || {
                Command::new(flow)
                    .args(["history", "export-next"])
                    .arg(&profile)
                    .args(["--limit", "1"])
                    .env_remove("PYTHONPATH")
                    .output()
                    .unwrap()
            };
            if published.is_some() {
                // A durable manifest without its referenced Parquet cannot
                // be acknowledged or reported as no work.
                let saved = f.root.path().join("temporarily-unavailable.parquet");
                fs::rename(parquet, &saved).unwrap();
                let unconfirmed = export();
                fs::rename(saved, parquet).unwrap();
                assert!(!unconfirmed.status.success() && unconfirmed.stdout.is_empty());
                assert!(
                    String::from_utf8_lossy(&unconfirmed.stderr)
                        .contains("HISTORY_EXPORT_UNCONFIRMED"),
                    "{unconfirmed:?}"
                );
                assert_eq!(
                    native.history_batch(&reserved.batch_id).unwrap(),
                    Some(reserved.clone())
                );
            }
            let output = export();
            assert!(
                output.status.success() && output.stderr.is_empty(),
                "{output:?}"
            );
            let receipt: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
            assert_eq!(receipt["status"], "acknowledged");
            serde_json::from_value(receipt["manifest"].clone()).unwrap()
        } else {
            f.acquire(&s.scope)
                .unwrap()
                .export_next(1)
                .unwrap()
                .unwrap()
        };
        assert_eq!(
            ack.path,
            OutcomeBatch::manifest_path(&reserved.batch_id).unwrap()
        );
        let manifest =
            BatchManifest::decode_pinned(&ack, &assert_pin(&f.paths.archive, &ack)).unwrap();
        assert!(manifest.matches(&reserved));
        assert_eq!(&f.paths.archive.join(&manifest.parquet.path), parquet);
        if let Some(published) = published {
            assert_eq!(published.manifest, ack);
            assert_eq!(published.parquet, manifest.parquet);
            assert_eq!(
                fs::metadata(f.paths.archive.join(&ack.path)).unwrap().ino(),
                stage_inode
            );
        }
        assert_eq!(fs::metadata(parquet).unwrap().ino(), parquet_inode);
        assert_eq!(fs::read(parquet).unwrap(), parquet_bytes);
        assert_eq!(fs::metadata(stage).unwrap().ino(), stage_inode);
        let acknowledged = native.history_batch(&reserved.batch_id).unwrap().unwrap();
        assert_eq!(
            acknowledged,
            OutcomeBatch {
                manifest: Some(ack),
                ..reserved
            }
        );

        let mut restarted = f.acquire(&s.scope).unwrap();
        let late = restarted.export_next(1).unwrap().unwrap();
        let late =
            BatchManifest::decode_pinned(&late, &assert_pin(&f.paths.archive, &late)).unwrap();
        assert_eq!(late.member_ids, ["a-late"]);
        assert!(restarted.export_next(2).unwrap().is_none());
        drop(restarted);

        let report = s.read().unwrap();
        assert!(matches!(report.pending_export, PendingExport::Absent));
        for (original, current) in [
            (&reader.previous, &report.previous),
            (&reader.head, &report.head),
        ] {
            assert_eq!(current.root, original.root);
            assert_eq!(current.pages, original.pages);
            assert_eq!(current.archives[0].archive, original.archives[0].archive);
            assert_eq!(
                current.archives[0].catalog_copy,
                original.archives[0].catalog_copy
            );
            assert_eq!(current.archives[0].batch, original.archives[0].batch);
        }
    }
}
