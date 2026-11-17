//! All physical operations use new private fixtures created by this module.
//! No historical workspace or repository payload is opened or removed.
use super::*;
use std::{
    io::{BufRead, Write},
    path::PathBuf,
    process::{Command, Stdio},
};

fn profile() -> OperationalProfile {
    flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/storage-linux.json"),
        true,
    )
    .unwrap()
}

fn fresh(p: &OperationalProfile, successor: bool) -> PathBuf {
    fresh_contracts(p, successor, false)
}

fn fresh_contracts(p: &OperationalProfile, successor: bool, effects: bool) -> PathBuf {
    let path = PathBuf::from("/tmp/opencode").join(format!(
        "retention-fixture-{}",
        event_id("command").unwrap()
    ));
    let mut init = Initializer::prepare(&path, &event_id("command").unwrap(), p).unwrap();
    if successor {
        // Fresh initialization only: never amend an existing workspace header.
        init.request["record_contracts"]["required_contracts"]
            [crate::storage_format::RETENTION_DELETION] = object!(1);
        if effects {
            init.request["record_contracts"]["required_contracts"]
                [crate::storage_format::EXTERNAL_EFFECTS] = object!(1);
        }
        let contracts = crate::storage_format::digest(&init.request["record_contracts"]).unwrap();
        init.request["record_contracts_digest"] = contracts.clone().into();
        let semantic = object!({"operation":"init","profile_id":p.profile_id,"selected_store":"SQLITE_WAL","schema_digest":sqlite::physical_schema_digest().unwrap(),"record_contracts_digest":contracts});
        init.request["request_digest"] =
            identity::blob_digest(&canonical(&semantic, p).unwrap()).into();
        let mut file = init
            .root
            .open_file("init-request.json", true, false)
            .unwrap()
            .unwrap();
        file.set_len(0).unwrap();
        file.write_all(&canonical(&init.request, p).unwrap())
            .unwrap();
        file.sync_all().unwrap();
    }
    init.finish().unwrap();
    path
}

fn install(path: &Path, p: &OperationalProfile, bytes: &[u8]) -> String {
    let mut store = Store::open(path, p).unwrap();
    let spawn = object!({"argv":["/bin/true"],"file_size_limit_bytes":bytes.len().to_string()});
    let launch = store
        .begin_launch(&event_id("command").unwrap(), &spawn)
        .unwrap();
    let stage = store.begin_artifact_stage(&launch).unwrap();
    // The existing native stage API intentionally gives the producer a path.
    let mut file = store
        .root
        .open_file("artifact.stage.pending", true, false)
        .unwrap()
        .unwrap();
    file.write_all(bytes).unwrap();
    drop(file);
    let stage = store.register_artifact_stage(stage, &launch).unwrap();
    let process = object!({"pid":"345","start_ticks":"678","boot_id":"fixture-boot","containment":"fixture-namespace","channel_id":"retention-unit-producer"});
    store.register_launch(&launch, &process).unwrap();
    drop(store.permit_launch(&launch).unwrap());
    store
        .record_launch_exit(&launch, &process, Some(0), None)
        .unwrap();
    let digest = identity::blob_digest(bytes);
    let installed = store.install_blob(stage, &launch, &digest).unwrap();
    assert_eq!(installed.report()["blob_digest"], digest);
    digest
}

fn preview(path: &Path, p: &OperationalProfile, digest: &str) -> DeletionPreview {
    Snapshot::open(path, p)
        .unwrap()
        .deletion_preview(digest)
        .unwrap()
}

#[test]
fn retention_deletion_confirmation_pin_live_guard_tombstone_and_reinstall() {
    let p = profile();
    let path = fresh(&p, true);
    let digest = install(&path, &p, b"owned payload");
    let first = preview(&path, &p, &digest);
    assert!(first.protected_by.is_empty());
    assert!(matches!(
        BlobDeletion::confirm(&path, &p, &first, "wrong"),
        Err(Error("RETENTION_CONFIRMATION_REQUIRED"))
    ));
    let snapshot = Snapshot::open(&path, &p).unwrap();
    assert!(matches!(
        BlobDeletion::confirm(&path, &p, &first, &first.confirmation),
        Err(Error("GC_BUSY"))
    ));
    assert_eq!(
        snapshot.inspect_unreferenced_blob(&digest).unwrap()["integrity"],
        "VERIFIED_NOW"
    );
    drop(snapshot);
    let root = RetentionRoot::Blob(digest.clone());
    let key = Snapshot::open(&path, &p)
        .unwrap()
        .retention_pin_preview(&root)
        .unwrap()["confirmation"]
        .as_str()
        .unwrap()
        .to_owned();
    Store::open(&path, &p)
        .unwrap()
        .set_retention_pin(&root, true, &key)
        .unwrap();
    assert!(matches!(
        BlobDeletion::confirm(&path, &p, &first, &first.confirmation),
        Err(Error("CONTENT_PROTECTED"))
    ));
    assert_eq!(
        preview(&path, &p, &digest).protected_by,
        vec!["OPERATOR_PIN"]
    );
    Store::open(&path, &p)
        .unwrap()
        .set_retention_pin(&root, false, &key)
        .unwrap();
    assert!(matches!(
        BlobDeletion::confirm(&path, &p, &first, &first.confirmation),
        Err(Error("STALE_RETENTION_PREVIEW"))
    ));
    let plan = preview(&path, &p, &digest);
    let deletion = BlobDeletion::confirm(&path, &p, &plan, &plan.confirmation).unwrap();
    drop(deletion);
    assert!(matches!(
        Store::open(&path, &p),
        Err(Error("DELETION_PENDING"))
    ));
    let snapshot = Snapshot::open(&path, &p).unwrap();
    assert_eq!(
        snapshot.blob_availability(&digest).unwrap()["current_availability"],
        "DELETING"
    );
    assert_eq!(
        snapshot.inspect_unreferenced_blob(&digest),
        Err(Error("ARTIFACT_UNAVAILABLE"))
    );
    drop(snapshot);
    let deletion = BlobDeletion::resume(&path, &p, &digest, &plan.confirmation).unwrap();
    assert_eq!(deletion.synchronize(), Err(Error("DELETION_BYTES_REMAIN")));
    deletion.unlink().unwrap();
    deletion.synchronize().unwrap();
    assert_eq!(deletion.finish().unwrap()["availability"], "ERASED");
    assert!(!path.join(artifacts::object_name(&digest).unwrap()).exists());
    BlobDeletion::resume(&path, &p, &digest, &plan.confirmation)
        .unwrap()
        .finish()
        .unwrap();
    assert_eq!(install(&path, &p, b"owned payload"), digest);
    let snapshot = Snapshot::open(&path, &p).unwrap();
    assert_eq!(
        snapshot.blob_availability(&digest).unwrap()["current_availability"],
        "AVAILABLE_VERIFIED"
    );
    assert!(snapshot.inspect_unreferenced_blob(&digest).is_ok());
    let tombstones:i64 = snapshot.connection.query_row("SELECT count(*) FROM facts WHERE entity_id=?1 AND kind='RETENTION_BLOB_STATE' AND CAST(canonical_body AS TEXT) LIKE '%ERASED%'",[&digest],|r|r.get(0)).unwrap();
    assert_eq!(tombstones, 1);
}

#[test]
fn retention_deletion_missing_index_and_replacement_refuse_without_unlink() {
    let p = profile();
    let path = fresh(&p, true);
    let digest = install(&path, &p, b"selected");
    let plan = preview(&path, &p, &digest);
    let root = Root::open(&path, false).unwrap();
    let name = artifacts::object_name(&digest).unwrap();
    std::fs::rename(path.join(&name), path.join("saved-owned-blob")).unwrap();
    root.install(&name, b"foreign replacement").unwrap();
    assert!(matches!(
        BlobDeletion::confirm(&path, &p, &plan, &plan.confirmation),
        Err(Error("ARTIFACT_INSTALL_REPLACED"))
    ));
    assert_eq!(
        root.read(&name, 100).unwrap().unwrap(),
        b"foreign replacement"
    );
    // Mutate only this fresh private fixture, never original evidence.
    let store = Store::open(&path, &p).unwrap();
    store.connection.execute("DELETE FROM read_projection_versions WHERE projection_name='retention-v1' AND entity_key=?1",[&digest]).unwrap();
    drop(store);
    assert_eq!(
        Snapshot::open(&path, &p)
            .unwrap()
            .blob_availability(&digest),
        Err(Error("CORRUPT_STORE"))
    );
    assert_eq!(
        root.read(&name, 100).unwrap().unwrap(),
        b"foreign replacement"
    );
}

#[test]
fn retention_deletion_legacy_remains_readable_but_not_deletable() {
    let p = profile();
    let path = fresh(&p, false);
    let digest = install(&path, &p, b"legacy");
    let snapshot = Snapshot::open(&path, &p).unwrap();
    assert!(snapshot.inspect_unreferenced_blob(&digest).is_ok());
    assert_eq!(
        snapshot.deletion_preview(&digest),
        Err(Error("UNSUPPORTED_STORE_CONTRACT"))
    );
    assert!(
        crate::storage_format::manifest().unwrap()["required_contracts"]
            .get(crate::storage_format::RETENTION_DELETION)
            .is_none()
    );
}

#[test]
fn retention_deletion_io_faults_and_tombstone_transaction_rollback() {
    let p = profile();
    let path = fresh(&p, true);
    let digest = install(&path, &p, b"injected-io-owned");
    let plan = preview(&path, &p, &digest);
    let work = BlobDeletion::confirm(&path, &p, &plan, &plan.confirmation).unwrap();
    IO_FAULT.with(|f| f.set("unlink"));
    assert_eq!(work.unlink(), Err(Error("ARTIFACT_UNLINK_FAILED")));
    assert!(path.join(artifacts::object_name(&digest).unwrap()).exists());
    work.unlink().unwrap();
    IO_FAULT.with(|f| f.set("sync"));
    assert_eq!(work.synchronize(), Err(Error("STORAGE_IO")));
    drop(work);
    let snapshot = Snapshot::open(&path, &p).unwrap();
    assert_eq!(
        snapshot.blob_availability(&digest).unwrap()["current_availability"],
        "DELETING"
    );
    drop(snapshot);
    let work = BlobDeletion::resume(&path, &p, &digest, &plan.confirmation).unwrap();
    work.synchronize().unwrap();
    // Reach the actual transaction after its fact insert; all three writes
    // must roll back, leaving the previous immutable intent/projection intact.
    work.connection.execute_batch("CREATE TEMP TRIGGER retention_fault AFTER INSERT ON main.read_projection_versions WHEN NEW.projection_name='retention-v1' BEGIN SELECT RAISE(ABORT,'after retention projection'); END;").unwrap();
    let cut = publication::cut(&work.connection).unwrap();
    assert_eq!(work.finish(), Err(Error("STORAGE_IO")));
    let snapshot = Snapshot::open(&path, &p).unwrap();
    assert_eq!(publication::cut(&snapshot.connection).unwrap(), cut);
    assert_eq!(
        snapshot.blob_availability(&digest).unwrap()["current_availability"],
        "DELETING"
    );
    drop(snapshot);
    BlobDeletion::resume(&path, &p, &digest, &plan.confirmation)
        .unwrap()
        .finish()
        .unwrap();
}

#[test]
fn retention_deletion_initializer_for_native_journey() {
    let Some(profile_path) = std::env::var_os("RF_RETENTION_INIT_PROFILE") else {
        return;
    };
    let p = flow_model::profile::parse(&std::fs::read(profile_path).unwrap(), true).unwrap();
    let path = fresh_contracts(
        &p,
        true,
        std::env::var("RF_RETENTION_INIT_EFFECTS").as_deref() == Ok("1"),
    );
    println!("RETENTION_FRESH_ROOT {}", path.display());
}

#[test]
fn retention_deletion_phases_do_not_renew_the_invocation_meter() {
    let p = profile();
    let path = fresh(&p, true);
    let digest = install(&path, &p, b"one-finite-invocation");
    let plan = preview(&path, &p, &digest);
    let work = BlobDeletion::confirm(&path, &p, &plan, &plan.confirmation).unwrap();
    let remaining = read_operation::remaining_work(&work.connection);
    assert!(remaining > 0 && remaining < p.limit("parser_work").unwrap());
    read_operation::step(&work.connection, remaining).unwrap();
    assert_eq!(work.unlink(), Err(Error("RESOURCE_LIMIT")));
    assert!(path.join(artifacts::object_name(&digest).unwrap()).exists());
    drop(work);
    let snapshot = Snapshot::open(&path, &p).unwrap();
    assert_eq!(
        snapshot.blob_availability(&digest).unwrap()["current_availability"],
        "DELETING"
    );
    drop(snapshot);
    let work = BlobDeletion::resume(&path, &p, &digest, &plan.confirmation).unwrap();
    work.unlink().unwrap();
    work.finish().unwrap();
}

#[test]
fn retention_deletion_orphan_effect_and_proposal_roots_refuse() {
    let p = profile();
    for key in [
        "effect:command:r128:11111111111111111111111111111111:EXTERNAL_EFFECT_OBSERVED_V1",
        "task-proposal:command:r128:11111111111111111111111111111111",
    ] {
        let path = fresh(&p, true);
        let digest = install(&path, &p, b"orphan-root-control");
        let plan = preview(&path, &p, &digest);
        let store = Store::open(&path, &p).unwrap();
        store
            .connection
            .execute(
                "INSERT INTO read_projection_versions VALUES('metadata','1',?1,?2,NULL,0,?3,?4)",
                params![
                    key,
                    publication::cut(&store.connection).unwrap(),
                    b"{}".as_slice(),
                    identity::blob_digest(b"{}")
                ],
            )
            .unwrap();
        drop(store);
        assert!(
            Snapshot::open(&path, &p)
                .unwrap()
                .deletion_preview(&digest)
                .is_err()
        );
        assert!(BlobDeletion::confirm(&path, &p, &plan, &plan.confirmation).is_err());
        assert!(path.join(artifacts::object_name(&digest).unwrap()).exists());
    }
}

#[test]
fn retention_deletion_replacement_after_intent_is_never_unlinked() {
    let p = profile();
    let path = fresh(&p, true);
    let digest = install(&path, &p, b"before-replacement");
    let plan = preview(&path, &p, &digest);
    let work = BlobDeletion::confirm(&path, &p, &plan, &plan.confirmation).unwrap();
    let name = artifacts::object_name(&digest).unwrap();
    std::fs::rename(path.join(&name), path.join("owned-original-preserved")).unwrap();
    work.root
        .install(&name, b"replacement-after-deleting")
        .unwrap();
    assert_eq!(work.unlink(), Err(Error("ARTIFACT_INSTALL_REPLACED")));
    assert_eq!(work.synchronize(), Err(Error("ARTIFACT_INSTALL_REPLACED")));
    drop(work);
    assert_eq!(
        std::fs::read(path.join(&name)).unwrap(),
        b"replacement-after-deleting"
    );
    assert_eq!(
        Snapshot::open(&path, &p)
            .unwrap()
            .blob_availability(&digest)
            .unwrap()["current_availability"],
        "DELETING"
    );
}

#[test]
fn retention_deletion_foreign_workspace_preview_never_authorizes_equal_bytes() {
    let p = profile();
    let first = fresh(&p, true);
    let second = fresh(&p, true);
    let digest = install(&first, &p, b"equal-independent-bytes");
    assert_eq!(install(&second, &p, b"equal-independent-bytes"), digest);
    let plan = preview(&first, &p, &digest);
    assert!(matches!(
        BlobDeletion::confirm(&second, &p, &plan, &plan.confirmation),
        Err(Error("RETENTION_WORKSPACE_MISMATCH"))
    ));
    for path in [&first, &second] {
        assert_eq!(
            std::fs::read(path.join(artifacts::object_name(&digest).unwrap())).unwrap(),
            b"equal-independent-bytes"
        );
        assert_eq!(
            Snapshot::open(path, &p)
                .unwrap()
                .blob_availability(&digest)
                .unwrap()["current_availability"],
            "AVAILABLE_VERIFIED"
        );
    }
}

#[test]
fn retention_deletion_crash_child() {
    let Some(path) = std::env::var_os("RF_RETENTION_CHILD_ROOT") else {
        return;
    };
    let path = PathBuf::from(path);
    let phase = std::env::var("RF_RETENTION_CHILD_PHASE").unwrap();
    let p = profile();
    let plan: DeletionPreview =
        serde_json::from_slice(&std::fs::read(path.join("test-preview.json")).unwrap()).unwrap();
    let barrier = |at: &str| {
        if phase == at {
            println!("RETENTION_BOUNDARY {at}");
            std::io::stdout().flush().unwrap();
            let mut byte = [0];
            std::io::stdin().read_exact(&mut byte).unwrap();
            panic!("parent must kill the stopped child");
        }
    };
    barrier("before-intent");
    let work = BlobDeletion::confirm(&path, &p, &plan, &plan.confirmation).unwrap();
    barrier("after-intent");
    barrier("before-unlink");
    work.unlink().unwrap();
    barrier("after-unlink");
    barrier("before-sync");
    work.synchronize().unwrap();
    barrier("after-sync");
    barrier("before-tombstone");
    work.finish().unwrap();
    barrier("after-tombstone");
}

#[test]
fn retention_deletion_process_kill_each_durable_boundary() {
    let p = profile();
    for phase in [
        "before-intent",
        "after-intent",
        "before-unlink",
        "after-unlink",
        "before-sync",
        "after-sync",
        "before-tombstone",
        "after-tombstone",
    ] {
        let path = fresh(&p, true);
        let digest = install(&path, &p, b"kill-boundary-owned");
        let plan = preview(&path, &p, &digest);
        std::fs::write(
            path.join("test-preview.json"),
            serde_json::to_vec(&plan).unwrap(),
        )
        .unwrap();
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "workspace::deletion::tests::retention_deletion_crash_child",
                "--nocapture",
            ])
            .env("RF_RETENTION_CHILD_ROOT", &path)
            .env("RF_RETENTION_CHILD_PHASE", phase)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        let mut output = std::io::BufReader::new(child.stdout.take().unwrap());
        let mut observed = false;
        loop {
            let mut line = String::new();
            if output.read_line(&mut line).unwrap() == 0 {
                break;
            }
            if line.contains(&format!("RETENTION_BOUNDARY {phase}")) {
                observed = true;
                break;
            }
        }
        if !observed {
            let status = child.wait().unwrap();
            panic!("did not reach {phase}: {status}");
        }
        child.kill().unwrap();
        assert!(!child.wait().unwrap().success());
        let snapshot = Snapshot::open(&path, &p).unwrap();
        let state = snapshot.blob_availability(&digest).unwrap();
        if phase == "before-intent" {
            assert_eq!(state["current_availability"], "AVAILABLE_VERIFIED");
            assert!(snapshot.inspect_unreferenced_blob(&digest).is_ok());
            continue;
        }
        assert_ne!(state["current_availability"], "AVAILABLE_VERIFIED");
        assert_eq!(
            snapshot.inspect_unreferenced_blob(&digest),
            Err(Error("ARTIFACT_UNAVAILABLE"))
        );
        drop(snapshot);
        let work = BlobDeletion::resume(&path, &p, &digest, &plan.confirmation).unwrap();
        work.unlink().unwrap();
        work.synchronize().unwrap();
        work.finish().unwrap();
        assert!(!path.join(artifacts::object_name(&digest).unwrap()).exists());
    }
}
