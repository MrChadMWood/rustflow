//! Composed controls consume only fresh native fixtures supplied by the runner.
use super::*;

#[test]
fn retention_archive_history_versions_native_control() {
    let Ok(input) = std::env::var("RF_RETENTION_HISTORY_CASE") else {
        return;
    };
    let case: Value = serde_json::from_slice(&std::fs::read(input).unwrap()).unwrap();
    let path = PathBuf::from(case["workspace"].as_str().unwrap());
    let p = flow_model::profile::parse(
        &std::fs::read(case["profile"].as_str().unwrap()).unwrap(),
        true,
    )
    .unwrap();
    let bytes = b"a1-unrelated-unreachable-blob";
    let digest = identity::blob_digest(bytes);
    let mode = case["mode"].as_str().unwrap();
    if mode == "install" {
        assert_eq!(install(&path, &p, bytes), digest);
        println!("HISTORY_INSTALL {digest}");
        return;
    }
    if mode == "delete-reinstall" {
        let plan = preview(&path, &p, &digest);
        assert!(plan.protected_by.is_empty());
        let deletion = BlobDeletion::confirm(&path, &p, &plan, &plan.confirmation).unwrap();
        deletion.unlink().unwrap();
        deletion.finish().unwrap();
        assert_eq!(install(&path, &p, bytes), digest);
        println!("HISTORY_NATIVE deleting erased reinstalled {digest}");
        return;
    }
    let workflow = case["workflow"].as_str().unwrap();
    let snapshot = Snapshot::open(&path, &p).unwrap();
    if mode == "future" {
        let archive = snapshot.archive_workflow(workflow, true, true).unwrap();
        let original = archive.view().clone();
        assert_eq!(install(&path, &p, bytes), digest);
        let pin = Snapshot::open(&path, &p)
            .unwrap()
            .retention_pin_preview(&RetentionRoot::Blob(digest), RetentionPinAction::Pin)
            .unwrap();
        Store::set_retention_pin(&path, &p, &pin, RetentionPinAction::Pin, &pin.confirmation)
            .unwrap();
        for include in [true, false] {
            let saved = snapshot
                .archive_workflow(workflow, include, include)
                .unwrap();
            if include {
                assert_eq!(saved.view(), &original);
            }
            for index in 0..saved.payload_count() {
                let (_, expected, count, mut reader) = saved.payload(index).unwrap();
                let mut bytes = Vec::new();
                reader.read_to_end(&mut bytes).unwrap();
                assert_eq!(bytes.len() as u64, count);
                assert_eq!(identity::blob_digest(&bytes), expected);
            }
            saved.ensure_live().unwrap();
        }
        println!("HISTORY_FUTURE saved cut include/omit and guarded payload bytes PASS");
        return;
    }
    let before = task_proposals::controls::image(&snapshot.connection);
    if mode == "meter" {
        for include in [true, false] {
            let operation = snapshot.read_operation().unwrap();
            retention_state::archive_scope(&snapshot.connection, &p, snapshot.cut).unwrap();
            let remaining = read_operation::remaining_work(&snapshot.connection);
            read_operation::step(&snapshot.connection, remaining).unwrap();
            let result = snapshot
                .archive_workflow(workflow, include, include)
                .map(|_| ());
            assert_eq!(
                operation.finish(&snapshot.connection, result),
                Err(Error("RESOURCE_LIMIT"))
            );
        }
        assert_eq!(
            task_proposals::controls::image(&snapshot.connection),
            before
        );
        println!("HISTORY_METER public RESOURCE_LIMIT inherited without renewal; tables unchanged");
        return;
    }
    assert_eq!(mode, "check");
    let expected = case["expected"].as_str().unwrap();
    let operation = snapshot.read_operation().unwrap();
    let result = operation.finish(
        &snapshot.connection,
        retention_state::archive_scope(&snapshot.connection, &p, snapshot.cut),
    );
    assert_eq!(
        result.as_ref().map_err(|e| e.0),
        if expected == "PASS" {
            Ok(&())
        } else {
            Err(expected)
        }
    );
    for include in [true, false] {
        let result = snapshot
            .archive_workflow(workflow, include, include)
            .map(|_| ());
        assert_eq!(
            result.as_ref().map_err(|e| e.0),
            if expected == "PASS" {
                Ok(&())
            } else {
                Err(expected)
            }
        );
    }
    assert_eq!(
        task_proposals::controls::image(&snapshot.connection),
        before
    );
    println!("HISTORY_CHECK direct and public native include/omit {expected}; tables unchanged");
}

#[test]
fn retention_composed_capture_and_archive() {
    let Ok(input) = std::env::var("RF_RETENTION_COMPOSITION_CASE") else {
        return;
    };
    let case: Value = serde_json::from_slice(&std::fs::read(input).unwrap()).unwrap();
    let path = PathBuf::from(case["workspace"].as_str().unwrap());
    assert!(
        path.file_name()
            .unwrap()
            .to_str()
            .unwrap()
            .starts_with("retention-fixture-")
    );
    let p = flow_model::profile::parse(
        &std::fs::read(case["profile"].as_str().unwrap()).unwrap(),
        true,
    )
    .unwrap();
    let workflow = case["workflow"].as_str().unwrap();
    let digest = case["digest"].as_str().unwrap();
    let mode = case["mode"].as_str().unwrap();
    let snapshot = Snapshot::open(&path, &p).unwrap();
    let plan = snapshot.deletion_preview(digest).unwrap();
    assert!(plan.protected_by.is_empty());
    if mode == "semantic-identity" {
        drop(snapshot);
        captured_copy_cleanup(&path, &p, workflow);
        return;
    }
    if mode == "blueprint" {
        assert!(matches!(
            snapshot.archive_workflow(workflow, true, true),
            Err(Error("UNSUPPORTED_ARCHIVE_SCOPE"))
        ));
        drop(snapshot);
        let work = BlobDeletion::confirm(&path, &p, &plan, &plan.confirmation).unwrap();
        work.unlink().unwrap();
        work.finish().unwrap();
        captured_copy_cleanup(&path, &p, workflow);
        return;
    }
    let archive = snapshot.archive_workflow(workflow, true, true).unwrap();
    assert!(archive.payload_count() >= 2);
    let original = archive.view().clone();
    for index in 0..archive.payload_count() {
        let (_, expected, count, mut reader) = archive.payload(index).unwrap();
        let mut bytes = Vec::new();
        reader.read_to_end(&mut bytes).unwrap();
        assert_eq!(bytes.len() as u64, count);
        assert_eq!(identity::blob_digest(&bytes), expected);
        let before = image(&path, &p);
        assert!(matches!(
            BlobDeletion::confirm(&path, &p, &plan, &plan.confirmation),
            Err(Error("GC_BUSY"))
        ));
        assert_eq!(
            image(&path, &p),
            before,
            "exclusive guard refuses before intent"
        );
        archive.ensure_live().unwrap();
    }
    println!("ARCHIVE_NATIVE_PAYLOADS saved cut and live readers protect bytes before intent");
    if mode == "guard" {
        let pin = snapshot
            .retention_pin_preview(&RetentionRoot::Blob(digest.into()), RetentionPinAction::Pin)
            .unwrap();
        Store::set_retention_pin(&path, &p, &pin, RetentionPinAction::Pin, &pin.confirmation)
            .unwrap();
        assert_eq!(
            snapshot
                .archive_workflow(workflow, true, true)
                .unwrap()
                .view(),
            &original
        );
        archive.ensure_live().unwrap();
        drop(archive);
        drop(snapshot);
        let before = image(&path, &p);
        assert!(matches!(
            BlobDeletion::confirm(&path, &p, &plan, &plan.confirmation),
            Err(Error("CONTENT_PROTECTED"))
        ));
        assert_eq!(image(&path, &p), before);
        println!(
            "ARCHIVE_RELEASE current root recheck refuses stale confirmation; pinned payload survives"
        );
        return;
    }
    drop(archive);
    drop(snapshot);
    let work = BlobDeletion::confirm(&path, &p, &plan, &plan.confirmation).unwrap();
    drop(work);
    for phase in ["intent", "unlink", "sync"] {
        if phase != "intent" {
            let work = BlobDeletion::resume(&path, &p, digest, &plan.confirmation).unwrap();
            work.unlink().unwrap();
            if phase == "sync" {
                work.synchronize().unwrap();
            }
            drop(work);
        }
        let snapshot = Snapshot::open(&path, &p).unwrap();
        assert_eq!(
            snapshot.blob_availability(digest).unwrap()["current_availability"],
            "DELETING"
        );
        assert!(matches!(
            snapshot.archive_workflow(workflow, true, true),
            Err(Error("UNSUPPORTED_ARCHIVE_SCOPE"))
        ));
        assert!(matches!(
            snapshot.archive_workflow(workflow, false, false),
            Err(Error("UNSUPPORTED_ARCHIVE_SCOPE"))
        ));
        assert_eq!(
            snapshot.inspect_unreferenced_blob(digest),
            Err(Error("ARTIFACT_UNAVAILABLE"))
        );
        println!(
            "ARCHIVE_RETENTION {phase}: explicit unsupported meaning, including omission; no false current availability"
        );
    }
    BlobDeletion::resume(&path, &p, digest, &plan.confirmation)
        .unwrap()
        .finish()
        .unwrap();
    captured_copy_cleanup(&path, &p, workflow);
}

fn captured_copy_cleanup(path: &Path, p: &OperationalProfile, workflow: &str) {
    // Same digest in the separate managed namespace cannot redirect an unlink
    // toward any exact native capture, including a prepared archive's modules.
    let sources: Vec<_> = std::fs::read_dir(path)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|file| {
            file.file_name()
                .unwrap()
                .to_str()
                .unwrap()
                .starts_with("source-")
        })
        .collect();
    assert!(!sources.is_empty());
    for source in &sources {
        let bytes = std::fs::read(source).unwrap();
        let source_digest = identity::blob_digest(&bytes);
        let snapshot = Snapshot::open(&path, &p).unwrap();
        assert!(
            snapshot
                .deletion_preview(source.file_name().unwrap().to_str().unwrap())
                .is_err()
        );
        assert_eq!(
            snapshot.deletion_preview(&source_digest),
            Err(Error("ARTIFACT_UNREGISTERED"))
        );
        drop(snapshot);
        let installed = install(&path, &p, &bytes);
        assert_eq!(installed, source_digest);
        let blob = path.join(artifacts::object_name(&installed).unwrap());
        use std::os::unix::fs::MetadataExt;
        assert_ne!(
            std::fs::metadata(source).unwrap().ino(),
            std::fs::metadata(&blob).unwrap().ino()
        );
        let plan = preview(&path, &p, &installed);
        assert!(plan.protected_by.is_empty());
        let work = BlobDeletion::confirm(&path, &p, &plan, &plan.confirmation).unwrap();
        work.unlink().unwrap();
        work.finish().unwrap();
        assert_eq!(std::fs::read(source).unwrap(), bytes);
        assert!(!blob.exists());
    }
    let snapshot = Snapshot::open(&path, &p).unwrap();
    let operation = snapshot.read_operation().unwrap();
    let history = workflows::initial(&snapshot.connection, &p, workflow);
    operation
        .finish(&snapshot.connection, history)
        .unwrap()
        .unwrap();
    println!(
        "CAPTURE_NAMESPACE native installation of identical bytes deleted only blob; exact captured bytes and native construction proof survive"
    );
}

#[test]
fn retention_archive_inventory_unknown_and_missing_projection_are_not_absence() {
    let p = profile();
    let path = fresh(&p, true);
    let digest = install(&path, &p, b"archive-inventory");
    let root = Root::open(&path, false).unwrap();
    let c = sqlite::connect(&root.sqlite_path().unwrap(), &p, true, false).unwrap();
    let cut = publication::cut(&c).unwrap();
    let check = || {
        let operation =
            read_operation::Operation::begin_at_root(&c, &p, &root, std::time::Instant::now())
                .unwrap();
        operation.finish(&c, retention_state::archive_scope(&c, &p, cut))
    };
    assert_eq!(check(), Ok(()));
    c.execute_batch("BEGIN IMMEDIATE").unwrap();
    c.execute("DELETE FROM read_projection_versions WHERE projection_name='retention-v1' AND entity_key=?1", [&digest]).unwrap();
    assert_eq!(check(), Err(Error("CORRUPT_STORE")));
    c.execute_batch("ROLLBACK").unwrap();
    assert_eq!(check(), Ok(()));
    c.execute_batch("BEGIN IMMEDIATE").unwrap();
    c.execute("UPDATE read_projection_versions SET projection_version='UNKNOWN_RETENTION_V2' WHERE projection_name='retention-v1' AND entity_key=?1", [&digest]).unwrap();
    assert_eq!(check(), Err(Error("UNSUPPORTED_ARCHIVE_SCOPE")));
    c.execute_batch("ROLLBACK").unwrap();
    assert_eq!(check(), Ok(()));
}

#[test]
fn retention_publication_requires_exact_blueprint_capture_bytes() {
    let Ok(input) = std::env::var("RF_RETENTION_PUBLICATION_COPY") else {
        return;
    };
    let case: Value = serde_json::from_slice(&std::fs::read(input).unwrap()).unwrap();
    let path = PathBuf::from(case["workspace"].as_str().unwrap());
    assert!(
        path.file_name()
            .unwrap()
            .to_str()
            .unwrap()
            .starts_with("publication-byte-copy")
    );
    let p = flow_model::profile::parse(
        &std::fs::read(case["profile"].as_str().unwrap()).unwrap(),
        true,
    )
    .unwrap();
    let request = flow_model::asset::SourceAssetRequest::parse(&case["capture"], p.limits).unwrap();
    let mut store = Store::open(&path, &p).unwrap();
    let owner = store.stamp();
    let source = path.join(case["source_file"].as_str().unwrap());
    let bytes = std::fs::read(&source).unwrap();
    let baseline = task_proposals::controls::image(&store.connection);
    let saved = source.with_extension("preserved");
    std::fs::rename(&source, &saved).unwrap();
    let missing = store.materialize_source_asset(&owner, &event_id("command").unwrap(), &request);
    std::fs::rename(&saved, &source).unwrap();
    assert_eq!(missing, Err(Error("CORRUPT_STORE")));
    assert_eq!(task_proposals::controls::image(&store.connection), baseline);
    let mut corrupt = bytes.clone();
    corrupt[0] ^= 1;
    std::fs::write(&source, &corrupt).unwrap();
    let corrupt = store.materialize_source_asset(&owner, &event_id("command").unwrap(), &request);
    std::fs::write(&source, &bytes).unwrap();
    assert_eq!(corrupt, Err(Error("CORRUPT_STORE")));
    assert_eq!(task_proposals::controls::image(&store.connection), baseline);
    store
        .materialize_source_asset(&owner, &event_id("command").unwrap(), &request)
        .unwrap();
    println!(
        "PUBLICATION_CAPTURE missing and same-length corrupt bytes reach CORRUPT_STORE without table changes; restored native positive"
    );
}
