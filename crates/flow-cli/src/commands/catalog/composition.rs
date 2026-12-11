//! SQLite history archive and static catalog composition fixtures.
use super::*;
use flow_model::{
    native_history::BatchManifest,
    native_hold::StoppedAndAssessed,
    native_task::{Completion, Invocation, InvocationId, LossPolicy, OutcomeStatus, TaskCommands},
    protected_admission::{StableKey, WriteScope, WriteSet},
};
use flow_store::native_history::HistoryOutbox;

const MARKER: &str = ".rustflow-history.managed";

fn assert_unregistered_destination_gate(root: &Path, db: &Path, archive: &Path, batch: &str) {
    use flow_store::native_task::history_scope::{Locators, enroll};
    use std::os::unix::fs::{DirBuilderExt, symlink};

    let root = fs::canonicalize(root).unwrap();
    let paths = Locators {
        native: root.join("managed.sqlite"),
        archive: root.join("managed-archive"),
        destination: root.join("managed-output"),
        control: root.join("managed-control"),
    };
    for dir in [&paths.archive, &paths.destination, &paths.control] {
        fs::DirBuilder::new().mode(0o700).create(dir).unwrap();
    }
    let managed = SqliteTaskStore::initialize(&paths.native, "catalog-managed").unwrap();
    let deployment = managed.deployment().clone();
    drop(managed);
    enroll(paths.clone(), &deployment).unwrap();

    let export = |destination: &Path, archived| {
        let mut args = vec![
            "export-sqlite".into(),
            db.as_os_str().into(),
            destination.as_os_str().into(),
            "run".into(),
        ];
        if archived {
            args.extend(["--archive".into(), archive.as_os_str().into(), batch.into()]);
        }
        execute(&args)
    };
    let assert_denied = |destination: &Path| {
        for archived in [false, true] {
            assert!(matches!(export(destination, archived), Err(IO)));
        }
    };
    // An unrelated ordinary source cannot switch an enrolled destination,
    // even with a valid archive selection or with no archive at all.
    assert_denied(&paths.destination);
    assert_eq!(fs::read_dir(&paths.destination).unwrap().count(), 2);
    assert!(!paths.destination.join("generations").exists());
    assert!(!paths.destination.join("catalog-v1.json").exists());

    let ordinary = root.join("scope-gate-ordinary");
    fs::create_dir(&ordinary).unwrap();
    let held = UnregisteredGuard::acquire(&ordinary).unwrap();
    assert_denied(&ordinary);
    assert_eq!(fs::read_dir(&ordinary).unwrap().count(), 1);
    drop(held);

    fs::write(ordinary.join(format!("{MARKER}.backup")), b"not a marker").unwrap();
    export(&ordinary, false).unwrap();
    let head = ordinary.join("catalog-v1.json");
    let before = fs::read(&head).unwrap();
    let view: Value = serde_json::from_slice(&before).unwrap();
    assert_eq!(view["archives"], json!([]));
    let marker = ordinary.join(MARKER);
    fs::write(&marker, b"").unwrap();
    assert_denied(&ordinary);
    assert_eq!(fs::read(&head).unwrap(), before);
    assert_eq!(
        fs::read_dir(ordinary.join("generations")).unwrap().count(),
        1
    );

    fs::remove_file(&marker).unwrap();
    symlink("nonexistent-marker-target", &marker).unwrap();
    assert_denied(&ordinary);
    assert_eq!(fs::read(&head).unwrap(), before);
    assert_eq!(
        fs::read_dir(ordinary.join("generations")).unwrap().count(),
        1
    );
}

#[test]
fn sqlite_acknowledged_export_does_not_include_recovery_hold() {
    let mut nonce = [0; 16];
    File::open("/dev/urandom")
        .unwrap()
        .read_exact(&mut nonce)
        .unwrap();
    let root = std::env::temp_dir().join(format!("flow-catalog-join-{}", identity::hex(&nonce)));
    fs::create_dir(&root).unwrap();
    let db = root.join("native.sqlite");
    let archive_dir = root.join("archive");
    let output = root.join("output");
    fs::create_dir(&archive_dir).unwrap();
    fs::create_dir(&output).unwrap();
    let archive = HistoryArchive::open(&archive_dir).unwrap();
    let mut writer = SqliteTaskStore::initialize(&db, "catalog-join").unwrap();
    let key = |s| StableKey::new(s).unwrap();
    let invocation = Invocation {
        id: InvocationId {
            run: "run".into(),
            revision: "rev".into(),
            task: "task".into(),
        },
        definition: identity::blob_digest(b"definition"),
        inputs: identity::blob_digest(b"inputs"),
        output_contract: identity::blob_digest(b"contract"),
        loss_policy: LossPolicy::Hold,
    };
    let writes = WriteSet::new(
        key("catalog-join"),
        &[WriteScope::Resource(key("resource"))],
    )
    .unwrap();
    writer.submit_scoped(&invocation, &writes).unwrap();
    let worker = writer.register_worker("worker").unwrap();
    let fence = writer
        .claim(&invocation.id, &worker, 60_000)
        .unwrap()
        .unwrap()
        .fence;
    writer
        .complete(&Completion {
            fence,
            commit: "failed".into(),
            status: OutcomeStatus::Failed,
            outcome: identity::blob_digest(b"failure"),
        })
        .unwrap();
    let batch = writer.reserve_history(1).unwrap().unwrap();
    writer
        .acknowledge_history(&archive.publish(&batch).unwrap())
        .unwrap();

    assert_unregistered_destination_gate(&root, &db, &archive_dir, &batch.batch_id);

    let reader = SqliteTaskStore::open_read_only(&db).unwrap();
    let before = reader
        .read_catalog_invocation(&invocation.id)
        .unwrap()
        .unwrap();
    let Some(flow_store::native_task::CatalogRecoveryHold::Scoped(hold)) = before.recovery_hold
    else {
        panic!("expected scoped hold alongside accepted failure");
    };
    let export = || {
        execute(&[
            "export-sqlite".into(),
            db.as_os_str().into(),
            output.as_os_str().into(),
            "run".into(),
            "--archive".into(),
            archive_dir.as_os_str().into(),
            batch.batch_id.as_str().into(),
        ])
        .unwrap();
        serde_json::from_slice::<Value>(&fs::read(output.join("catalog-v1.json")).unwrap()).unwrap()
    };
    let held = export();
    assert_eq!(held["coverage"]["archive"], "partial");
    assert!(held["coverage"]["archive_watermark"].is_null());
    assert!(held["observation"].is_null());
    assert_eq!(held["archives"].as_array().unwrap().len(), 1);
    let page = |view: &Value, kind, reference: &Value| {
        let generation = view["generation"].as_str().unwrap();
        let path = catalog::member_path(generation, MemberKind::Page, reference).unwrap();
        catalog::read_page(
            File::open(output.join(path)).unwrap(),
            generation,
            kind,
            reference,
        )
        .unwrap()
    };
    let index = page(&held, PageKind::RunIndex, &held["indexes"]["run"][0]["ref"]);
    let detail = page(&held, PageKind::RunDetail, &index[0]["detail"]);
    assert_eq!(
        detail,
        json!({
            "id":"run", "label":"run", "status":"Retained accepted tasks only; overall run state not evaluated",
            "source_url":null, "lineage":null,
            "attempts":[{"id": hold.summary.attempt, "status":"accepted failure (task task)"}]
        })
    );
    writer
        .release_stopped_and_assessed(
            &StoppedAndAssessed {
                deployment: reader.deployment().clone(),
                hold,
                actor: key("operator"),
                reason: key("assessed"),
                evidence: identity::blob_digest(b"assessment"),
            },
            |_| true,
        )
        .unwrap();
    let after = reader
        .read_catalog_invocation(&invocation.id)
        .unwrap()
        .unwrap();
    assert_eq!(before.accepted, after.accepted);
    assert!(after.recovery_hold.is_none());
    let released = export();
    assert_ne!(held["generation"], released["generation"]);
    assert_eq!(held["native"], released["native"]);
    let manifest = |view: &Value| {
        let generation = view["generation"].as_str().unwrap();
        let path = catalog::member_path(
            generation,
            MemberKind::ArchiveManifest,
            &view["archives"][0],
        )
        .unwrap();
        fs::read(output.join(path)).unwrap()
    };
    assert_eq!(manifest(&held), manifest(&released));
    drop(reader);
    drop(writer);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn successor_catalog_preserves_exact_reader_and_export_recovery_references() {
    let mut nonce = [0; 16];
    File::open("/dev/urandom")
        .unwrap()
        .read_exact(&mut nonce)
        .unwrap();
    let root = std::env::temp_dir().join(format!("flow-catalog-retain-{}", identity::hex(&nonce)));
    fs::create_dir(&root).unwrap();
    let db = root.join("native.sqlite");
    let archive_dir = root.join("archive");
    let output = root.join("output");
    fs::create_dir(&archive_dir).unwrap();
    fs::create_dir(&output).unwrap();
    let archive = HistoryArchive::open(&archive_dir).unwrap();
    let mut writer = SqliteTaskStore::initialize(&db, "catalog-retain").unwrap();
    let worker = writer.register_worker("worker").unwrap();
    let reserve = |writer: &mut SqliteTaskStore, task: &str| {
        let invocation = Invocation {
            id: InvocationId {
                run: "run".into(),
                revision: "rev".into(),
                task: task.into(),
            },
            definition: identity::blob_digest(b"definition"),
            inputs: identity::blob_digest(b"inputs"),
            output_contract: identity::blob_digest(b"contract"),
            loss_policy: LossPolicy::Hold,
        };
        writer.submit(&invocation).unwrap();
        let fence = writer
            .claim(&invocation.id, &worker, 60_000)
            .unwrap()
            .unwrap()
            .fence;
        writer
            .complete(&Completion {
                fence,
                commit: task.into(),
                status: OutcomeStatus::Succeeded,
                outcome: identity::blob_digest(b"null"),
            })
            .unwrap();
        writer.reserve_history(1).unwrap().unwrap()
    };
    let export = |batch_id: &str| {
        execute(&[
            "export-sqlite".into(),
            db.as_os_str().into(),
            output.as_os_str().into(),
            "run".into(),
            "--archive".into(),
            archive_dir.as_os_str().into(),
            batch_id.into(),
        ])
        .unwrap();
        serde_json::from_slice::<Value>(&fs::read(output.join("catalog-v1.json")).unwrap()).unwrap()
    };
    let first = reserve(&mut writer, "first");
    writer
        .acknowledge_history(&archive.publish(&first).unwrap())
        .unwrap();
    let prior = export(&first.batch_id);
    let prior_generation = prior["generation"].as_str().unwrap().to_owned();
    let prior_root_bytes = fs::read(output.join("catalog-v1.json")).unwrap();
    let next = reserve(&mut writer, "next");
    writer
        .acknowledge_history(&archive.publish(&next).unwrap())
        .unwrap();
    let pending = reserve(&mut writer, "pending");
    let published = archive.publish(&pending).unwrap();
    drop(writer); // Loss after publication, before SQL ACK.

    let successor = export(&next.batch_id);
    assert_ne!(prior["generation"], successor["generation"]);
    let successor_root_bytes = fs::read(output.join("catalog-v1.json")).unwrap();
    let stored_prior = fs::read(
        output
            .join("generations")
            .join(prior_generation)
            .join("root.json"),
    )
    .unwrap();
    assert_eq!(stored_prior, prior_root_bytes);
    let prior = serde_json::from_slice(&stored_prior).unwrap();
    let reader = SqliteTaskStore::open_read_only(&db).unwrap();
    let read_pins = |view: &Value, batch_id: &str| {
        let batch = reader.history_batch(batch_id).unwrap().unwrap();
        let pins = archive.read_batch_references(&batch).unwrap().unwrap();
        let reference = &view["archives"][0];
        let generation = view["generation"].as_str().unwrap();
        let path =
            catalog::member_path(generation, MemberKind::ArchiveManifest, reference).unwrap();
        assert_eq!(
            reference["sha256"],
            &pins.manifest.sha256["sha256:".len()..]
        );
        assert_eq!(reference["size"], pins.manifest.size);
        let bytes = flow_inspect::header::read_bounded(
            File::open(output.join(path)).unwrap(),
            pins.manifest.size as usize,
        )
        .unwrap();
        let decoded = BatchManifest::decode_pinned(&pins.manifest, &bytes).unwrap();
        assert!(decoded.matches(&batch));
        assert_eq!(decoded.parquet, pins.parquet);
        pins
    };
    let reader_pins = read_pins(&prior, &first.batch_id);
    let successor_pins = read_pins(&successor, &next.batch_id);
    let retained = reader.history_batch(&pending.batch_id).unwrap().unwrap();
    assert_eq!(retained, pending);
    let recovery_pins = archive.read_batch_references(&retained).unwrap().unwrap();
    assert_eq!(
        published.batch().manifest.as_ref(),
        Some(&recovery_pins.manifest)
    );
    assert_ne!(recovery_pins.parquet, reader_pins.parquet);
    assert_ne!(recovery_pins.parquet, successor_pins.parquet);
    assert_ne!(reader_pins.parquet, successor_pins.parquet);
    assert_eq!(
        reader.history_batch(&pending.batch_id).unwrap(),
        Some(pending)
    );

    // Stage a candidate from the same real SQL batch and exact manifest.
    let selected = reader.history_batch(&next.batch_id).unwrap().unwrap();
    let manifest = archive.read_acknowledged_manifest(&selected).unwrap();
    let generation = "publication-fault";
    let reference =
        catalog::member_reference(generation, MemberKind::ArchiveManifest, &manifest).unwrap();
    let mut candidate = successor;
    candidate["generation"] = generation.into();
    candidate["archives"] = json!([reference]);
    candidate["indexes"] = json!({"asset": [], "run": [], "observed": []});
    let prepared = prepare_root(
        &output,
        generation,
        &Vec::new(),
        &[(manifest, reference)],
        &candidate,
    )
    .unwrap();
    let candidate_bytes = fs::read(prepared.generation_dir.join("root.json")).unwrap();
    assert_eq!(
        fs::read(output.join("catalog-v1.json")).unwrap(),
        successor_root_bytes
    );

    // The manifest proof alone is insufficient. Preserve the Parquet bytes
    // elsewhere while simulating an unavailable path at the switch boundary.
    let parquet = archive_dir.join(&successor_pins.parquet.path);
    let offline = root.join("offline.parquet");
    fs::rename(&parquet, &offline).unwrap();
    let verify = |batch: &OutcomeBatch| {
        archive
            .read_acknowledged_manifest(batch)
            .map_err(|_| ARCHIVE_UNAVAILABLE)
    };
    let selection = Some((
        &verify as ArchiveReader<'_>,
        std::slice::from_ref(&selected),
    ));
    assert_eq!(
        switch_root(&prepared, selection, |_| panic!("must not switch")).unwrap_err(),
        ARCHIVE_UNAVAILABLE
    );
    assert_eq!(
        fs::read(output.join("catalog-v1.json")).unwrap(),
        successor_root_bytes
    );
    assert_eq!(
        fs::read(prepared.generation_dir.join("root.json")).unwrap(),
        candidate_bytes
    );
    fs::rename(&offline, &parquet).unwrap();

    // An unexpected marker encountered after staging still prevents rename.
    let marker = output.join(MARKER);
    fs::write(&marker, b"").unwrap();
    assert_eq!(
        switch_root(&prepared, selection, |_| panic!("must not switch")).unwrap_err(),
        IO
    );
    assert_eq!(
        fs::read(output.join("catalog-v1.json")).unwrap(),
        successor_root_bytes
    );
    fs::remove_file(marker).unwrap();

    // Failure of the last directory sync is ambiguous: the root is already
    // visible. Its exact bytes allow a current-head comparison after reopen.
    assert_eq!(
        switch_root(&prepared, selection, |destination| {
            // The rename is visible, but another publisher still cannot stage.
            assert_eq!(
                fs::read(destination.join("catalog-v1.json")).unwrap(),
                candidate_bytes
            );
            assert!(matches!(
                prepare_root(destination, "contender", &Vec::new(), &[], &candidate),
                Err(IO)
            ));
            assert!(!destination.join("generations/contender").exists());
            Err(IO)
        })
        .unwrap_err(),
        PUBLICATION_UNKNOWN
    );
    assert_eq!(
        fs::read(output.join("catalog-v1.json")).unwrap(),
        candidate_bytes
    );
    drop(prepared);
    assert!(UnregisteredGuard::acquire(&fs::canonicalize(&output).unwrap()).is_ok());
    drop(reader);

    let mut writer = SqliteTaskStore::open(&db).unwrap();
    assert_eq!(
        archive.export_next(&mut writer, 1).unwrap(),
        Some(recovery_pins.manifest)
    );
    drop(writer);
    fs::remove_dir_all(root).unwrap();
}
