//! The shared exporter must keep hold evidence outside the SQLite archive cut.
use super::*;
use flow_model::{
    native_hold::StoppedAndAssessed,
    native_task::{Completion, Invocation, InvocationId, LossPolicy, OutcomeStatus, TaskCommands},
    protected_admission::{StableKey, WriteScope, WriteSet},
};
use flow_store::native_history::HistoryOutbox;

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
