//! All physical operations use new private fixtures created by this module.
//! No historical workspace or repository payload is opened or removed.
use super::*;
#[path = "backup_retention_tests.rs"]
mod backup_composition;
#[path = "retention_composition_tests.rs"]
mod composition;
#[path = "retention_review_tests.rs"]
mod retention_review;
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

/// A fresh `retention-fixture-*` workspace. It is removed together with its
/// sibling `backup-anchor-*` directory when the test succeeds, and retained on
/// failure (or under `FLOW_RETENTION_TEST_OUTPUT_ROOT`), like `test_scratch`.
pub(super) struct Fixture(PathBuf);

impl std::ops::Deref for Fixture {
    type Target = Path;
    fn deref(&self) -> &Path {
        &self.0
    }
}

impl AsRef<Path> for Fixture {
    fn as_ref(&self) -> &Path {
        &self.0
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let anchor = backup_composition::anchor(&self.0);
        if std::thread::panicking() {
            eprintln!("failed retention fixture: {}", self.0.display());
            return;
        }
        if std::env::var_os("FLOW_RETENTION_TEST_OUTPUT_ROOT").is_some() {
            return;
        }
        for path in [&self.0, &anchor] {
            if let Err(error) = std::fs::remove_dir_all(path)
                && error.kind() != std::io::ErrorKind::NotFound
            {
                eprintln!(
                    "could not remove retention fixture {}: {error}",
                    path.display()
                );
            }
        }
    }
}

fn fresh(p: &OperationalProfile, successor: bool) -> Fixture {
    fresh_contracts(p, successor, false)
}

fn fresh_contracts(p: &OperationalProfile, successor: bool, effects: bool) -> Fixture {
    fresh_selected(p, successor, effects, false)
}

fn fresh_selected(
    p: &OperationalProfile,
    successor: bool,
    effects: bool,
    recovery: bool,
) -> Fixture {
    let path = std::env::var_os("FLOW_RETENTION_TEST_OUTPUT_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(std::env::temp_dir)
        .join(format!(
            "retention-fixture-{}",
            event_id("command").unwrap()
        ));
    let mut init = if std::env::var("RF_RETENTION_INIT_IDENTITY").as_deref() == Ok("1") {
        Initializer::prepare_module_identity_v1(&path, &event_id("command").unwrap(), p)
    } else {
        Initializer::prepare(&path, &event_id("command").unwrap(), p)
    }
    .unwrap();
    if successor {
        // Fresh initialization only: never amend an existing workspace header.
        init.request["record_contracts"]["required_contracts"]
            [crate::storage_format::RETENTION_DELETION] = object!(1);
        if effects {
            init.request["record_contracts"]["required_contracts"]
                [crate::storage_format::EXTERNAL_EFFECTS] = object!(1);
        }
        if recovery {
            use crate::storage_format::*;
            for contract in [
                INVOCATION_BUDGET,
                INVOCATION_CLOCK_DOMAIN,
                INVOCATION_EXECUTION,
                INVOCATION_RECOVERY,
                TASK_PROPOSAL_RETENTION,
                SOURCE_INVOCATION_EXECUTION,
                SOURCE_INVOCATION_RECOVERY,
                SOURCE_FINALIZATION_RECOVERY,
            ] {
                init.request["record_contracts"]["required_contracts"][contract] = object!(1);
            }
            if std::env::var("RF_RETENTION_INIT_SCOPED").as_deref() == Ok("1") {
                for contract in [
                    KEYED_DISCOVERY,
                    EXPANSION_SEAL,
                    EXPANSION_CHILDREN,
                    EXPANSION_FAMILIES,
                    FINALIZATION_RECOVERY,
                    CLOSED_FINALIZATION_RECOVERY,
                    TASK_RETAINED_PUBLICATION,
                    EFFECT_RECONCILIATION_PUBLICATION,
                ] {
                    init.request["record_contracts"]["required_contracts"][contract] = object!(1);
                }
            }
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
    Fixture(path)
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

fn image(path: &Path, p: &OperationalProfile) -> Vec<(String, Vec<Vec<String>>)> {
    let snapshot = Snapshot::open(path, p).unwrap();
    let c = &snapshot.connection;
    let tables = c.prepare("SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name").unwrap()
        .query_map([], |r| r.get::<_, String>(0)).unwrap().collect::<Result<Vec<_>, _>>().unwrap();
    tables
        .into_iter()
        .map(|table| {
            let mut query = c
                .prepare(&format!("SELECT * FROM \"{table}\" ORDER BY rowid"))
                .unwrap();
            let columns = query.column_count();
            let rows = query
                .query_map([], |r| {
                    Ok((0..columns)
                        .map(|i| format!("{:?}", r.get_ref(i).unwrap()))
                        .collect())
                })
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            (table, rows)
        })
        .collect()
}

#[test]
fn retention_deletion_pin_confirmation_is_an_exact_native_action_plan() {
    use RetentionPinAction::{Pin, Unpin};
    let p = profile();
    let a = fresh(&p, true);
    let b = fresh(&p, true);
    let digest = install(&a, &p, b"same pin bytes");
    assert_eq!(install(&b, &p, b"same pin bytes"), digest);
    let root = RetentionRoot::Blob(digest.clone());
    let plan = |path: &Path, action| {
        Snapshot::open(path, &p)
            .unwrap()
            .retention_pin_preview(&root, action)
            .unwrap()
    };
    let before = image(&a, &p);
    let pin = plan(&a, Pin);
    assert_eq!(image(&a, &p), before, "preview is passive");
    let refuse = |path: &Path, offered: &RetentionPinPreview, action, expected| {
        let before = image(path, &p);
        assert_eq!(
            Store::set_retention_pin(path, &p, offered, action, &offered.confirmation),
            Err(Error(expected))
        );
        assert_eq!(
            image(path, &p),
            before,
            "no owner, root, fact or projection mutation"
        );
    };
    refuse(&b, &pin, Pin, "RETENTION_WORKSPACE_MISMATCH");
    refuse(&a, &pin, Unpin, "RETENTION_CONFIRMATION_REQUIRED");
    for field in [
        "incarnation",
        "profile_id",
        "prior_pinned",
        "capability_loss",
    ] {
        let mut value = serde_json::to_value(&pin).unwrap();
        match field {
            "incarnation" => value[field] = event_id("incarnation").unwrap().into(),
            "profile_id" => {
                value[field] = format!("profile:{}", identity::blob_digest(b"other profile")).into()
            }
            "prior_pinned" => value[field] = true.into(),
            _ => value[field] = object!(["invented authority"]),
        }
        value["confirmation"] = "".into();
        value["confirmation"] = identity::blob_digest(&canonical(&value, &p).unwrap()).into();
        let forged = serde_json::from_value(value).unwrap();
        refuse(
            &a,
            &forged,
            Pin,
            if matches!(field, "incarnation" | "profile_id") {
                "RETENTION_WORKSPACE_MISMATCH"
            } else {
                "STALE_RETENTION_PREVIEW"
            },
        );
    }
    Store::set_retention_pin(&a, &p, &pin, Pin, &pin.confirmation).unwrap();
    let unpin = plan(&a, Unpin);
    assert!(unpin.prior_pinned && unpin.prior_version.is_some());
    assert!(!unpin.capability_loss.is_empty());
    Store::set_retention_pin(&a, &p, &unpin, Unpin, &unpin.confirmation).unwrap();
    let repin = plan(&a, Pin);
    Store::set_retention_pin(&a, &p, &repin, Pin, &repin.confirmation).unwrap();
    refuse(&a, &unpin, Unpin, "STALE_RETENTION_PREVIEW");
    let unpin = plan(&a, Unpin);
    Store::set_retention_pin(&a, &p, &unpin, Unpin, &unpin.confirmation).unwrap();
    let old_install = plan(&a, Pin);
    let deletion = preview(&a, &p, &digest);
    let work = BlobDeletion::confirm(&a, &p, &deletion, &deletion.confirmation).unwrap();
    work.unlink().unwrap();
    work.synchronize().unwrap();
    work.finish().unwrap();
    assert_eq!(install(&a, &p, b"same pin bytes"), digest);
    refuse(&a, &old_install, Pin, "STALE_RETENTION_PREVIEW");
    let changed_roots = plan(&a, Pin);
    let other = install(&a, &p, b"another root");
    let other = Snapshot::open(&a, &p)
        .unwrap()
        .retention_pin_preview(&RetentionRoot::Blob(other), Pin)
        .unwrap();
    Store::set_retention_pin(&a, &p, &other, Pin, &other.confirmation).unwrap();
    refuse(&a, &changed_roots, Pin, "STALE_RETENTION_PREVIEW");
    let intact = plan(&a, Pin);
    Store::set_retention_pin(&a, &p, &intact, Pin, &intact.confirmation).unwrap();
    assert!(
        preview(&a, &p, &digest)
            .protected_by
            .contains(&"OPERATOR_PIN".to_string())
    );
}

#[test]
fn retention_deletion_pin_required_nullable_wire_fields() {
    let p = profile();
    let path = fresh(&p, true);
    let snapshot = Snapshot::open(&path, &p).unwrap();
    let head = snapshot.publication().unwrap()["head_acceptance"]
        .as_str()
        .unwrap()
        .to_owned();
    let plan = snapshot
        .retention_pin_preview(&RetentionRoot::Acceptance(head), RetentionPinAction::Pin)
        .unwrap();
    drop(snapshot);
    let value = serde_json::to_value(&plan).unwrap();
    assert!(value["prior_version"].is_null() && value["file"].is_null());
    assert_eq!(
        serde_json::from_value::<RetentionPinPreview>(value.clone()).unwrap(),
        plan
    );
    for fields in [
        vec!["prior_version"],
        vec!["file"],
        vec!["prior_version", "file"],
    ] {
        let mut missing = value.clone();
        for field in fields {
            missing.as_object_mut().unwrap().remove(field);
        }
        assert!(serde_json::from_value::<RetentionPinPreview>(missing).is_err());
    }
    for (field, wrong) in [
        ("prior_version", object!("0")),
        ("file", object!(0)),
        ("file", object!({})),
    ] {
        let mut invalid = value.clone();
        invalid[field] = wrong;
        assert!(serde_json::from_value::<RetentionPinPreview>(invalid).is_err());
    }
    let mut zero = value;
    zero["prior_version"] = object!(0);
    let zero: RetentionPinPreview = serde_json::from_value(zero).unwrap();
    let before = image(&path, &p);
    assert_eq!(
        Store::set_retention_pin(
            &path,
            &p,
            &zero,
            RetentionPinAction::Pin,
            &zero.confirmation
        ),
        Err(Error("STALE_RETENTION_PREVIEW"))
    );
    assert_eq!(image(&path, &p), before);
    Store::set_retention_pin(
        &path,
        &p,
        &plan,
        RetentionPinAction::Pin,
        &plan.confirmation,
    )
    .unwrap();
}

#[test]
fn retention_deletion_unsupported_empty_family_and_collection_are_not_empty_closures() {
    // Structural boundary controls, not native collection execution qualification.
    // Empty families are the important negative: iterating their empty outputs
    // used to silently yield no roots without ever inspecting a Result edge.
    for family in [
        object!({"kind":"WORKFLOW_EXPANSION_FAMILY_COMPLETED","outputs":{}}),
        object!({"kind":"UNKNOWN_FAMILY:1","outputs":{}}),
        object!({"kind":null,"outputs":{}}),
    ] {
        assert_eq!(
            retention::retained_outputs(&family),
            Err(Error("UNSUPPORTED_RETENTION_ROOT"))
        );
    }
    for input in [
        object!({"kind":"WORKFLOW_EXPANSION_COLLECTION:1","collection":[]}),
        object!({"kind":"WORKFLOW_EXPANSION_COLLECTION:1","result_id":"scalar-looking","producer_command_id":"scalar-looking"}),
        object!({}),
        object!(null),
        object!([]),
    ] {
        assert_eq!(
            retention::input_reference(&input),
            Err(Error("UNSUPPORTED_RETENTION_ROOT"))
        );
    }
}

/// An elapsed allowance interrupts the next SQLite step through the
/// operation's own meter. Confirmation and resume report that latched
/// deadline, not the interruption's `STORAGE_IO`, and the interrupted
/// generation acquisition leaves nothing durable behind.
#[test]
fn retention_deletion_deadline_interruption_reports_the_latched_deadline() {
    let p = profile();
    let path = fresh(&p, true);
    let digest = install(&path, &p, b"deadline-interrupted deletion");
    let plan = preview(&path, &p, &digest);
    let availability = |expected: &str| {
        let snapshot = Snapshot::open(&path, &p).unwrap();
        assert_eq!(
            snapshot.blob_availability(&digest).unwrap()["current_availability"],
            expected
        );
    };
    IO_FAULT.with(|f| f.set("deadline"));
    assert_eq!(
        BlobDeletion::confirm(&path, &p, &plan, &plan.confirmation).err(),
        Some(Error("ARTIFACT_DEADLINE"))
    );
    assert_eq!(IO_FAULT.with(|f| f.get()), "");
    availability("AVAILABLE_VERIFIED");
    drop(BlobDeletion::confirm(&path, &p, &plan, &plan.confirmation).unwrap());
    availability("DELETING");
    IO_FAULT.with(|f| f.set("deadline"));
    assert_eq!(
        BlobDeletion::resume(&path, &p, &digest, &plan.confirmation).err(),
        Some(Error("ARTIFACT_DEADLINE"))
    );
    assert_eq!(IO_FAULT.with(|f| f.get()), "");
    availability("DELETING");
    let work = BlobDeletion::resume(&path, &p, &digest, &plan.confirmation).unwrap();
    work.unlink().unwrap();
    assert_eq!(work.finish().unwrap()["availability"], "ERASED");
    availability("ERASED");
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
    let pin = Snapshot::open(&path, &p)
        .unwrap()
        .retention_pin_preview(&root, RetentionPinAction::Pin)
        .unwrap();
    Store::set_retention_pin(&path, &p, &pin, RetentionPinAction::Pin, &pin.confirmation).unwrap();
    assert!(matches!(
        BlobDeletion::confirm(&path, &p, &first, &first.confirmation),
        Err(Error("CONTENT_PROTECTED"))
    ));
    assert_eq!(
        preview(&path, &p, &digest).protected_by,
        vec!["OPERATOR_PIN"]
    );
    let unpin = Snapshot::open(&path, &p)
        .unwrap()
        .retention_pin_preview(&root, RetentionPinAction::Unpin)
        .unwrap();
    Store::set_retention_pin(
        &path,
        &p,
        &unpin,
        RetentionPinAction::Unpin,
        &unpin.confirmation,
    )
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
fn retention_unknown_projection_refuses_preview_and_final_root_recheck() {
    let p = profile();
    let path = fresh(&p, true);
    let bytes = b"unknown retention meaning";
    let digest = install(&path, &p, bytes);
    let plan = preview(&path, &p, &digest);
    assert!(plan.protected_by.is_empty());
    let store = Store::open(&path, &p).unwrap();
    store.connection.execute(
        "INSERT INTO read_projection_versions VALUES('retention-v1','RETENTION_FUTURE_ROOT','unknown',?1,NULL,0,?2,?3)",
        params![plan.cut, b"{}".as_slice(), identity::blob_digest(b"{}")],
    ).unwrap();
    drop(store);
    let before = image(&path, &p);
    let snapshot = Snapshot::open(&path, &p).unwrap();
    assert_eq!(
        snapshot.deletion_preview(&digest).unwrap_err(),
        Error("UNSUPPORTED_RETENTION_ROOT")
    );
    drop(snapshot);
    assert!(matches!(
        BlobDeletion::confirm(&path, &p, &plan, &plan.confirmation),
        Err(Error("UNSUPPORTED_RETENTION_ROOT"))
    ));
    assert_eq!(image(&path, &p), before);
    let root = Root::open(&path, false).unwrap();
    assert_eq!(
        root.read(&artifacts::object_name(&digest).unwrap(), 100)
            .unwrap()
            .unwrap(),
        bytes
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
    let path = fresh_selected(
        &p,
        true,
        std::env::var("RF_RETENTION_INIT_EFFECTS").as_deref() == Ok("1"),
        std::env::var("RF_RETENTION_INIT_RECOVERY").as_deref() == Ok("1"),
    );
    println!("RETENTION_FRESH_ROOT {}", path.display());
}

/// The runner supplies only a newly initialized, genuinely executed native
/// fixture. This helper calls the public constructors directly, not CLI routing.
#[test]
fn retention_deletion_native_recovery_fences() {
    let Ok(input) = std::env::var("RF_RETENTION_RECOVERY_CASE") else {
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
    let profile_path = case["profile"].as_str().unwrap();
    let p = flow_model::profile::parse(&std::fs::read(profile_path).unwrap(), true).unwrap();
    let digest = case["digest"].as_str().unwrap();
    let mode = case["mode"].as_str().unwrap();
    let mut child_command = case["command"].clone();
    // Reach positive recovery before deletion on the same native evidence, so
    // a pending refusal cannot be attributed to an invented launch/intent.
    if mode == "source" {
        let store = Store::recover_source_workflow_execution(&path, &p, &case["command"]).unwrap();
        child_command = store
            .recovered_source_workflow_request(&case["command"])
            .unwrap();
        drop(store);
        println!("POSITIVE source recovery returned native writer");
    } else if mode == "workflow" {
        drop(Store::recover_workflow_execution(&path, &p, &case["command"]).unwrap());
        println!("POSITIVE workflow recovery returned native writer");
    } else {
        assert_eq!(mode, "effect");
        let snapshot = Snapshot::open(&path, &p).unwrap();
        let proposal = snapshot
            .retained_task_proposal(case["task_command"].as_str().unwrap())
            .unwrap();
        assert_eq!(proposal.is_some(), case["retained"] == true);
        drop(snapshot);
        Store::reconcile_external_effect_at(
            &path,
            &p,
            case["task_command"].as_str().unwrap(),
            case["operation_id"].as_str().unwrap(),
            flow_model::effects::EffectCertainty::Unknown,
            &object!({"local_control":"still uncertain"}),
        )
        .unwrap();
        println!("POSITIVE native effect observer recorded unknown evidence");
        let snapshot = Snapshot::open(&path, &p).unwrap();
        assert_eq!(
            snapshot
                .external_effect(case["task_command"].as_str().unwrap())
                .unwrap()
                .unwrap()["certainty"],
            "UNKNOWN"
        );
        if let Some(input) = case["managed_input"].as_str() {
            let protected = snapshot.deletion_preview(input).unwrap();
            assert!(
                protected
                    .protected_by
                    .contains(&"ACTIVE_ADMISSION".to_owned())
            );
            println!("PROTECTED_MANAGED_INPUT {:?}", protected.protected_by);
        }
        drop(snapshot);
    }
    if case["retained"] == true {
        observer_retained_publication(&path, &p, &case);
        return;
    }
    let plan = preview(&path, &p, digest);
    assert!(plan.protected_by.is_empty());
    std::fs::write(
        path.join("test-preview.json"),
        serde_json::to_vec(&plan).unwrap(),
    )
    .unwrap();
    let phase = case["phase"].as_str().unwrap();
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "workspace::deletion::tests::retention_deletion_crash_child",
            "--nocapture",
        ])
        .env("RF_RETENTION_CHILD_ROOT", &path)
        .env("RF_RETENTION_CHILD_PHASE", phase)
        .env("RF_RETENTION_CHILD_PROFILE", profile_path)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap();
    let mut stdout = std::io::BufReader::new(child.stdout.take().unwrap());
    loop {
        let mut line = String::new();
        assert_ne!(
            stdout.read_line(&mut line).unwrap(),
            0,
            "child did not reach {phase}"
        );
        if line.contains(&format!("RETENTION_BOUNDARY {phase}")) {
            println!("{}", line.trim());
            break;
        }
    }
    child.kill().unwrap();
    assert!(!child.wait().unwrap().success());
    let before = image(&path, &p);
    if mode == "effect" {
        assert_eq!(
            Store::reconcile_external_effect_at(
                &path,
                &p,
                case["task_command"].as_str().unwrap(),
                case["operation_id"].as_str().unwrap(),
                flow_model::effects::EffectCertainty::Unknown,
                &object!({"local_control":"still uncertain"})
            ),
            Err(Error("DELETION_PENDING"))
        );
        assert_eq!(image(&path, &p), before);
        assert_eq!(
            Store::reconcile_external_effect_at(
                &path,
                &p,
                case["task_command"].as_str().unwrap(),
                "effect_intent:sha256:0000000000000000000000000000000000000000000000000000000000000000",
                flow_model::effects::EffectCertainty::Unknown,
                &object!({"local_control":"wrong binding"})
            ),
            Err(Error("EFFECT_OBSERVATION_BINDING_MISMATCH"))
        );
    } else {
        assert!(matches!(
            Store::recover_workflow_execution(&path, &p, &child_command),
            Err(Error("DELETION_PENDING"))
        ));
        assert_eq!(image(&path, &p), before);
        if mode == "source" {
            assert!(matches!(
                Store::recover_source_workflow_execution(&path, &p, &case["command"]),
                Err(Error("DELETION_PENDING"))
            ));
            assert_eq!(image(&path, &p), before);
        }
        let mut wrong = child_command.clone();
        wrong["arguments"]["construction_request_digest"] =
            identity::blob_digest(b"wrong request").into();
        assert!(matches!(
            Store::recover_workflow_execution(&path, &p, &wrong),
            Err(Error("INTENT_COLLISION"))
        ));
    }
    assert_eq!(image(&path, &p), before);
    println!(
        "REFUSED {mode} {phase}: all tables unchanged; no handle obtained for installation/expansion/input"
    );
    // Corrupt only this newly generated fixture's selected pending index. The
    // immutable fact stays intact; mismatch must not bypass the fence.
    let root = Root::open(&path, false).unwrap();
    let c = sqlite::connect(&root.sqlite_path().unwrap(), &p, true, false).unwrap();
    let original: String = c.query_row("SELECT body_digest FROM read_projection_versions WHERE projection_name='retention-v1' AND projection_version='RETENTION_BLOB_STATE' AND entity_key=?1 AND valid_to IS NULL", [digest], |r| r.get(0)).unwrap();
    c.execute("UPDATE read_projection_versions SET body_digest=?2 WHERE projection_name='retention-v1' AND projection_version='RETENTION_BLOB_STATE' AND entity_key=?1 AND valid_to IS NULL", params![digest,identity::blob_digest(b"wrong pending index")]).unwrap();
    drop(c);
    let corrupted = image(&path, &p);
    let result = if mode == "source" {
        Store::recover_source_workflow_execution(&path, &p, &case["command"]).map(drop)
    } else if mode == "workflow" {
        Store::recover_workflow_execution(&path, &p, &child_command).map(drop)
    } else {
        Store::reconcile_external_effect_at(
            &path,
            &p,
            case["task_command"].as_str().unwrap(),
            case["operation_id"].as_str().unwrap(),
            flow_model::effects::EffectCertainty::Unknown,
            &object!({"local_control":"still uncertain"}),
        )
        .map(drop)
    };
    assert_eq!(result, Err(Error("CORRUPT_STORE")));
    assert_eq!(image(&path, &p), corrupted);
    let c = sqlite::connect(&root.sqlite_path().unwrap(), &p, true, false).unwrap();
    c.execute("UPDATE read_projection_versions SET body_digest=?2 WHERE projection_name='retention-v1' AND projection_version='RETENTION_BLOB_STATE' AND entity_key=?1 AND valid_to IS NULL", params![digest,original]).unwrap();
    drop(c);
    assert_eq!(image(&path, &p), before);
    let snapshot = Snapshot::open(&path, &p).unwrap();
    assert_eq!(
        snapshot.blob_availability(digest).unwrap()["current_availability"],
        "DELETING"
    );
    assert_eq!(
        snapshot.inspect_unreferenced_blob(digest),
        Err(Error("ARTIFACT_UNAVAILABLE"))
    );
    assert_eq!(
        path.join(artifacts::object_name(digest).unwrap()).exists(),
        phase == "after-intent"
    );
    drop(snapshot);
    let work = BlobDeletion::resume(&path, &p, digest, &plan.confirmation).unwrap();
    work.unlink().unwrap();
    work.synchronize().unwrap();
    work.finish().unwrap();
    println!("RESUMED original confirmation to ERASED");
}

fn observer_retained_publication(path: &Path, p: &OperationalProfile, case: &Value) {
    let nonexecution_events = || {
        let snapshot = Snapshot::open(path, p).unwrap();
        snapshot.connection.query_row("SELECT count(*) FROM facts WHERE kind GLOB '*LAUNCH*' OR kind GLOB '*CANCEL*' OR kind IN ('EXTERNAL_EFFECT_APPROVED_V1','EXTERNAL_EFFECT_DISPATCH_POSSIBLE_V1','WORKFLOW_INVOCATION_SEGMENT_ACQUIRED')", [], |r| r.get::<_,i64>(0)).unwrap()
    };
    let original_nonexecution = nonexecution_events();
    let command = case["task_command"].as_str().unwrap();
    let operation_id = case["operation_id"].as_str().unwrap();
    let evidence = object!({"local_control":"terminal independent observation"});
    Store::reconcile_external_effect_at(
        path,
        p,
        command,
        operation_id,
        flow_model::effects::EffectCertainty::Applied,
        &evidence,
    )
    .unwrap();
    let before = Snapshot::open(path, p)
        .unwrap()
        .deletion_preview(case["managed_input"].as_str().unwrap())
        .unwrap();
    assert!(before.protected_by.contains(&"ACTIVE_ADMISSION".to_owned()));
    let published =
        Store::recover_retained_task_completion(path, p, &case["command"], "scalar").unwrap();
    let completion = Snapshot::open(path, p)
        .unwrap()
        .task_completion(command)
        .unwrap()
        .unwrap();
    assert_eq!(published, completion);
    for _ in 0..2 {
        Store::reconcile_external_effect_at(
            path,
            p,
            command,
            operation_id,
            flow_model::effects::EffectCertainty::Applied,
            &evidence,
        )
        .unwrap();
        let snapshot = Snapshot::open(path, p).unwrap();
        assert_eq!(
            snapshot.task_completion(command).unwrap().unwrap(),
            completion
        );
        let plan = snapshot
            .deletion_preview(case["managed_input"].as_str().unwrap())
            .unwrap();
        assert!(!plan.protected_by.contains(&"ACTIVE_ADMISSION".to_owned()));
        println!("POST_PUBLICATION_ROOTS {:?}", plan.protected_by);
    }
    println!(
        "PUBLISHED_LATER_OBSERVER immutable completion; no execution/approval/cancellation requested"
    );
    assert_eq!(nonexecution_events(), original_nonexecution);
}

#[test]
fn retention_deletion_native_proposal_root() {
    let Ok(input) = std::env::var("RF_RETENTION_RECOVERY_CASE") else {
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
    let snapshot = Snapshot::open(&path, &p).unwrap();
    let id: String = snapshot
        .connection
        .query_row(
            "SELECT entity_id FROM facts WHERE kind='TASK_COMPLETION_PROPOSAL_RETAINED'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let retained = snapshot.retained_task_proposal(&id).unwrap().unwrap();
    assert_eq!(retained["command_id"], id);
    let operation = snapshot.read_operation().unwrap();
    let checked = (|| -> Result<(), Error> {
        launch::reject_unfinished(&snapshot.connection, &p)?;
        let admission = runtime_admissions::load(&snapshot.connection, &p, &id)?.unwrap();
        let inputs = admission["context"]["input_provenance"]
            .as_object()
            .unwrap();
        assert_eq!(inputs.len(), 1);
        let input = inputs.values().next().unwrap();
        let producer = input["producer_command_id"].as_str().unwrap();
        let completion = task_completions::read(&snapshot.connection, &p, producer)?.unwrap();
        let output = completion["outputs"]
            .as_object()
            .unwrap()
            .values()
            .find(|slot| slot["result"]["record_id"] == input["result_id"])
            .unwrap();
        assert_eq!(output["result"]["payload"]["codec"], "file");
        assert_eq!(output["result"]["payload"]["blob_digest"], case["digest"]);
        assert!(task_completions::read(&snapshot.connection, &p, &id)?.is_none());
        Ok(())
    })();
    operation.finish(&snapshot.connection, checked).unwrap();
    let plan = snapshot
        .deletion_preview(case["digest"].as_str().unwrap())
        .unwrap();
    assert!(plan.protected_by.contains(&"ACTIVE_ADMISSION".to_owned()));
    println!(
        "QUIESCENT retained scalar proposal with exact managed-file INPUT; reasons={:?}; missing completion still independently retains admission",
        plan.protected_by
    );
    drop(snapshot);
    let before = image(&path, &p);
    assert!(matches!(
        BlobDeletion::confirm(&path, &p, &plan, &plan.confirmation),
        Err(Error("CONTENT_PROTECTED"))
    ));
    assert_eq!(image(&path, &p), before);
}

#[test]
fn retention_deletion_native_observer_inventory_corruption() {
    let Ok(input) = std::env::var("RF_RETENTION_OBSERVER_COPY") else {
        return;
    };
    let case: Value = serde_json::from_slice(&std::fs::read(input).unwrap()).unwrap();
    let path = PathBuf::from(case["workspace"].as_str().unwrap());
    let p = flow_model::profile::parse(
        &std::fs::read(case["profile"].as_str().unwrap()).unwrap(),
        true,
    )
    .unwrap();
    let snapshot = Snapshot::open(&path, &p).unwrap();
    let c = &snapshot.connection;
    let sequence: i64 = c
        .query_row(
            "SELECT max(sequence) FROM facts WHERE kind='EXTERNAL_EFFECT_RECONCILIATION_OWNER_V1'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    drop(snapshot);
    let root = Root::open(&path, false).unwrap();
    let c = sqlite::connect(&root.sqlite_path().unwrap(), &p, true, false).unwrap();
    let cut = publication::cut(&c).unwrap();
    // Deliberate corruption on a separately copied, fresh owned fixture. The
    // native writer would reject these deletions through SQLite foreign keys.
    c.pragma_update(None, "foreign_keys", false).unwrap();
    let check = || {
        let operation =
            read_operation::Operation::begin_at_root(&c, &p, &root, std::time::Instant::now())
                .unwrap();
        let result = effects::validate_retention_inventory(&c, &p, cut);
        operation.finish(&c, result)
    };
    assert_eq!(check(), Ok(()));
    let baseline = task_proposals::controls::image(&c);
    for (name, sql) in [
        (
            "missing-role",
            format!("DELETE FROM facts WHERE sequence={sequence}"),
        ),
        (
            "missing-owner",
            format!("DELETE FROM facts WHERE sequence={}", sequence - 1),
        ),
        (
            "missing-workspace-projection",
            format!(
                "DELETE FROM read_projection_versions WHERE projection_name='metadata' AND entity_key='workspace' AND valid_from={sequence}"
            ),
        ),
        (
            "wrong-generation",
            format!(
                "UPDATE facts SET owner_generation=owner_generation+1 WHERE sequence={sequence}"
            ),
        ),
        (
            "corrupt-owner",
            format!(
                "UPDATE facts SET body_digest='sha256:0000000000000000000000000000000000000000000000000000000000000000' WHERE sequence={}",
                sequence - 1
            ),
        ),
        (
            "corrupt-workspace-projection",
            format!(
                "UPDATE read_projection_versions SET body_digest='sha256:0000000000000000000000000000000000000000000000000000000000000000' WHERE projection_name='metadata' AND entity_key='workspace' AND valid_from={sequence}"
            ),
        ),
        (
            "wrong-incarnation",
            format!(
                "UPDATE facts SET incarnation='incarnation:r128:00000000000000000000000000000000' WHERE sequence={sequence}"
            ),
        ),
        (
            "wrong-command",
            format!(
                "UPDATE facts SET entity_id='command:r128:00000000000000000000000000000000' WHERE sequence={sequence}"
            ),
        ),
    ] {
        c.execute_batch("BEGIN IMMEDIATE").unwrap();
        c.execute_batch(&sql).unwrap();
        let result = check();
        assert_eq!(result, Err(Error("CORRUPT_STORE")), "{name}");
        c.execute_batch("ROLLBACK").unwrap();
        assert_eq!(task_proposals::controls::image(&c), baseline);
        assert_eq!(check(), Ok(()), "positive neighbor {name}");
        println!("OBSERVER_CORRUPTION {name}: {result:?}; rollback positive");
    }
    for field in [
        "evidence_cut",
        "dispatch_sequence",
        "operation_id",
        "previous_owner_generation",
    ] {
        let raw: Vec<u8> = c
            .query_row(
                "SELECT canonical_body FROM facts WHERE sequence=?1",
                [sequence],
                |r| r.get(0),
            )
            .unwrap();
        let mut body: Value = serde_json::from_slice(&raw).unwrap();
        body[field] = if field == "operation_id" {
            object!(
                "effect:sha256:0000000000000000000000000000000000000000000000000000000000000000"
            )
        } else {
            object!((cut + 10).to_string())
        };
        let raw = canonical(&body, &p).unwrap();
        c.execute_batch("BEGIN IMMEDIATE").unwrap();
        c.execute(
            "UPDATE facts SET canonical_body=?2,body_digest=?3 WHERE sequence=?1",
            params![sequence, raw, identity::blob_digest(&raw)],
        )
        .unwrap();
        assert_eq!(check(), Err(Error("CORRUPT_STORE")), "{field}");
        c.execute_batch("ROLLBACK").unwrap();
        assert_eq!(task_proposals::controls::image(&c), baseline);
        assert_eq!(check(), Ok(()));
        println!("OBSERVER_CORRUPTION rehashed {field}: CORRUPT_STORE; rollback positive");
    }
    let operation =
        read_operation::Operation::begin_at_root(&c, &p, &root, std::time::Instant::now()).unwrap();
    effects::validate_retention_inventory(&c, &p, cut).unwrap();
    let remaining = read_operation::remaining_work(&c);
    read_operation::step(&c, remaining).unwrap();
    let exhausted = effects::validate_retention_inventory(&c, &p, cut);
    // SQLite interruption may surface as STORAGE_IO internally; the installed
    // operation owns the exhaustion latch and the public error precedence.
    assert!(exhausted.is_err());
    assert_eq!(
        operation.finish(&c, exhausted),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(task_proposals::controls::image(&c), baseline);
    println!("OBSERVER_SHARED_BUDGET reached RESOURCE_LIMIT after valid proof; unchanged tables");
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
    let p = match std::env::var("RF_RETENTION_CHILD_PROFILE") {
        Ok(path) => flow_model::profile::parse(&std::fs::read(path).unwrap(), true).unwrap(),
        Err(_) => profile(),
    };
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
    // The parent's inspection snapshot stays open across a backup/restore
    // round trip. Its reader lifetime is a real Instant bound unrelated to the
    // kill boundaries, so widen only that reader's lifetime for a loaded host.
    let mut reader = profile();
    reader.payload["limits"]["reader_lifetime_ms"] =
        crate::test_profiles::FIXTURE_READER_LIFETIME_MS.into();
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
            .env("RF_RETENTION_CHILD_ROOT", &*path)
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
        let snapshot = Snapshot::open(&path, &reader).unwrap();
        let state = snapshot.blob_availability(&digest).unwrap();
        let output = backup_composition::destination(&path, phase);
        let before = image(&path, &p);
        let result = backup::backup(&path, &output, &p);
        if state["current_availability"] == "DELETING" {
            assert_eq!(result, Err(Error("UNSUPPORTED_BACKUP_SCOPE")), "{phase}");
            assert!(!output.exists());
        } else {
            result.unwrap();
            let restored = backup_composition::destination(&path, "kill-restored");
            restore::restore(&output, &restored, &p).unwrap();
            assert_eq!(
                Snapshot::open(&restored, &p)
                    .unwrap()
                    .blob_availability(&digest)
                    .unwrap()["current_availability"],
                state["current_availability"]
            );
        }
        assert_eq!(image(&path, &p), before);
        println!(
            "BACKUP_KILL_PHASE {phase} {} original tables unchanged",
            state["current_availability"]
        );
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
