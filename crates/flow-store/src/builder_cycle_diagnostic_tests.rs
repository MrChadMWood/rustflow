//! Real native fixture, in-process writer controls after Store/schema admission.
use super::*;
use flow_core::cycle_diagnostic::NativeCycleEvidence;
use std::{fs, os::unix::fs::PermissionsExt, path::PathBuf};

fn fixture() -> (OperationalProfile, PathBuf, Value) {
    let input = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/store/native-cycle-diagnostic-v1");
    let p =
        flow_model::profile::parse(&fs::read(input.join("profile.json")).unwrap(), true).unwrap();
    let manifest: Value =
        serde_json::from_slice(&fs::read(input.join("manifest.json")).unwrap()).unwrap();
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../target")
        .canonicalize()
        .unwrap()
        .join(format!("cycle-writer-{}", event_id("command").unwrap()));
    fs::create_dir(&path).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
    for (name, item) in manifest["files"].as_object().unwrap() {
        assert!(!name.contains('/') && !name.contains(".."));
        let bytes = fs::read(input.join(name)).unwrap();
        assert_eq!(
            identity::blob_digest(&bytes),
            format!("sha256:{}", item["sha256"].as_str().unwrap())
        );
        assert_eq!(bytes.len() as u64, item["size_bytes"].as_u64().unwrap());
        fs::write(path.join(name), bytes).unwrap();
        fs::set_permissions(path.join(name), fs::Permissions::from_mode(0o600)).unwrap();
    }
    let candidate: Value =
        serde_json::from_slice(&fs::read(input.join("candidate.json")).unwrap()).unwrap();
    (p, path, candidate)
}

fn proof(
    path: &std::path::Path,
    p: &OperationalProfile,
    candidate: &Value,
    report: &Value,
) -> NativeCycleEvidence {
    let c = Connection::open(path.join("metadata.sqlite")).unwrap();
    let root_raw: Vec<u8> = c
        .query_row(
            "SELECT canonical_body FROM records WHERE record_id=?1",
            [candidate["source_id"].as_str().unwrap()],
            |row| row.get(0),
        )
        .unwrap();
    let record: Value = serde_json::from_slice(&root_raw).unwrap();
    let name = format!(
        "source-{}.utf8",
        record["original_digest"]
            .as_str()
            .unwrap()
            .strip_prefix("sha256:")
            .unwrap()
    );
    let root = flow_model::source::CapturedSource::capture(
        &fs::read(path.join(name)).unwrap(),
        "python",
        record["capture_policy_id"].as_str().unwrap(),
        p.limits,
        p.limit("source_bytes").unwrap(),
    )
    .unwrap();
    let mapping = object!({"schema_version":1,"record_type":"source_map","record_id":identity::content_id("source_map",&candidate["source_map"],p.limits).unwrap(),"payload":candidate["source_map"]});
    NativeCycleEvidence::capture(&candidate["definition"], &mapping, &root, p)
        .unwrap()
        .0
        .bind_report(report, p)
        .unwrap()
}

fn original(store: &Store<'_>) -> Value {
    let raw: Vec<u8> = store
        .connection
        .query_row(
            "SELECT canonical_body FROM facts WHERE kind='SOURCE_COMMAND_REJECTED'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    serde_json::from_slice(&raw).unwrap()
}

fn original_writer<'p>(path: &std::path::Path, p: &'p OperationalProfile) -> Store<'p> {
    // Re-enter the fixture's original native writer cut, not product recovery
    // (Store::open correctly advances generation and refuses old-owner writes).
    // The disposable copy still has a real exclusive Owner/content guard and
    // native schema/header checks; no persisted authorization fact is relabeled.
    admit(p).unwrap();
    let root = Root::open(path, false).unwrap();
    let owner = Owner::acquire(&root, false).unwrap();
    owner.verify(&root).unwrap();
    let guard = ContentGuard::shared(&root, false).unwrap();
    let connection = sqlite::connect(&root.sqlite_path().unwrap(), p, true, false).unwrap();
    sqlite::validate_schema(&connection).unwrap();
    check_header(&connection, &header(&root, p).unwrap().unwrap(), p).unwrap();
    let current = stamp(&connection).unwrap();
    Store {
        connection,
        _guard: guard,
        _owner: owner,
        root,
        profile: p,
        stamp: current,
        owner_started: std::time::Instant::now(),
    }
}

fn rewind_test_copy(store: &Store<'_>) {
    // The native fixture's last two events are exactly proof + terminal. Restore
    // its genuine qualified pre-rejection cut in this disposable test copy only.
    let first: i64 = store
        .connection
        .query_row(
            "SELECT sequence FROM facts WHERE kind='SOURCE_CYCLE_DIAGNOSTIC_INSTALLED'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    store
        .connection
        .execute(
            "UPDATE source_commands SET terminal_sequence=NULL WHERE terminal_sequence>=?1",
            [first],
        )
        .unwrap();
    store
        .connection
        .execute(
            "DELETE FROM read_projection_versions WHERE valid_from>=?1",
            [first],
        )
        .unwrap();
    store
        .connection
        .execute(
            "UPDATE read_projection_versions SET valid_to=NULL WHERE valid_to>=?1",
            [first],
        )
        .unwrap();
    store
        .connection
        .execute("DELETE FROM facts WHERE sequence>=?1", [first])
        .unwrap();
    store
        .connection
        .execute(
            "UPDATE workspace_header SET last_sequence=?1 WHERE singleton=1",
            [first - 1],
        )
        .unwrap();
}

#[test]
fn native_cycle_evidence_writer_retry_conflict_and_failed_installation_are_immutable() {
    let (p, path, candidate) = fixture();
    let mut store = original_writer(&path, &p);
    let terminal = original(&store);
    let id = terminal["command"]["command_id"].as_str().unwrap();
    let evidence = proof(&path, &p, &candidate, &terminal["diagnostic"]);
    let before = state(&store.connection).unwrap();
    assert_eq!(
        store
            .reject_source_builder_with_cycle(
                id,
                "NATIVE_DEFINITION",
                terminal["diagnostic"].clone(),
                terminal["process_receipt"].clone(),
                Some(evidence)
            )
            .unwrap(),
        terminal
    );
    assert_eq!(state(&store.connection).unwrap(), before);
    assert_eq!(
        store
            .reject_source_builder(
                id,
                "NATIVE_DEFINITION",
                terminal["diagnostic"].clone(),
                terminal["process_receipt"].clone()
            )
            .unwrap_err(),
        Error("SOURCE_REJECTION_CONFLICT")
    );
    assert_eq!(state(&store.connection).unwrap(), before);

    rewind_test_copy(&store);
    let before = state(&store.connection).unwrap();
    // TEMP only: schema checks have already admitted the original catalogue.
    // Damage the installed proof inside the actual native writer transaction.
    store.connection.execute_batch("CREATE TEMP TRIGGER damage_cycle_install AFTER INSERT ON facts WHEN NEW.kind='SOURCE_CYCLE_DIAGNOSTIC_INSTALLED' BEGIN UPDATE facts SET body_digest='damaged' WHERE sequence=NEW.sequence; END").unwrap();
    let evidence = proof(&path, &p, &candidate, &terminal["diagnostic"]);
    assert_eq!(
        store
            .reject_source_builder_with_cycle(
                id,
                "NATIVE_DEFINITION",
                terminal["diagnostic"].clone(),
                terminal["process_receipt"].clone(),
                Some(evidence)
            )
            .unwrap_err(),
        Error("CORRUPT_STORE")
    );
    assert_eq!(state(&store.connection).unwrap(), before);
    assert_eq!(store.connection.query_row("SELECT count(*) FROM facts WHERE kind IN ('SOURCE_COMMAND_REJECTED','SOURCE_CYCLE_DIAGNOSTIC_INSTALLED')",[],|row|row.get::<_,i64>(0)).unwrap(),0);
    store
        .connection
        .execute_batch("DROP TRIGGER damage_cycle_install")
        .unwrap();
    let evidence = proof(&path, &p, &candidate, &terminal["diagnostic"]);
    store
        .reject_source_builder_with_cycle(
            id,
            "NATIVE_DEFINITION",
            terminal["diagnostic"].clone(),
            terminal["process_receipt"].clone(),
            Some(evidence),
        )
        .unwrap();
    assert_eq!(store.connection.query_row("SELECT count(*) FROM facts WHERE kind IN ('SOURCE_COMMAND_REJECTED','SOURCE_CYCLE_DIAGNOSTIC_INSTALLED')",[],|row|row.get::<_,i64>(0)).unwrap(),2);
}

#[test]
fn cycle_proof_never_substitutes_for_qualified_native_launch_receipt() {
    let (p, path, candidate) = fixture();
    let mut store = original_writer(&path, &p);
    let terminal = original(&store);
    rewind_test_copy(&store);
    let before = state(&store.connection).unwrap();
    let mut process = terminal["process_receipt"].clone();
    process["observed_exit"]["exit_code"] = object!(42);
    let evidence = proof(&path, &p, &candidate, &terminal["diagnostic"]);
    assert_eq!(
        store
            .reject_source_builder_with_cycle(
                terminal["command"]["command_id"].as_str().unwrap(),
                "NATIVE_DEFINITION",
                terminal["diagnostic"].clone(),
                process,
                Some(evidence)
            )
            .unwrap_err(),
        Error("CORRUPT_STORE")
    );
    assert_eq!(state(&store.connection).unwrap(), before);
    assert_eq!(store.connection.query_row("SELECT count(*) FROM facts WHERE kind IN ('SOURCE_COMMAND_REJECTED','SOURCE_CYCLE_DIAGNOSTIC_INSTALLED')",[],|row|row.get::<_,i64>(0)).unwrap(),0);
}
