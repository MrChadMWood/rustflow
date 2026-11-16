//! AUTHOR-owned negative authority controls on real V1 history. New-kind rows
//! below are deliberate corruptions, never a valid native2 recovery fixture.
use super::*;

fn fixture() -> (OperationalProfile, std::path::PathBuf) {
    use std::{fs, os::unix::fs::PermissionsExt, path::PathBuf};
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let source = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/store/workflow-members-one-reuse-meter-v2");
    let manifest: Value =
        serde_json::from_slice(&fs::read(source.join("manifest.json")).unwrap()).unwrap();
    let fixtures =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../ownlogs/authority-lane-fixtures");
    fs::create_dir_all(&fixtures).unwrap();
    let path = fixtures
        .canonicalize()
        .unwrap()
        .join(event_id("command").unwrap());
    fs::create_dir(&path).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
    for (name, metadata) in manifest["files"].as_object().unwrap() {
        assert!(!name.contains('/') && !name.contains(".."));
        let bytes = fs::read(source.join(name)).unwrap();
        assert_eq!(
            identity::blob_digest(&bytes),
            format!("sha256:{}", metadata["sha256"].as_str().unwrap())
        );
        assert_eq!(bytes.len() as u64, metadata["size_bytes"].as_u64().unwrap());
        fs::write(path.join(name), bytes).unwrap();
        fs::set_permissions(path.join(name), fs::Permissions::from_mode(0o600)).unwrap();
    }
    (p, path)
}

#[test]
fn author_new_lane_is_not_absence_or_a_warm_ordinary_terminal_fallback() {
    let (p, path) = fixture();
    let store = Store::open(&path, &p).unwrap();
    let c = &store.connection;
    let id: String = c
        .query_row(
            "SELECT command_id FROM workflows ORDER BY intended_sequence DESC LIMIT 1",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let op = read_operation::Operation::begin(c, &p, std::time::Instant::now()).unwrap();
    let original = workflows::outcome_shared(c, &p, &id).unwrap().unwrap();
    let initial = workflows::initial(c, &p, &id).unwrap().unwrap();
    let cut = publication::cut(c).unwrap();
    c.execute_batch("SAVEPOINT author_new_authority").unwrap();
    fact(
        c,
        cut + 1,
        &store.stamp,
        &id,
        GENERATIONS_KIND,
        &object!({}),
        &p,
    )
    .unwrap();
    assert_eq!(
        workflows::outcome_shared(c, &p, &id).unwrap_err(),
        Error("CORRUPT_STORE")
    );
    assert_eq!(
        PublicationAuthority::read(c, &p, &initial, &object!({}), &id, cut).err(),
        Some(Error("CORRUPT_STORE"))
    );
    assert_eq!(
        workflows::outcome(c, &p, &id).unwrap_err(),
        Error("CORRUPT_STORE")
    );
    c.execute_batch("ROLLBACK TO author_new_authority; RELEASE author_new_authority")
        .unwrap();
    assert_eq!(
        *workflows::outcome_shared(c, &p, &id).unwrap().unwrap(),
        *original
    );
    op.finish(c, Ok(())).unwrap();
}

#[test]
fn author_authority_without_any_workflow_intention_is_not_unknown_absence() {
    let (p, path) = fixture();
    let store = Store::open(&path, &p).unwrap();
    let c = &store.connection;
    let id = event_id("command").unwrap();
    let op = read_operation::Operation::begin(c, &p, std::time::Instant::now()).unwrap();
    assert!(workflows::initial(c, &p, &id).unwrap().is_none());
    let cut = publication::cut(c).unwrap();
    for kind in [KIND, GENERATIONS_KIND] {
        c.execute_batch("SAVEPOINT author_orphan_authority")
            .unwrap();
        fact(c, cut + 1, &store.stamp, &id, kind, &object!({}), &p).unwrap();
        assert_eq!(
            workflows::initial(c, &p, &id).unwrap_err(),
            Error("CORRUPT_STORE")
        );
        assert_eq!(
            workflows::outcome(c, &p, &id).unwrap_err(),
            Error("CORRUPT_STORE")
        );
        c.execute_batch("ROLLBACK TO author_orphan_authority; RELEASE author_orphan_authority")
            .unwrap();
    }
    assert!(workflows::initial(c, &p, &id).unwrap().is_none());
    op.finish(c, Ok(())).unwrap();
}
