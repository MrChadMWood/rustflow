//! AUTHOR controls consuming a private copy of a genuine public native2 history.
use super::*;

#[test]
#[ignore = "requires AUTHOR_M7_FIXTURE and AUTHOR_M7_PROFILE from the fresh writer recipe"]
fn native2_static_dependency_rejects_scope_changes_and_rollback() {
    let path = std::env::var("AUTHOR_M7_FIXTURE").unwrap();
    let p = flow_model::profile::parse(
        &std::fs::read(std::env::var("AUTHOR_M7_PROFILE").unwrap()).unwrap(),
        true,
    )
    .unwrap();
    let root = Root::open(Path::new(&path), false).unwrap();
    let c = Connection::open(root.sqlite_path().unwrap()).unwrap();
    let workflow: String = c
        .query_row("SELECT command_id FROM workflows", [], |row| row.get(0))
        .unwrap();
    let operation =
        read_operation::Operation::begin_at_root(&c, &p, &root, std::time::Instant::now()).unwrap();
    let initial = workflows::initial(&c, &p, &workflow).unwrap().unwrap();
    assert_eq!(
        initial["construction"]["definition"]["payload"]["keyed_expansions"]["format_version"],
        2
    );
    assert!(initial.generation_readiness(&c, &p).unwrap().is_some());
    for field in 0..4 {
        let mut wrong = p.clone();
        match field {
            0 => wrong.query_rows += 1,
            1 => wrong.query_bytes += 1,
            2 => wrong.target_identity.push('x'),
            _ => wrong.limits.nodes += 1,
        }
        assert_eq!(
            initial.generation_readiness(&c, &wrong).unwrap_err().0,
            "PROFILE_CONFLICT"
        );
    }
    let other = Connection::open(root.sqlite_path().unwrap()).unwrap();
    assert_eq!(
        initial.generation_readiness(&other, &p).unwrap_err().0,
        "INVALID_READ_OPERATION"
    );
    // A rolled-back negative edit leaves the SQL cut and row bytes unchanged,
    // but total_changes must invalidate the actual admitted dependency.
    c.execute_batch("SAVEPOINT author_negative; UPDATE facts SET entity_id=entity_id WHERE sequence=1; ROLLBACK TO author_negative; RELEASE author_negative;").unwrap();
    assert_eq!(
        initial.generation_readiness(&c, &p).unwrap_err().0,
        "CORRUPT_STORE"
    );
    operation.finish(&c, Ok(())).unwrap();
    let next =
        read_operation::Operation::begin_at_root(&c, &p, &root, std::time::Instant::now()).unwrap();
    assert_eq!(
        initial.generation_readiness(&c, &p).unwrap_err().0,
        "INVALID_READ_OPERATION"
    );
    next.finish(&c, Ok(())).unwrap();
}

#[test]
#[ignore = "requires a private genuine AUTHOR_M7_FIXTURE and AUTHOR_M7_PHYSICAL_CASE"]
fn native2_held_context_rechecks_physical_file() {
    let path = std::env::var("AUTHOR_M7_FIXTURE").unwrap();
    let p = flow_model::profile::parse(
        &std::fs::read(std::env::var("AUTHOR_M7_PROFILE").unwrap()).unwrap(),
        true,
    )
    .unwrap();
    let snapshot = Snapshot::open(Path::new(&path), &p).unwrap();
    let c = &snapshot.connection;
    let workflow: String = c
        .query_row("SELECT command_id FROM workflows", [], |row| row.get(0))
        .unwrap();
    let operation = snapshot.read_operation().unwrap();
    let (initial, guard) =
        expansion_publication::load_workflow_context(c, &p, &snapshot._root, &workflow).unwrap();
    assert!(guard.is_some());
    let result: Vec<u8> = c
        .query_row(
            "SELECT canonical_body FROM records WHERE domain='result'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let result: Value = serde_json::from_slice(&result).unwrap();
    let digest = result["payload"]["blob_digest"]
        .as_str()
        .unwrap()
        .strip_prefix("sha256:")
        .unwrap();
    let blob = Path::new(&path).join(format!("blob-{digest}"));
    let bytes = std::fs::read(&blob).unwrap();
    match std::env::var("AUTHOR_M7_PHYSICAL_CASE").unwrap().as_str() {
        "mutation" => {
            let mut changed = bytes.clone();
            changed[0] ^= 1;
            std::fs::write(&blob, changed).unwrap();
        }
        "replacement" => {
            let other = blob.with_extension("author-replacement");
            let mut changed = bytes.clone();
            changed[0] ^= 1;
            std::fs::write(&other, changed).unwrap();
            std::fs::rename(&other, &blob).unwrap();
        }
        "truncation" => std::fs::write(&blob, &bytes[..bytes.len() - 1]).unwrap(),
        _ => panic!("unknown physical case"),
    }
    let error = expansion_publication::enter_cohort_workflow(c, &p, &snapshot._root, &initial)
        .err()
        .expect("held context must not authorize changed FILE");
    println!("AUTHOR_HELD_PHYSICAL_REFUSAL {}", error.0);
    assert_ne!(
        error.0, "RESOURCE_LIMIT",
        "must reach the physical gate, not merely exhaust work"
    );
    drop(guard);
    operation.finish(c, Ok(())).unwrap();
}
