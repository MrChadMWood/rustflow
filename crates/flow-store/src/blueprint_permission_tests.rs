//! Permission-delegate negative control over genuine native construction/admission.
use super::*;

#[test]
#[ignore = "requires a fresh completed native blueprint fixture and its exact profile"]
fn permission_rechecks_generation_of_exact_retained_validator_subject() {
    use std::{fs, path::PathBuf, time::Instant};
    let path = PathBuf::from(std::env::var("RUSTFLOW_BLUEPRINT_PERMISSION_FIXTURE").unwrap());
    let p = flow_model::profile::parse(
        &fs::read(std::env::var("RUSTFLOW_BLUEPRINT_PERMISSION_PROFILE").unwrap()).unwrap(),
        true,
    )
    .unwrap();
    let root = Root::open(&path, false).unwrap();
    let _owner = Owner::acquire(&root, false).unwrap();
    let _content = ContentGuard::shared(&root, false).unwrap();
    let descriptor = header(&root, &p).unwrap().unwrap();
    let c = sqlite::connect(&root.sqlite_path().unwrap(), &p, true, false).unwrap();
    sqlite::validate_schema(&c).unwrap();
    check_header(&c, &descriptor).unwrap();
    let operation =
        read_operation::Operation::begin_at_root(&c, &p, &root, Instant::now()).unwrap();
    let id: String = c
        .query_row(
            "SELECT command_id FROM runtime_admissions ORDER BY committed_sequence LIMIT 1",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let admission = runtime_admissions::load(&c, &p, &id).unwrap().unwrap();
    assert!(admission["context"].get("blueprint_validation").is_some());
    let mut owner = stamp(&c).unwrap();
    on_permission(&c, &p, &owner, &admission).unwrap();
    // Inject the new authoritative owner stamp at the actual delegate boundary.
    // This is not a claim that an active writer's OS owner lock was stolen.
    owner.generation += 1;
    assert_eq!(
        on_permission(&c, &p, &owner, &admission),
        Err(Error("STALE_BLUEPRINT_VALIDATION_AUTHORIZATION"))
    );
    operation.finish(&c, Ok(())).unwrap();
}
