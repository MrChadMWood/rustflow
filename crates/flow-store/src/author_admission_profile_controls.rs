//! AUTHOR supplement for ordinary immutable-profile reuse, not admission authority.
use super::*;
use std::time::Instant;

#[test]
#[ignore = "requires a private genuine-writer fixture and its profile"]
fn whole_profile_owner_is_operation_local_and_sql_rollback_sensitive() {
    let path = std::env::var("INDEPENDENT_NATIVE2_FIXTURE").unwrap();
    let profile = flow_model::profile::parse(
        &std::fs::read(std::env::var("INDEPENDENT_NATIVE2_PROFILE").unwrap()).unwrap(),
        true,
    )
    .unwrap();
    let snapshot = Snapshot::open(Path::new(&path), &profile).unwrap();
    let connection = Connection::open(Path::new(&path).join("metadata.sqlite")).unwrap();
    let c = &connection;
    let operation =
        read_operation::Operation::begin_at_root(c, &profile, &snapshot._root, Instant::now())
            .unwrap();
    let workflow: String = c
        .query_row("SELECT command_id FROM workflows", [], |row| row.get(0))
        .unwrap();
    let (_, guard) =
        expansion_publication::load_workflow_context(c, &profile, &snapshot._root, &workflow)
            .unwrap();
    assert!(guard.is_some());
    let context = read_operation::cohort_context(c).unwrap().unwrap();
    let origin = read_operation::CohortOrigin::capture(c, &profile, &snapshot._root).unwrap();
    let owner = context.profile_owner(c).unwrap();
    assert!(read_operation::same_profile(&owner, &profile));
    origin.check_profile(c, &owner).unwrap();
    let mut different = (*owner).clone();
    different.query_bytes -= 1;
    assert_eq!(different.profile_id, owner.profile_id);
    assert_eq!(
        origin.check_profile(c, &different).unwrap_err().0,
        "PROFILE_CONFLICT"
    );
    // A same-cut rollback is not an unchanged SQL observation. Only a negative
    // mutation of a private genuine history is used; no positive SQL fixtures.
    c.execute_batch("SAVEPOINT author_profile_scope; UPDATE workspace_header SET last_sequence=last_sequence WHERE singleton=1; ROLLBACK TO author_profile_scope; RELEASE author_profile_scope;").unwrap();
    assert!(origin.check_profile(c, &owner).is_err());
    assert!(context.profile_owner(c).is_err());
    drop(guard);
    drop(operation);
    let later =
        read_operation::Operation::begin_at_root(c, &profile, &snapshot._root, Instant::now())
            .unwrap();
    assert!(origin.profile_owner(c).is_err());
    assert!(context.profile_owner(c).is_err());
    assert!(origin.check_profile(c, &owner).is_err());
    later.finish(c, Ok(())).unwrap();
}
