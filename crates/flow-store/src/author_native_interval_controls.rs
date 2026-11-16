//! Direct controls for borrowing whole allocations from a live native interval.
use super::*;

#[test]
#[ignore = "requires a private genuine writer fixture from the owned recorder"]
fn whole_allocation_borrow_preserves_profile_payload_and_operation_cut() {
    let path = std::env::var("INDEPENDENT_NATIVE2_FIXTURE").unwrap();
    let p = flow_model::profile::parse(
        &std::fs::read(std::env::var("INDEPENDENT_NATIVE2_PROFILE").unwrap()).unwrap(),
        true,
    )
    .unwrap();
    let snapshot = Snapshot::open(Path::new(&path), &p).unwrap();
    let c = &snapshot.connection;
    let workflow: String = c
        .query_row("SELECT command_id FROM workflows", [], |row| row.get(0))
        .unwrap();
    let command: String = c
        .query_row(
            "SELECT entity_id FROM facts WHERE kind='WORKFLOW_EXPANSION_CHILD_ALLOCATED'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let operation = snapshot.read_operation().unwrap();
    let (initial, scope) =
        expansion_publication::load_workflow_context(c, &p, &snapshot._root, &workflow).unwrap();
    assert!(scope.is_some());
    let actual = expansion_children::read_child_with_initial(c, &p, &command, &initial)
        .unwrap()
        .unwrap();
    let borrowed = expansion_publication::contextual_allocation(c, &p, &command)
        .unwrap()
        .unwrap();
    assert_eq!(*actual, *borrowed);
    let mut changed = (*actual).clone();
    changed["child"]["task"]["configuration"] = object!({"substituted":true});
    let changed =
        read_operation::ReadValue::with_size_bound(changed, actual.encoded_bytes().unwrap());
    assert!(
        expansion_publication::checked_allocation_static(
            c,
            &p,
            &workflow,
            &initial["construction"]["definition"],
            &changed,
        )
        .unwrap()
        .is_none()
    );
    let mut other = p.clone();
    other.query_rows += 1;
    assert_eq!(other.profile_id, p.profile_id);
    assert_eq!(
        expansion_publication::contextual_allocation(c, &other, &command)
            .unwrap_err()
            .0,
        "PROFILE_CONFLICT"
    );
    drop(scope);
    operation.finish(c, Ok(())).unwrap();
    let next = snapshot.read_operation().unwrap();
    assert!(
        expansion_publication::contextual_allocation(c, &p, &command)
            .unwrap()
            .is_none()
    );
    next.finish(c, Ok(())).unwrap();
}
