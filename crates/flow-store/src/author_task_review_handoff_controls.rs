//! AUTHOR supplement using a private genuine writer history, never a proof factory.
use super::*;

#[test]
#[ignore = "requires a private INDEPENDENT_NATIVE2_FIXTURE and profile from the recorder"]
fn exact_static_allocation_handoff_rejects_same_id_changed_definition() {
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
    let body = expansion_children::read_child_with_initial(c, &p, &command, &initial)
        .unwrap()
        .unwrap();
    let definition = &initial["construction"]["definition"];
    let proof =
        expansion_publication::checked_allocation_static(c, &p, &workflow, definition, &body)
            .unwrap()
            .unwrap();
    assert_eq!(*proof, *body);
    let mut changed = definition.clone();
    changed["payload"]["dag_id"] = "different_but_same_offered_record_id".into();
    assert_eq!(changed["record_id"], definition["record_id"]);
    assert_ne!(&changed, definition);
    assert_eq!(
        expansion_publication::checked_allocation_static(c, &p, &workflow, &changed, &body)
            .unwrap_err()
            .0,
        "CORRUPT_STORE"
    );
    drop(scope);
    operation.finish(c, Ok(())).unwrap();
}
