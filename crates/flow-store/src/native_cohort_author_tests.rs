//! AUTHOR-owned lower-boundary controls, not independent native2 qualification.
//! No native2 initial/history factory, SQL positive, or execution-fence bypass.
use super::*;

#[test]
fn cohort_slot_receipt_has_a_separate_closed_mapped_field_contract() {
    assert_eq!(
        ReceiptOperation::decode("reserve_workflow_expansion_cohort_template"),
        ReceiptOperation::MappedFields(&[
            "kind",
            "intent_id",
            "record_id",
            "workflow_id",
            "task_path",
            "plan_digest",
            "cohort_index",
            "incarnation",
            "owner_generation",
            "committed_sequence",
        ]),
    );
    assert_eq!(
        ReceiptOperation::decode("reserve_workflow_expansion_template"),
        ReceiptOperation::MappedFields(&[
            "intent_id",
            "record_id",
            "workflow_id",
            "task_path",
            "incarnation",
            "owner_generation",
            "committed_sequence",
        ]),
    );
    for unknown in [
        "reserve_workflow_expansion_cohort_template2",
        "reserve_workflow_expansion_cohort_template\0",
        "reserve_workflow_expansion_cohort_template ",
    ] {
        assert_eq!(ReceiptOperation::decode(unknown), ReceiptOperation::Unknown);
    }
}

#[test]
fn new_slot_operation_cannot_borrow_the_undeclared_task_namespace_exception() {
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let fixtures =
        std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../ownlogs/author-fixtures");
    std::fs::create_dir_all(&fixtures).unwrap();
    let root = fixtures
        .canonicalize()
        .unwrap()
        .join(event_id("command").unwrap());
    initialize(&root, &event_id("command").unwrap(), &p).unwrap();
    let store = Store::open(&root, &p).unwrap();
    let image = || {
        store.connection.query_row(
            "SELECT last_sequence,record_count,(SELECT count(*) FROM intents),(SELECT count(*) FROM facts) FROM workspace_header WHERE singleton=1",
            [], |row| Ok((row.get::<_, i64>(0)?,row.get::<_, i64>(1)?,row.get::<_, i64>(2)?,row.get::<_, i64>(3)?)),
        ).unwrap()
    };
    let before = image();
    let id = event_id("command").unwrap();
    let digest = identity::blob_digest(b"author namespace negative");
    let stamp = store.stamp();
    // These deliberately do not reach slot-body acceptance: absent native role
    // authority must refuse before any optional body can supply permission.
    for body in [
        Value::Null,
        object!({}),
        object!({"kind":"WORKFLOW_EXPANSION_COHORT_TEMPLATE_SLOT:2"}),
    ] {
        let original = body.clone();
        let operation =
            read_operation::Operation::begin(&store.connection, &p, std::time::Instant::now())
                .unwrap();
        let result = prepare_receipt(
            &store.connection,
            Intent {
                id: &id,
                operation: "reserve_workflow_expansion_cohort_template",
                request_digest: &digest,
            },
            &stamp.incarnation,
            before.0 + 1,
            &body,
            &p,
        )
        .map(|_| ());
        assert_eq!(
            operation.finish(&store.connection, result),
            Err(Error("DECLARED_EXPANSION_ROLE_MISMATCH"))
        );
        assert_eq!(body, original);
        assert_eq!(image(), before);
    }
}
