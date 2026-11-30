use super::super::local_preview::{NAMESPACE, PreviewRepair, PreviewRerunTask, PreviewRetained};
use super::*;
use crate::test_scratch::Scratch;
use flow_model::{
    identity::blob_digest,
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};

fn linked_plan() -> PreviewRerun {
    let bundle = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Bool(false)),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    PreviewRerun {
        parent: Deployment {
            namespace: NAMESPACE.into(),
            incarnation: "9b5689d511725bce3d5c6789b476370a".into(),
        },
        parent_revision: blob_digest(b"parent graph"),
        tasks: vec![
            PreviewRerunTask {
                name: "b".into(),
                source_inputs: blob_digest(b"b parent inputs"),
                predecessors: vec![],
                retry: Some(RetryPolicy { delay_ms: 10 }),
                retained: [(
                    "a".into(),
                    PreviewRetained {
                        commit: "preview:0123456789abcdef0123456789abcdef".into(),
                        outcome: bundle.outcome_digest(),
                        value: false.into(),
                    },
                )]
                .into(),
            },
            PreviewRerunTask {
                name: "c".into(),
                source_inputs: blob_digest(b"c parent inputs"),
                predecessors: vec!["b".into()],
                retry: None,
                retained: Default::default(),
            },
        ],
        repair: None,
    }
}

#[test]
fn target_rejects_repair_of_omitted_task_and_persists_selected_repair() {
    let scratch = Scratch::new("preview-rerun-repair-target");
    let path = scratch.path().join("target.db");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let mut plan = linked_plan();
    plan.repair = Some(PreviewRepair {
        // A is a retained predecessor, not a selected invocation.
        task: "a".into(),
        source_digest: blob_digest(b"def b():\n    return 1\n"),
    });
    assert!(matches!(
        store.submit_local_preview_rerun(&plan),
        Err(CommandError::Rejected(Rejection::Invalid)),
    ));
    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    assert_eq!(reader.ready(None, 2).unwrap().scanned, 0);
    assert!(reader.local_preview_rerun_link().unwrap().is_none());

    plan.repair.as_mut().unwrap().task = "b".into();
    store.submit_local_preview_rerun(&plan).unwrap();
    assert_eq!(reader.local_preview_rerun_link().unwrap(), Some(plan));
}

#[test]
fn graph_rolls_back_on_link_insert_failure_then_restores_passively() {
    let scratch = Scratch::new("preview-rerun-atomic-target");
    let path = scratch.path().join("target.db");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    let plan = linked_plan();
    store
        .conn
        .execute_batch(
            "CREATE TEMP TRIGGER abort_link BEFORE INSERT ON main.preview_rerun_link
             WHEN (SELECT count(*) FROM invocation) = 2
             BEGIN SELECT RAISE(ABORT, 'link deliberately aborted'); END;",
        )
        .unwrap();
    assert!(matches!(
        store.submit_local_preview_rerun(&plan),
        Err(CommandError::Sqlite(rusqlite::Error::SqliteFailure(_, Some(message))))
            if message == "link deliberately aborted"
    ));
    assert_eq!(reader.ready(None, 2).unwrap().scanned, 0);
    assert!(reader.local_preview_rerun_link().unwrap().is_none());

    store.conn.execute_batch("DROP TRIGGER abort_link").unwrap();
    store.submit_local_preview_rerun(&plan).unwrap();
    let invocations = plan.invocations().unwrap();
    assert_eq!(
        reader.ready(None, 2).unwrap().ready,
        [invocations[0].id.clone()]
    );
    assert_ne!(invocations[0].id.revision, plan.parent_revision);
    assert_eq!(invocations[0].definition, plan.revision().unwrap());
    assert!(matches!(
        store.submit_local_preview_rerun(&plan),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));

    let expected = serde_json::to_vec(&plan).unwrap();
    let assert_link = |store: &SqliteTaskStore| {
        let link = store.local_preview_rerun_link().unwrap().unwrap();
        assert_eq!(serde_json::to_vec(&link).unwrap(), expected);
    };
    assert_link(&reader);
    store.deactivate().unwrap();
    let copy = scratch.path().join("inactive.db");
    let mut restored = SqliteTaskStore::restore_inactive(&path, &copy).unwrap();
    assert_link(&restored);
    let active = restored.activate_restored().unwrap();
    assert_ne!(active.incarnation, plan.parent.incarnation);
    assert_link(&SqliteTaskStore::open_read_only(&copy).unwrap());
}

#[test]
fn passive_and_restore_reject_target_pin_drift() {
    let scratch = Scratch::new("preview-rerun-drift");
    let path = scratch.path().join("target.db");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let plan = linked_plan();
    store.submit_local_preview_rerun(&plan).unwrap();
    let revised_inputs = blob_digest(b"changed input pin");
    store
        .conn
        .execute(
            "UPDATE invocation SET inputs = ?1 WHERE task = 'b'",
            [revised_inputs],
        )
        .unwrap();
    // The link remains structurally valid, but does not describe this graph.
    assert!(read_link(&store.conn).unwrap().is_some());
    assert!(matches!(
        store.local_preview_rerun_link(),
        Err(CommandError::Format)
    ));
    store.deactivate().unwrap();
    let copy = scratch.path().join("inactive.db");
    assert!(matches!(
        SqliteTaskStore::restore_inactive(&path, &copy),
        Err(CommandError::Format)
    ));
    assert!(!copy.exists());
}

#[test]
fn rerun_refuses_the_parent_and_an_occupied_target() {
    let scratch = Scratch::new("preview-rerun-nonfresh");
    let path = scratch.path().join("target.db");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let mut plan = linked_plan();
    plan.parent = store.deployment().clone();
    assert!(matches!(
        store.submit_local_preview_rerun(&plan),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    assert!(store.local_preview_rerun_link().unwrap().is_none());
    assert_eq!(store.ready(None, 2).unwrap().scanned, 0);

    let plan = linked_plan();
    let root = &plan.invocations().unwrap()[0];
    store.submit_preview_retry(root, &[], None).unwrap();
    assert!(matches!(
        store.submit_local_preview_rerun(&plan),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(store.local_preview_rerun_link().unwrap().is_none());
    assert_eq!(
        store.ready(None, 2).unwrap().ready.as_slice(),
        std::slice::from_ref(&root.id)
    );
}

#[test]
fn passive_lookup_distinguishes_missing_history_from_bad_payload() {
    let scratch = Scratch::new("preview-rerun-bad-history");
    let general =
        SqliteTaskStore::initialize(&scratch.path().join("general.db"), "general").unwrap();
    assert!(general.local_preview_rerun_link().unwrap().is_none());

    let path = scratch.path().join("unlinked.db");
    let mut unlinked = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let mut original = linked_plan().invocations().unwrap().remove(0);
    original.id.revision = blob_digest(b"original unlinked preview");
    original.definition.clone_from(&original.id.revision);
    unlinked.submit_preview_retry(&original, &[], None).unwrap();
    unlinked
        .conn
        .execute_batch("DROP TABLE preview_rerun_link")
        .unwrap();
    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    assert!(reader.local_preview_rerun_link().unwrap().is_none());
    unlinked.deactivate().unwrap();
    let copy = scratch.path().join("unlinked-inactive.db");
    let restored = SqliteTaskStore::restore_inactive(&path, &copy).unwrap();
    assert!(restored.local_preview_rerun_link().unwrap().is_none());
    assert_eq!(restored.local_preview_snapshot().unwrap().len(), 1);

    let mut linked =
        SqliteTaskStore::initialize(&scratch.path().join("linked.db"), NAMESPACE).unwrap();
    linked.submit_local_preview_rerun(&linked_plan()).unwrap();
    linked
        .conn
        .execute_batch("UPDATE preview_rerun_link SET plan = X'7B7D'")
        .unwrap();
    assert!(matches!(
        linked.local_preview_rerun_link(),
        Err(CommandError::Format)
    ));
    linked
        .conn
        .execute_batch("PRAGMA ignore_check_constraints = ON")
        .unwrap();
    linked
        .conn
        .execute(
            "UPDATE preview_rerun_link SET plan = zeroblob(?1)",
            [MAX_LINK_BYTES as i64 + 1],
        )
        .unwrap();
    assert!(matches!(
        linked.local_preview_rerun_link(),
        Err(CommandError::Format)
    ));
}
