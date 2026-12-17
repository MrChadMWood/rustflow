use super::super::local_preview::{NAMESPACE, PreviewRepair, PreviewRerunTask, PreviewRetained};
use super::*;
use crate::test_scratch::Scratch;
use flow_model::{
    artifact_ref::ArtifactRef,
    identity::blob_digest,
    ordinary_object::{CodecId, ObjectCodec, ObjectPlan},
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
                retry: Some(RetryPolicy::fixed(10)),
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
        artifacts: false,
        recomputed: Default::default(),
        asset_selection: None,
        objects: None,
        supplied_inputs: None,
        named_input: None,
    }
}

#[test]
fn live_link_and_retry_proofs_refuse_keyed_marker_without_attachment() {
    let scratch = Scratch::new("preview-rerun-unattached-keyed-marker");
    let path = scratch.path().join("target.db");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let link = linked_plan();
    store.submit_local_preview_rerun(&link).unwrap();
    let read = SqliteTaskStore::open_read_only(&path).unwrap();
    let root = &link.invocations().unwrap()[0];
    let retry = link.tasks[0].retry;
    assert_eq!(read.local_preview_rerun_link().unwrap(), Some(link));
    read.verify_preview_retry(root, &[], retry).unwrap();

    store
        .conn
        .pragma_update(
            None,
            "user_version",
            crate::native_task::keyed_children::VERSION,
        )
        .unwrap();
    let link_read = read.local_preview_rerun_link();
    let retry_read = read.verify_preview_retry(root, &[], retry);
    assert!(
        matches!(link_read, Err(CommandError::Format))
            && matches!(retry_read, Err(CommandError::Format)),
        "inconsistent keyed format returned link {link_read:?}, retry proof {retry_read:?}"
    );
}

#[test]
fn linked_json_pins_one_contract_and_closes_the_native_graph() {
    let scratch = Scratch::new("preview-rerun-json-target");
    let path = scratch.path().join("target.db");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let mut link = linked_plan();
    let assert_empty = |store: &SqliteTaskStore| {
        // Public inspection deliberately refuses an uninitialized preview graph.
        assert!(matches!(
            store.local_preview_snapshot(),
            Err(CommandError::Format)
        ));
        assert_eq!(
            store
                .conn
                .query_row("SELECT count(*) FROM invocation", [], |row| row
                    .get::<_, u32>(0))
                .unwrap(),
            0
        );
        assert!(store.local_preview_rerun_link().unwrap().is_none());
    };
    let codec = ObjectCodec {
        id: CodecId::Json,
        version: 1,
        max_bytes: 16384,
        module: None,
    };
    link.objects = Some(ObjectPlan {
        outputs: [("a".into(), codec.clone()), ("b".into(), codec)].into(),
    });
    link.tasks[0].retry = None;
    let pin = link.tasks[0].retained.get_mut("a").unwrap();
    let reference = ArtifactRef::local(NAMESPACE, &blob_digest(b"fixture"), 8192).unwrap();
    let result = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Artifact(reference.clone())),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    pin.value = reference.to_value();
    pin.outcome = result.outcome_digest();
    let mut invalid = link.clone();
    invalid
        .objects
        .as_mut()
        .unwrap()
        .outputs
        .get_mut("a")
        .unwrap()
        .max_bytes = 8191;
    assert!(store.submit_local_preview_rerun(&invalid).is_err());
    assert_empty(&store);

    // Pickle requires the original DATA bindings and admission fence; the
    // legacy receipt-only form accepted for JSON cannot launch this decoder.
    let mut unsealed = link.clone();
    unsealed
        .objects
        .as_mut()
        .unwrap()
        .outputs
        .get_mut("a")
        .unwrap()
        .id = CodecId::Pickle;
    assert!(store.submit_local_preview_rerun(&unsealed).is_err());
    assert_empty(&store);

    store
        .conn
        .execute_batch(
            "CREATE TEMP TRIGGER abort_obj_link BEFORE INSERT ON main.preview_rerun_link
        BEGIN SELECT RAISE(ABORT, 'test refusal'); END;",
        )
        .unwrap();
    assert!(matches!(
        store.submit_local_preview_rerun(&link),
        Err(CommandError::Sqlite(_))
    ));
    assert_empty(&store);
    store
        .conn
        .execute_batch("DROP TRIGGER abort_obj_link")
        .unwrap();
    store.submit_local_preview_rerun(&link).unwrap();
    assert_eq!(
        store
            .verify_local_preview_linked_resume(&link.parent_revision)
            .unwrap(),
        link
    );
    assert_eq!(store.local_preview_snapshot().unwrap().len(), 2);
    assert_eq!(
        store
            .conn
            .query_row("SELECT count(*) FROM preview_object_plan", [], |row| row
                .get::<_, u32>(0))
            .unwrap(),
        0
    );
    let invocations = link.invocations().unwrap();
    let worker = store.register_worker("linked-json-test").unwrap();
    let mut extra = invocations[0].clone();
    extra.id.task = "synthetic".into();
    assert!(store.submit_after(&extra, None, &[]).is_err());
    assert!(
        store
            .conn
            .execute("DELETE FROM preview_rerun_link", [])
            .is_err()
    );
    assert!(
        store
            .conn
            .execute("UPDATE preview_rerun_link SET plan = plan", [])
            .is_err()
    );
    assert!(
        store
            .conn
            .execute(
                "INSERT OR REPLACE INTO preview_rerun_link SELECT * FROM preview_rerun_link",
                []
            )
            .is_err()
    );

    // Rewriting both the marker and canonical payload still cannot change
    // the invocation pins or permit a native claim with an altered codec.
    let mut changed = link.clone();
    changed
        .objects
        .as_mut()
        .unwrap()
        .outputs
        .get_mut("b")
        .unwrap()
        .max_bytes += 1;
    let bytes = serde_json::to_vec(&changed).unwrap();
    store
        .conn
        .execute_batch("DROP TRIGGER preview_linked_object_no_update")
        .unwrap();
    store
        .conn
        .execute("UPDATE preview_rerun_link SET plan = ?1", [&bytes])
        .unwrap();
    store
        .conn
        .execute(
            "UPDATE deployment SET preview_rerun_digest = ?1",
            [blob_digest(&bytes)],
        )
        .unwrap();
    assert!(matches!(
        store.claim(&invocations[0].id, &worker, MAX_LEASE_MS),
        Err(CommandError::Format)
    ));

    let legacy = linked_plan();
    legacy.validate().unwrap();
    let bytes = serde_json::to_vec(&legacy).unwrap();
    store
        .conn
        .execute("UPDATE preview_rerun_link SET plan = ?1", [&bytes])
        .unwrap();
    store
        .conn
        .execute(
            "UPDATE deployment SET preview_rerun_digest = ?1",
            [blob_digest(&bytes)],
        )
        .unwrap();
    assert!(matches!(
        store.claim(&invocations[0].id, &worker, MAX_LEASE_MS),
        Err(CommandError::Format)
    ));
}

#[test]
fn target_rejects_repair_of_omitted_task_and_persists_multiple_repairs() {
    let scratch = Scratch::new("preview-rerun-repair-target");
    let path = scratch.path().join("target.db");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let mut plan = linked_plan();
    let source = blob_digest(b"def b():\n    return 1\ndef c():\n    return 2\n");
    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    // A is a retained predecessor, not a selected invocation.
    for tasks in [vec!["a".into()], vec!["a".into(), "b".into()]] {
        plan.repair = Some(PreviewRepair::new(tasks, source.clone()));
        assert!(matches!(
            store.submit_local_preview_rerun(&plan),
            Err(CommandError::Rejected(Rejection::Invalid)),
        ));
        assert_eq!(reader.ready(None, 2).unwrap().scanned, 0);
        assert!(reader.local_preview_rerun_link().unwrap().is_none());
    }

    plan.repair = Some(PreviewRepair::new(vec!["c".into(), "b".into()], source));
    store.submit_local_preview_rerun(&plan).unwrap();
    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    assert_eq!(
        reader
            .verify_local_preview_linked_resume(&plan.parent_revision)
            .unwrap(),
        plan,
    );
    assert_eq!(
        reader.local_preview_rerun_link().unwrap(),
        Some(plan.clone())
    );

    // Even a valid replacement link with a matching marker cannot change the
    // repair identity once the target invocations are pinned to its revision.
    let mut changed = plan.clone();
    changed.repair = Some(PreviewRepair::new(
        vec!["b".into(), "c".into()],
        blob_digest(b"different source"),
    ));
    let bytes = serde_json::to_vec(&changed).unwrap();
    store
        .conn
        .execute("UPDATE preview_rerun_link SET plan = ?1", [&bytes])
        .unwrap();
    store
        .conn
        .execute(
            "UPDATE deployment SET preview_rerun_digest = ?1",
            [blob_digest(&bytes)],
        )
        .unwrap();
    assert_eq!(read_link(&store.conn).unwrap(), Some(changed));
    assert!(matches!(
        reader.verify_local_preview_linked_resume(&plan.parent_revision),
        Err(CommandError::Format)
    ));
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
              AND (SELECT preview_rerun_digest IS NOT NULL FROM deployment)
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
    let assert_inactive = |store: &SqliteTaskStore| {
        assert!(matches!(
            store.verify_local_preview_linked_resume(&plan.parent_revision),
            Err(CommandError::Rejected(Rejection::Inactive))
        ));
    };
    assert_inactive(&reader);
    let copy = scratch.path().join("inactive.db");
    let mut restored = SqliteTaskStore::restore_inactive(&path, &copy).unwrap();
    assert_link(&restored);
    assert_inactive(&restored);
    let active = restored.activate_restored().unwrap();
    assert_ne!(active.incarnation, plan.parent.incarnation);
    // The file is now active, but this handle is still attached to its old incarnation.
    assert_inactive(&restored);
    let reopened = SqliteTaskStore::open_read_only(&copy).unwrap();
    assert_link(&reopened);
    assert_eq!(
        reopened
            .verify_local_preview_linked_resume(&plan.parent_revision)
            .unwrap(),
        plan,
    );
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
    assert!(matches!(
        store.verify_local_preview_linked_resume(&plan.parent_revision),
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
    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    assert!(reader.local_preview_rerun_link().unwrap().is_none());
    assert!(matches!(
        reader.verify_local_preview_linked_resume(&original.id.revision),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    unlinked.deactivate().unwrap();
    let copy = scratch.path().join("unlinked-inactive.db");
    let restored = SqliteTaskStore::restore_inactive(&path, &copy).unwrap();
    assert!(restored.local_preview_rerun_link().unwrap().is_none());
    assert_eq!(restored.local_preview_snapshot().unwrap().len(), 1);
    unlinked
        .conn
        .execute_batch("DROP TABLE preview_rerun_link")
        .unwrap();
    assert!(matches!(
        reader.local_preview_rerun_link(),
        Err(CommandError::Format)
    ));

    let mut linked =
        SqliteTaskStore::initialize(&scratch.path().join("linked.db"), NAMESPACE).unwrap();
    let plan = linked_plan();
    linked.submit_local_preview_rerun(&plan).unwrap();
    // The link row alone also cannot represent a valid linked deployment.
    linked
        .conn
        .execute("UPDATE deployment SET preview_rerun_digest = NULL", [])
        .unwrap();
    assert!(matches!(
        linked.local_preview_rerun_link(),
        Err(CommandError::Format)
    ));
    linked
        .conn
        .execute(
            "UPDATE deployment SET preview_rerun_digest = ?1",
            [blob_digest(&serde_json::to_vec(&plan).unwrap())],
        )
        .unwrap();
    linked
        .conn
        .execute_batch("UPDATE preview_rerun_link SET plan = X'7B7D'")
        .unwrap();
    assert!(matches!(
        linked.local_preview_rerun_link(),
        Err(CommandError::Format)
    ));
    assert!(matches!(
        linked.verify_local_preview_linked_resume(&plan.parent_revision),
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

#[test]
fn linked_resume_requires_exact_parent_revision_and_complete_graph() {
    let scratch = Scratch::new("preview-rerun-resume-graph");
    let path = scratch.path().join("target.db");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let plan = linked_plan();
    store.submit_local_preview_rerun(&plan).unwrap();
    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    let invocations = plan.invocations().unwrap();
    let tasks = submissions(&plan, &invocations, store.deployment()).unwrap();

    assert!(matches!(
        reader.verify_local_preview_linked_resume(&invocations[0].id.revision),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        reader.verify_local_preview_plan(&tasks),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert_eq!(
        reader
            .verify_local_preview_linked_resume(&plan.parent_revision)
            .unwrap(),
        plan,
    );

    // The remaining invocation is ordinarily readable, but the graph is incomplete.
    store
        .conn
        .execute("DELETE FROM invocation WHERE task = 'c'", [])
        .unwrap();
    assert_eq!(reader.local_preview_snapshot().unwrap().len(), 1);
    assert!(matches!(
        reader.verify_local_preview_linked_resume(&plan.parent_revision),
        Err(CommandError::Format)
    ));
}

#[test]
fn linked_resume_checks_current_accepted_outcome() {
    let scratch = Scratch::new("preview-rerun-resume-outcome");
    let path = scratch.path().join("target.db");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let plan = linked_plan();
    store.submit_local_preview_rerun(&plan).unwrap();
    let invocations = plan.invocations().unwrap();
    let worker = store.register_worker("worker").unwrap();
    let fence = store
        .claim(&invocations[0].id, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap()
        .fence;
    let bundle = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Null),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    let request = Completion {
        commit: format!("preview:{}", fence.attempt),
        fence,
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    store.complete_bundle(&request, &bundle).unwrap();
    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    assert_eq!(
        reader
            .verify_local_preview_linked_resume(&plan.parent_revision)
            .unwrap(),
        plan,
    );
    assert_eq!(
        reader.ready(None, 2).unwrap().ready,
        [invocations[1].id.clone()]
    );

    store
        .conn
        .execute(
            "UPDATE attempt SET deployment = ?1 WHERE id = ?2",
            params![&plan.parent.incarnation, &request.fence.attempt],
        )
        .unwrap();
    assert!(matches!(
        reader.local_preview_snapshot(),
        Err(CommandError::Format)
    ));
    store
        .conn
        .execute(
            "UPDATE attempt SET deployment = ?1 WHERE id = ?2",
            params![
                &request.fence.deployment.incarnation,
                &request.fence.attempt
            ],
        )
        .unwrap();

    store
        .conn
        .execute(
            "UPDATE accepted SET digest = ?1 WHERE commit_id = ?2",
            params![blob_digest(b"wrong accepted outcome"), request.commit],
        )
        .unwrap();
    // Pin/link verification alone does not inspect current outcomes.
    assert_eq!(
        reader.local_preview_rerun_link().unwrap().as_ref(),
        Some(&plan)
    );
    assert!(matches!(
        reader.verify_local_preview_linked_resume(&plan.parent_revision),
        Err(CommandError::Format)
    ));
}
