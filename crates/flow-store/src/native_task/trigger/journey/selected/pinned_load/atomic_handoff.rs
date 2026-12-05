use super::{protected_handoff::DestinationPin, *};
use crate::native_task::trigger::{dispatch, sensor_fixture::gated_root::Load};
use flow_model::{
    native_consumption::{
        ConsumptionReconciliationHistory, ProtectedConsumptionHistory, protected_admission,
    },
    protected_admission::{StableKey, WriteScope, WriteSet},
    result_bundle::CheckSlot,
};

pub(in crate::native_task::trigger) mod exact_version;
pub(in crate::native_task::trigger) mod fresh_writer;
mod gated_worker;
mod role_association;
mod split_role_entry;

pub(super) use exact_version::required_check;

pub(super) fn provision<'a>(
    deployment: &'a Deployment,
    recipe: &'a ExactCaptureRequest,
    destination: &'a DestinationPin,
    required_check: Option<&'a CheckSlot>,
) -> Load<'a> {
    Load {
        deployment,
        trigger: LOAD.trigger,
        occurrence: LOAD.occurrence,
        recipe,
        intent: &destination.intent,
        admission: &destination.admission,
        required_check,
    }
}

pub(super) struct Fixture<'a> {
    pub store: SqliteTaskStore,
    pub path: &'a Path,
    pub owner: OwnerCustody<'a>,
    pub retained: &'a RetainedLoad,
    pub root: &'a Invocation,
    pub request: &'a TriggerRequest,
    pub worker: &'a str,
    pub destination: &'a DestinationPin,
    pub correction: &'a CaptureSelectionRequest<'a>,
    pub worker_cas: Option<&'a LocalArtifacts>,
    pub version_check: Option<(&'a CheckSlot, &'a LocalArtifacts)>,
    pub merge_sidecar: Option<&'a Path>,
    pub owner_role_association: bool,
    pub fresh_writer: bool,
}

pub(super) fn check(fixture: Fixture<'_>) {
    let Fixture {
        mut store,
        path,
        owner,
        retained,
        root,
        request,
        worker,
        destination,
        correction,
        worker_cas,
        version_check,
        merge_sidecar,
        owner_role_association,
        fresh_writer,
    } = fixture;
    let expected = TriggerRun {
        id: root.id.run.clone(),
        trigger: retained.binding.trigger.clone(),
        request: request.clone(),
    };
    let key = &request.key;
    let recipe = read_owned_recipe(owner, &retained.recipe).unwrap();
    let required_check = version_check.map(|(slot, _)| slot);
    let load = provision(
        &retained.binding.deployment,
        &recipe,
        destination,
        required_check,
    );
    let writes = load.admission.writes();
    let operation = load.intent.operation();
    let scope = load.intent.scope_digest();
    assert!(store.pending_trigger_requests(1).unwrap().is_empty());
    let discovered = store.discover_trigger_requests(0, 2).unwrap();
    assert_eq!(discovered.len(), 1);
    assert_eq!(&discovered[0].request, request);
    let check_empty = |store: &SqliteTaskStore| {
        let binding = dispatch::read_binding(&store.conn, LOAD.trigger, key)
            .unwrap()
            .unwrap();
        assert!(binding.pending);
        assert!(binding.run_id.is_none());
        assert_eq!(counts(store, &root.id), (0, 0, 0, 0));
        assert_eq!(exact_version::attachments(store), 0);
        assert!(store.ready(None, 1).unwrap().ready.is_empty());
        assert!(store.ready_planned_gated(None, 1).unwrap().ready.is_empty());
    };
    check_empty(&store);
    let generic_refuses = |store: &mut SqliteTaskStore| {
        assert!(matches!(
            store.create_or_get_trigger_run(LOAD.trigger, request),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        assert!(matches!(
            store.plan_catalog_trigger_task(&expected),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        assert!(matches!(
            store.acknowledge_trigger_request(&expected),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        assert!(matches!(
            store.submit(root),
            Err(CommandError::Rejected(Rejection::Invalid))
        ));
        assert!(matches!(
            store.submit_planned_gated_consumption(
                root.id.clone(),
                root.definition.clone(),
                &[],
                &recipe.as_request(),
                operation,
                writes,
            ),
            Err(CommandError::Rejected(Rejection::Invalid))
        ));
    };
    generic_refuses(&mut store);
    let corrected = ExactCaptureRequest::from_request(correction).unwrap();
    let equivalent = ExactCaptureRequest::from_request(&CaptureSelectionRequest {
        limit: 1,
        ..recipe.as_request()
    })
    .unwrap();
    assert_ne!(recipe, equivalent);
    let selected = store.plan_capture_inputs(&recipe.as_request()).unwrap();
    assert_eq!(
        store.plan_capture_inputs(&equivalent.as_request()).unwrap(),
        selected
    );
    let wrong_scope = CaptureSelectionRequest {
        target_incarnation: "warehouse-other",
        ..recipe.as_request()
    };
    let wrong_recipe = ExactCaptureRequest::from_request(&wrong_scope).unwrap();
    let wrong_destination =
        DestinationPin::for_fixture(&store.plan_capture_inputs(&wrong_scope).unwrap());
    let wrong_writes = WriteSet::new(
        writes.namespace().clone(),
        &[WriteScope::Resource(StableKey::new("unapproved").unwrap())],
    )
    .unwrap();
    let wrong_declaration =
        protected_admission(&selected, operation, wrong_writes.clone()).unwrap();
    let evaluation = version_check.map(|(slot, cas)| {
        exact_version::prepare(&mut store, cas, &root.id, key, load, correction);
        assert!(matches!(
            store.submit_after_exact_check(root, slot, exact_version::PASS),
            Err(CommandError::Rejected(Rejection::Invalid))
        ));
        check_empty(&store);
        exact_version::PASS
    });
    let admit = |store: &mut SqliteTaskStore, candidate: Load<'_>| match evaluation {
        Some(commit) => candidate.admit_with_check(store, key, Some(commit)),
        None => candidate.admit(store, key),
    };
    for substitution in [
        Load {
            recipe: &corrected,
            ..load
        },
        Load {
            recipe: &equivalent,
            ..load
        },
        Load {
            admission: &wrong_declaration,
            ..load
        },
        provision(
            load.deployment,
            &wrong_recipe,
            &wrong_destination,
            required_check,
        ),
    ] {
        assert!(matches!(
            admit(&mut store, substitution),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        check_empty(&store);
    }

    // Fail *after* the invocation, its write declarations, and any check
    // attachment are staged, immediately before the admission ACK.
    let check_count = i64::from(required_check.is_some());
    store.conn.execute_batch(&format!(
        "CREATE TEMP TRIGGER reject_sensor_ack BEFORE UPDATE OF pending ON main.trigger_request_intent
         WHEN NEW.pending = 0 AND EXISTS (
            SELECT 1 FROM trigger_logical_run r
            JOIN invocation i ON i.run = r.run_id
            JOIN declared_write d USING (run, revision, task)
            WHERE (r.trigger_key, r.request_key) = (NEW.trigger_key, NEW.request_key)
              AND i.gated_dispatch AND i.gated_recipe IS NOT NULL
              AND (SELECT count(*) FROM sensor_root_check c
                   WHERE (c.run, c.revision, c.task) = (i.run, i.revision, i.task)) = {check_count}
         ) BEGIN SELECT RAISE(ABORT, 'fixture sensor admission ack'); END;"
    )).unwrap();
    let aborted = admit(&mut store, load).unwrap_err();
    assert!(matches!(
        aborted,
        CommandError::Sqlite(rusqlite::Error::SqliteFailure(_, Some(message)))
            if message == "fixture sensor admission ack"
    ));
    drop(store);
    let mut store = SqliteTaskStore::open_sensor_fixture(path, false).unwrap();
    check_empty(&store);
    admit(&mut store, load).unwrap(); // Lose the successful admission reply.
    drop(store);

    // The original owner CAS is unavailable to the restarted gated reader.
    // Recovery uses the exact recipe in native admission, not the catalog head.
    fs::rename(
        owner.root.join(owner.namespace),
        owner.root.join("offline-owner"),
    )
    .unwrap();
    assert!(matches!(
        SqliteTaskStore::open(path),
        Err(CommandError::Format)
    ));
    let reader = SqliteTaskStore::open_sensor_fixture(path, true).unwrap();
    assert_eq!(
        reader.lookup_trigger_run(LOAD.trigger, key).unwrap(),
        Some(expected.clone())
    );
    assert!(
        !dispatch::read_binding(&reader.conn, LOAD.trigger, key)
            .unwrap()
            .unwrap()
            .pending
    );
    assert_eq!(
        reader.ready_planned_gated(None, 1).unwrap().ready,
        std::slice::from_ref(&root.id)
    );
    assert!(reader.ready(None, 1).unwrap().ready.is_empty());
    assert_eq!(
        reader
            .recover_planned_gated_consumption(&root.id, operation, &scope, writes)
            .unwrap(),
        Some(recipe.clone())
    );
    for (op, scope, writes) in [
        ("unapproved-operation", scope.as_str(), writes),
        (operation, &wrong_destination.intent.scope_digest(), writes),
        (operation, scope.as_str(), &wrong_writes),
    ] {
        assert!(matches!(
            reader.recover_planned_gated_consumption(&root.id, op, scope, writes),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
    }
    assert_eq!(counts(&reader, &root.id), (1, 1, 1, 0));
    assert_eq!(exact_version::attachments(&reader), check_count);
    let stored = read_invocation(&reader.conn, &root.id).unwrap().unwrap();
    assert_eq!(&stored.invocation, root);
    assert_eq!(stored.epoch, 0);
    assert_eq!(reader.inspect_held_consumption(&root.id).unwrap(), None);
    assert_eq!(
        reader.lookup_consumption_reconciliation(&root.id).unwrap(),
        None
    );
    assert_eq!(reader.checkpoint(SOURCE).unwrap().revision, 3);
    for input in load.intent.inputs() {
        assert_eq!(
            reader.consumed_input(load.intent.scope(), input).unwrap(),
            None
        );
    }
    drop(reader);

    let mut replay = SqliteTaskStore::open_sensor_fixture(path, false).unwrap();
    assert_eq!(admit(&mut replay, load).unwrap(), root.id);
    generic_refuses(&mut replay);
    assert!(replay.claim(&root.id, worker, 60_000).unwrap().is_none());
    assert_eq!(counts(&replay, &root.id), (1, 1, 1, 0));
    println!(
        "SENSOR_GATED_ROOT run={} input={} operation={} scope={} source={} cut={} roots=1 attempts=0",
        root.id.run,
        load.intent.inputs()[0],
        operation,
        scope,
        recipe.as_request().source,
        recipe.as_request().cut,
    );
    drop(replay);
    if let Some(cas) = worker_cas {
        gated_worker::check(
            path,
            cas,
            root,
            load,
            correction,
            &wrong_destination,
            &wrong_writes,
        );
    } else if let Some((_, cas)) = version_check {
        if fresh_writer {
            let _ = fresh_writer::check(path, root, key, load, cas, BATCH_BYTES);
        } else {
            exact_version::check_fresh_fence(path, root, key, load, cas);
        }
    }
    if let Some(binary) = merge_sidecar {
        split_role_entry::check(binary, path, root, load);
    }
    if owner_role_association {
        role_association::check(path, root, load, &corrected);
    }
}

fn counts(store: &SqliteTaskStore, root: &InvocationId) -> (i64, i64, i64, i64) {
    store
        .conn
        .query_row(
            "SELECT (SELECT count(*) FROM trigger_logical_run WHERE run_id = ?1),
                (SELECT count(*) FROM invocation WHERE run = ?1),
                (SELECT count(*) FROM declared_write WHERE run = ?1),
                (SELECT count(*) FROM attempt WHERE run = ?1)",
            [&root.run],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .unwrap()
}
