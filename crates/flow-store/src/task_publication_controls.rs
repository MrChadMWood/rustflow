//! Reached metadata publication over genuine retained native task evidence.
use super::*;
use std::cell::Cell;
use task_proposals::controls::image;

thread_local! {static REQUESTED:Cell<bool>=const {Cell::new(false)};}
pub(crate) fn requested() -> bool {
    REQUESTED.get()
}

fn run(
    store: &mut Store<'_>,
    p: &OperationalProfile,
    command: &Value,
    exhaust: bool,
) -> Result<Value, Error> {
    let operation =
        read_operation::Operation::begin(&store.connection, p, std::time::Instant::now())?;
    if exhaust {
        read_operation::step(
            &store.connection,
            read_operation::remaining_work(&store.connection),
        )?;
    }
    let result = recover(
        &store.root,
        &store._owner,
        &store._guard,
        &mut store.connection,
        p,
        command,
        "up",
    );
    operation.finish(&store.connection, result)
}

pub(crate) fn check(store: &mut Store<'_>, workflow: &str) {
    let p = store.profile;
    let initial = workflows::initial(&store.connection, p, workflow)
        .unwrap()
        .unwrap();
    let command = initial["command"].clone();
    let id = initial["task_commands"]["up"].as_str().unwrap().to_owned();
    let task = object!({"schema_version":1,"command_id":id,"workspace":command["workspace"],"operation":"run",
        "arguments":{"construction_id":command["arguments"]["construction_id"],"construction_request_digest":command["arguments"]["construction_request_digest"],"workflow_id":workflow,"task_path":"up","input_results":{}},
        "profile_id":p.profile_id,"trust_grants":[],"expected_incarnation":store.stamp.incarnation});
    let (admitted, launch, process, binding) = cleanup::controls::admit_permitted(
        store,
        &task,
        initial["records"]["run"]["record_id"].as_str().unwrap(),
        92,
    );
    let proposal = super::super::dependency_tests::completion(
        &binding,
        object!({"tag":"int","decimal":"7"}),
        p,
    );
    let retained = store
        .record_task_exit_and_proposal(&admitted, &launch, &proposal, &process, Some(0), None)
        .unwrap();
    let before = image(&store.connection);
    assert_eq!(run(store, p, &command, true), Err(Error("RESOURCE_LIMIT")));
    assert_eq!(image(&store.connection), before);
    for (condition, count) in [
        (
            "BEFORE INSERT ON facts WHEN NEW.kind='TASK_RETAINED_PROPOSAL_PUBLISHED'",
            1,
        ),
        (
            "BEFORE INSERT ON facts WHEN NEW.kind='TASK_OUTPUT_SLOT_COMMITTED'",
            2,
        ),
        ("BEFORE INSERT ON facts WHEN NEW.kind='TASK_COMPLETED'", 3),
        (
            "BEFORE INSERT ON read_projection_versions WHEN NEW.entity_key='workspace' AND EXISTS(SELECT 1 FROM task_completions t JOIN runtime_admissions a ON a.command_id=t.command_id JOIN workspace_header h ON h.last_sequence=t.committed_sequence JOIN read_projection_versions v ON v.valid_from=t.committed_sequence WHERE a.state='TERMINAL' AND a.terminal_sequence=t.committed_sequence AND v.entity_key=t.command_id AND EXISTS(SELECT 1 FROM facts f WHERE f.sequence=t.committed_sequence AND f.owner_generation=h.generation))",
            4,
        ),
    ] {
        let reached = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let observed = reached.clone();
        store
            .connection
            .update_hook(Some(
                move |action: rusqlite::hooks::Action, _db: &str, table: &str, _row: i64| {
                    if action == rusqlite::hooks::Action::SQLITE_INSERT && table == "facts" {
                        observed.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    }
                },
            ))
            .unwrap();
        store.connection.execute_batch(&format!("CREATE TEMP TRIGGER task_publish_abort {condition} BEGIN SELECT RAISE(ABORT,'task publication reached'); END;")).unwrap();
        assert_eq!(run(store, p, &command, false), Err(Error("STORAGE_IO")));
        store
            .connection
            .update_hook(None::<fn(rusqlite::hooks::Action, &str, &str, i64)>)
            .unwrap();
        store
            .connection
            .execute_batch("DROP TRIGGER task_publish_abort")
            .unwrap();
        assert_eq!(reached.load(std::sync::atomic::Ordering::Relaxed), count);
        assert_eq!(image(&store.connection), before);
    }
    let operation =
        read_operation::Operation::begin(&store.connection, p, std::time::Instant::now()).unwrap();
    let cut = publication::cut(&store.connection).unwrap();
    let authority = Authority::derive(&store.connection, p, &initial, &retained, cut).unwrap();
    let current = OwnerStamp {
        incarnation: store.stamp.incarnation.clone(),
        generation: store.stamp.generation + 1,
    };
    let prepared = task_completions::prepare_retained(
        &store.connection,
        p,
        &current,
        admitted.receipt(),
        &retained,
        &authority,
    )
    .unwrap();
    let response = canonical(&prepared.body, p).unwrap().len();
    let batch = prepared.batch_bytes()
        + canonical(&authority.body, p).unwrap().len()
        + canonical(&object!({"generation":current.generation.to_string()}), p)
            .unwrap()
            .len();
    let events = number(&prepared.body["committed_sequence"]).unwrap() - cut;
    let expected = prepared.body.clone();
    operation.finish(&store.connection, Ok(())).unwrap();
    // A coherent owner/authority prefix without a completion is not replayable
    // publication authority. Manufacture only this test-owned corrupt prefix.
    store
        .connection
        .execute_batch("SAVEPOINT orphan_publication")
        .unwrap();
    let acquired = object!({"generation":current.generation.to_string()});
    fact(
        &store.connection,
        cut + 1,
        &current,
        &current.incarnation,
        "OWNER_ACQUIRED",
        &acquired,
        p,
    )
    .unwrap();
    fact(
        &store.connection,
        authority.sequence(),
        &current,
        workflow,
        KIND,
        &authority.body,
        p,
    )
    .unwrap();
    store
        .connection
        .execute(
            "UPDATE workspace_header SET generation=?1,last_sequence=?2 WHERE singleton=1",
            params![current.generation, authority.sequence()],
        )
        .unwrap();
    let orphan_workspace = state(&store.connection).unwrap();
    projection(
        &store.connection,
        "workspace",
        authority.sequence(),
        &orphan_workspace,
        p,
    )
    .unwrap();
    let orphan_image = image(&store.connection);
    assert_eq!(run(store, p, &command, false), Err(Error("CORRUPT_STORE")));
    assert_eq!(image(&store.connection), orphan_image);
    store
        .connection
        .execute_batch("ROLLBACK TO orphan_publication; RELEASE orphan_publication")
        .unwrap();
    assert_eq!(image(&store.connection), before);
    let mut short_bytes = p.clone();
    short_bytes.payload["limits"]["transaction_batch_bytes"] = (batch - 1).to_string().into();
    let mut short_events = p.clone();
    short_events.payload["limits"]["transaction_batch_events"] = (events - 1).to_string().into();
    let mut short_response = p.clone();
    short_response.query_bytes = response - 1;
    for short in [&short_bytes, &short_events, &short_response] {
        assert_eq!(
            run(store, short, &command, false),
            Err(Error("RESOURCE_LIMIT"))
        );
        assert_eq!(image(&store.connection), before);
    }
    let old = Snapshot::open(store.root.sqlite_path().unwrap().parent().unwrap(), p).unwrap();
    let mut exact = p.clone();
    exact.payload["limits"]["transaction_batch_bytes"] = batch.to_string().into();
    exact.payload["limits"]["transaction_batch_events"] = events.to_string().into();
    exact.query_bytes = response;
    assert_eq!(run(store, &exact, &command, false).unwrap(), expected);
    assert!(old.task_completion(&id).unwrap().is_none());
    let after = image(&store.connection);
    assert_eq!(
        run(store, &short_response, &command, false),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(image(&store.connection), after);
    assert_eq!(run(store, p, &command, false).unwrap(), expected);
    assert_eq!(image(&store.connection), after);
    assert_eq!(
        store.commit_task_completion(&admitted, &proposal, &retained["process_receipt"]),
        Err(Error("STALE_OWNER"))
    );
    let inspected = Snapshot::open(store.root.sqlite_path().unwrap().parent().unwrap(), p)
        .unwrap()
        .task_completion(&id)
        .unwrap()
        .unwrap();
    assert_eq!(inspected, expected);
    assert_eq!(image(&store.connection), after);
}

#[test]
fn retained_task_publication_rolls_back_outputs_terminal_release_and_obeys_combined_bounds() {
    REQUESTED.set(true);
    invocation_segments::controls::proposal_fixture();
    REQUESTED.set(false);
}
