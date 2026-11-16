//! Genuine native admission/permission controls for atomic exit/proposal retention.
use super::*;
use std::cell::Cell;

thread_local! { static REQUESTED: Cell<bool> = const { Cell::new(false) }; }
thread_local! { static ALREADY_EXITED: Cell<bool> = const { Cell::new(false) }; }
pub(crate) fn requested() -> bool {
    REQUESTED.get()
}

pub(crate) struct Profiles<'p> {
    pub short_events: &'p OperationalProfile,
    pub short_bytes: &'p mut OperationalProfile,
    pub exact: &'p mut OperationalProfile,
    pub short_response: &'p mut OperationalProfile,
    pub exact_response: &'p mut OperationalProfile,
}

pub(crate) fn image(c: &Connection) -> Vec<(String, Vec<Vec<String>>)> {
    let tables=c.prepare("SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name").unwrap()
        .query_map([],|row|row.get::<_,String>(0)).unwrap().collect::<Result<Vec<_>,_>>().unwrap();
    tables
        .into_iter()
        .map(|table| {
            let mut s = c
                .prepare(&format!("SELECT * FROM \"{table}\" ORDER BY rowid"))
                .unwrap();
            let columns = s.column_count();
            let rows = s
                .query_map([], |row| {
                    Ok((0..columns)
                        .map(|i| format!("{:?}", row.get_ref(i).unwrap()))
                        .collect())
                })
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            (table, rows)
        })
        .collect()
}

pub(crate) fn check<'p>(store: &mut Store<'p>, workflow: &str, profiles: Profiles<'p>) {
    let p = store.profile;
    let initial = workflows::initial(&store.connection, p, workflow)
        .unwrap()
        .unwrap();
    let id = initial["task_commands"]["up"].as_str().unwrap().to_owned();
    let command = object!({"schema_version":1,"command_id":id,"workspace":initial["command"]["workspace"],"operation":"run",
        "arguments":{"construction_id":initial["command"]["arguments"]["construction_id"],"construction_request_digest":initial["command"]["arguments"]["construction_request_digest"],"workflow_id":workflow,"task_path":"up","input_results":{}},
        "profile_id":p.profile_id,"trust_grants":[],"expected_incarnation":store.stamp.incarnation});
    let (admitted, launch, process, binding) = cleanup::controls::admit_permitted(
        store,
        &command,
        initial["records"]["run"]["record_id"].as_str().unwrap(),
        91,
    );
    let proposal = super::super::dependency_tests::completion(
        &binding,
        object!({"tag":"int","decimal":"7"}),
        p,
    );
    let before = image(&store.connection);
    let run = |store: &mut Store<'_>| {
        store.record_task_exit_and_proposal(&admitted, &launch, &proposal, &process, Some(0), None)
    };
    if ALREADY_EXITED.get() {
        store
            .record_launch_exit(&launch, &process, Some(0), None)
            .unwrap();
        let stopped = image(&store.connection);
        assert_eq!(run(store), Err(Error("TASK_PROPOSAL_REQUIRES_ATOMIC_EXIT")));
        assert_eq!(image(&store.connection), stopped);
        assert!(load(&store.connection, p, &id).unwrap().is_none());
        return;
    }
    let malformed = object!([]);
    let operation =
        read_operation::Operation::begin(&store.connection, p, std::time::Instant::now()).unwrap();
    for unsupported in ["secret", "driver", "file", "external"] {
        let mut candidate = admitted.receipt().clone();
        match unsupported {
            "secret" => {
                candidate["context"]["secret_bindings"] = object!({"private":"runtime-only"})
            }
            "driver" => candidate["context"]["driver_authorization"] = object!({}),
            "file" => candidate["context"]["declared_outputs"][0]["codec"] = "file".into(),
            "external" => candidate["resources"]["external"] = object!({"database":"1"}),
            _ => unreachable!(),
        }
        let mut exit = launch::read_body(&store.connection, p, launch.id()).unwrap();
        exit["committed_sequence"] = (publication::cut(&store.connection).unwrap() + 1)
            .to_string()
            .into();
        assert_eq!(
            body(&store.connection, p, &candidate, &malformed, &exit),
            Err(Error("UNSUPPORTED_TASK_PROPOSAL_RETENTION"))
        );
    }
    operation.finish(&store.connection, Ok(())).unwrap();
    assert_eq!(image(&store.connection), before);
    let exhausted =
        read_operation::Operation::begin(&store.connection, p, std::time::Instant::now()).unwrap();
    read_operation::step(
        &store.connection,
        read_operation::remaining_work(&store.connection),
    )
    .unwrap();
    assert_eq!(run(store), Err(Error("RESOURCE_LIMIT")));
    assert_eq!(
        exhausted.finish(&store.connection, Ok(())),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(image(&store.connection), before);
    for (condition, count) in [
        (
            "BEFORE INSERT ON facts WHEN NEW.kind='TASK_COMPLETION_PROPOSAL_RETAINED'",
            1,
        ),
        (
            "BEFORE INSERT ON read_projection_versions WHEN NEW.entity_key LIKE 'task-proposal:%'",
            2,
        ),
        (
            "BEFORE INSERT ON read_projection_versions WHEN NEW.entity_key='workspace' AND EXISTS(SELECT 1 FROM facts f JOIN launches l ON l.last_sequence=f.sequence-1 JOIN workspace_header h ON h.last_sequence=f.sequence JOIN read_projection_versions v ON v.valid_from=f.sequence WHERE f.kind='TASK_COMPLETION_PROPOSAL_RETAINED' AND l.state='QUIESCENT' AND v.entity_key LIKE 'task-proposal:%')",
            2,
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
        store.connection.execute_batch(&format!("CREATE TEMP TRIGGER retained_abort {condition} BEGIN SELECT RAISE(ABORT,'native retention reached'); END;")).unwrap();
        assert_eq!(run(store), Err(Error("STORAGE_IO")));
        store
            .connection
            .update_hook(None::<fn(rusqlite::hooks::Action, &str, &str, i64)>)
            .unwrap();
        store
            .connection
            .execute_batch("DROP TRIGGER retained_abort")
            .unwrap();
        assert_eq!(reached.load(std::sync::atomic::Ordering::Relaxed), count);
        assert_eq!(image(&store.connection), before);
    }
    let operation =
        read_operation::Operation::begin(&store.connection, p, std::time::Instant::now()).unwrap();
    let prior = state(&store.connection).unwrap();
    let exit_sequence = number(&prior["last_sequence"]).unwrap() + 1;
    let mut exit = launch::read_body(&store.connection, p, launch.id()).unwrap();
    exit["state"] = "QUIESCENT".into();
    exit["observed_exit"] = object!({"process":process,"exit_code":0,"signal":null});
    exit["committed_sequence"] = exit_sequence.to_string().into();
    let expected = body(&store.connection, p, admitted.receipt(), &proposal, &exit).unwrap();
    let mut interim = prior.clone();
    interim["last_sequence"] = exit_sequence.to_string().into();
    let mut final_state = interim.clone();
    final_state["last_sequence"] = (exit_sequence + 1).to_string().into();
    let batch = canonical(&exit, p).unwrap().len() * 3
        + canonical(&expected, p).unwrap().len() * 2
        + canonical(&interim, p).unwrap().len()
        + canonical(&final_state, p).unwrap().len();
    let response = canonical(&expected, p).unwrap().len();
    operation.finish(&store.connection, Ok(())).unwrap();
    profiles.short_bytes.payload["limits"]["transaction_batch_bytes"] =
        (batch - 1).to_string().into();
    profiles.exact.payload["limits"]["transaction_batch_bytes"] = batch.to_string().into();
    profiles.exact.payload["limits"]["transaction_batch_events"] = "2".into();
    profiles.short_response.query_bytes = response - 1;
    profiles.exact_response.query_bytes = response;
    for short in [
        profiles.short_events,
        &*profiles.short_bytes,
        &*profiles.short_response,
    ] {
        store.profile = short;
        assert_eq!(run(store), Err(Error("RESOURCE_LIMIT")));
        assert_eq!(image(&store.connection), before);
    }
    store.profile = profiles.exact;
    let inherited =
        read_operation::Operation::begin(&store.connection, p, std::time::Instant::now()).unwrap();
    assert!(load(&store.connection, p, &id).unwrap().is_none());
    assert_eq!(run(store).unwrap(), expected);
    assert_eq!(load(&store.connection, p, &id).unwrap().unwrap(), expected);
    inherited.finish(&store.connection, Ok(())).unwrap();
    store.profile = p;
    let after = image(&store.connection);
    assert_eq!(run(store).unwrap(), expected);
    assert_eq!(image(&store.connection), after);
    store.profile = profiles.short_response;
    assert_eq!(run(store), Err(Error("RESOURCE_LIMIT")));
    assert_eq!(image(&store.connection), after);
    store.profile = profiles.exact_response;
    assert_eq!(run(store).unwrap(), expected);
    store.profile = p;
    let changed = super::super::dependency_tests::completion(
        &binding,
        object!({"tag":"int","decimal":"8"}),
        p,
    );
    assert_eq!(
        store.record_task_exit_and_proposal(&admitted, &launch, &changed, &process, Some(0), None),
        Err(Error("COMPLETION_CONFLICT"))
    );
    assert_eq!(image(&store.connection), after);
    store
        .commit_task_completion(&admitted, &proposal, &expected["process_receipt"])
        .unwrap();
    assert_eq!(load(&store.connection, p, &id).unwrap().unwrap(), expected);
    // Existing native retention fixture: exercise the borrowed proposal/process
    // comparison only after its independent original-evidence load succeeds.
    // Conflicts must not replace that proof with candidate self-consistency.
    let completed = image(&store.connection);
    for difference in ["none", "proposal", "process"] {
        let mut candidate = proposal.clone();
        let mut exit = expected["process_receipt"].clone();
        match difference {
            "proposal" => candidate["sequence"] = "2".into(),
            "process" => exit["committed_sequence"] = "0".into(),
            _ => {}
        }
        let candidate_bytes = canonical(&candidate, p).unwrap();
        let exit_bytes = canonical(&exit, p).unwrap();
        let candidate = flow_model::json::FieldRead::canonical(&candidate_bytes, p.limits).unwrap();
        let exit = flow_model::json::FieldRead::canonical(&exit_bytes, p.limits).unwrap();
        let operation =
            read_operation::Operation::begin(&store.connection, p, std::time::Instant::now())
                .unwrap();
        let result = check_completion_read(
            &store.connection,
            p,
            json_read::JsonRead::Value(admitted.receipt()),
            candidate,
            exit,
        );
        let expected_result = if difference == "none" {
            Ok(())
        } else {
            Err(Error("COMPLETION_CONFLICT"))
        };
        assert_eq!(operation.finish(&store.connection, result), expected_result);
        assert_eq!(image(&store.connection), completed);
    }
}

#[test]
fn proposal_and_exit_atomic_retention_obeys_rollback_and_combined_bounds() {
    REQUESTED.set(true);
    invocation_segments::controls::proposal_fixture();
    REQUESTED.set(false);
}

#[test]
fn proposal_cannot_be_added_to_an_already_committed_exit() {
    REQUESTED.set(true);
    ALREADY_EXITED.set(true);
    invocation_segments::controls::proposal_fixture();
    ALREADY_EXITED.set(false);
    REQUESTED.set(false);
}
