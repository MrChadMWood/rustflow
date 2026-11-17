//! Transaction faults over a genuine admitted, permitted, quiescent native task.
use super::*;
use std::cell::Cell;

#[derive(Clone, Copy, PartialEq, Eq)]
enum EarlyCompletion {
    Disabled,
    OneSuccess,
    OneDone,
}

thread_local! {
    static REQUESTED: Cell<bool> = const { Cell::new(false) };
    static HANDLER_READINESS: Cell<bool> = const { Cell::new(false) };
    static MIN_ONE_SUCCESS: Cell<bool> = const { Cell::new(false) };
    static ONE_FAILED: Cell<bool> = const { Cell::new(false) };
    static EARLY_COMPLETION: Cell<EarlyCompletion> = const { Cell::new(EarlyCompletion::Disabled) };
}

fn early_completion() -> bool {
    EARLY_COMPLETION.get() != EarlyCompletion::Disabled
}

pub(crate) fn requested() -> bool {
    REQUESTED.get()
}

pub(crate) fn handler_definition(store: &Store<'_>, definition: &mut Value) {
    if !HANDLER_READINESS.get() {
        return;
    }
    enable_handlers(store);
    let down = definition["payload"]["tasks"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|task| task["path"] == "down")
        .unwrap();
    down["control_rule"] = "all_done".into();
    down["bindings"] = object!({});
    definition["payload"]["edges"] = object!([
        {"from_task":"up","to_task":"unused","kind":"CONTROL","output_name":null,"input_name":null},
        {"from_task":"unused","to_task":"down","kind":"CONTROL","output_name":null,"input_name":null}
    ]);
    if MIN_ONE_SUCCESS.get() || ONE_FAILED.get() || early_completion() {
        let tasks = definition["payload"]["tasks"].as_array_mut().unwrap();
        let mut good = tasks
            .iter()
            .find(|task| task["path"] == "unused")
            .unwrap()
            .clone();
        good["path"] = "good".into();
        good["bindings"] = object!({});
        good["control_rule"] = "all_success".into();
        tasks.push(good);
        let rule = if ONE_FAILED.get() {
            "one_failed"
        } else if EARLY_COMPLETION.get() == EarlyCompletion::OneSuccess {
            "one_success"
        } else if EARLY_COMPLETION.get() == EarlyCompletion::OneDone {
            "one_done"
        } else {
            "all_done_min_one_success"
        };
        tasks
            .iter_mut()
            .find(|task| task["path"] == "down")
            .unwrap()["control_rule"] = rule.into();
        definition["payload"]["edges"]
            .as_array_mut()
            .unwrap()
            .push(object!({
                "from_task":"good","to_task":"down","kind":"CONTROL","output_name":null,"input_name":null
            }));
    }
    definition["record_id"] =
        identity::content_id("definition", &definition["payload"], store.profile.limits)
            .unwrap()
            .into();
}

pub(crate) fn handler_commands(commands: &mut Value) {
    if HANDLER_READINESS.get() {
        commands["unused"] = "command:r128:cccccccccccccccccccccccccccccccc".into();
        if MIN_ONE_SUCCESS.get() || ONE_FAILED.get() || early_completion() {
            commands["good"] = "command:r128:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".into();
        }
    }
}

fn image(c: &Connection) -> Vec<(String, Vec<Vec<String>>)> {
    let tables = c.prepare("SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name").unwrap()
        .query_map([],|row|row.get::<_,String>(0)).unwrap().collect::<Result<Vec<_>,_>>().unwrap();
    tables
        .into_iter()
        .map(|table| {
            let mut statement = c
                .prepare(&format!("SELECT * FROM \"{table}\" ORDER BY rowid"))
                .unwrap();
            let columns = statement.column_count();
            let rows = statement
                .query_map([], |row| {
                    Ok((0..columns)
                        .map(|index| format!("{:?}", row.get_ref(index).unwrap()))
                        .collect())
                })
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            (table, rows)
        })
        .collect()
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
    let result = reconcile(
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
    if ONE_FAILED.get() || early_completion() {
        // Neither direct parent has a completion: W+W is not an early join.
        let before = image(&store.connection);
        assert_eq!(
            readiness(store, &initial, false),
            Err(Error("WORKFLOW_PARENT_NOT_COMPLETE"))
        );
        assert_eq!(image(&store.connection), before);
    }
    if MIN_ONE_SUCCESS.get() || ONE_FAILED.get() || early_completion() {
        assert_eq!(initial["task_commands"].as_object().unwrap().len(), 4);
        for path in ["up", "unused", "good", "down"] {
            assert!(initial["task_commands"][path].is_string(), "{path}");
        }
        complete_good(store, &initial);
    }
    if ONE_FAILED.get() || early_completion() {
        // The direct unused parent is genuinely W, not a preinstalled C.
        assert_waiting(store, &initial, "unused");
        assert_waiting(store, &initial, "up");
        assert_waiting(store, &initial, "down");
        if early_completion() {
            assert_selected_pending(store, &initial);
        }
        let before = image(&store.connection);
        assert_eq!(readiness(store, &initial, false), Ok(()));
        assert_eq!(image(&store.connection), before);
        // Early eligibility must not make the unfinished workflow terminal.
        assert_eq!(
            store.finish_workflow(workflow),
            Err(Error("WORKFLOW_INCOMPLETE"))
        );
        assert_eq!(image(&store.connection), before);
        assert_waiting(store, &initial, "unused");
        assert_waiting(store, &initial, "up");
        assert_waiting(store, &initial, "down");
        if early_completion() {
            assert_selected_pending(store, &initial);
        }
    }
    if HANDLER_READINESS.get() {
        // A real never-admitted C on the intermediate node allows its all_done
        // child (or S+C/F+C join with native good) despite the pending ancestor.
        // Later U must remain an invocation barrier behind this terminal C.
        store
            .cancel_unstarted_workflow_task(&store.stamp(), workflow, "unused")
            .unwrap();
        assert_eq!(readiness(store, &initial, false), Ok(()));
    }
    let id = initial["task_commands"]["up"].as_str().unwrap().to_owned();
    let mut task = object!({"schema_version":1,"command_id":id,"workspace":command["workspace"],"operation":"run",
        "arguments":{"construction_id":command["arguments"]["construction_id"],"construction_request_digest":command["arguments"]["construction_request_digest"],
        "workflow_id":workflow,"task_path":"up","input_results":{}},"profile_id":p.profile_id,"trust_grants":[],"expected_incarnation":store.stamp.incarnation});
    if let Some(partition) = command["arguments"].get("partition") {
        task["arguments"]["partition"] = partition.clone();
    }
    let (admitted, exit, _) = cleanup::controls::admit_and_exit(
        store,
        &task,
        initial["records"]["run"]["record_id"].as_str().unwrap(),
        90,
    );
    let before = image(&store.connection);
    assert_eq!(run(store, p, &command, true), Err(Error("RESOURCE_LIMIT")));
    assert_eq!(image(&store.connection), before);
    for (condition, insertions) in [
        (
            "BEFORE INSERT ON facts WHEN NEW.kind='WORKFLOW_TASK_UNKNOWN_RECONCILED'",
            1,
        ),
        (
            "BEFORE INSERT ON read_projection_versions WHEN NEW.entity_key LIKE 'task-unknown:%'",
            2,
        ),
        (
            "BEFORE INSERT ON read_projection_versions WHEN NEW.entity_key='workspace' AND EXISTS(SELECT 1 FROM facts f JOIN read_projection_versions v ON v.valid_from=f.sequence JOIN workspace_header h ON h.last_sequence=f.sequence WHERE f.kind='WORKFLOW_TASK_UNKNOWN_RECONCILED' AND v.entity_key LIKE 'task-unknown:%' AND f.owner_generation=h.generation)",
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
        store.connection.execute_batch(&format!("CREATE TEMP TRIGGER unknown_abort {condition} BEGIN SELECT RAISE(ABORT,'reconciliation prefix reached'); END;")).unwrap();
        assert_eq!(run(store, p, &command, false), Err(Error("STORAGE_IO")));
        store
            .connection
            .update_hook(None::<fn(rusqlite::hooks::Action, &str, &str, i64)>)
            .unwrap();
        store
            .connection
            .execute_batch("DROP TRIGGER unknown_abort")
            .unwrap();
        assert_eq!(
            reached.load(std::sync::atomic::Ordering::Relaxed),
            insertions
        );
        assert_eq!(image(&store.connection), before);
    }
    let operation =
        read_operation::Operation::begin(&store.connection, p, std::time::Instant::now()).unwrap();
    let cut = publication::cut(&store.connection).unwrap();
    let body = derive(&store.connection, p, &initial, "up", &id, cut).unwrap();
    let mut workspace = state(&store.connection).unwrap();
    workspace["generation"] = body["owner_generation"].clone();
    workspace["last_sequence"] = body["committed_sequence"].clone();
    let acquired = object!({"generation":body["owner_generation"]});
    let bytes = canonical(&body, p).unwrap().len() * 2
        + canonical(&workspace, p).unwrap().len()
        + canonical(&acquired, p).unwrap().len();
    operation.finish(&store.connection, Ok(())).unwrap();
    let mut short_initial_response = p.clone();
    short_initial_response.query_bytes = canonical(&body, p).unwrap().len() - 1;
    assert_eq!(
        run(store, &short_initial_response, &command, false),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(image(&store.connection), before);
    let mut short_bytes = p.clone();
    short_bytes.payload["limits"]["transaction_batch_bytes"] = (bytes - 1).to_string().into();
    let mut short_events = p.clone();
    short_events.payload["limits"]["transaction_batch_events"] = "1".into();
    for short in [&short_bytes, &short_events] {
        assert_eq!(
            run(store, short, &command, false),
            Err(Error("RESOURCE_LIMIT"))
        );
        assert_eq!(image(&store.connection), before);
    }
    let mut exact = p.clone();
    exact.payload["limits"]["transaction_batch_bytes"] = bytes.to_string().into();
    exact.payload["limits"]["transaction_batch_events"] = "2".into();
    let outcome = run(store, &exact, &command, false).unwrap();
    assert_eq!(outcome, body);
    let after = image(&store.connection);
    assert_eq!(run(store, p, &command, false).unwrap(), outcome);
    assert_eq!(image(&store.connection), after);
    let response_bytes = canonical(&outcome, p).unwrap().len();
    let mut short_response = p.clone();
    short_response.query_bytes = response_bytes - 1;
    assert_eq!(
        run(store, &short_response, &command, false),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(image(&store.connection), after);
    let mut exact_response = p.clone();
    exact_response.query_bytes = response_bytes;
    assert_eq!(
        run(store, &exact_response, &command, false).unwrap(),
        outcome
    );
    assert_eq!(image(&store.connection), after);
    assert_eq!(
        runtime_admissions::load(&store.connection, p, &id)
            .unwrap()
            .unwrap()["attempt"],
        admitted.receipt()["attempt"]
    );
    assert_eq!(
        launch::read_body(
            &store.connection,
            p,
            admitted.receipt()["launch_intent_id"].as_str().unwrap()
        )
        .unwrap(),
        exit
    );
    if HANDLER_READINESS.get() {
        handler_readiness(store, &initial, &outcome);
    }
}

fn assert_waiting(store: &Store<'_>, initial: &WorkflowInitialView, path: &str) {
    let id = initial["task_commands"][path].as_str().unwrap();
    assert!(
        runtime_admissions::load(&store.connection, store.profile, id)
            .unwrap()
            .is_none()
    );
    assert!(
        task_completions::read(&store.connection, store.profile, id)
            .unwrap()
            .is_none()
    );
    let progress = store
        .workflow_progress_view(initial["command"]["command_id"].as_str().unwrap())
        .unwrap();
    assert!(!progress.canceled_tasks().contains_key(path));
}

fn assert_selected_pending(store: &Store<'_>, initial: &WorkflowInitialView) {
    let selected = flow_model::workflow::selected_paths(
        &initial["command"],
        &initial["construction"]["definition"],
        store.profile,
    )
    .unwrap();
    assert_eq!(
        selected,
        ["down", "good", "unused", "up"].into_iter().collect()
    );
    let progress = store
        .workflow_progress_view(initial["command"]["command_id"].as_str().unwrap())
        .unwrap();
    assert_eq!(progress.tasks().len(), 1);
    assert!(progress.completed_task("good").is_some());
    assert!(progress.canceled_tasks().is_empty());
    assert!(!progress.has_unresolved_tasks());
    for path in ["unused", "up", "down"] {
        assert!(progress.completed_task(path).is_none(), "{path}");
    }
    // Full selected coverage is still pending, regardless of down's readiness.
    assert_eq!(progress.classifications().len(), 0);
    let operation = read_operation::Operation::begin(
        &store.connection,
        store.profile,
        std::time::Instant::now(),
    )
    .unwrap();
    assert!(
        workflows::outcome(
            &store.connection,
            store.profile,
            initial["command"]["command_id"].as_str().unwrap(),
        )
        .unwrap()
        .is_none()
    );
    operation.finish(&store.connection, Ok(())).unwrap();
}

fn complete_good(store: &mut Store<'_>, initial: &WorkflowInitialView) {
    // Native admission, process authorization, exit and publication; no installed
    // positive receipt or worker execution claim. This task has no secret input.
    let mut task = initial["command"].clone();
    task["operation"] = "run".into();
    task["command_id"] = initial["task_commands"]["good"].clone();
    task["arguments"] = object!({
        "construction_id":initial["command"]["arguments"]["construction_id"],
        "construction_request_digest":initial["command"]["arguments"]["construction_request_digest"],
        "workflow_id":initial["command"]["command_id"],"task_path":"good","input_results":{}
    });
    let run = initial["records"]["run"]["record_id"].as_str().unwrap();
    let failed = ONE_FAILED.get() || EARLY_COMPLETION.get() == EarlyCompletion::OneDone;
    let (admitted, exit, binding) = if failed {
        // Controller-synthetic process observations, but genuine native grants,
        // authorization and nonzero exit evidence, not SQL-installed positives.
        let (admitted, launch, process, binding) =
            cleanup::controls::admit_permitted(store, &task, run, 91);
        let exit = store
            .record_launch_exit(&launch, &process, Some(1), None)
            .unwrap();
        assert_eq!(exit["observed_exit"]["exit_code"], 1);
        (admitted, exit, binding)
    } else {
        cleanup::controls::admit_and_exit(store, &task, run, 91)
    };
    let admission = runtime_admissions::load(
        &store.connection,
        store.profile,
        task["command_id"].as_str().unwrap(),
    )
    .unwrap()
    .unwrap();
    assert!(
        admission["context"]["secret_bindings"]
            .as_object()
            .unwrap()
            .is_empty()
    );
    drop(admission);
    let mut proposal = super::super::dependency_tests::completion(
        &binding,
        object!({"tag":"int","decimal":"7"}),
        store.profile,
    );
    if failed {
        proposal["payload"]["entries"]["outcome"]["value"] = "FAILED".into();
        proposal["payload"]["entries"]["output_slots"]["items"] = object!([]);
    }
    let receipt = store
        .commit_task_completion(&admitted, &proposal, &exit)
        .unwrap();
    assert_eq!(
        receipt["execution"],
        if failed { "FAILED" } else { "SUCCEEDED" }
    );
    assert_eq!(receipt["completion_committed"], true);
}

// This is a test-owned matched successor, not shipped activation or migration.
// Retain every capability already enabled by the genuine recovery fixture.
fn enable_handlers(store: &Store<'_>) {
    let path = store.root.path("format.json");
    let mut format = json::parse(
        &std::fs::read(&path).unwrap()[crate::storage_format::HEADER_MAGIC.len()..],
        store.profile.limits,
    )
    .unwrap();
    format["record_contracts"]["required_contracts"][crate::storage_format::TERMINAL_HANDLERS] =
        object!(1);
    if MIN_ONE_SUCCESS.get() {
        format["record_contracts"]["required_contracts"]
            [crate::storage_format::ALL_DONE_MIN_ONE_SUCCESS] = object!(1);
    }
    if ONE_FAILED.get() {
        format["record_contracts"]["required_contracts"][crate::storage_format::ONE_FAILED] =
            object!(1);
    }
    if early_completion() {
        format["record_contracts"]["required_contracts"]
            [crate::storage_format::EARLY_COMPLETION_JOINS] = object!(1);
        assert!(
            format["record_contracts"]["required_contracts"]
                .get(crate::storage_format::ONE_FAILED)
                .is_none()
        );
        assert!(
            format["record_contracts"]["required_contracts"]
                .get(crate::storage_format::ALL_DONE_MIN_ONE_SUCCESS)
                .is_none()
        );
    }
    format["record_contracts_digest"] = crate::storage_format::digest(&format["record_contracts"])
        .unwrap()
        .into();
    let mut genesis = file_outputs::read_fact(
        &store.connection,
        store.profile,
        1,
        "WORKSPACE_INITIALIZED",
        format["workspace_id"].as_str().unwrap(),
    )
    .unwrap();
    genesis["record_contracts"] = format["record_contracts"].clone();
    genesis["record_contracts_digest"] = format["record_contracts_digest"].clone();
    let bytes = canonical(&genesis, store.profile).unwrap();
    store
        .connection
        .execute(
            "UPDATE facts SET canonical_body=?1,body_digest=?2 WHERE sequence=1",
            params![&bytes, identity::blob_digest(&bytes)],
        )
        .unwrap();
    let mut bytes = crate::storage_format::HEADER_MAGIC.to_vec();
    bytes.extend(canonical(&format, store.profile).unwrap());
    std::fs::write(path, bytes).unwrap();
    check_header(&store.connection, &format, store.profile).unwrap();
}

fn readiness(store: &Store<'_>, initial: &WorkflowInitialView, exhaust: bool) -> Result<(), Error> {
    let operation = read_operation::Operation::begin(
        &store.connection,
        store.profile,
        std::time::Instant::now(),
    )?;
    if exhaust {
        read_operation::step(
            &store.connection,
            read_operation::remaining_work(&store.connection),
        )?;
    }
    let good = if MIN_ONE_SUCCESS.get() || ONE_FAILED.get() || early_completion() {
        let receipt = task_completions::read(
            &store.connection,
            store.profile,
            initial["task_commands"]["good"].as_str().unwrap(),
        )?;
        if MIN_ONE_SUCCESS.get() && receipt.is_none() {
            return operation.finish(&store.connection, Err(Error("CORRUPT_STORE")));
        }
        receipt
    } else {
        None
    };
    let result = workflows::require_task_ready(
        &store.connection,
        store.profile,
        initial,
        "down",
        good.as_ref().map(|receipt| ("good", &**receipt)),
    );
    operation.finish(&store.connection, result)
}

fn handler_readiness(store: &Store<'_>, initial: &WorkflowInitialView, unknown: &Value) {
    // admit_and_exit above uses synthetic native process observations, not an
    // actual worker. Reconciliation, admission and retained reservations are real
    // Store protocol transitions. Only the join modes publish good's genuine
    // native completion; up remains unknown and must never become a failure.
    assert_eq!(unknown["state"], "UNKNOWN");
    assert_eq!(unknown["local_process"], "QUIESCENT");
    assert_eq!(unknown["reservation"], "HELD");
    assert_eq!(unknown["external_effects"], "UNRESOLVED");
    assert_eq!(unknown["execution_authorized"], false);
    if ONE_FAILED.get() || early_completion() {
        // UNKNOWN reconciliation advances durable ownership. This fixture's
        // old Store handle must not regain fresh progress authority.
        assert!(matches!(
            store.workflow_progress_view(initial["command"]["command_id"].as_str().unwrap()),
            Err(Error("STALE_OWNER"))
        ));
        let operation = read_operation::Operation::begin(
            &store.connection,
            store.profile,
            std::time::Instant::now(),
        )
        .unwrap();
        let canceled =
            workflow_cancellations::references(&store.connection, store.profile, initial, None)
                .unwrap();
        assert!(canceled.contains_key("unused"));
        let good = task_completions::read(
            &store.connection,
            store.profile,
            initial["task_commands"]["good"].as_str().unwrap(),
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            good["execution"],
            if EARLY_COMPLETION.get() == EarlyCompletion::OneSuccess {
                "SUCCEEDED"
            } else {
                "FAILED"
            }
        );
        for path in ["unused", "up", "down"] {
            assert!(
                task_completions::read(
                    &store.connection,
                    store.profile,
                    initial["task_commands"][path].as_str().unwrap(),
                )
                .unwrap()
                .is_none()
            );
        }
        operation.finish(&store.connection, Ok(())).unwrap();
    }
    let down = initial["construction"]["definition"]["payload"]["tasks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|task| task["path"] == "down")
        .unwrap();
    assert_eq!(
        down["control_rule"],
        if ONE_FAILED.get() {
            "one_failed"
        } else if EARLY_COMPLETION.get() == EarlyCompletion::OneSuccess {
            "one_success"
        } else if EARLY_COMPLETION.get() == EarlyCompletion::OneDone {
            "one_done"
        } else if MIN_ONE_SUCCESS.get() {
            "all_done_min_one_success"
        } else {
            "all_done"
        }
    );
    let before = image(&store.connection);
    assert_eq!(
        readiness(store, initial, true),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(
        readiness(store, initial, false),
        Err(Error("WORKFLOW_TASK_UNCERTAIN"))
    );
    assert_eq!(image(&store.connection), before);

    // Change both durable copies and their digests: refusal must reauthenticate
    // original admission/process evidence, not merely compare the two copies.
    let sequence = number(&unknown["committed_sequence"]).unwrap();
    let id = unknown["command_id"].as_str().unwrap();
    for (pointer, replacement) in [
        ("/state", object!("FAILED")),
        ("/reservation", object!("RELEASED")),
        ("/execution_authorized", object!(true)),
        ("/task_path", object!("down")),
        (
            "/attempt_id",
            object!("attempt:r128:ffffffffffffffffffffffffffffffff"),
        ),
        (
            "/process_exit/digest",
            object!("sha256:ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"),
        ),
    ] {
        store
            .connection
            .execute_batch("SAVEPOINT handler_unknown_auth")
            .unwrap();
        let mut corrupt = unknown.clone();
        *corrupt.pointer_mut(pointer).unwrap() = replacement;
        let bytes = canonical(&corrupt, store.profile).unwrap();
        let digest = identity::blob_digest(&bytes);
        store
            .connection
            .execute(
                "UPDATE facts SET canonical_body=?1,body_digest=?2 WHERE sequence=?3",
                params![&bytes, &digest, sequence],
            )
            .unwrap();
        assert_eq!(store.connection.execute(
            "UPDATE read_projection_versions SET body=?1,body_digest=?2 WHERE entity_key=?3",
            params![&bytes, &digest, key(id)],
        ).unwrap(), 1);
        assert_eq!(
            readiness(store, initial, false),
            Err(Error("CORRUPT_STORE")),
            "{pointer}"
        );
        store
            .connection
            .execute_batch("ROLLBACK TO handler_unknown_auth; RELEASE handler_unknown_auth")
            .unwrap();
        assert_eq!(image(&store.connection), before);
    }
    assert_eq!(
        readiness(store, initial, false),
        Err(Error("WORKFLOW_TASK_UNCERTAIN"))
    );
    assert_eq!(image(&store.connection), before);
    if MIN_ONE_SUCCESS.get() || ONE_FAILED.get() || early_completion() {
        // The barrier is uncertainty, not a synthesized failed completion.
        assert!(
            task_completions::read(
                &store.connection,
                store.profile,
                initial["task_commands"]["up"].as_str().unwrap(),
            )
            .unwrap()
            .is_none()
        );
        assert_eq!(image(&store.connection), before);
    }
}

#[test]
fn unknown_reconciliation_rolls_back_late_writes_and_obeys_inherited_and_exact_bounds() {
    REQUESTED.set(true);
    invocation_segments::controls::unknown_fixture();
    REQUESTED.set(false);
}

#[test]
fn handler_readiness_retains_quiescent_unknown_and_reauthenticates_native_evidence() {
    REQUESTED.set(true);
    HANDLER_READINESS.set(true);
    invocation_segments::controls::unknown_fixture();
    HANDLER_READINESS.set(false);
    REQUESTED.set(false);
}

#[test]
fn min_one_success_join_retains_hidden_quiescent_unknown_and_reauthenticates_native_evidence() {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            MIN_ONE_SUCCESS.set(false);
            HANDLER_READINESS.set(false);
            REQUESTED.set(false);
        }
    }
    let _reset = Reset;
    REQUESTED.set(true);
    HANDLER_READINESS.set(true);
    MIN_ONE_SUCCESS.set(true);
    invocation_segments::controls::unknown_fixture();
}

#[test]
fn one_failed_join_is_ready_with_waiting_parent_but_retains_hidden_quiescent_unknown() {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            ONE_FAILED.set(false);
            HANDLER_READINESS.set(false);
            REQUESTED.set(false);
        }
    }
    let _reset = Reset;
    REQUESTED.set(true);
    HANDLER_READINESS.set(true);
    ONE_FAILED.set(true);
    invocation_segments::controls::unknown_fixture();
}

fn early_completion_fixture(mode: EarlyCompletion) {
    assert!(matches!(
        mode,
        EarlyCompletion::OneSuccess | EarlyCompletion::OneDone
    ));
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            EARLY_COMPLETION.set(EarlyCompletion::Disabled);
            HANDLER_READINESS.set(false);
            REQUESTED.set(false);
        }
    }
    let _reset = Reset;
    REQUESTED.set(true);
    HANDLER_READINESS.set(true);
    EARLY_COMPLETION.set(mode);
    invocation_segments::controls::unknown_fixture();
}

#[test]
fn one_success_join_is_ready_with_waiting_parent_but_retains_hidden_quiescent_unknown() {
    early_completion_fixture(EarlyCompletion::OneSuccess);
}

#[test]
fn one_done_join_is_ready_with_failed_and_waiting_parents_but_retains_hidden_quiescent_unknown() {
    early_completion_fixture(EarlyCompletion::OneDone);
}
