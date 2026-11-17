//! Native lifecycle transaction controls on the genuine construction fixture.
use super::*;
use std::cell::Cell;

thread_local! {
    static REQUESTED: Cell<bool> = const { Cell::new(false) };
    static FACT_REACHED: Cell<bool> = const { Cell::new(false) };
    static BUDGET_REACHED: Cell<bool> = const { Cell::new(false) };
    static BUDGET_BYTES: Cell<usize> = const { Cell::new(0) };
}

pub(crate) fn requested() -> bool {
    REQUESTED.get()
}

pub(crate) fn scope_fact_reached(c: &Connection) {
    if requested() {
        assert!(c.query_row("SELECT EXISTS(SELECT 1 FROM facts WHERE kind='WORKFLOW_INTENDED') AND EXISTS(SELECT 1 FROM facts WHERE kind='RESOURCE_SCOPE_INTENDED')",[],|r|r.get::<_,bool>(0)).unwrap());
        FACT_REACHED.set(true);
    }
}

pub(crate) fn resolution_fact_reached(c: &Connection) {
    if requested() {
        assert!(c.query_row("SELECT EXISTS(SELECT 1 FROM facts WHERE kind='RESOURCE_SCOPE_RESOLVED') AND (SELECT count(*) FROM task_completions)=3",[],|r|r.get::<_,bool>(0)).unwrap());
        FACT_REACHED.set(true);
    }
}

pub(crate) struct ResolutionProfiles<'a> {
    pub no_events: &'a OperationalProfile,
    pub short_bytes: &'a mut OperationalProfile,
    pub exact: &'a mut OperationalProfile,
}

pub(crate) fn budget_reached(bytes: usize) {
    if requested() {
        BUDGET_REACHED.set(true);
        BUDGET_BYTES.set(bytes);
    }
}

fn image(c: &Connection) -> Vec<(String, Vec<Vec<String>>)> {
    let mut statement = c.prepare("SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name").unwrap();
    let tables = statement
        .query_map([], |r| r.get::<_, String>(0))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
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
                        .map(|i| format!("{:?}", row.get_ref(i).unwrap()))
                        .collect::<Vec<_>>())
                })
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            (table, rows)
        })
        .collect()
}

fn enable(store: &Store<'_>) {
    // Test-owned matched successor, not migration or shipped activation.
    let path = store.root.path("format.json");
    let mut format =
        json::parse(&std::fs::read(&path).unwrap()[5..], store.profile.limits).unwrap();
    format["record_contracts"]["required_contracts"][storage_format::RESOURCE_SCOPE] = object!(1);
    format["record_contracts_digest"] = storage_format::digest(&format["record_contracts"])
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
    let mut bytes = storage_format::HEADER_MAGIC.to_vec();
    bytes.extend(canonical(&format, store.profile).unwrap());
    std::fs::write(path, bytes).unwrap();
    check_header(&store.connection, &format, store.profile).unwrap();
}

pub(crate) fn intent<'p>(
    store: &mut Store<'p>,
    p: &'p OperationalProfile,
    short: &'p OperationalProfile,
    short_bytes: &'p mut OperationalProfile,
    exact: &'p mut OperationalProfile,
    base: &Value,
    resolution_profiles: ResolutionProfiles<'p>,
) {
    enable(store);
    let mut command = base.clone();
    command["arguments"]["targets"] = object!([{"task_path":"unused","output_name":"result"}]);
    let cleanup_command = format!("command:r128:{}", "c".repeat(32));
    command["arguments"]["resource_scope"] = object!({"version":1,"setup_task":"up","handle_output":"result",
        "protected_tasks":["unused"],"cleanup_task":"down","handle_input":"x","release_output":"result",
        "cleanup_command_id":cleanup_command,"ownership_contract":"CREATOR_RUN_ATTEMPT:1"});
    let commands = object!({"up":format!("command:r128:{}","d".repeat(32)),"unused":format!("command:r128:{}","e".repeat(32))});
    let run = format!("run:r128:{}", "f".repeat(32));
    let key = role_key(&command["arguments"]["construction_id"], "down", p).unwrap();
    let before = image(&store.connection);
    for target in [&key, &slot_key(&cleanup_command)] {
        FACT_REACHED.set(false);
        store.connection.execute_batch(&format!("CREATE TEMP TRIGGER cleanup_intent_abort BEFORE INSERT ON read_projection_versions WHEN NEW.entity_key='{target}' AND EXISTS(SELECT 1 FROM facts WHERE kind='RESOURCE_SCOPE_INTENDED' AND sequence=NEW.valid_from) BEGIN SELECT RAISE(ABORT,'scope fact and prior workflow writes reached'); END;")).unwrap();
        assert_eq!(
            store.begin_workflow(&command, &run, &commands),
            Err(Error("STORAGE_IO"))
        );
        assert!(FACT_REACHED.get());
        store
            .connection
            .execute_batch("DROP TRIGGER cleanup_intent_abort")
            .unwrap();
        assert_eq!(image(&store.connection), before);
    }
    BUDGET_REACHED.set(false);
    store.profile = short;
    assert_eq!(
        store.begin_workflow(&command, &run, &commands),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert!(BUDGET_REACHED.get());
    assert_eq!(image(&store.connection), before);
    let bytes = BUDGET_BYTES.get();
    assert!(bytes > 0);
    short_bytes.payload["limits"]["transaction_batch_bytes"] = (bytes - 1).to_string().into();
    exact.payload["limits"]["transaction_batch_bytes"] = bytes.to_string().into();
    exact.payload["limits"]["transaction_batch_events"] = "2".into();
    store.profile = short_bytes;
    BUDGET_REACHED.set(false);
    assert_eq!(
        store.begin_workflow(&command, &run, &commands),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert!(BUDGET_REACHED.get());
    assert_eq!(BUDGET_BYTES.get(), bytes);
    assert_eq!(image(&store.connection), before);
    store.profile = exact;
    let intended = store.begin_workflow(&command, &run, &commands).unwrap();
    store.profile = p;
    assert_eq!(intended["command"], command);
    assert!(read(&store.connection, p, &key).unwrap().is_some());
    assert_eq!(
        store
            .connection
            .query_row("SELECT count(*) FROM runtime_admissions", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
    assert_eq!(
        store
            .workflow_progress(command["command_id"].as_str().unwrap())
            .unwrap()["initial"]["command"],
        command
    );
    resolution(
        store,
        p,
        &command,
        &commands,
        &run,
        &key,
        resolution_profiles,
    );
}

fn event(kind: &str, number: usize) -> String {
    format!("{kind}:r128:{number:032x}")
}

// Native protocol fixture, not another executor or a claim of real Python work.
// Receipts below are committed by the ordinary authoritative APIs, not inserted.
fn complete_task(
    store: &mut Store<'_>,
    command: &Value,
    run: &str,
    number: usize,
    value: Value,
) -> Value {
    let (admitted, exit, binding) = admit_and_exit(store, command, run, number);
    let proposal = super::super::dependency_tests::completion(&binding, value, store.profile);
    store
        .commit_task_completion(&admitted, &proposal, &exit)
        .unwrap()
}

pub(crate) fn admit_and_exit(
    store: &mut Store<'_>,
    command: &Value,
    run: &str,
    number: usize,
) -> (AdmittedTask, Value, flow_model::worker::Binding) {
    let (admitted, launch, process, binding) = admit_permitted(store, command, run, number);
    let exit = store
        .record_launch_exit(&launch, &process, Some(0), None)
        .unwrap();
    (admitted, exit, binding)
}

pub(crate) fn admit_permitted(
    store: &mut Store<'_>,
    command: &Value,
    run: &str,
    number: usize,
) -> (
    AdmittedTask,
    LaunchIntent,
    Value,
    flow_model::worker::Binding,
) {
    use flow_model::{environment::Selection, worker::Binding};
    let owner = store.stamp();
    let p = store.profile;
    let interpreter = identity::content_id(
        "fingerprint",
        &object!({"fixture":"native interpreter observation"}),
        p.limits,
    )
    .unwrap();
    let digest = identity::blob_digest(b"native fixture interpreter");
    let binding = Binding {
        channel_id: event("channel", number),
        incarnation: owner.incarnation.clone(),
        owner_generation: owner.generation as u64,
        run_id: run.to_owned(),
        attempt_id: event("attempt", number),
        segment_id: event("segment", number),
        task_path: command["arguments"]["task_path"]
            .as_str()
            .unwrap()
            .to_owned(),
    };
    let spawn = object!({"argv":["/fixture/python","-I","-S","-c","@rustflow:python-worker/1"],
        "cwd":store.root.sqlite_path().unwrap().parent().unwrap().to_str().unwrap(),"environment":{},
        "bootstrap":{"interpreter_digest":digest,"source_digest":identity::blob_digest(include_bytes!("../../../python/rustflow_worker/bootstrap.py")),
            "binding":{"channel_id":binding.channel_id,"incarnation":binding.incarnation,"owner_generation":binding.owner_generation.to_string(),
                "run_id":binding.run_id,"attempt_id":binding.attempt_id,"segment_id":binding.segment_id,"task_path":binding.task_path},"profile_id":p.profile_id}});
    let admitted = store
        .admit_construction_task(
            &owner,
            AdmissionSpec {
                command,
                selection: Selection {
                    interpreter_identity: &interpreter,
                    interpreter_digest: &digest,
                    abi: "fixture-abi",
                    profile_id: &p.profile_id,
                },
                binding: &binding,
                launch_intent_id: &event("command", number + 100),
                spawn_request: &spawn,
            },
        )
        .unwrap();
    let launch = store.admitted_task_launch(&admitted, &spawn).unwrap();
    let process = object!({"pid":number.to_string(),"start_ticks":"567","boot_id":"fixture-boot",
        "containment":"fixture-namespace","channel_id":binding.channel_id});
    store
        .register_admitted_process(&admitted, &launch, &process)
        .unwrap();
    drop(store.permit_launch(&launch).unwrap());
    store
        .task_execution_permit(&admitted)
        .unwrap()
        .authorize(&binding, &process)
        .unwrap();
    (admitted, launch, process, binding)
}

fn resolution<'p>(
    store: &mut Store<'p>,
    p: &'p OperationalProfile,
    workflow: &Value,
    commands: &Value,
    run: &str,
    key: &str,
    profiles: ResolutionProfiles<'p>,
) {
    let mut task = workflow.clone();
    task["operation"] = "run".into();
    task["arguments"] = object!({"construction_id":workflow["arguments"]["construction_id"],
        "construction_request_digest":workflow["arguments"]["construction_request_digest"],"workflow_id":workflow["command_id"],"task_path":"up"});
    task["command_id"] = commands["up"].clone();
    let owner = store.stamp();
    let acquired = object!({"tag":"map","entries":{
        "state":{"tag":"text","value":"ACQUIRED"},"resource_id":{"tag":"text","value":"native-test-owned-resource"},
        "creator_run_id":{"tag":"text","value":run},"creator_attempt_id":{"tag":"text","value":event("attempt",700)},
        "creator_incarnation":{"tag":"text","value":owner.incarnation}}});
    let setup = complete_task(store, &task, run, 700, acquired.clone());
    task["arguments"]["task_path"] = "unused".into();
    task["command_id"] = commands["unused"].clone();
    complete_task(store, &task, run, 701, object!({"tag":"int","decimal":"7"}));
    let production = store
        .finish_workflow(workflow["command_id"].as_str().unwrap())
        .unwrap();
    task["command_id"] = workflow["arguments"]["resource_scope"]["cleanup_command_id"].clone();
    task["arguments"]
        .as_object_mut()
        .unwrap()
        .remove("workflow_id");
    task["arguments"]["task_path"] = "down".into();
    task["arguments"]["cleanup_scope_id"] = key.into();
    task["arguments"]["input_results"] = object!({"x":{"producer_command_id":commands["up"],"output_name":"result","result_id":setup["outputs"]["result"]["result"]["record_id"]}});
    let mut released = acquired;
    released["entries"]["state"]["value"] = "RELEASED".into();
    let completion = complete_task(store, &task, &event("run", 900), 702, released);
    let before = image(&store.connection);
    let projection_key = format!("cleanup-resolution:{key}");
    for target in [&projection_key, "workspace"] {
        FACT_REACHED.set(false);
        store.connection.execute_batch(&format!("CREATE TEMP TRIGGER cleanup_resolution_abort BEFORE INSERT ON read_projection_versions WHEN NEW.entity_key='{target}' AND EXISTS(SELECT 1 FROM facts WHERE kind='RESOURCE_SCOPE_RESOLVED' AND sequence=NEW.valid_from) BEGIN SELECT RAISE(ABORT,'resolution fact and prior writes reached'); END;")).unwrap();
        assert_eq!(store.resolve_cleanup(&task), Err(Error("STORAGE_IO")));
        assert!(FACT_REACHED.get());
        store
            .connection
            .execute_batch("DROP TRIGGER cleanup_resolution_abort")
            .unwrap();
        assert_eq!(image(&store.connection), before);
    }
    BUDGET_REACHED.set(false);
    store.profile = profiles.no_events;
    assert_eq!(store.resolve_cleanup(&task), Err(Error("RESOURCE_LIMIT")));
    assert!(BUDGET_REACHED.get());
    assert_eq!(image(&store.connection), before);
    let bytes = BUDGET_BYTES.get();
    profiles.short_bytes.payload["limits"]["transaction_batch_bytes"] =
        (bytes - 1).to_string().into();
    profiles.exact.payload["limits"]["transaction_batch_bytes"] = bytes.to_string().into();
    profiles.exact.payload["limits"]["transaction_batch_events"] = "1".into();
    store.profile = profiles.short_bytes;
    BUDGET_REACHED.set(false);
    assert_eq!(store.resolve_cleanup(&task), Err(Error("RESOURCE_LIMIT")));
    assert!(BUDGET_REACHED.get());
    assert_eq!(BUDGET_BYTES.get(), bytes);
    assert_eq!(image(&store.connection), before);
    store.profile = profiles.exact;
    let resolved = store.resolve_cleanup(&task).unwrap();
    store.profile = p;
    assert_eq!(resolved["state"], "RESOLVED");
    let after = image(&store.connection);
    assert_eq!(store.resolve_cleanup(&task).unwrap(), resolved);
    assert_eq!(image(&store.connection), after);
    assert_eq!(store.task_completion(&task).unwrap().unwrap(), completion);
    assert_eq!(
        store.workflow_outcome(workflow).unwrap().unwrap(),
        production
    );
}

#[test]
fn lifecycle_intent_and_resolution_rollback_bounds_and_replay() {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            REQUESTED.set(false);
        }
    }
    let _reset = Reset;
    REQUESTED.set(true);
    super::super::dependency_tests::cleanup_intent_fixture();
}
