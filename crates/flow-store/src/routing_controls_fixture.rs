//! INDEPENDENT V1 setup, derived from dependency_tests' native factory setup.
//! All workflow intentions, cancellations and recovery history use public writers.
//! Only the existing matched V1 contract fixture helper configures the empty store.
use super::*;
use crate::test_scratch::Scratch;

/// Composed fixture profile: candidate limits, wall-clock lifetimes raised
/// (see `crate::test_profiles`). Deadline controls use explicit expiry.
pub(in crate::workspace) fn profile() -> OperationalProfile {
    crate::test_profiles::fixture_profile(include_bytes!(
        "../../../profiles/candidates/builder-linux.json"
    ))
}

pub(super) fn pending(
    p: &OperationalProfile,
    finish: impl FnOnce(&mut Store<'_>, &Value),
) -> (Scratch, std::path::PathBuf, Value) {
    with_construction(p, |store, command, path| {
        store
            .begin_workflow(
                command,
                &event("run", 9),
                &object!({"up":event("command",10),"down":event("command",20)}),
            )
            .unwrap();
        eprintln!(
            "INDEPENDENT_FIXTURE {} pending public V1 writer",
            path.display()
        );
        finish(store, command);
    })
}

pub(super) fn with_construction(
    p: &OperationalProfile,
    finish: impl FnOnce(&mut Store<'_>, &Value, &Path),
) -> (Scratch, std::path::PathBuf, Value) {
    let scratch = Scratch::new("routing-controls");
    let path = scratch.path().join("workspace");
    initialize(&path, &event_id("command").unwrap(), p).unwrap();
    let mut store = Store::open(&path, p).unwrap();
    invocation_segments::controls::enable(&store);
    let owner = store.stamp();
    let policy = capture_policy::record(p).unwrap();
    store
        .register_source_capture_policy(&owner, &event("command", 2), &policy)
        .unwrap();
    let captured = CapturedSource::capture(
        b"def up(context): return None\ndef down(context): return None\n",
        "python",
        policy["record_id"].as_str().unwrap(),
        p.limits,
        source_capture_budget(p).unwrap(),
    )
    .unwrap();
    let source_id = captured.record()["record_id"].clone();
    let mut capture = store
        .prepare_source_capture(&owner, &event("command", 3), captured)
        .unwrap();
    capture.install().unwrap();
    capture.commit().unwrap();
    let interpreter = identity::content_id(
        "fingerprint",
        &object!({"fixture":"native interpreter observation"}),
        p.limits,
    )
    .unwrap();
    let bootstrap = include_bytes!("../../../python/rustflow_worker/bootstrap.py");
    let executor = [
        include_bytes!("../../../python/rustflow_worker/values.py").as_slice(),
        b"\n",
        include_bytes!("../../../python/rustflow_worker/task.py").as_slice(),
    ]
    .concat();
    let sdk = b"native fixture SDK observation";
    let environment = record(
        "environment",
        object!({"interpreter_identity":interpreter,"interpreter_digest":identity::blob_digest(b"native fixture interpreter"),"abi":"fixture-abi","platform_profile_id":p.profile_id,
        "dependency_files":[{"path":"builtin:flow_sdk/bundle-v1","digest":identity::blob_digest(sdk),"size_bytes":sdk.len().to_string(),"role":"TRUSTED_BOOTSTRAP"},
        {"path":"builtin:rustflow_worker/bootstrap.py","digest":identity::blob_digest(bootstrap),"size_bytes":bootstrap.len().to_string(),"role":"TRUSTED_BOOTSTRAP"},
        {"path":"builtin:rustflow_worker/task.py","digest":identity::blob_digest(&executor),"size_bytes":executor.len().to_string(),"role":"TRUSTED_TASK_EXECUTOR"}],
        "editable_source_ids":[],"relevant_context_fields":[],"preparation":{"tag":"map","entries":{}},"closure_status":"OPAQUE_NONCACHEABLE"}),
        p,
    );
    store
        .register_environment(&owner, &event("command", 4), &environment)
        .unwrap();
    let execution = execution_policy::record(p).unwrap();
    store
        .register_task_execution_policy(&owner, &event("command", 5), &execution)
        .unwrap();
    let approval = store
        .approve_trusted_compile(
            &owner,
            &event("command", 6),
            &object!({"source_snapshot_ids":[source_id],"environment_id":environment["record_id"]}),
        )
        .unwrap();
    let construction = event("command", 7);
    let launch_id = event("command", 8);
    let request = object!({"argv":["/bin/true"]});
    store.begin_construction(&owner, &construction, &object!({"operation":"trusted_builder","arguments":{"source":path.join("source.py").to_str().unwrap(),"interpreter":"/fixture/python","cwd":path.to_str().unwrap(),"trust_project":true,"targets":[{"task_path":"down","output_name":"result"}]},"profile_id":p.profile_id,"trust_project":true}),
        &object!({"source_id":source_id,"environment_id":environment["record_id"],"approval_id":approval["record"]["record_id"],"policy_id":execution["record_id"],"launch_id":launch_id,"launch_request_digest":identity::blob_digest(&canonical(&request,p).unwrap())})).unwrap();
    let launch = store.begin_launch(&launch_id, &request).unwrap();
    let process = object!({"pid":"123","start_ticks":"456","boot_id":"fixture-boot","containment":"fixture-namespace","channel_id":"fixture-channel"});
    store.register_launch(&launch, &process).unwrap();
    drop(store.permit_launch(&launch).unwrap());
    let exit = store
        .record_launch_exit(&launch, &process, Some(0), None)
        .unwrap();
    let descriptor = object!({"kind":"PYTHON_AST_V1","interpreter_identity":interpreter,"ast_digest":identity::blob_digest(b"fixture AST")});
    let implementation = identity::content_id("fingerprint", &descriptor, p.limits).unwrap();
    let resources = object!({"workers":"1","cpu_units":"1","memory_bytes":p.limit("memory_reservation_bytes").unwrap().to_string(),"staging_bytes":"0","log_bytes":p.limit("log_memory_bytes").unwrap().to_string(),"external":{}});
    let task = |name: &str, bindings: Value| {
        object!({"path":name,"implementation":{"kind":"python","module":"rustflow_captured","qualname":format!("{name}.__wrapped__"),"source_identity":implementation,"environment_id":environment["record_id"]},
        "bindings":bindings,"outputs":[{"name":"result","optional":false,"codec":"json","codec_version":"1","schema_id":null,"managed":true}],"control_rule":"all_success",
        "effect_contract":{"kind":"OPAQUE","adapter_id":null,"scope_id":null,"dedup_contract_id":null},"dependency_contract":{"mode":"OPAQUE_NONCACHEABLE","code_ids":[implementation],"environment_id":environment["record_id"],"context_fields":[],"scope_observation_ids":[]},
        "configuration":{"tag":"map","entries":{}},"execution_policy_id":execution["record_id"],"resources":resources,"mapping_id":null,"partition_policy_id":null,"branch_contract_id":null,"continuation_contract_id":null,"required_validator_ids":[]})
    };
    let definition = record(
        "definition",
        object!({"dag_id":"independent-routing-controls","tasks":[task("down",object!({"x":{"kind":"output","task_path":"up","output_name":"result"}})),task("up",object!({}))],
        "edges":[{"from_task":"up","to_task":"down","kind":"DATA","output_name":"result","input_name":"x"}],"component_lock_ids":[],"construction_observation_ids":[],"parameters":{"tag":"map","entries":{}},"schedule_id":null,"partition_policy_ids":[],"required_outputs":[],"operational_policy_id":execution["record_id"]}),
        p,
    );
    let mapping = record(
        "source_map",
        object!({"source_snapshot_ids":[source_id],"entries":[]}),
        p,
    );
    let proposal = object!({"definition":definition,"source_map":mapping,"implementation_identity":implementation,"implementation_descriptor":descriptor,"process_receipt":exit});
    let constructed = store
        .commit_construction(&owner, &construction, &proposal)
        .unwrap();
    let command = object!({"schema_version":1,"command_id":event("command",9),"workspace":state(&store.connection).unwrap()["workspace_id"],"operation":"run_workflow",
        "arguments":{"construction_id":construction,"construction_request_digest":constructed["request_digest"],"targets":[{"task_path":"down","output_name":"result"}]},"profile_id":p.profile_id,"trust_grants":[],"expected_incarnation":owner.incarnation});
    finish(&mut store, &command, &path);
    (scratch, path, command)
}

pub(in crate::workspace) fn recovered(
    p: &OperationalProfile,
) -> (Scratch, std::path::PathBuf, Value) {
    let (scratch, path, command) = pending(p, |store, command| {
        let owner = store.stamp();
        store
            .cancel_unstarted_workflow_task(&owner, command["command_id"].as_str().unwrap(), "up")
            .unwrap();
        store
            .cancel_unstarted_workflow_task(&owner, command["command_id"].as_str().unwrap(), "down")
            .unwrap();
    });
    let terminal = Store::recover_quiescent_workflow(&path, p, &command).unwrap();
    assert_eq!(terminal["execution"], "FAILED");
    assert!(terminal.get("recovery").is_some());
    assert_eq!(
        Snapshot::open(&path, p)
            .unwrap()
            .workflow_outcome(command["command_id"].as_str().unwrap())
            .unwrap()
            .unwrap(),
        terminal
    );
    // Retain the actual closed public-writer input before any test corruption.
    let pristine = path.join("pristine-v1");
    std::fs::create_dir(&pristine).unwrap();
    let mut inputs = serde_json::Map::new();
    for entry in std::fs::read_dir(&path).unwrap() {
        let entry = entry.unwrap();
        if entry.file_type().unwrap().is_file() {
            let bytes = std::fs::read(entry.path()).unwrap();
            let name = entry.file_name().into_string().unwrap();
            std::fs::write(pristine.join(&name), &bytes).unwrap();
            inputs.insert(
                name,
                object!({"digest":identity::blob_digest(&bytes),"bytes":bytes.len()}),
            );
        }
    }
    std::fs::write(
        pristine.join("input-manifest.json"),
        serde_json::to_vec_pretty(&Value::Object(inputs)).unwrap(),
    )
    .unwrap();
    eprintln!(
        "INDEPENDENT_FIXTURE {} recovered public V1 writer",
        path.display()
    );
    (scratch, path, command)
}
