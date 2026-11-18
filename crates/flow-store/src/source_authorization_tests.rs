//! Publication authorization is distinct from compile success and rejection.
use super::*;
use std::{fs, os::unix::fs::PermissionsExt, path::PathBuf, time::Instant};

fn fixture() -> (OperationalProfile, PathBuf, Value) {
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let input = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/store/source-authorization-controls-v1");
    let manifest: Value =
        serde_json::from_slice(&fs::read(input.join("manifest.json")).unwrap()).unwrap();
    let parent = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../target")
        .canonicalize()
        .unwrap();
    let path = parent.join(format!("authorization-{}", event_id("command").unwrap()));
    fs::create_dir(&path).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
    for (name, item) in manifest["files"].as_object().unwrap() {
        assert!(!name.contains('/') && !name.contains(".."));
        let bytes = fs::read(input.join(name)).unwrap();
        assert_eq!(
            identity::blob_digest(&bytes),
            format!("sha256:{}", item["sha256"].as_str().unwrap())
        );
        assert_eq!(bytes.len() as u64, item["size_bytes"].as_u64().unwrap());
        fs::write(path.join(name), bytes).unwrap();
        fs::set_permissions(path.join(name), fs::Permissions::from_mode(0o600)).unwrap();
    }
    (p, path, manifest)
}

type Image = Vec<(&'static str, Vec<Vec<rusqlite::types::Value>>)>;

#[path = "standalone_reader_scope_tests.rs"]
mod reader_scope_tests;

#[path = "store_completion_scope_tests.rs"]
mod store_completion_scope_tests;

#[path = "owner_review_scope_tests.rs"]
mod owner_review_scope_tests;

#[path = "source_recovery_controls.rs"]
mod recovery_controls;

#[path = "source_budget_controls.rs"]
mod budget_controls;

#[path = "source_successor_controls.rs"]
mod successor_controls;

#[path = "partition_rejection_writer_diagnostics.rs"]
mod partition_rejection_writer_diagnostics;

thread_local! {
    // 1: complete join admitted, entering return assembly; 2: assembly passed.
    // Test instrumentation only, not a production authorization capability.
    static FINISH_ASSEMBLY: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static WORKFLOW_TRANSFERS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static CONFIGURATION_COPIES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static CONFIGURATION_OWNERS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static TASK_CONTRACT_COPIES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static TERMINAL_COPIES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static DEFINITION_REFERENCE_COPIES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static SELECTION_REJECTION_COPIES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static REJECTION_PRESENTATIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static REJECTION_COPY_ENTRY: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
}

pub(super) fn mark_rejection_copy_entry(c: &Connection) {
    REJECTION_COPY_ENTRY.with(|entry| entry.set(Some(read_operation::remaining_work(c))));
}

fn take_rejection_copy_entry() -> Option<usize> {
    REJECTION_COPY_ENTRY.with(std::cell::Cell::take)
}

#[path = "source_rejection_writer_phase_probe.rs"]
mod rejection_writer_phase_probe;

pub(super) fn mark_rejection_writer_phase(c: &Connection, phase: &'static str) {
    rejection_writer_phase_probe::mark(c, phase);
}

pub(super) fn mark_rejection_capacity_phase(c: &Connection, phase: &'static str) {
    rejection_writer_phase_probe::mark_capacity(c, phase);
}

pub(super) fn mark_selection_rejection_copy() {
    SELECTION_REJECTION_COPIES.with(|value| value.set(value.get() + 1));
}

fn take_selection_rejection_copies() -> usize {
    SELECTION_REJECTION_COPIES.with(|value| value.replace(0))
}

pub(super) fn mark_rejection_presentation() {
    REJECTION_PRESENTATIONS.with(|value| value.set(value.get() + 1));
}

fn take_rejection_presentations() -> usize {
    REJECTION_PRESENTATIONS.with(|value| value.replace(0))
}

pub(super) fn mark_definition_reference_copy() {
    DEFINITION_REFERENCE_COPIES.with(|value| value.set(value.get() + 1));
}

fn take_definition_reference_copies() -> usize {
    DEFINITION_REFERENCE_COPIES.with(|value| value.replace(0))
}

pub(super) fn mark_terminal_copy() {
    TERMINAL_COPIES.with(|value| value.set(value.get() + 1));
}

fn take_terminal_copies() -> usize {
    TERMINAL_COPIES.with(|value| value.replace(0))
}

pub(super) fn mark_task_contract_copy() {
    TASK_CONTRACT_COPIES.with(|value| value.set(value.get() + 1));
}

fn take_task_contract_copies() -> usize {
    TASK_CONTRACT_COPIES.with(std::cell::Cell::take)
}

pub(super) fn mark_configuration_owners(owners: usize) {
    CONFIGURATION_OWNERS.with(|value| value.set(owners));
}

pub(super) fn mark_configuration_copy() {
    CONFIGURATION_COPIES.with(|value| value.set(value.get() + 1));
}

fn take_configuration_copies() -> usize {
    CONFIGURATION_COPIES.with(std::cell::Cell::take)
}

pub(super) fn mark_workflow_transfer() {
    WORKFLOW_TRANSFERS.with(|value| value.set(value.get() + 1));
}

fn take_workflow_transfers() -> usize {
    WORKFLOW_TRANSFERS.with(std::cell::Cell::take)
}

pub(super) fn mark_finish_assembly(stage: usize) {
    FINISH_ASSEMBLY.with(|value| value.set(stage));
}

fn take_finish_assembly() -> usize {
    FINISH_ASSEMBLY.with(std::cell::Cell::take)
}

// Store-boundary fixture only: process identity/exit are synthetic native
// controller testimony. The immutable input fixture separately has real workers.
fn prepare_live_source(
    store: &mut Store<'_>,
    p: &OperationalProfile,
    manifest: &Value,
    scenario: &str,
) -> (Value, Option<Value>) {
    prepare_live_source_with_configuration(store, p, manifest, scenario, None)
}

fn prepare_live_source_with_configuration(
    store: &mut Store<'_>,
    p: &OperationalProfile,
    manifest: &Value,
    scenario: &str,
    configuration: Option<&Value>,
) -> (Value, Option<Value>) {
    let (command, children, constructed) =
        prepare_live_source_construction(store, p, manifest, scenario, configuration, None);
    let workflow = (scenario == "run")
        .then(|| complete_live_workflow(store, p, &command, &children, &constructed));
    (command, workflow)
}

fn prepare_live_source_construction(
    store: &mut Store<'_>,
    p: &OperationalProfile,
    manifest: &Value,
    scenario: &str,
    configuration: Option<&Value>,
    arguments: Option<&Value>,
) -> (Value, Value, Value) {
    let prior = &manifest["scenarios"][scenario];
    let operation = read_operation::Operation::begin(&store.connection, p, Instant::now()).unwrap();
    let start = initial(
        &store.connection,
        p,
        prior["source_command_id"].as_str().unwrap(),
    )
    .unwrap()
    .unwrap();
    let old = constructions::read(
        &store.connection,
        p,
        prior["construction_id"].as_str().unwrap(),
    )
    .unwrap()
    .unwrap();
    let mut command = start["command"].clone();
    command["command_id"] = event_id("command").unwrap().into();
    if let Some(arguments) = arguments {
        for (name, value) in arguments
            .as_object()
            .expect("test argument overrides must be an object")
        {
            command["arguments"][name] = value.clone();
        }
    }
    let children = Value::Object(
        ROLES
            .iter()
            .map(|role| {
                (
                    role.to_string(),
                    Value::String(event_id("command").unwrap()),
                )
            })
            .collect(),
    );
    let source = start["source_id"].as_str().unwrap().to_owned();
    let environment = start["environment_id"].as_str().unwrap().to_owned();
    let old = old.into_owned(&store.connection).unwrap();
    drop(start);
    operation.finish(&store.connection, Ok(())).unwrap();
    store
        .begin_source_command(&command, &children, &source, &environment)
        .unwrap();
    let owner = store.stamp();
    let scope = object!({"source_snapshot_ids":[source],"environment_id":environment});
    let approval = store
        .approve_trusted_compile(&owner, children["approval"].as_str().unwrap(), &scope)
        .unwrap();
    let request = object!({"argv":["/synthetic/store-boundary-builder"]});
    let mut bindings = old["bindings"].clone();
    bindings["approval_id"] = approval["record"]["record_id"].clone();
    bindings["launch_id"] = children["launch"].clone();
    bindings["launch_request_digest"] =
        identity::blob_digest(&canonical(&request, p).unwrap()).into();
    let construction = children["construction"].as_str().unwrap();
    let builder_command = object!({"operation":"trusted_builder","arguments":command["arguments"],
        "profile_id":p.profile_id,"trust_project":true});
    store
        .begin_construction(&owner, construction, &builder_command, &bindings)
        .unwrap();
    let launch = store
        .begin_launch(children["launch"].as_str().unwrap(), &request)
        .unwrap();
    let process = object!({"pid":"123","start_ticks":"456","boot_id":"synthetic-store-test","containment":"synthetic-store-test","channel_id":"synthetic-store-test"});
    store.register_launch(&launch, &process).unwrap();
    drop(store.permit_launch(&launch).unwrap());
    let exit = store
        .record_launch_exit(&launch, &process, Some(0), None)
        .unwrap();
    let mut proposal = object!({
        "definition":old["definition"],"source_map":old["source_map"],
        "implementation_identity":old["implementation_identity"],
        "implementation_descriptor":old["implementation_descriptor"],"process_receipt":exit
    });
    if let Some(request) = configuration {
        let proofs = flow_core::task_config::lower(
            &mut proposal["definition"]["payload"],
            &object!({"unit":request}),
            p.limits,
            p.limit("schema_work").unwrap(),
        )
        .unwrap();
        proposal["definition"]["record_id"] =
            identity::content_id("definition", &proposal["definition"]["payload"], p.limits)
                .unwrap()
                .into();
        proposal["configuration_resolutions"] = proofs;
    }
    let constructed = store
        .commit_construction(&owner, construction, &proposal)
        .unwrap();
    (command, children, constructed)
}

fn complete_live_workflow(
    store: &mut Store<'_>,
    p: &OperationalProfile,
    source: &Value,
    children: &Value,
    constructed: &Value,
) -> Value {
    use flow_model::{
        environment::Selection,
        worker::{self, Binding, Sender},
    };
    let owner = store.stamp();
    let workflow = children["workflow"].as_str().unwrap();
    let construction = children["construction"].as_str().unwrap();
    let operation = read_operation::Operation::begin(&store.connection, p, Instant::now()).unwrap();
    let prior = workflows::initial(&store.connection, p, workflow).unwrap();
    let (task_command_id, run_id, workflow_command, begin) = if let Some(prior) = prior {
        (
            prior["task_commands"]["unit"].as_str().unwrap().to_owned(),
            prior["records"]["run"]["record_id"]
                .as_str()
                .unwrap()
                .to_owned(),
            prior["command"].clone(),
            false,
        )
    } else {
        let mut command = object!({"schema_version":1,"command_id":workflow,"workspace":source["workspace"],"operation":"run_workflow",
        "arguments":{"construction_id":construction,"construction_request_digest":constructed["request_digest"]},
        "profile_id":p.profile_id,"trust_grants":[],"expected_incarnation":owner.incarnation});
        if let Some(policy) = source["arguments"].get("invocation_policy") {
            command["arguments"]["invocation_policy"] = policy.clone();
        }
        (
            event_id("command").unwrap(),
            event_id("run").unwrap(),
            command,
            true,
        )
    };
    operation.finish(&store.connection, Ok(())).unwrap();
    if begin {
        store
            .begin_workflow(
                &workflow_command,
                &run_id,
                &object!({"unit":task_command_id}),
            )
            .unwrap();
    } else {
        store.review_workflow(&workflow_command).unwrap();
    }
    let command = object!({"schema_version":1,"command_id":task_command_id,"workspace":source["workspace"],"operation":"run",
        "arguments":{"construction_id":construction,"construction_request_digest":constructed["request_digest"],"task_path":"unit","workflow_id":workflow},
        "profile_id":p.profile_id,"trust_grants":[],"expected_incarnation":owner.incarnation});
    let environment: Vec<u8> = store
        .connection
        .query_row(
            "SELECT canonical_body FROM records WHERE record_id=?1",
            [constructed["bindings"]["environment_id"].as_str().unwrap()],
            |row| row.get(0),
        )
        .unwrap();
    let environment: Value = serde_json::from_slice(&environment).unwrap();
    let bootstrap = environment["dependency_files"]
        .as_array()
        .unwrap()
        .iter()
        .find(|file| file["path"] == "builtin:rustflow_worker/bootstrap.py")
        .unwrap();
    let binding = Binding {
        channel_id: event_id("channel").unwrap(),
        incarnation: owner.incarnation.clone(),
        owner_generation: owner.generation as u64,
        run_id,
        attempt_id: event_id("attempt").unwrap(),
        segment_id: event_id("segment").unwrap(),
        task_path: "unit".into(),
    };
    let spawn = object!({"argv":["/synthetic/store-boundary-python","-I","-S","-c","@rustflow:python-worker/1"],
        "cwd":source["arguments"]["cwd"],"environment":{},"bootstrap":{
            "interpreter_digest":environment["interpreter_digest"],
            "source_digest":bootstrap["digest"],
            "binding":{"channel_id":binding.channel_id,"incarnation":binding.incarnation,"owner_generation":binding.owner_generation.to_string(),
                "run_id":binding.run_id,"attempt_id":binding.attempt_id,"segment_id":binding.segment_id,"task_path":binding.task_path},"profile_id":p.profile_id}});
    let admitted = store
        .admit_construction_task(
            &owner,
            AdmissionSpec {
                command: &command,
                selection: Selection {
                    interpreter_identity: environment["interpreter_identity"].as_str().unwrap(),
                    interpreter_digest: environment["interpreter_digest"].as_str().unwrap(),
                    abi: environment["abi"].as_str().unwrap(),
                    profile_id: &p.profile_id,
                },
                binding: &binding,
                launch_intent_id: &event_id("command").unwrap(),
                spawn_request: &spawn,
            },
        )
        .unwrap();
    let launch = store.admitted_task_launch(&admitted, &spawn).unwrap();
    let process = object!({"pid":"234","start_ticks":"567","boot_id":"synthetic-store-test","containment":"synthetic-store-test","channel_id":binding.channel_id});
    store
        .register_admitted_process(&admitted, &launch, &process)
        .unwrap();
    drop(store.permit_launch(&launch).unwrap());
    store
        .task_execution_permit(&admitted)
        .unwrap()
        .authorize(&binding, &process)
        .unwrap();
    let proposal = object!({"major":1,"minor":0,"type":"COMPLETION_PROPOSED","channel_id":binding.channel_id,"incarnation":binding.incarnation,
        "owner_generation":binding.owner_generation.to_string(),"run_id":binding.run_id,"attempt_id":binding.attempt_id,
        "segment_id":binding.segment_id,"task_path":binding.task_path,"message_id":worker::message_id(&binding.channel_id,Sender::Worker,1,p.limits).unwrap(),"sequence":"1",
        "payload":{"tag":"map","entries":{"outcome":{"tag":"text","value":"SUCCEEDED"},
            "output_slots":{"tag":"list","items":[{"tag":"map","entries":{"output_name":{"tag":"text","value":"result"},
                "presence":{"tag":"text","value":"PRESENT"},"codec":{"tag":"text","value":"json"},"codec_version":{"tag":"text","value":"1"},"schema_id":{"tag":"null"},"value":{"tag":"int","decimal":"9"}}}]},
            "effect_intent_ids":{"tag":"list","items":[]},"diagnostic_id":{"tag":"null"}}}});
    let exit = store
        .record_launch_exit(&launch, &process, Some(0), None)
        .unwrap();
    store
        .commit_task_completion(&admitted, &proposal, &exit)
        .unwrap();
    let result = store.finish_workflow(workflow).unwrap();
    assert_eq!(
        result["tasks"]["unit"]["outputs"]["result"]["result"]["payload"]["value"],
        object!({"tag":"int","decimal":"9"})
    );
    result
}

#[test]
#[ignore = "exploratory reconstruction of a retained pending SOURCE, not finalization or qualification"]
fn diagnose_pending_configured_source_assembly_and_serialization() {
    let input = PathBuf::from(
        std::env::var_os("RF_SOURCE_DIAGNOSTIC_WORKSPACE").expect("set retained pending workspace"),
    );
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let reader = Snapshot::open(&input, &p).unwrap();
    let pending: i64 = reader
        .connection
        .query_row(
            "SELECT count(*) FROM source_commands WHERE terminal_sequence IS NULL",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(pending, 1, "diagnostic requires exactly one pending SOURCE");
    let source: String = reader
        .connection
        .query_row(
            "SELECT command_id FROM source_commands WHERE terminal_sequence IS NULL",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let sequence = state(&reader.connection).unwrap()["last_sequence"]
        .as_str()
        .unwrap()
        .parse::<i64>()
        .unwrap()
        + 1;
    let before = image(&reader.connection);
    let out = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../target")
        .canonicalize()
        .unwrap()
        .join(format!(
            "configured-source-measurement-{}",
            event_id("command").unwrap()
        ));
    fs::create_dir(&out).unwrap();
    let archived_input = out.join("input-metadata.sqlite");
    reader
        .connection
        .backup(rusqlite::MAIN_DB, &archived_input, None)
        .unwrap();
    let input_digest = identity::blob_digest(&fs::read(&archived_input).unwrap());
    let mut measurements = Vec::new();
    for budget in [p.limit("parser_work").unwrap(), 200_000] {
        let mut outer = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap();
        outer.payload["limits"]["parser_work"] = budget.to_string().into();
        let started = Instant::now();
        let operation =
            read_operation::Operation::begin(&reader.connection, &outer, started).unwrap();
        take_configuration_copies();
        CONFIGURATION_OWNERS.with(|value| value.set(0));
        let mut stages = Vec::new();
        let result = (|| {
            let start = initial(&reader.connection, &p, &source)?
                .ok_or(Error("SOURCE_COMMAND_NOT_FOUND"))?;
            stages.push(object!({"stage":"initial","remaining_work":read_operation::remaining_work(&reader.connection),"elapsed_ns":started.elapsed().as_nanos().to_string()}));
            let joined = joined_prepared(&reader.connection, &p, &start)?;
            stages.push(object!({"stage":"joined","remaining_work":read_operation::remaining_work(&reader.connection),"elapsed_ns":started.elapsed().as_nanos().to_string()}));
            assemble_outcome(&reader.connection, &p, start, joined, sequence)?
                .into_owned(&reader.connection)
        })();
        let remaining = read_operation::remaining_work(&reader.connection);
        let result = operation.finish(&reader.connection, result);
        let native_ns = started.elapsed().as_nanos();
        assert!(
            result.is_ok(),
            "configured reconstruction must complete: {result:?}"
        );
        let mut row = object!({"scope":"EXPLORATORY_PENDING_SOURCE_RECONSTRUCTION_NOT_FINALIZATION","injected_outer_budget":budget,
            "successfully_deducted_work":budget-remaining,"native_elapsed_ns":native_ns.to_string(),
            "construction_raw_owners_at_copy":CONFIGURATION_OWNERS.with(std::cell::Cell::take),
            "stages":stages,"error":result.as_ref().err().map(|error|error.0)});
        if let Ok(data) = result {
            let proofs = &data["configuration_resolutions"];
            let copy_operation =
                read_operation::Operation::begin(&reader.connection, &outer, Instant::now())
                    .unwrap();
            let copy_budget = read_operation::remaining_work(&reader.connection);
            let copy_started = Instant::now();
            drop(copy_configuration_resolutions(&reader.connection, &p, proofs).unwrap());
            row["isolated_copy_and_drop_ns"] = copy_started.elapsed().as_nanos().to_string().into();
            row["isolated_copy_units"] =
                (copy_budget - read_operation::remaining_work(&reader.connection)).into();
            copy_operation.finish(&reader.connection, Ok(())).unwrap();
            row["proof_bytes"] = canonical(proofs, &p).unwrap().len().into();
            row["logical_data_bytes"] = canonical(&data, &p).unwrap().len().into();
            let outcomes = Value::Object(
                [
                    "execution",
                    "required_outputs",
                    "checks",
                    "publication",
                    "shutdown",
                ]
                .into_iter()
                .map(|field| (field.to_owned(), data["workflow"][field].clone()))
                .collect(),
            );
            flow_model::command::validate_outcomes(&outcomes).unwrap();
            let encode_started = Instant::now();
            let envelope =
                flow_model::command::envelope(Some(&source), "run", data, outcomes, None);
            let encoded = serde_json::to_vec(&envelope).unwrap();
            row["envelope_serialization_ns"] =
                encode_started.elapsed().as_nanos().to_string().into();
            row["envelope_bytes"] = encoded.len().into();
            row["profile_query_bytes"] = p.query_bytes.into();
            fs::write(out.join(format!("envelope-{budget}.json")), encoded).unwrap();
        }
        assert_eq!(reader.connection.total_changes(), 0);
        assert_eq!(image(&reader.connection), before);
        eprintln!("configured_source_measurement {row}");
        measurements.push(row);
    }
    fs::write(out.join("measurements.json"), serde_json::to_vec_pretty(&object!({"input_workspace":input,"input_metadata_backup_digest":input_digest,"measurements":measurements,
        "limitations":["no writer/transaction/prepared-append cost or stale-owner finalization","uncontrolled samples, no allocator traffic or hard memory bound","serialization after meter retirement, not charged native work","injected 200k headroom is not a supported profile or approval"]})).unwrap()).unwrap();
    eprintln!("configured_source_measurement_directory={}", out.display());
}

#[test]
#[ignore = "explicit owned negative clone and actual profile; read-only stage attribution, not finalization"]
fn diagnose_pending_monthly_source_at_unchanged_profile() {
    let input = PathBuf::from(std::env::var_os("RF_MONTHLY_DIAGNOSTIC_WORKSPACE").unwrap());
    let p = flow_model::profile::parse(
        &fs::read(std::env::var_os("RF_MONTHLY_DIAGNOSTIC_PROFILE").unwrap()).unwrap(),
        true,
    )
    .unwrap();
    let id = std::env::var("RF_MONTHLY_DIAGNOSTIC_INTENT").unwrap();
    valid_intent(&id).unwrap();
    let reader = Snapshot::open(&input, &p).unwrap();
    let sequence = reader.summary().unwrap()["read_cut"]
        .as_str()
        .unwrap()
        .parse::<i64>()
        .unwrap()
        + 1;
    let operation = reader.read_operation().unwrap();
    let note = |label| {
        println!(
            "MONTHLY_SOURCE_STAGE {label} remaining={}",
            read_operation::remaining_work(&reader.connection)
        )
    };
    let result = (|| {
        let start =
            initial(&reader.connection, &p, &id)?.ok_or(Error("SOURCE_COMMAND_NOT_FOUND"))?;
        note("initial");
        if outcome(&reader.connection, &p, &id)?.is_some() {
            return Err(Error("SOURCE_ALREADY_TERMINAL"));
        }
        note("pending-outcome");
        let mut joined = joined_prepared(&reader.connection, &p, &start)?;
        note("joined");
        let mut body =
            terminal_transferring_reference(&reader.connection, &p, &start, &mut joined, sequence)?;
        note("terminal-body");
        let prepared = prepare_append(&reader.connection, &p, &body, sequence)?;
        note("prepared-append");
        joined.value["definition_ref"] = body["definition_ref"].take();
        let result = assemble_outcome(&reader.connection, &p, start, joined, sequence)?
            .into_owned(&reader.connection)?;
        note("assembled");
        drop((prepared, result));
        Ok(())
    })();
    let result = operation.finish(&reader.connection, result);
    println!(
        "MONTHLY_SOURCE_DIAGNOSTIC profile={} unchanged_work={} outcome={result:?} authority=READ_ONLY_NO_COMMIT_NOT_QUALIFICATION",
        p.profile_id,
        p.limit("parser_work").unwrap()
    );
    assert!(matches!(result, Ok(()) | Err(Error("RESOURCE_LIMIT"))));
}

#[test]
fn independent_workflow_parent_uses_complete_native_history_without_source_report() {
    let (p, path, manifest) = fixture();
    let mut reader = Snapshot::open(&path, &p).unwrap();
    reader.connection = Connection::open(path.join("metadata.sqlite")).unwrap();
    let before = image(&reader.connection);
    for scenario in ["compile", "run"] {
        let case = &manifest["scenarios"][scenario];
        let command = independent_workflow_request(
            &p,
            &case["public_envelope"]["data"]["command"],
            case["construction_id"].as_str().unwrap(),
            case["terminal_body"]["definition_ref"]["construction_request_digest"]
                .as_str()
                .unwrap(),
        );
        let operation =
            read_operation::Operation::begin(&reader.connection, &p, Instant::now()).unwrap();
        let budget = read_operation::remaining_work(&reader.connection);
        take_task_contract_copies();
        assert_eq!(
            verify_workflow_parent(&reader.connection, &p, &command, None),
            Ok(())
        );
        let required = budget - read_operation::remaining_work(&reader.connection);
        assert_eq!(
            verify_workflow_parent(&reader.connection, &p, &command, None),
            Ok(())
        );
        assert_eq!(
            take_task_contract_copies(),
            0,
            "native parent proof must not construct SOURCE task-contract rows"
        );
        operation.finish(&reader.connection, Ok(())).unwrap();
        for available in [required, required - 1, 0] {
            let operation =
                read_operation::Operation::begin(&reader.connection, &p, Instant::now()).unwrap();
            let budget = read_operation::remaining_work(&reader.connection);
            read_operation::step(&reader.connection, budget - available).unwrap();
            let result = verify_workflow_parent(&reader.connection, &p, &command, None);
            assert_eq!(
                operation.finish(&reader.connection, result),
                if available == required {
                    Ok(())
                } else {
                    Err(Error("RESOURCE_LIMIT"))
                }
            );
        }
        let sequence = case["terminal_sequence"].as_i64().unwrap();
        for field in [
            "definition_ref",
            "construction_sequence",
            "workflow_sequence",
        ] {
            let mut body = case["terminal_body"].clone();
            match field {
                "definition_ref" => {
                    body[field]["construction_request_digest"] =
                        format!("sha256:{}", "0".repeat(64)).into()
                }
                "construction_sequence" => {
                    body[field] = case["intended_sequence"]
                        .as_i64()
                        .unwrap()
                        .to_string()
                        .into()
                }
                _ => body[field] = "1".into(),
            }
            reader
                .connection
                .execute_batch("SAVEPOINT parent_damage")
                .unwrap();
            let bytes = canonical(&body, &p).unwrap();
            reader
                .connection
                .execute(
                    "UPDATE facts SET canonical_body=?2,body_digest=?3 WHERE sequence=?1",
                    params![sequence, bytes, identity::blob_digest(&bytes)],
                )
                .unwrap();
            let writes = reader.connection.total_changes();
            let operation =
                read_operation::Operation::begin(&reader.connection, &p, Instant::now()).unwrap();
            assert_eq!(
                file_outputs::read_fact(
                    &reader.connection,
                    &p,
                    sequence,
                    "SOURCE_COMMAND_COMPLETED",
                    case["source_command_id"].as_str().unwrap()
                )
                .unwrap(),
                body
            );
            let result = verify_workflow_parent(&reader.connection, &p, &command, None);
            assert_eq!(
                operation.finish(&reader.connection, result),
                Err(Error("CORRUPT_STORE")),
                "scenario={scenario} field={field}"
            );
            assert_eq!(reader.connection.total_changes(), writes);
            reader
                .connection
                .execute_batch("ROLLBACK TO parent_damage; RELEASE parent_damage")
                .unwrap();
            let writes = reader.connection.total_changes();
            assert_eq!(
                verify_workflow_parent(&reader.connection, &p, &command, None),
                Ok(())
            );
            assert_eq!(reader.connection.total_changes(), writes);
            assert_eq!(image(&reader.connection), before);
        }
        if scenario == "compile" {
            // Logical response injection only: native metadata still uses p.
            // A completion fence is not an owned SOURCE presentation response.
            let mut bounded = flow_model::profile::parse(
                include_bytes!("../../../profiles/candidates/builder-linux.json"),
                true,
            )
            .unwrap();
            bounded.limits.bytes = 1;
            let writes = reader.connection.total_changes();
            let operation =
                read_operation::Operation::begin(&reader.connection, &bounded, Instant::now())
                    .unwrap();
            take_task_contract_copies();
            let result = verify_workflow_parent(&reader.connection, &p, &command, None);
            assert_eq!(operation.finish(&reader.connection, result), Ok(()));
            assert_eq!(take_task_contract_copies(), 0);
            let operation =
                read_operation::Operation::begin(&reader.connection, &bounded, Instant::now())
                    .unwrap();
            let result = reader.source_outcome(case["source_command_id"].as_str().unwrap());
            assert_eq!(
                operation.finish(&reader.connection, result),
                Err(Error("RESOURCE_LIMIT"))
            );
            assert_eq!(reader.connection.total_changes(), writes);
            assert_eq!(image(&reader.connection), before);
        }
        eprintln!(
            "independent_workflow_parent_work={required} scenario={scenario} exact_short_zero=true native_fence_source_report_copies=0"
        );
    }
}

fn independent_workflow_request(
    p: &OperationalProfile,
    source: &Value,
    construction: &str,
    digest: &str,
) -> Value {
    let command = object!({"schema_version":1,"command_id":event_id("command").unwrap(),"workspace":source["workspace"],"operation":"run_workflow",
        "arguments":{"construction_id":construction,"construction_request_digest":digest},"profile_id":p.profile_id,"trust_grants":[],"expected_incarnation":source["expected_incarnation"]});
    flow_model::workflow::validate_request(&command, p).unwrap();
    command
}

#[test]
fn independent_workflow_parent_preserves_rejection_and_pending_completion_fences() {
    let (p, path, manifest) = fixture();
    let reader = Snapshot::open(&path, &p).unwrap();
    let rejected = &manifest["scenarios"]["rejected"];
    let command = independent_workflow_request(
        &p,
        &rejected["terminal_body"]["command"],
        rejected["construction_id"].as_str().unwrap(),
        rejected["terminal_body"]["construction_request_digest"]
            .as_str()
            .unwrap(),
    );
    let before = image(&reader.connection);
    assert_eq!(
        verify_workflow_parent(&reader.connection, &p, &command, None),
        Err(Error("SOURCE_SELECTION_REJECTED"))
    );
    assert_eq!(reader.connection.total_changes(), 0);
    assert_eq!(image(&reader.connection), before);
    drop(reader);
    let mut store = Store::open(&path, &p).unwrap();
    let (source, _) = prepare_live_source(&mut store, &p, &manifest, "compile");
    let id = source["command_id"].as_str().unwrap();
    let operation =
        read_operation::Operation::begin(&store.connection, &p, Instant::now()).unwrap();
    let start = initial(&store.connection, &p, id).unwrap().unwrap();
    let construction = checked_construction(&store.connection, &p, &start).unwrap();
    let command = independent_workflow_request(
        &p,
        &source,
        start["children"]["construction"].as_str().unwrap(),
        construction["request_digest"].as_str().unwrap(),
    );
    operation.finish(&store.connection, Ok(())).unwrap();
    let before = image(&store.connection);
    let writes = store.connection.total_changes();
    assert_eq!(
        verify_workflow_parent(&store.connection, &p, &command, None),
        Err(Error("SOURCE_RECOVERY_REQUIRED"))
    );
    assert_eq!(store.connection.total_changes(), writes);
    assert_eq!(image(&store.connection), before);
    store.finish_source_command(id).unwrap();
    let before = image(&store.connection);
    let writes = store.connection.total_changes();
    assert_eq!(
        verify_workflow_parent(&store.connection, &p, &command, None),
        Ok(())
    );
    assert_eq!(store.connection.total_changes(), writes);
    assert_eq!(image(&store.connection), before);
}

#[test]
fn task_contract_entry_reserves_native_fields_and_generated_strings_before_copying() {
    let (p, path, manifest) = fixture();
    let reader = Snapshot::open(&path, &p).unwrap();
    let operation =
        read_operation::Operation::begin(&reader.connection, &p, Instant::now()).unwrap();
    let construction = constructions::read(
        &reader.connection,
        &p,
        manifest["scenarios"]["compile"]["construction_id"]
            .as_str()
            .unwrap(),
    )
    .unwrap()
    .unwrap();
    let task = construction["definition"]["payload"]["tasks"][0].clone();
    assert_eq!(task["path"], "unit");
    assert_eq!(task["dependency_contract"]["mode"], "OPAQUE_NONCACHEABLE");
    assert_eq!(task["effect_contract"]["kind"], "OPAQUE");
    operation.finish(&reader.connection, Ok(())).unwrap();
    let before = image(&reader.connection);
    let expected = object!({"dependency_mode":"OPAQUE_NONCACHEABLE","reuse_eligibility":"NONCACHEABLE","effect_contract_kind":"OPAQUE"});
    let operation =
        read_operation::Operation::begin(&reader.connection, &p, Instant::now()).unwrap();
    let budget = read_operation::remaining_work(&reader.connection);
    take_task_contract_copies();
    assert_eq!(
        task_contract_entry(&reader.connection, &task).unwrap(),
        ("unit".into(), expected.clone())
    );
    let required = budget - read_operation::remaining_work(&reader.connection);
    assert_eq!(take_task_contract_copies(), 1);
    operation.finish(&reader.connection, Ok(())).unwrap();
    let operation =
        read_operation::Operation::begin(&reader.connection, &p, Instant::now()).unwrap();
    let budget = read_operation::remaining_work(&reader.connection);
    read_operation::copy_text_bytes(&reader.connection, "unit").unwrap();
    read_operation::copy_value(&reader.connection, &p, &expected, 0).unwrap();
    assert_eq!(
        budget - read_operation::remaining_work(&reader.connection),
        required,
        "generated row uses exactly the existing copy reservation family"
    );
    operation.finish(&reader.connection, Ok(())).unwrap();
    for allowed in [required, required - 1, 0] {
        let operation =
            read_operation::Operation::begin(&reader.connection, &p, Instant::now()).unwrap();
        let budget = read_operation::remaining_work(&reader.connection);
        read_operation::step(&reader.connection, budget - allowed).unwrap();
        take_task_contract_copies();
        let result = task_contract_entry(&reader.connection, &task);
        assert_eq!(
            operation.finish(&reader.connection, result),
            if allowed == required {
                Ok(("unit".into(), expected.clone()))
            } else {
                Err(Error("RESOURCE_LIMIT"))
            }
        );
        assert_eq!(
            take_task_contract_copies(),
            usize::from(allowed == required)
        );
        assert_eq!(reader.connection.total_changes(), 0);
        assert_eq!(image(&reader.connection), before);
    }
    for field in ["path", "dependency_contract", "effect_contract"] {
        let mut invalid = task.clone();
        invalid[field] = Value::Null;
        let operation =
            read_operation::Operation::begin(&reader.connection, &p, Instant::now()).unwrap();
        take_task_contract_copies();
        let result = task_contract_entry(&reader.connection, &invalid);
        assert_eq!(
            operation.finish(&reader.connection, result),
            Err(Error("CORRUPT_STORE"))
        );
        assert_eq!(take_task_contract_copies(), 0);
        assert_eq!(reader.connection.total_changes(), 0);
    }
    assert_eq!(image(&reader.connection), before);
    eprintln!(
        "source_task_contract_entry_work={required} exact_short_zero=true native_fields=true generated_string_reservation=true"
    );
    // Model-valid projection coverage only, not committed construction or
    // physical execution evidence for a newly declared contract.
    let mut declared = construction["definition"].clone();
    declared["payload"]["tasks"][0]["dependency_contract"]["mode"] = "DECLARED_TRUSTED".into();
    declared["payload"]["tasks"][0]["effect_contract"]["kind"] = "PURE".into();
    declared["record_id"] = identity::content_id("definition", &declared["payload"], p.limits)
        .unwrap()
        .into();
    flow_model::definition::validate_graph(&declared, &p).unwrap();
    let operation =
        read_operation::Operation::begin(&reader.connection, &p, Instant::now()).unwrap();
    take_task_contract_copies();
    let result = task_contract_entry(&reader.connection, &declared["payload"]["tasks"][0]);
    assert_eq!(
        operation.finish(&reader.connection, result),
        Ok((
            "unit".into(),
            object!({"dependency_mode":"DECLARED_TRUSTED","reuse_eligibility":"NOT_EVALUATED","effect_contract_kind":"PURE"})
        ))
    );
    assert_eq!(take_task_contract_copies(), 1);
    assert_eq!(reader.connection.total_changes(), 0);
}

#[test]
fn configuration_proof_copy_is_reserved_before_clone_and_retained_in_source() {
    let (p, path, manifest) = fixture();
    let mut store = Store::open(&path, &p).unwrap();
    let layers: Vec<_> = ["engine", "component", "project", "dag", "task", "invocation"].into_iter().map(|layer| {
        object!({"layer":layer,"source_id":format!("fixture:{layer}"),"pointer":format!("/{layer}"),
            "values":{"tag":"map","entries":if layer == "task" { object!({"text":{"tag":"text","value":"\"é\\\n".repeat(8)}}) } else { object!({}) }}})
    }).collect();
    let request = object!({"schema_version":1,"schema":{"type":"object","properties":{"text":{"type":"string"}},"additionalProperties":false},
        "layers":layers,"invocation_overrides":[]});
    let (command, _) = prepare_live_source_with_configuration(
        &mut store,
        &p,
        &manifest,
        "compile",
        Some(&request),
    );
    let source = command["command_id"].as_str().unwrap();
    let operation =
        read_operation::Operation::begin(&store.connection, &p, Instant::now()).unwrap();
    let start = initial(&store.connection, &p, source).unwrap().unwrap();
    let construction = checked_construction(&store.connection, &p, &start).unwrap();
    let proofs = construction
        .get("configuration_resolutions")
        .unwrap()
        .clone();
    assert_eq!(proofs["unit"]["request"], request);
    flow_core::task_config::verify(
        &construction["definition"]["payload"],
        &proofs,
        p.limits,
        p.limit("schema_work").unwrap(),
    )
    .unwrap();
    operation.finish(&store.connection, Ok(())).unwrap();
    let before = image(&store.connection);
    let construction_id = construction["intent_id"].as_str().unwrap().to_owned();
    drop(construction);
    drop(start);
    let operation =
        read_operation::Operation::begin(&store.connection, &p, Instant::now()).unwrap();
    let budget = read_operation::remaining_work(&store.connection);
    take_configuration_copies();
    assert_eq!(
        copy_configuration_resolutions(&store.connection, &p, &proofs).unwrap(),
        proofs
    );
    let required = budget - read_operation::remaining_work(&store.connection);
    assert_eq!(take_configuration_copies(), 1);
    operation.finish(&store.connection, Ok(())).unwrap();
    assert!(required > 0 && required < budget);
    for available in [required, required - 1, 0] {
        let operation =
            read_operation::Operation::begin(&store.connection, &p, Instant::now()).unwrap();
        read_operation::step(&store.connection, budget - available).unwrap();
        take_configuration_copies();
        let result = copy_configuration_resolutions(&store.connection, &p, &proofs);
        assert_eq!(
            operation.finish(&store.connection, result),
            if available == required {
                Ok(proofs.clone())
            } else {
                Err(Error("RESOURCE_LIMIT"))
            }
        );
        assert_eq!(
            take_configuration_copies(),
            usize::from(available == required)
        );
        assert_eq!(image(&store.connection), before);
    }
    for surviving in [false, true] {
        let mut cost = None;
        for mode in ["measure", "exact", "short", "zero"] {
            let operation =
                read_operation::Operation::begin(&store.connection, &p, Instant::now()).unwrap();
            let proof = constructions::read(&store.connection, &p, &construction_id)
                .unwrap()
                .unwrap();
            let survivor = surviving.then(|| proof.clone());
            let text_pointer = |value: &Value| {
                value["unit"]["request"]["layers"][4]["values"]["entries"]["text"]["value"]
                    .as_str()
                    .unwrap()
                    .as_ptr()
            };
            let pointer = text_pointer(&proof["configuration_resolutions"]);
            let start = read_operation::remaining_work(&store.connection);
            let allowed = match mode {
                "measure" => start,
                "exact" => cost.unwrap(),
                "short" => cost.unwrap() - 1,
                _ => 0,
            };
            read_operation::step(&store.connection, start - allowed).unwrap();
            let writes = store.connection.total_changes();
            let result = proof.into_construction_configuration(&store.connection, &p);
            assert_eq!(store.connection.total_changes(), writes);
            if mode == "measure" {
                cost = Some(start - read_operation::remaining_work(&store.connection));
                let reloaded = constructions::read(&store.connection, &p, &construction_id)
                    .unwrap()
                    .unwrap();
                assert_eq!(reloaded["configuration_resolutions"], proofs);
                assert_eq!(
                    text_pointer(&reloaded["configuration_resolutions"]) == pointer,
                    surviving,
                    "unique extraction evicts for native reload; shared extraction retains exact cached proof"
                );
            }
            let result = operation.finish(&store.connection, result);
            if matches!(mode, "measure" | "exact") {
                let returned = result.unwrap();
                assert_eq!(returned, proofs);
                assert_eq!(
                    text_pointer(&returned) == pointer,
                    !surviving,
                    "unique moves, surviving readers force a copy"
                );
            } else {
                assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
            }
            if let Some(survivor) = survivor {
                assert_eq!(survivor["configuration_resolutions"], proofs);
                assert_eq!(
                    text_pointer(&survivor["configuration_resolutions"]),
                    pointer
                );
            }
            assert_eq!(image(&store.connection), before);
        }
        eprintln!(
            "construction_configuration_transfer_work={} surviving_reader={surviving} exact_short_zero=true",
            cost.unwrap()
        );
    }
    let result = store.finish_source_command(source).unwrap();
    assert_eq!(result["configuration_resolutions"], proofs);
    assert_eq!(result["command"], command);
    eprintln!(
        "source_configuration_copy_work={required} proof_bytes={} exact_short_zero=true synthetic_process_attestation=true",
        canonical(&proofs, &p).unwrap().len()
    );
    let after = image(&store.connection);
    drop(store);
    let reader = Snapshot::open(&path, &p).unwrap();
    assert_eq!(reader.source_outcome(source).unwrap(), Some(result.clone()));
    assert_eq!(
        reader.replay_source_command(&command).unwrap(),
        Some(result)
    );
    assert_eq!(image(&reader.connection), after);
}

#[test]
fn first_compile_finalization_rolls_back_reached_write_faults_and_replays_once() {
    first_finalization_control("compile");
}

#[test]
fn first_run_finalization_rolls_back_reached_write_faults_and_replays_once() {
    first_finalization_control("run");
}

#[test]
fn first_source_finalization_admits_exact_return_bytes_before_writing() {
    for (scenario, surviving) in [("compile", false), ("run", false), ("run", true)] {
        let (p, path, manifest) = fixture();
        let mut store = Store::open(&path, &p).unwrap();
        let (command, _) = prepare_live_source(&mut store, &p, &manifest, scenario);
        let source = command["command_id"].as_str().unwrap();
        let before = image(&store.connection);
        // Separate assembly with normal bounds, using the same native content
        // implementation: canonical size, not an independent semantic oracle.
        let operation =
            read_operation::Operation::begin(&store.connection, &p, Instant::now()).unwrap();
        let start = initial(&store.connection, &p, source).unwrap().unwrap();
        let joined = joined_prepared(&store.connection, &p, &start).unwrap();
        let seq = state(&store.connection).unwrap()["last_sequence"]
            .as_str()
            .unwrap()
            .parse::<i64>()
            .unwrap()
            + 1;
        let expected = assemble_outcome(&store.connection, &p, start, joined, seq)
            .unwrap()
            .into_owned(&store.connection)
            .unwrap();
        operation.finish(&store.connection, Ok(())).unwrap();
        let bytes = canonical(&expected, &p).unwrap().len();
        assert_eq!(image(&store.connection), before);
        for cap in [bytes - 1, bytes] {
            let mut bounded = flow_model::profile::parse(
                include_bytes!("../../../profiles/candidates/builder-linux.json"),
                true,
            )
            .unwrap();
            // Inject only the finite outer logical-return bound. Store metadata
            // reads and prospective writes still use the original profile.
            bounded.limits.bytes = cap;
            let operation =
                read_operation::Operation::begin(&store.connection, &bounded, Instant::now())
                    .unwrap();
            let survivor = if surviving {
                let start = initial(&store.connection, &p, source).unwrap().unwrap();
                Some(
                    workflows::outcome_shared(
                        &store.connection,
                        &p,
                        start["children"]["workflow"].as_str().unwrap(),
                    )
                    .unwrap()
                    .unwrap(),
                )
            } else {
                None
            };
            take_finish_assembly();
            take_workflow_transfers();
            let writes = store.connection.total_changes();
            let result = store.finish_source_command(source);
            let result = operation.finish(&store.connection, result);
            if cap < bytes {
                assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
                assert_eq!(
                    take_workflow_transfers(),
                    0,
                    "no SOURCE ownership transfer before complete admission"
                );
                assert_eq!(
                    take_finish_assembly(),
                    1,
                    "must reach return assembly: {scenario}"
                );
                assert_eq!(store.connection.total_changes(), writes);
                assert_eq!(image(&store.connection), before);
            } else {
                assert_eq!(result, Ok(expected.clone()));
                assert_eq!(take_finish_assembly(), 2);
                assert_eq!(take_workflow_transfers(), usize::from(scenario == "run"));
            }
            if let Some(survivor) = survivor {
                assert_eq!(*survivor, expected["workflow"]);
            }
        }
        eprintln!(
            "first_source_return_bytes={bytes} scenario={scenario} surviving_workflow_reader={surviving} exact_and_one_short=true outer_logical_bound_only=true"
        );
        let after = image(&store.connection);
        drop(store);
        let reader = Snapshot::open(&path, &p).unwrap();
        assert_eq!(
            reader.source_outcome(source).unwrap(),
            Some(expected.clone())
        );
        assert_eq!(
            reader.replay_source_command(&command).unwrap(),
            Some(expected)
        );
        assert_eq!(image(&reader.connection), after);
    }
}

fn first_finalization_control(scenario: &str) {
    let (p, path, manifest) = fixture();
    let mut store = Store::open(&path, &p).unwrap();
    let (command, expected_workflow) = prepare_live_source(&mut store, &p, &manifest, scenario);
    let source = command["command_id"].as_str().unwrap();
    let before = image(&store.connection);
    let pending: Option<i64> = store
        .connection
        .query_row(
            "SELECT terminal_sequence FROM source_commands WHERE command_id=?1",
            [source],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(pending, None);
    // Warm the authenticated construction/workflow joins, then expire only the
    // inherited reader lifetime. This is not a mid-proof or owner-expiry probe.
    let operation =
        read_operation::Operation::begin(&store.connection, &p, Instant::now()).unwrap();
    let start = initial(&store.connection, &p, source).unwrap().unwrap();
    drop(joined_prepared(&store.connection, &p, &start).unwrap());
    drop(start);
    let writes = store.connection.total_changes();
    std::thread::sleep(std::time::Duration::from_millis(
        p.limit("reader_lifetime_ms").unwrap() as u64 + 1,
    ));
    let result = store.finish_source_command(source);
    assert_eq!(
        operation.finish(&store.connection, result),
        Err(Error("ARTIFACT_DEADLINE"))
    );
    assert_eq!(store.connection.total_changes(), writes);
    assert_eq!(image(&store.connection), before);
    // An update hook observes the TEMP marker even though RAISE rolls its row
    // back. Thus STORAGE_IO alone cannot masquerade as reaching the named DML.
    let hits = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let observed = hits.clone();
    store
        .connection
        .update_hook(Some(
            move |_: rusqlite::hooks::Action, database: &str, table: &str, _: i64| {
                if database == "temp" && table == "source_finish_fault_probe" {
                    observed.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                }
            },
        ))
        .unwrap();
    store
        .connection
        .execute_batch("CREATE TEMP TABLE source_finish_fault_probe (hit INTEGER)")
        .unwrap();
    // commit_handoff stops cooperative charging before the DML tail. This
    // measures cold pre-handoff admission, not total write/commit work.
    let mut required = None;
    for (table, action, predicate) in [
        ("facts", "INSERT", "NEW.kind='SOURCE_COMMAND_COMPLETED'"),
        (
            "workspace_header",
            "UPDATE",
            "NEW.last_sequence>OLD.last_sequence",
        ),
        (
            "read_projection_versions",
            "INSERT",
            "NEW.entity_key!='workspace'",
        ),
        (
            "read_projection_versions",
            "INSERT",
            "NEW.entity_key='workspace'",
        ),
        (
            "source_commands",
            "UPDATE",
            "NEW.terminal_sequence IS NOT NULL",
        ),
    ] {
        let previous = hits.load(std::sync::atomic::Ordering::SeqCst);
        store.connection.execute_batch(&format!("CREATE TEMP TRIGGER source_finish_fail BEFORE {action} ON {table} WHEN {predicate} BEGIN INSERT INTO source_finish_fault_probe VALUES (1); SELECT RAISE(ABORT,'source finish write failure'); END")).unwrap();
        let operation =
            read_operation::Operation::begin(&store.connection, &p, Instant::now()).unwrap();
        let start = read_operation::remaining_work(&store.connection);
        let result = store.finish_source_command(source);
        let work = start - read_operation::remaining_work(&store.connection);
        assert_eq!(
            operation.finish(&store.connection, result),
            Err(Error("STORAGE_IO")),
            "table={table}"
        );
        assert_eq!(*required.get_or_insert(work), work);
        assert_eq!(
            hits.load(std::sync::atomic::Ordering::SeqCst),
            previous + 1,
            "must reach {table} {predicate}"
        );
        store
            .connection
            .execute_batch("DROP TRIGGER source_finish_fail")
            .unwrap();
        assert_eq!(image(&store.connection), before, "table={table}");
    }
    store
        .connection
        .update_hook(None::<fn(rusqlite::hooks::Action, &str, &str, i64)>)
        .unwrap();
    store
        .connection
        .execute_batch("DROP TABLE source_finish_fault_probe")
        .unwrap();
    let required = required.unwrap();
    for available in [required - 1, 0] {
        let operation =
            read_operation::Operation::begin(&store.connection, &p, Instant::now()).unwrap();
        let budget = read_operation::remaining_work(&store.connection);
        read_operation::step(&store.connection, budget - available).unwrap();
        let writes = store.connection.total_changes();
        let result = store.finish_source_command(source);
        assert_eq!(
            operation.finish(&store.connection, result),
            Err(Error("RESOURCE_LIMIT"))
        );
        assert_eq!(store.connection.total_changes(), writes);
        assert_eq!(image(&store.connection), before);
    }
    let operation =
        read_operation::Operation::begin(&store.connection, &p, Instant::now()).unwrap();
    let budget = read_operation::remaining_work(&store.connection);
    read_operation::step(&store.connection, budget - required).unwrap();
    let result = store.finish_source_command(source);
    let result = operation.finish(&store.connection, result).unwrap();
    assert_eq!(result, store.source_outcome(&command).unwrap().unwrap());
    eprintln!(
        "first_source_finalization_admission_work={required} scenario={scenario} exact_short_zero=true reached_write_faults=5 synthetic_process_attestation=true total_write_commit_work=UNMEASURED"
    );
    assert_eq!(result["command"], command);
    if scenario == "compile" {
        assert!(result.get("workflow").is_some_and(Value::is_null));
    } else {
        assert_eq!(result["workflow"], expected_workflow.unwrap());
        assert_eq!(
            result["workflow"]["tasks"]["unit"]["outputs"]["result"]["result"]["payload"]["value"],
            object!({"tag":"int","decimal":"9"})
        );
    }
    let after = image(&store.connection);
    assert_ne!(after, before);
    assert_eq!(store.finish_source_command(source).unwrap(), result);
    assert_eq!(image(&store.connection), after);
    let count: i64 = store
        .connection
        .query_row(
            "SELECT count(*) FROM facts WHERE kind='SOURCE_COMMAND_COMPLETED' AND entity_id=?1",
            [source],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(count, 1);
    drop(store);
    let reader = Snapshot::open(&path, &p).unwrap();
    assert_eq!(reader.source_outcome(source).unwrap(), Some(result.clone()));
    assert_eq!(
        reader.replay_source_command(&command).unwrap(),
        Some(result)
    );
    assert_eq!(image(&reader.connection), after);
}

fn image(c: &Connection) -> Image {
    [
        ("facts", "sequence"),
        ("records", "record_id"),
        ("intents", "intent_id"),
        (
            "read_projection_versions",
            "projection_name,projection_version,entity_key,valid_from",
        ),
        ("workspace_header", "singleton"),
        ("source_commands", "command_id"),
        ("source_construction_links", "construction_id"),
        ("constructions", "intent_id"),
        ("launches", "launch_id"),
        ("runtime_admissions", "command_id"),
        ("task_completions", "command_id"),
        ("workflows", "command_id"),
        ("workflow_tasks", "workflow_id,task_path"),
        ("task_output_slots", "command_id,output_name"),
    ]
    .into_iter()
    .map(|(table, order)| {
        let mut statement = c
            .prepare(&format!("SELECT * FROM {table} ORDER BY {order}"))
            .unwrap();
        let columns = statement.column_count();
        let rows = statement
            .query_map([], |row| {
                (0..columns)
                    .map(|column| row.get(column))
                    .collect::<Result<Vec<rusqlite::types::Value>, _>>()
            })
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        (table, rows)
    })
    .collect()
}

#[test]
fn compile_terminal_is_authenticated_before_operation_kind_refusal() {
    let (p, path, manifest) = fixture();
    let scenario = &manifest["scenarios"]["compile"];
    let source = scenario["source_command_id"].as_str().unwrap();
    let construction = scenario["construction_id"].as_str().unwrap();
    let sequence = scenario["terminal_sequence"].as_i64().unwrap();
    let original = &scenario["terminal_body"];
    let mut mutations = Vec::new();
    let mut body = original.clone();
    body["construction_sequence"] = scenario["intended_sequence"]
        .as_i64()
        .unwrap()
        .to_string()
        .into();
    mutations.push(body);
    let mut body = original.clone();
    body["definition_ref"] =
        manifest["scenarios"]["run"]["terminal_body"]["definition_ref"].clone();
    mutations.push(body);
    for field in ["workflow_id", "workflow_sequence"] {
        let mut body = original.clone();
        body[field] = manifest["scenarios"]["run"]["terminal_body"][field].clone();
        mutations.push(body);
    }
    for (case, changed) in mutations.iter().enumerate() {
        assert_ne!(changed, original);
        // Each probe starts a fresh operation. This tests authentication before
        // refusing compile-only authority, not successful-proof invalidation.
        let mut reader = Snapshot::open(&path, &p).unwrap();
        reader.connection = Connection::open(path.join("metadata.sqlite")).unwrap();
        let before = image(&reader.connection);
        let cut = publication::cut(&reader.connection).unwrap();
        reader
            .connection
            .execute_batch("SAVEPOINT compile_damage")
            .unwrap();
        let bytes = canonical(changed, &p).unwrap();
        reader
            .connection
            .execute(
                "UPDATE facts SET canonical_body=?2,body_digest=?3 WHERE sequence=?1",
                params![sequence, bytes, identity::blob_digest(&bytes)],
            )
            .unwrap();
        let operation =
            read_operation::Operation::begin(&reader.connection, &p, Instant::now()).unwrap();
        assert_eq!(
            file_outputs::read_fact(
                &reader.connection,
                &p,
                sequence,
                "SOURCE_COMMAND_COMPLETED",
                source
            )
            .unwrap(),
            *changed
        );
        let writes = reader.connection.total_changes();
        let result = authorized_construction(&reader.connection, &p, construction, cut);
        assert_eq!(
            operation.finish(&reader.connection, result),
            Err(Error("CORRUPT_STORE")),
            "case={case}"
        );
        assert_eq!(reader.connection.total_changes(), writes);
        reader
            .connection
            .execute_batch("ROLLBACK TO compile_damage; RELEASE compile_damage")
            .unwrap();
        let writes = reader.connection.total_changes();
        assert_eq!(
            authorized_construction(&reader.connection, &p, construction, cut),
            Err(Error("PUBLICATION_SOURCE_NOT_AUTHORIZED"))
        );
        assert_eq!(reader.connection.total_changes(), writes);
        assert_eq!(image(&reader.connection), before);
    }
}

#[test]
fn compile_only_and_valid_rejection_refuse_authorization_cold_warm_and_exact_work() {
    let (p, path, manifest) = fixture();
    let reader = Snapshot::open(&path, &p).unwrap();
    let before = image(&reader.connection);
    let cut = publication::cut(&reader.connection).unwrap();
    for name in ["compile", "rejected"] {
        let scenario = &manifest["scenarios"][name];
        let source = scenario["source_command_id"].as_str().unwrap();
        let construction = scenario["construction_id"].as_str().unwrap();
        let expected = if name == "compile" {
            scenario["public_envelope"]["data"].clone()
        } else {
            scenario["terminal_body"].clone()
        };
        assert_eq!(reader.source_outcome(source).unwrap(), Some(expected));
        if name == "compile" {
            assert_eq!(
                scenario["public_envelope"]["data"]["command"]["operation"],
                "compile_source"
            );
            assert!(
                scenario["public_envelope"]["data"]
                    .get("workflow")
                    .is_some_and(Value::is_null)
            );
        } else {
            assert_eq!(
                scenario["terminal_body"]["command"]["operation"],
                "run_source"
            );
            assert_eq!(
                scenario["terminal_body"]["diagnostic_validation"],
                "NATIVE_AT_REJECTION"
            );
        }
        // Standalone direct entry owns its own finite operation.
        assert_eq!(
            authorized_construction(&reader.connection, &p, construction, cut),
            Err(Error("PUBLICATION_SOURCE_NOT_AUTHORIZED"))
        );
        let operation =
            read_operation::Operation::begin(&reader.connection, &p, Instant::now()).unwrap();
        let start = read_operation::remaining_work(&reader.connection);
        assert_eq!(
            authorized_construction(&reader.connection, &p, construction, cut),
            Err(Error("PUBLICATION_SOURCE_NOT_AUTHORIZED"))
        );
        let cost = start - read_operation::remaining_work(&reader.connection);
        assert_eq!(
            authorized_construction(&reader.connection, &p, construction, cut),
            Err(Error("PUBLICATION_SOURCE_NOT_AUTHORIZED"))
        );
        if name == "compile" {
            assert_eq!(
                execution_view(&operation, &reader.connection, &p, source).map(|_| ()),
                Err(Error("PUBLICATION_SOURCE_NOT_AUTHORIZED"))
            );
        }
        operation.finish(&reader.connection, Ok(())).unwrap();
        for allowed in [cost, cost - 1, 0] {
            let operation =
                read_operation::Operation::begin(&reader.connection, &p, Instant::now()).unwrap();
            read_operation::step(&reader.connection, start - allowed).unwrap();
            let result = authorized_construction(&reader.connection, &p, construction, cut);
            let result = operation.finish(&reader.connection, result);
            assert_eq!(
                result,
                Err(Error(if allowed == cost {
                    "PUBLICATION_SOURCE_NOT_AUTHORIZED"
                } else {
                    "RESOURCE_LIMIT"
                }))
            );
            assert_eq!(reader.connection.total_changes(), 0);
            assert_eq!(image(&reader.connection), before);
        }
        eprintln!("authorization_refusal_work={cost} mode={name} exact_short_zero=true");
    }
    let run = &manifest["scenarios"]["run"];
    assert_eq!(
        authorized_construction(
            &reader.connection,
            &p,
            run["construction_id"].as_str().unwrap(),
            cut
        ),
        Ok(())
    );
    assert_eq!(reader.connection.total_changes(), 0);
    assert_eq!(image(&reader.connection), before);
}

#[test]
fn rejected_history_is_authenticated_not_negative_cached_after_refusal_or_corruption() {
    let (p, path, manifest) = fixture();
    let scenario = &manifest["scenarios"]["rejected"];
    let construction = scenario["construction_id"].as_str().unwrap();
    let sequence = scenario["terminal_sequence"].as_i64().unwrap();
    let original = &scenario["terminal_body"];
    let compiled = &manifest["scenarios"]["compile"];
    let connection = Connection::open(path.join("metadata.sqlite")).unwrap();
    let compile_source = manifest["scenarios"]["compile"]["source_command_id"]
        .as_str()
        .unwrap();
    let other_receipt: Vec<u8> = connection.query_row(
        "SELECT l.body FROM launches l JOIN intents i ON json_extract(CAST(i.receipt_body AS TEXT),'$.children.launch')=l.launch_id WHERE i.intent_id=?1",
        [compile_source], |row| row.get(0),
    ).unwrap();
    drop(connection);
    let other_receipt: Value = serde_json::from_slice(&other_receipt).unwrap();
    assert_eq!(
        compiled["public_envelope"]["data"]["command"]["operation"],
        "compile_source"
    );
    let mut mutations = Vec::new();
    for field in [
        "diagnostic_validation",
        "construction_disposition",
        "construction_request_digest",
        "rejection_origin",
        "shutdown",
    ] {
        let mut body = original.clone();
        body[field] = "substituted".into();
        mutations.push(body);
    }
    let mut body = original.clone();
    body["diagnostic"]["code"] = "GRAPH_CYCLE".into();
    mutations.push(body);
    let mut body = original.clone();
    body["process_receipt"] = other_receipt.clone();
    mutations.push(body);
    for warm in [false, true] {
        for (case, changed) in mutations.iter().enumerate() {
            let mut reader = Snapshot::open(&path, &p).unwrap();
            // Test-only fault connection, with production schema constraints.
            reader.connection = Connection::open(path.join("metadata.sqlite")).unwrap();
            let before = image(&reader.connection);
            let cut = publication::cut(&reader.connection).unwrap();
            let operation =
                read_operation::Operation::begin(&reader.connection, &p, Instant::now()).unwrap();
            if warm {
                assert_eq!(
                    authorized_construction(&reader.connection, &p, construction, cut),
                    Err(Error("PUBLICATION_SOURCE_NOT_AUTHORIZED"))
                );
            }
            if case == mutations.len() - 1 {
                // This is authentic native terminal evidence, but for a
                // different builder. A fabricated receipt is not the oracle.
                launch::verify_terminal(&reader.connection, &p, &other_receipt).unwrap();
            }
            reader
                .connection
                .execute_batch("SAVEPOINT rejected_damage")
                .unwrap();
            let bytes = canonical(changed, &p).unwrap();
            reader
                .connection
                .execute(
                    "UPDATE facts SET canonical_body=?2,body_digest=?3 WHERE sequence=?1",
                    params![sequence, bytes, identity::blob_digest(&bytes)],
                )
                .unwrap();
            assert_eq!(
                file_outputs::read_fact(
                    &reader.connection,
                    &p,
                    sequence,
                    "SOURCE_COMMAND_REJECTED",
                    scenario["source_command_id"].as_str().unwrap()
                )
                .unwrap(),
                *changed
            );
            let writes = reader.connection.total_changes();
            assert_eq!(
                authorized_construction(&reader.connection, &p, construction, cut),
                Err(Error("CORRUPT_STORE")),
                "case={case} warm={warm}"
            );
            assert_eq!(reader.connection.total_changes(), writes);
            reader
                .connection
                .execute_batch("ROLLBACK TO rejected_damage; RELEASE rejected_damage")
                .unwrap();
            let writes = reader.connection.total_changes();
            assert_eq!(
                authorized_construction(&reader.connection, &p, construction, cut),
                Err(Error("PUBLICATION_SOURCE_NOT_AUTHORIZED")),
                "repair must reauthenticate, case={case} warm={warm}"
            );
            assert_eq!(reader.connection.total_changes(), writes);
            operation.finish(&reader.connection, Ok(())).unwrap();
            assert_eq!(image(&reader.connection), before);
        }
    }
}

#[path = "pending_source_diagnostics.rs"]
mod pending_diagnostics;

#[path = "source_append_preflight_tests.rs"]
mod append_preflight_tests;

#[path = "source_terminal_tests.rs"]
mod terminal_tests;

#[path = "source_preparation_refusal_tests.rs"]
mod preparation_refusal_tests;

#[path = "source_definition_reference_tests.rs"]
mod definition_reference_tests;

#[path = "source_rejected_history_tests.rs"]
mod rejected_history_tests;

#[path = "source_rejection_copy_tests.rs"]
mod rejection_copy_tests;
