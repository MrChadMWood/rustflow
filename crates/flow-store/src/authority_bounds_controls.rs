//! Independent GEN2 controls. All process/SDK observations below are trusted
//! native-controller testimony, NOT Python execution or a released process gate.
use super::*;
use flow_model::worker::{Binding, Sender};
use flow_model::{
    capture_policy, environment::Selection, execution_policy, source::CapturedSource,
};
use std::{fs, path::PathBuf};

fn id(kind: &str, n: usize) -> String {
    format!("{kind}:r128:{n:032x}")
}
fn record(kind: &str, payload: Value, p: &OperationalProfile) -> Value {
    object!({"schema_version":1,"record_type":kind,"record_id":identity::content_id(kind,&payload,p.limits).unwrap(),"payload":payload})
}

fn save_tables(label: &str, phase: &str, tables: &[(String, Vec<String>)]) {
    let path = PathBuf::from(std::env::var("AUTHORITY_BOUNDS_FIXTURES").unwrap())
        .join(format!("{label}-{phase}.json"));
    let file = fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(path)
        .unwrap();
    serde_json::to_writer(file, tables).unwrap();
}

// Same empty-genesis capability setup as the existing discovery fixture. This
// happens before registrations/construction/workflow and mints no task history.
fn gen2(store: &mut Store<'_>) {
    let path = store.root.path("format.json");
    let mut format = json::parse(&fs::read(&path).unwrap()[5..], store.profile.limits).unwrap();
    for name in [
        crate::storage_format::EXPANSION_CHILDREN,
        crate::storage_format::EXPANSION_FAMILIES,
        crate::storage_format::DECLARED_EXPANSIONS,
        crate::storage_format::DECLARED_EXPANSION_GENERATIONS,
        crate::storage_format::EXPANSION_CONTROL_JOIN,
        crate::storage_format::EXPANSION_COLLECTION_DATA,
        crate::storage_format::INVOCATION_BUDGET,
        crate::storage_format::INVOCATION_CLOCK_DOMAIN,
        crate::storage_format::INVOCATION_EXECUTION,
        crate::storage_format::INVOCATION_RECOVERY,
        crate::storage_format::INVOCATION_MAPPED_RECOVERY,
    ] {
        format["record_contracts"]["required_contracts"][name] = object!(1);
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
    fs::write(path, bytes).unwrap();
    check_header(&store.connection, &format, store.profile).unwrap();
}

struct Fixture {
    interpreter: String,
    digest: String,
    construction: Value,
    workflow: String,
}

fn fixture(label: &str, visit: impl FnOnce(&mut Store<'_>, &Fixture)) {
    // Proof phases assert rows, bytes and refusals, not elapsed time; hold the
    // 10 s/30 s bound invocation clock so host load cannot expire it.
    let _clock = crate::workspace::invocation_budgets::frozen_clock::freeze();
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/prepared-python-linux-dx008.json"),
        true,
    )
    .unwrap();
    assert_eq!(p.limit("map_total_bytes").unwrap(), 1024);
    let path = PathBuf::from(std::env::var("AUTHORITY_BOUNDS_FIXTURES").unwrap()).join(label);
    initialize(&path, &id("command", 1), &p).unwrap();
    let mut store = Store::open(&path, &p).unwrap();
    gen2(&mut store);
    let owner = store.stamp();
    let policy = capture_policy::record(&p).unwrap();
    store
        .register_source_capture_policy(&owner, &id("command", 2), &policy)
        .unwrap();
    let captured = CapturedSource::capture(b"def rows(context): return None\ndef work(context): return None\ndef bridge(context): return None\ndef next(context): return None\n",
        "python",policy["record_id"].as_str().unwrap(),p.limits,source_capture_budget(&p).unwrap()).unwrap();
    let source = captured.record()["record_id"].clone();
    let mut capture = store
        .prepare_source_capture(&owner, &id("command", 3), captured)
        .unwrap();
    capture.install().unwrap();
    capture.commit().unwrap();
    let interpreter =
        identity::content_id("fingerprint", &object!({"native_control":"v17"}), p.limits).unwrap();
    let digest = identity::blob_digest(b"native controlled interpreter, not actual Python");
    let bootstrap = include_bytes!("../../../python/rustflow_worker/bootstrap.py");
    let executor = [
        include_bytes!("../../../python/rustflow_worker/values.py").as_slice(),
        b"\n",
        include_bytes!("../../../python/rustflow_worker/task.py").as_slice(),
    ]
    .concat();
    let environment = record(
        "environment",
        object!({"interpreter_identity":interpreter,"interpreter_digest":digest,"abi":"fixture-abi","platform_profile_id":p.profile_id,
        "dependency_files":[{"path":"builtin:flow_sdk/bundle-v1","digest":identity::blob_digest(b"native SDK testimony"),"size_bytes":"20","role":"TRUSTED_BOOTSTRAP"},
        {"path":"builtin:rustflow_worker/bootstrap.py","digest":identity::blob_digest(bootstrap),"size_bytes":bootstrap.len().to_string(),"role":"TRUSTED_BOOTSTRAP"},
        {"path":"builtin:rustflow_worker/task.py","digest":identity::blob_digest(&executor),"size_bytes":executor.len().to_string(),"role":"TRUSTED_TASK_EXECUTOR"}],
        "editable_source_ids":[],"relevant_context_fields":[],"preparation":{"tag":"map","entries":{}},"closure_status":"OPAQUE_NONCACHEABLE"}),
        &p,
    );
    store
        .register_environment(&owner, &id("command", 4), &environment)
        .unwrap();
    let execution = execution_policy::record(&p).unwrap();
    store
        .register_task_execution_policy(&owner, &id("command", 5), &execution)
        .unwrap();
    let approval = store
        .approve_trusted_compile(
            &owner,
            &id("command", 6),
            &object!({"source_snapshot_ids":[source],"environment_id":environment["record_id"]}),
        )
        .unwrap();
    let request = object!({"argv":["/bin/true"]});
    store.begin_construction(&owner,&id("command",7),&object!({"operation":"trusted_builder","arguments":{"cwd":path.to_str().unwrap()},"profile_id":p.profile_id,"trust_project":true}),
        &object!({"source_id":source,"environment_id":environment["record_id"],"approval_id":approval["record"]["record_id"],"policy_id":execution["record_id"],"launch_id":id("command",8),"launch_request_digest":identity::blob_digest(&canonical(&request,&p).unwrap())})).unwrap();
    let launch = store.begin_launch(&id("command", 8), &request).unwrap();
    let process = object!({"pid":"123","start_ticks":"456","boot_id":"fixture-boot","containment":"fixture-namespace","channel_id":"fixture-channel"});
    store.register_launch(&launch, &process).unwrap();
    drop(store.permit_launch(&launch).unwrap());
    let exit = store
        .record_launch_exit(&launch, &process, Some(0), None)
        .unwrap();
    let descriptor = object!({"kind":"PYTHON_AST_V1","interpreter_identity":interpreter,"ast_digest":identity::blob_digest(b"native AST testimony")});
    let implementation = identity::content_id("fingerprint", &descriptor, p.limits).unwrap();
    let task = |name: &str, bindings: Value, file: bool| {
        object!({"path":name,
        "implementation":{"kind":"python","module":"rustflow_captured","qualname":format!("{name}.__wrapped__"),"source_identity":implementation,"environment_id":environment["record_id"]},
        "bindings":bindings,"outputs":[{"name":"result","optional":false,"codec":if file {"file"} else {"json"},"codec_version":"1","schema_id":null,"managed":true}],"control_rule":"all_success",
        "effect_contract":{"kind":"OPAQUE","adapter_id":null,"scope_id":null,"dedup_contract_id":null},"dependency_contract":{"mode":"OPAQUE_NONCACHEABLE","code_ids":[implementation],"environment_id":environment["record_id"],"context_fields":[],"scope_observation_ids":[]},
        "configuration":{"tag":"map","entries":{}},"execution_policy_id":execution["record_id"],
        "resources":{"workers":"1","cpu_units":"1","memory_bytes":p.limit("memory_reservation_bytes").unwrap().to_string(),"staging_bytes":if file {"1024"} else {"0"},"log_bytes":p.limit("log_memory_bytes").unwrap().to_string(),"external":{}},
        "mapping_id":null,"partition_policy_id":null,"branch_contract_id":null,"continuation_contract_id":null,"required_validator_ids":[]})
    };
    let definition = record(
        "definition",
        object!({"dag_id":"authority-bounds-v17",
        "tasks":[task("bridge",object!({}),true),task("next",object!({"label":{"kind":"literal","value":{"tag":"null"}}}),false),task("rows",object!({}),true),task("work",object!({"label":{"kind":"literal","value":{"tag":"null"}}}),false)],
        "edges":[{"from_task":"rows","to_task":"work","kind":"CONTROL","output_name":null,"input_name":null},{"from_task":"work","to_task":"bridge","kind":"CONTROL","output_name":null,"input_name":null},{"from_task":"bridge","to_task":"next","kind":"CONTROL","output_name":null,"input_name":null}],
        "keyed_expansions":{"format_version":2,"templates":[{"task_path":"work","producer":{"task_path":"rows","output_name":"result"},"input_names":["label"]},{"task_path":"next","producer":{"task_path":"bridge","output_name":"result"},"input_names":["label"]}]},
        "component_lock_ids":[],"construction_observation_ids":[],"parameters":{"tag":"map","entries":{}},"schedule_id":null,"partition_policy_ids":[],"required_outputs":[],"operational_policy_id":execution["record_id"]}),
        &p,
    );
    let mapping = record(
        "source_map",
        object!({"source_snapshot_ids":[source],"entries":[]}),
        &p,
    );
    let construction = store.commit_construction(&owner,&id("command",7),&object!({"definition":definition,"source_map":mapping,"implementation_identity":implementation,"implementation_descriptor":descriptor,"process_receipt":exit})).unwrap();
    let workflow = id("command", 9);
    let command = object!({"schema_version":1,"command_id":workflow,"workspace":state(&store.connection).unwrap()["workspace_id"],"operation":"run_workflow",
        "arguments":{"construction_id":id("command",7),"construction_request_digest":construction["request_digest"],"targets":[{"task_path":"next","output_name":"result"}],
        "invocation_policy":{"version":2,"clock_kind":flow_model::invocation_budget::BOUND_CLOCK_KIND,"maximum_segments":"3","overall_deadline_ms":"30000","segment_deadline_ms":"10000","recovery":"QUIESCENT_NEVER_ADMITTED:1"}},
        "profile_id":p.profile_id,"trust_grants":[],"expected_incarnation":owner.incarnation});
    store.begin_workflow(&command,&id("run",9),&object!({"rows":id("command",10),"work":id("command",20),"bridge":id("command",30),"next":id("command",40)})).unwrap();
    let f = Fixture {
        interpreter,
        digest,
        construction,
        workflow,
    };
    println!(
        "FRESH_GEN2_ORIGINAL_POLICY label={label} profile={} policy={}",
        p.profile_id, command["arguments"]["invocation_policy"]
    );
    visit(&mut store, &f);
}

fn task_command(store: &Store<'_>, f: &Fixture, n: usize, name: &str) -> Value {
    object!({"schema_version":1,"command_id":id("command",n),"workspace":state(&store.connection).unwrap()["workspace_id"],"operation":"run","arguments":{"construction_id":id("command",7),"construction_request_digest":f.construction["request_digest"],"task_path":name,"workflow_id":f.workflow},"profile_id":store.profile.profile_id,"trust_grants":[],"expected_incarnation":store.stamp.incarnation})
}

fn registered(
    store: &mut Store<'_>,
    f: &Fixture,
    command: &Value,
    n: usize,
) -> (
    AdmittedTask,
    LaunchIntent,
    Binding,
    Value,
    std::collections::BTreeMap<String, ArtifactStage>,
) {
    let owner = store.stamp();
    let binding = Binding {
        channel_id: id("channel", n),
        incarnation: owner.incarnation.clone(),
        owner_generation: owner.generation as u64,
        run_id: id("run", 9),
        attempt_id: id("attempt", n),
        segment_id: id("segment", n),
        task_path: command["arguments"]["task_path"]
            .as_str()
            .unwrap()
            .to_owned(),
    };
    let reviewed = store
        .review_construction_task(&owner, command, &f.interpreter, &f.digest, "fixture-abi")
        .unwrap();
    let spawn = object!({"argv":["/fixture/python","-I","-S","-c","@rustflow:python-worker/1"],"cwd":reviewed["execution_cwd"],"environment":{},"bootstrap":{"interpreter_digest":f.digest,"source_digest":identity::blob_digest(include_bytes!("../../../python/rustflow_worker/bootstrap.py")),"binding":{"channel_id":binding.channel_id,"incarnation":binding.incarnation,"owner_generation":binding.owner_generation.to_string(),"run_id":binding.run_id,"attempt_id":binding.attempt_id,"segment_id":binding.segment_id,"task_path":binding.task_path},"profile_id":store.profile.profile_id}});
    let spawn = store.file_task_spawn_request(&reviewed, spawn).unwrap();
    let admitted = store
        .admit_construction_task(
            &owner,
            AdmissionSpec {
                command,
                selection: Selection {
                    interpreter_identity: &f.interpreter,
                    interpreter_digest: &f.digest,
                    abi: "fixture-abi",
                    profile_id: &store.profile.profile_id,
                },
                binding: &binding,
                launch_intent_id: &id("command", n + 1),
                spawn_request: &spawn,
            },
        )
        .unwrap();
    let launch = store.admitted_task_launch(&admitted, &spawn).unwrap();
    let stages = store.prepare_task_file_stages(&admitted, &launch).unwrap();
    let process = object!({"pid":n.to_string(),"start_ticks":"567","boot_id":"fixture-boot","containment":"fixture-namespace","channel_id":binding.channel_id});
    store
        .register_admitted_process(&admitted, &launch, &process)
        .unwrap();
    (admitted, launch, binding, process, stages)
}

fn complete(store: &mut Store<'_>, f: &Fixture, command: &Value, n: usize, file: Option<&[u8]>) {
    let (admitted, launch, binding, process, mut stages) = registered(store, f, command, n);
    if let Some(bytes) = file {
        let paths = store
            .task_stage_paths(&admitted.receipt()["context"])
            .unwrap();
        fs::write(paths["result"].as_str().unwrap(), bytes).unwrap();
    }
    drop(store.permit_launch(&launch).unwrap());
    store
        .task_execution_permit(&admitted)
        .unwrap()
        .authorize(&binding, &process)
        .unwrap();
    let mut slot = object!({"output_name":{"tag":"text","value":"result"},"presence":{"tag":"text","value":"PRESENT"},"codec":{"tag":"text","value":if file.is_some() {"file"} else {"json"}},"codec_version":{"tag":"text","value":"1"},"schema_id":{"tag":"null"}});
    if file.is_none() {
        slot["value"] = object!({"tag":"int","decimal":"7"});
    }
    let proposal = object!({"major":1,"minor":0,"type":"COMPLETION_PROPOSED","channel_id":binding.channel_id,"incarnation":binding.incarnation,"owner_generation":binding.owner_generation.to_string(),"run_id":binding.run_id,"attempt_id":binding.attempt_id,"segment_id":binding.segment_id,"task_path":binding.task_path,"message_id":flow_model::worker::message_id(&binding.channel_id,Sender::Worker,1,store.profile.limits).unwrap(),"sequence":"1","payload":{"tag":"map","entries":{"outcome":{"tag":"text","value":"SUCCEEDED"},"output_slots":{"tag":"list","items":[{"tag":"map","entries":slot}]},"effect_intent_ids":{"tag":"list","items":[]},"diagnostic_id":{"tag":"null"}}}});
    let exit = store
        .record_launch_exit(&launch, &process, Some(0), None)
        .unwrap();
    let mut blobs = std::collections::BTreeMap::new();
    if file.is_some() {
        blobs.insert(
            "result".to_owned(),
            store
                .install_computed_blob(stages.remove("result").unwrap(), &launch)
                .unwrap(),
        );
    }
    store
        .commit_output_set_completion(
            &admitted,
            &proposal,
            &exit,
            blobs,
            std::collections::BTreeMap::new(),
        )
        .unwrap();
}

fn seal_allocate(store: &mut Store<'_>, f: &Fixture, template: &str, n: usize) -> Value {
    let initial = workflows::initial(&store.connection, store.profile, &f.workflow)
        .unwrap()
        .unwrap();
    let roles = &initial["declared_expansions"];
    let index = if template == "work" { 0 } else { 1 };
    let seal = roles["cohorts"][index]["seal_intent"].as_str().unwrap();
    // False means additional cohorts remain, not that this cohort failed.
    let _all_cohorts_complete = store
        .activate_declared_keyed_expansions(&f.workflow)
        .unwrap();
    let published = store.workflow_expansion_seal(seal).unwrap().unwrap();
    println!(
        "NATIVE_COHORT_SEALED template={template} aggregate={}",
        published["record"]["payload"]["aggregate"]
    );
    assert_eq!(
        published["record"]["payload"]["aggregate"]["candidate_count"],
        "1"
    );
    let mut command = task_command(store, f, n, template);
    let allocated = store
        .allocate_workflow_expansion_child(
            &store.stamp(),
            ExpansionChildRequest {
                workflow_id: &f.workflow,
                seal_intent: seal,
                template_path: template,
                ordinal: 0,
                command_id: &id("command", n),
            },
        )
        .unwrap();
    command["command_id"] = allocated["child"]["command_id"].clone();
    command["arguments"]["task_path"] = allocated["child"]["task"]["path"].clone();
    command
}

fn permission_case(label: &str, fault: Option<Fault>, late: bool) {
    fixture(label, |store, f| {
        complete(
            store,
            f,
            &task_command(store, f, 10, "rows"),
            10,
            Some(b"{\"key\":\"a\",\"inputs\":{\"label\":{\"tag\":\"text\",\"value\":\"one\"}}}\n"),
        );
        let command = seal_allocate(store, f, "work", 50);
        let (admitted, launch, binding, process, _) = registered(store, f, &command, 50);
        let before = logical(&store.connection);
        save_tables(label, "registered-before", &before);
        let cut = publication::cut(&store.connection).unwrap();
        let admission_bytes: Vec<u8> = store
            .connection
            .query_row(
                "SELECT body FROM runtime_admissions WHERE command_id=?1",
                [admitted.receipt()["command_id"].as_str().unwrap()],
                |r| r.get(0),
            )
            .unwrap();
        MAPPED_AT_TRANSITION
            .with(|x| *x.borrow_mut() = Some((admitted.receipt().clone(), admission_bytes)));
        let worker: Vec<u8> = store
            .connection
            .query_row(
                "SELECT body FROM runtime_workers WHERE segment_id=?1",
                [&binding.segment_id],
                |r| r.get(0),
            )
            .unwrap();
        let worker: Value = serde_json::from_slice(&worker).unwrap();
        assert_eq!(worker["state"], "REGISTERED");
        assert_eq!(worker["binding"], admitted.receipt()["binding"]);
        assert_eq!(worker["process"], process);
        REACHED.with(|x| *x.borrow_mut() = false);
        ARMED.with(|x| {
            *x.borrow_mut() = Some((launch.id().to_owned(), cut, fault.unwrap_or(Fault::Observe)))
        });
        if late {
            store.connection.execute_batch("CREATE TEMP TRIGGER mapped_late_abort BEFORE UPDATE ON runtime_workers WHEN NEW.state='PERMITTED' AND EXISTS(SELECT 1 FROM facts WHERE kind='TASK_EXECUTION_PERMITTED' AND entity_id=NEW.segment_id AND sequence=NEW.last_sequence) BEGIN SELECT RAISE(ABORT,'after permission fact'); END;").unwrap();
        }
        let result = store.permit_launch(&launch);
        assert!(
            REACHED.with(|x| *x.borrow()),
            "NAMED_GATE_UNREACHED: mapped provisional transition"
        );
        if fault.is_some() || late {
            assert_eq!(
                result.err().unwrap().0,
                if late {
                    "STORAGE_IO"
                } else if matches!(fault, Some(Fault::Work)) {
                    "RESOURCE_LIMIT"
                } else {
                    "ARTIFACT_DEADLINE"
                }
            );
            assert_eq!(
                logical(&store.connection),
                before,
                "all logical tables must roll back"
            );
            save_tables(label, "refused-after", &logical(&store.connection));
            assert_eq!(publication::cut(&store.connection).unwrap(), cut);
            if late {
                store
                    .connection
                    .execute_batch("DROP TRIGGER mapped_late_abort;")
                    .unwrap();
            }
            // Separate new transaction/operation, original clock and owner.
            assert_eq!(
                store.permit_launch(&launch).unwrap().launch_id(),
                launch.id()
            );
        } else {
            assert_eq!(result.unwrap().launch_id(), launch.id());
        }
        save_tables(label, "committed-after", &logical(&store.connection));
        if let Some(origin) = ORIGIN.with(|x| x.borrow_mut().take()) {
            assert!(origin.profile_owner(&store.connection).is_err());
        }
        let body: Vec<u8> = store.connection.query_row("SELECT canonical_body FROM facts WHERE kind='TASK_EXECUTION_PERMITTED' AND entity_id=?1",[&binding.segment_id],|r|r.get(0)).unwrap();
        let body: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["binding"], admitted.receipt()["binding"]);
        assert_eq!(body["process"], process);
        assert_eq!(body["state"], "PERMITTED");
        let permit = store.task_execution_permit(&admitted).unwrap();
        permit.authorize(&binding, &process).unwrap();
        let mut wrong = process.clone();
        wrong["channel_id"] = id("channel", 999).into();
        assert_eq!(
            store
                .task_execution_permit(&admitted)
                .unwrap()
                .authorize(&binding, &wrong)
                .unwrap_err()
                .0,
            "PERMIT_BINDING_MISMATCH"
        );
        println!(
            "MAPPED_BOUND_PERMISSION label={label} cut_before={cut} body={body} no_python_spawn=true no_gate_release=true"
        );
    });
}

#[derive(Default)]
struct FileLookupProbe {
    old_read: bool,
    allowance: Option<usize>,
    lookup_remaining: usize,
    stage_remaining: usize,
    reached_lookup: bool,
    reached_stage: bool,
    stage_error: Option<&'static str>,
}

thread_local! {
    static FILE_LOOKUP_PROBE: std::cell::RefCell<Option<FileLookupProbe>> = const { std::cell::RefCell::new(None) };
    static CURRENT_STAGE_EXPECTED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

pub(in crate::workspace) fn file_lookup_probe(c: &Connection, has_current: bool) -> bool {
    FILE_LOOKUP_PROBE.with(|slot| {
        let mut slot = slot.borrow_mut();
        let Some(probe) = slot.as_mut() else {
            return false;
        };
        assert!(
            has_current,
            "NAMED_GATE_UNREACHED: native final CurrentLaunch"
        );
        assert!(
            !probe.reached_lookup,
            "one file-output lookup per controlled call"
        );
        probe.reached_lookup = true;
        let remaining = read_operation::remaining_work(c);
        if let Some(allowance) = probe.allowance {
            // Consume inherited work; never replace/reset/renew the operation.
            read_operation::step(c, remaining.checked_sub(allowance).unwrap()).unwrap();
        }
        probe.lookup_remaining = read_operation::remaining_work(c);
        probe.old_read
    })
}

pub(in crate::workspace) fn file_stage_probe(c: &Connection, result: &Result<Value, Error>) {
    FILE_LOOKUP_PROBE.with(|slot| {
        if let Some(probe) = slot.borrow_mut().as_mut() {
            assert!(probe.reached_lookup);
            probe.reached_stage = true;
            probe.stage_remaining = read_operation::remaining_work(c);
            probe.stage_error = result.as_ref().err().map(|error| error.0);
        }
    });
}

pub(in crate::workspace) fn old_stage_admission_probe() -> bool {
    FILE_LOOKUP_PROBE.with(|slot| slot.borrow().as_ref().is_some_and(|probe| probe.old_read))
}

pub(in crate::workspace) fn current_stage_expected_probe() {
    CURRENT_STAGE_EXPECTED.with(|reached| reached.set(true));
}

#[test]
#[ignore = "owned AUTHORITY_BOUNDS_FIXTURES; actual typed stage consumer presence/shape/origin order, no gate release"]
fn gen2_current_stage_admission_keeps_registration_before_origin_errors() {
    fixture("stage-admission-origin", |store, f| {
        let command = task_command(store, f, 10, "rows");
        let (admitted, launch, _, _, _stages) = registered(store, f, &command, 10);
        drop(store.permit_launch(&launch).unwrap());
        let c = &store.connection;
        let operation = read_operation::Operation::begin_at_root(
            c,
            store.profile,
            &store.root,
            std::time::Instant::now(),
        )
        .unwrap();
        let profile = read_operation::generation_source(c, store.profile)
            .unwrap()
            .0;
        let selected = launch::CurrentLaunch::read(c, &profile, launch.id()).unwrap();
        let current =
            runtime_admissions::CurrentAdmission::<runtime_admissions::RawAdmissionData>::read_raw(
                c,
                &profile,
                admitted.receipt()["command_id"].as_str().unwrap(),
                &selected,
            )
            .unwrap();
        let body = launch::read_body(c, &profile, launch.id()).unwrap();
        operation.finish(c, Ok(())).unwrap();
        // Deliberately ended evidence cannot authorize a new operation. It must
        // still not overtake missing registration or malformed-body refusals.
        let entity = stage_registration::entity(&body, Some("result"), store.profile).unwrap();
        let before = logical(c);
        for (label, mutation, expected, expected_reached) in [
            (
                "missing",
                Some(
                    "UPDATE facts SET kind='HIDDEN_STAGE_CONTROL' WHERE kind='ARTIFACT_STAGE_REGISTERED' AND entity_id=?1",
                ),
                "ARTIFACT_STAGE_UNREGISTERED",
                false,
            ),
            (
                "shape",
                Some(
                    "UPDATE facts SET canonical_body=CAST('{}' AS BLOB) WHERE kind='ARTIFACT_STAGE_REGISTERED' AND entity_id=?1",
                ),
                "CORRUPT_STORE",
                false,
            ),
            ("ended_origin", None, "INVALID_READ_OPERATION", true),
        ] {
            c.execute_batch("BEGIN IMMEDIATE").unwrap();
            if let Some(sql) = mutation {
                assert_eq!(c.execute(sql, [&entity]).unwrap(), 1);
            }
            CURRENT_STAGE_EXPECTED.with(|reached| reached.set(false));
            let result = stage_registration::require_current_slot_from_current_admission(
                c,
                &store.root,
                store.profile,
                &body,
                "result",
                &current,
            );
            assert_eq!(result.unwrap_err().0, expected);
            assert_eq!(
                CURRENT_STAGE_EXPECTED.with(std::cell::Cell::get),
                expected_reached
            );
            c.execute_batch("ROLLBACK").unwrap();
            assert_eq!(logical(c), before);
            println!(
                "CURRENT_STAGE_ADMISSION_ORDER {}",
                object!({
                    "case":label,"error":expected,"expected_reached":expected_reached,
                    "logical_state_restored":true,"no_gate_release":true
                })
            );
        }
        // Absence of a supplied owner is the independently proved fallback, not
        // recovery from an invalid supplied owner. The original API still works.
        stage_registration::require_current_slot(
            c,
            &store.root,
            store.profile,
            &body,
            Some("result"),
        )
        .unwrap();
        assert_eq!(logical(c), before);
    });
}

#[test]
#[ignore = "owned AUTHORITY_BOUNDS_FIXTURES; live native permit work/physical-stage control, no Python/gate release"]
fn gen2_file_authorization_borrow_preserves_inherited_work_and_stage_error() {
    file_launch_budget("file-launch-budget");
}

/// Build the completed file-launch budget workspace under its own `label` and
/// return its path. Every consumer builds its own, so no test depends on
/// another having run first in the same fixture directory.
fn file_launch_budget(label: &str) -> PathBuf {
    fixture(label, |store, f| {
        let command = task_command(store, f, 10, "rows");
        let (admitted, launch, binding, process, _stages) = registered(store, f, &command, 10);
        drop(store.permit_launch(&launch).unwrap());
        let path = PathBuf::from(
            store
                .task_stage_paths(&admitted.receipt()["context"])
                .unwrap()["result"]
                .as_str()
                .unwrap(),
        );
        let hidden = path.with_extension("budget-control-owned");
        fs::rename(&path, &hidden).unwrap();
        let before = logical(&store.connection);
        let writes = store.connection.total_changes();
        let observe = |old_read: bool, allowance: Option<usize>| {
            // Distinct public API calls on the same live owner/segment, not a
            // renewed allowance inside one authorization. No worker is released.
            let permit = store.task_execution_permit(&admitted).unwrap();
            FILE_LOOKUP_PROBE.with(|slot| {
                *slot.borrow_mut() = Some(FileLookupProbe {
                    old_read,
                    allowance,
                    ..Default::default()
                });
            });
            let result = permit.authorize(&binding, &process);
            let probe = FILE_LOOKUP_PROBE.with(|slot| slot.borrow_mut().take().unwrap());
            assert!(probe.reached_lookup, "NAMED_GATE_UNREACHED: file lookup");
            assert_eq!(logical(&store.connection), before);
            assert_eq!(store.connection.total_changes(), writes);
            (result, probe)
        };
        let (result, old) = observe(true, None);
        assert_eq!(result.unwrap_err().0, "ARTIFACT_STAGE_BINDING");
        assert!(old.reached_stage);
        assert_eq!(old.stage_error, Some("ARTIFACT_STAGE_BINDING"));
        let old_gate_cost = old.lookup_remaining - old.stage_remaining;
        for (old_read, allowance, expected) in [
            (false, old_gate_cost, "ARTIFACT_STAGE_BINDING"),
            (true, old_gate_cost, "ARTIFACT_STAGE_BINDING"),
            (false, old_gate_cost - 1, "ARTIFACT_STAGE_BINDING"),
            (true, old_gate_cost - 1, "RESOURCE_LIMIT"),
            (false, 0, "RESOURCE_LIMIT"),
            (true, 0, "RESOURCE_LIMIT"),
        ] {
            let (result, probe) = observe(old_read, Some(allowance));
            assert_eq!(result.unwrap_err().0, expected);
            if expected == "ARTIFACT_STAGE_BINDING" {
                assert!(probe.reached_stage, "NAMED_GATE_UNREACHED: physical stage");
                assert_eq!(probe.stage_error, Some(expected));
            }
            println!(
                "FILE_AUTHORIZATION_BUDGET {}",
                object!({
                    "old_read":old_read,"allowance":allowance,"old_gate_cost":old_gate_cost,
                    "stage_reached":probe.reached_stage,"stage_error":probe.stage_error,
                    "stage_remaining":probe.stage_remaining,"outcome":expected,
                    "durable_state_unchanged":true,"no_python_spawn":true,"no_gate_release":true
                })
            );
        }
        fs::rename(&hidden, &path).unwrap();
        store
            .task_execution_permit(&admitted)
            .unwrap()
            .authorize(&binding, &process)
            .unwrap();
        assert_eq!(logical(&store.connection), before);
        assert_eq!(store.connection.total_changes(), writes);
    });
    PathBuf::from(std::env::var("AUTHORITY_BOUNDS_FIXTURES").unwrap()).join(label)
}

#[test]
#[ignore = "owned AUTHORITY_BOUNDS_FIXTURES; read-only pinned SQLite program envelope over its own completed file-launch budget workspace"]
fn gen2_file_launch_borrow_has_bounded_origin_sql() {
    let path = file_launch_budget("file-launch-sql");
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/prepared-python-linux-dx008.json"),
        true,
    )
    .unwrap();
    let snapshot = Snapshot::open(&path, &p).unwrap();
    let c = &snapshot.connection;
    let writes = c.total_changes();
    let mut programs = Vec::new();
    let mut vm_upper = 0;
    for sql in [
        "PRAGMA data_version",
        "SELECT last_sequence FROM workspace_header WHERE singleton=1 AND status='ACTIVE'",
    ] {
        let rows: Vec<(String, i64)> = c
            .prepare(&format!("EXPLAIN {sql}"))
            .unwrap()
            .query_map([], |row| Ok((row.get(1)?, row.get(3)?)))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        // These singleton programs visit each instruction at most once before
        // returning their first row: Init enters setup, its sole Goto enters
        // the main body, and row/status refusals only jump forward to Halt.
        assert_eq!(rows.iter().filter(|(op, _)| op == "Goto").count(), 1);
        for (address, (op, target)) in rows.iter().enumerate() {
            assert!(matches!(
                op.as_str(),
                "Init"
                    | "Transaction"
                    | "Goto"
                    | "Integer"
                    | "OpenRead"
                    | "SeekRowid"
                    | "Column"
                    | "ResultRow"
                    | "Halt"
                    | "ReadCookie"
                    | "Noop"
                    | "Explain"
                    | "Ne"
                    | "String8"
            ));
            if op == "Goto" {
                assert_eq!(*target, 1);
            }
            if op == "SeekRowid" || op == "Ne" {
                assert!(*target > address as i64);
            }
        }
        vm_upper += rows.len();
        programs.push(object!({"sql":sql,"instructions":rows.len(),"ops":rows.iter().map(|(op,_)| op).collect::<Vec<_>>()}));
    }
    assert!(vm_upper <= 20);
    assert_eq!(id("command", 1).len(), 45);
    assert_eq!(c.total_changes(), writes);
    println!(
        "FILE_LAUNCH_SQL_ENVELOPE {}",
        object!({
            "programs":programs,"vm_work_upper":vm_upper,"profile_check_work":1,
            "launch_id_work":45,"borrow_work_upper":vm_upper+46,
            "scope":"pinned singleton SQL programs and native operation-owned profile; not arbitrary profiles, connections or future SQLite/schema plans"
        })
    );
}

#[test]
#[ignore = "owned AUTHORITY_BOUNDS_FIXTURES"]
fn mapped_permission_native_positive() {
    permission_case("positive", None, false);
}
#[test]
#[ignore = "owned AUTHORITY_BOUNDS_FIXTURES"]
fn mapped_zero_work_rolls_back_all_tables() {
    permission_case("zero", Some(Fault::Work), false);
}
#[test]
#[ignore = "owned AUTHORITY_BOUNDS_FIXTURES; injected ARTIFACT_DEADLINE not real expiry"]
fn mapped_deadline_rolls_back_all_tables() {
    permission_case("deadline", Some(Fault::Deadline), false);
}
#[test]
#[ignore = "owned AUTHORITY_BOUNDS_FIXTURES; SQL negative late-write injection"]
fn mapped_late_permission_write_rolls_back_all_tables() {
    permission_case("late", None, true);
}

#[test]
#[ignore = "owned AUTHORITY_BOUNDS_FIXTURES"]
fn cumulative_cohort_bytes_refuse_without_publication() {
    fixture("cumulative", |store, f| {
        let bytes = format!(
            "{{\"key\":\"a\",\"inputs\":{{\"label\":{{\"tag\":\"text\",\"value\":\"{}\"}}}}}}\n",
            "x".repeat(550)
        );
        complete(
            store,
            f,
            &task_command(store, f, 10, "rows"),
            10,
            Some(bytes.as_bytes()),
        );
        let first = store
            .prepare_keyed_discovery(&id("command", 10), "result", &["label".to_owned()])
            .unwrap();
        let first_bytes = first.canonical_row_bytes();
        assert_eq!(first.summary().rows, 1);
        assert!(first_bytes <= 1024);
        drop(first);
        let work = seal_allocate(store, f, "work", 50);
        complete(store, f, &work, 50, None);
        store
            .finish_workflow_expansion_family(&store.stamp(), &f.workflow, "work")
            .unwrap();
        complete(
            store,
            f,
            &task_command(store, f, 30, "bridge"),
            30,
            Some(bytes.as_bytes()),
        );
        let discovery = store
            .prepare_keyed_discovery(&id("command", 30), "result", &["label".to_owned()])
            .unwrap();
        assert_eq!(discovery.summary().rows, 1);
        println!(
            "CURRENT_C_NATIVE_PARSED rows={} canonical_bytes={} raw_bytes={}",
            discovery.summary().rows,
            discovery.canonical_row_bytes(),
            bytes.len()
        );
        assert!(discovery.canonical_row_bytes() <= 1024);
        assert!(discovery.canonical_row_bytes() > 512);
        let current_bytes = discovery.canonical_row_bytes();
        drop(discovery);
        let earlier = logical(&store.connection);
        save_tables("cumulative", "before-C-activation", &earlier);
        INVENTORY_REFUSAL.with(|x| *x.borrow_mut() = None);
        let result = store.activate_declared_keyed_expansions(&f.workflow);
        assert_eq!(result.err().unwrap().0, "RESOURCE_LIMIT");
        let witness = INVENTORY_REFUSAL
            .with(|x| x.borrow_mut().take())
            .expect("NAMED_GATE_UNREACHED: cumulative inventory bytes");
        assert_eq!(witness.0, 2);
        assert!(witness.1 > 1024);
        assert_eq!(witness.1, (first_bytes + current_bytes) as u64);
        assert!(witness.1 < store.profile.limit("staging_bytes").unwrap() as u64);
        // Discovery publication is separate and may survive refusal. Prior
        // facts/Results remain byte-exact; no C execution/publication survives.
        let after = logical(&store.connection);
        save_tables("cumulative", "after-C-bounds-refusal", &after);
        for (name, rows) in &earlier {
            let actual = &after.iter().find(|(n, _)| n == name).unwrap().1;
            if matches!(name.as_str(), "facts" | "records" | "intents") {
                assert!(actual.starts_with(rows));
            } else if !matches!(
                name.as_str(),
                "workspace_header" | "read_projection_versions"
            ) {
                assert_eq!(actual, rows, "{name}");
            }
        }
        // No second-cold-attempt qualification: the retained earlier variant
        // missed this branch on that extra attempt. This control observes the
        // single genuine native extension's requested cumulative refusal only.
        let cohorts: i64 = store
            .connection
            .query_row(
                "SELECT count(*) FROM facts WHERE kind='WORKFLOW_EXPANSION_COHORT_BOUND'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(cohorts, 1, "C must have no cohort binding");
        let allocations: i64 = store
            .connection
            .query_row(
                "SELECT count(*) FROM facts WHERE kind='WORKFLOW_EXPANSION_CHILD_ALLOCATED'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(allocations, 1, "only A was allocated");
        println!(
            "CUMULATIVE_NAMED_GATE candidate_count={} canonical_row_bytes={}",
            witness.0, witness.1
        );
    });
}

#[test]
#[ignore = "owned AUTHORITY_BOUNDS_FIXTURES; trusted native testimony, not Python execution"]
fn gen2_standalone_family_has_cold_current_and_historical_workspace_views() {
    fixture("family-projection", |store, f| {
        complete(
            store,
            f,
            &task_command(store, f, 10, "rows"),
            10,
            Some(b"{\"key\":\"a\",\"inputs\":{\"label\":{\"tag\":\"text\",\"value\":\"one\"}}}\n"),
        );
        let command = seal_allocate(store, f, "work", 50);
        complete(store, f, &command, 50, None);
        let database = store.root.sqlite_path().unwrap();
        let path = database.parent().unwrap();
        let historical = Snapshot::open(path, store.profile).unwrap();
        let earlier = historical.summary().unwrap();
        let family = store
            .finish_workflow_expansion_family(&store.stamp(), &f.workflow, "work")
            .unwrap();
        let before = logical(&store.connection);
        save_tables("family-projection", "published", &before);
        let current = Snapshot::open(path, store.profile).unwrap();
        let summary = current.summary().unwrap();
        let actual = state(&store.connection).unwrap();
        assert_eq!(summary["read_cut"], family["committed_sequence"]);
        assert_eq!(summary["generation"], family["owner_generation"]);
        for (key, value) in actual.as_object().unwrap() {
            assert_eq!(&summary[key], value);
        }
        let (bytes, digest): (Vec<u8>, String) = store.connection.query_row(
            "SELECT body,body_digest FROM read_projection_versions WHERE projection_name='metadata' AND entity_key='workspace' AND valid_to IS NULL", [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        ).unwrap();
        assert_eq!(canonical(&actual, store.profile).unwrap(), bytes);
        assert_eq!(digest, identity::blob_digest(&bytes));
        assert_eq!(historical.summary().unwrap(), earlier);
        let mut reopened = Snapshot::open(path, store.profile).unwrap();
        reopened.cut = historical.cut;
        assert_eq!(reopened.summary().unwrap(), earlier);
        assert_eq!(current.connection.total_changes(), 0);
        assert_eq!(logical(&store.connection), before);
        println!(
            "GEN2_FAMILY_CURRENT cut={} historical={} generation={} head={} digest={digest}",
            current.cut, historical.cut, summary["generation"], summary["head_acceptance"]
        );
        drop(current);
        drop(historical);
        drop(reopened);
        // SQL is a negative only: a mismatched current projection must still
        // be rejected by the unchanged cold reader, without write-on-read.
        store.connection.execute("UPDATE read_projection_versions SET body_digest=?1 WHERE projection_name='metadata' AND entity_key='workspace' AND valid_to IS NULL", [identity::blob_digest(b"wrong body")]).unwrap();
        let corrupt = logical(&store.connection);
        let cold = Snapshot::open(path, store.profile).unwrap();
        assert_eq!(cold.summary(), Err(Error("CORRUPT_STORE")));
        assert_eq!(cold.connection.total_changes(), 0);
        assert_eq!(logical(&store.connection), corrupt);
        save_tables("family-projection", "negative-reader-unchanged", &corrupt);
    });
}

#[test]
#[ignore = "owned AUTHORITY_BOUNDS_FIXTURES; trusted native testimony, not Python execution"]
fn gen2_committed_discovery_history_and_current_seal_allocation_are_truthful() {
    fixture("committed-cuts", |store, f| {
        let path = store
            .root
            .sqlite_path()
            .unwrap()
            .parent()
            .unwrap()
            .to_path_buf();
        let check = |store: &Store<'_>, historical: &Snapshot<'_>, earlier: &Value, stage: &str| {
            let before = logical(&store.connection);
            let current = Snapshot::open(&path, store.profile).unwrap();
            let summary = current.summary().unwrap();
            let actual = state(&store.connection).unwrap();
            for (key, value) in actual.as_object().unwrap() {
                assert_eq!(&summary[key], value, "{stage}: {key}");
            }
            let (from, bytes, digest): (i64, Vec<u8>, String) = store.connection.query_row(
                "SELECT valid_from,body,body_digest FROM read_projection_versions WHERE projection_name='metadata' AND entity_key='workspace' AND valid_to IS NULL", [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            ).unwrap();
            assert_eq!(from, current.cut);
            assert_eq!(summary["read_cut"], from.to_string());
            assert_eq!(bytes, canonical(&actual, store.profile).unwrap());
            assert_eq!(digest, identity::blob_digest(&bytes));
            assert_eq!(historical.summary().unwrap(), *earlier);
            let mut reopened = Snapshot::open(&path, store.profile).unwrap();
            reopened.cut = historical.cut;
            assert_eq!(reopened.summary().unwrap(), *earlier);
            for reader in [&current, historical, &reopened] {
                assert_eq!(reader.connection.total_changes(), 0);
            }
            assert_eq!(logical(&store.connection), before);
            println!(
                "GEN2_COMMITTED_CUT stage={stage} current={} historical={} digest={digest}",
                current.cut, historical.cut
            );
        };
        for (template, producer, producer_n, child_n) in
            [("work", "rows", 10, 50), ("next", "bridge", 30, 70)]
        {
            complete(store, f, &task_command(store, f, producer_n, producer), producer_n,
                Some(b"{\"key\":\"a\",\"inputs\":{\"label\":{\"tag\":\"text\",\"value\":\"one\"}}}\n"));
            let initial = workflows::initial(&store.connection, store.profile, &f.workflow)
                .unwrap()
                .unwrap();
            let roles = &initial["declared_expansions"];
            let role = &roles["templates"][template];
            let discovery = role["discovery_intent"].as_str().unwrap().to_owned();
            let seal = roles["cohorts"][if template == "work" { 0 } else { 1 }]["seal_intent"]
                .as_str()
                .unwrap()
                .to_owned();
            drop(initial);
            let historical = Snapshot::open(&path, store.profile).unwrap();
            let earlier = historical.summary().unwrap();
            // Use the supported native composition. Separate cold discovery ->
            // seal attempts are retained resource NONPASS, not a quota waiver.
            store
                .activate_declared_keyed_expansions(&f.workflow)
                .unwrap();
            check(store, &historical, &earlier, "cohort-seal");
            let sequence: i64 = store
                .connection
                .query_row(
                    "SELECT committed_sequence FROM intents WHERE intent_id=?1",
                    [&discovery],
                    |r| r.get(0),
                )
                .unwrap();
            let (bytes, digest): (Vec<u8>, String) = store.connection.query_row(
                "SELECT body,body_digest FROM read_projection_versions WHERE projection_name='metadata' AND entity_key='workspace' AND valid_from=?1", [sequence],
                |r| Ok((r.get(0)?, r.get(1)?)),
            ).unwrap();
            let body: Value = serde_json::from_slice(&bytes).unwrap();
            let before = logical(&store.connection);
            let mut discovery_reader = Snapshot::open(&path, store.profile).unwrap();
            discovery_reader.cut = sequence;
            let summary = discovery_reader.summary().unwrap();
            for (key, value) in body.as_object().unwrap() {
                assert_eq!(&summary[key], value);
            }
            assert_eq!(body["last_sequence"], sequence.to_string());
            assert_eq!(canonical(&body, store.profile).unwrap(), bytes);
            assert_eq!(identity::blob_digest(&bytes), digest);
            assert_eq!(discovery_reader.connection.total_changes(), 0);
            assert_eq!(logical(&store.connection), before);
            println!("GEN2_DISCOVERY_ACTUAL_HISTORICAL_CUT {sequence} digest={digest}");
            drop(discovery_reader);
            drop(historical);
            let historical = Snapshot::open(&path, store.profile).unwrap();
            let earlier = historical.summary().unwrap();
            let allocated = store
                .allocate_workflow_expansion_child(
                    &store.stamp(),
                    ExpansionChildRequest {
                        workflow_id: &f.workflow,
                        seal_intent: &seal,
                        template_path: template,
                        ordinal: 0,
                        command_id: &id("command", child_n),
                    },
                )
                .unwrap();
            check(store, &historical, &earlier, "allocation-slot");
            drop(historical);
            if template == "work" {
                // Only A must finish to make the second producer eligible.
                // This control ends at C allocation, not workflow execution.
                let mut command = task_command(store, f, child_n, template);
                command["arguments"]["task_path"] = allocated["child"]["task"]["path"].clone();
                complete(store, f, &command, child_n, None);
                store
                    .finish_workflow_expansion_family(&store.stamp(), &f.workflow, template)
                    .unwrap();
            }
        }
    });
}

thread_local! { static INVENTORY_REFUSAL: RefCell<Option<(u64,u64)>> = const { RefCell::new(None) }; }
// Read-only observer at the actual existing error branch, never quota/authority.
pub(in crate::workspace) fn inventory_refusal(count: u64, bytes: u64) {
    INVENTORY_REFUSAL.with(|x| *x.borrow_mut() = Some((count, bytes)));
}

thread_local! { static MAPPED_AT_TRANSITION: RefCell<Option<(Value,Vec<u8>)>> = const { RefCell::new(None) }; }

// Called by the existing neutral Root-entry observer, before fault latching.
// Direct SQL is read-only testimony, never a replacement admission/context proof.
pub(super) fn mapped_transition(c: &Connection, launch: &str, cut: i64) {
    let Some((admission, expected_bytes)) = MAPPED_AT_TRANSITION.with(|x| x.borrow_mut().take())
    else {
        return;
    };
    assert_eq!(admission["launch_intent_id"], launch);
    let read = |sql: &str, id: &str| -> Value {
        let bytes: Vec<u8> = c.query_row(sql, [id], |r| r.get(0)).unwrap();
        serde_json::from_slice(&bytes).unwrap()
    };
    let current: Vec<u8> = c
        .query_row(
            "SELECT body FROM runtime_admissions WHERE command_id=?1",
            [admission["command_id"].as_str().unwrap()],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        current, expected_bytes,
        "mapped stored admission/context unchanged at provisional cut"
    );
    let worker = read(
        "SELECT body FROM runtime_workers WHERE launch_id=?1",
        launch,
    );
    assert_eq!(worker["state"], "REGISTERED");
    assert_eq!(worker["binding"], admission["binding"]);
    let launch_body = read(
        "SELECT canonical_body FROM facts WHERE sequence=?1",
        &cut.to_string(),
    );
    assert_eq!(launch_body["state"], "PERMITTED");
    assert_eq!(launch_body["admission_command_id"], admission["command_id"]);
    assert_eq!(launch_body["process"], worker["process"]);
    println!(
        "MAP_WORK_GATE_REACHED cut={cut} command={} binding={} worker_registered=true admission_context_exact=true",
        admission["command_id"], worker["binding"]
    );
}
