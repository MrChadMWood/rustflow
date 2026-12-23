//! Native store-boundary fixture, not evidence of actual worker execution.
//! Uses the same public construction/admission/permission methods as runtime.
use super::*;
use flow_model::{
    capture_policy, environment::Selection, execution_policy, source::CapturedSource,
    worker::Binding,
};
use std::time::Instant;

fn record(kind: &str, payload: Value, profile: &OperationalProfile) -> Value {
    object!({"schema_version":1,"record_type":kind,"record_id":identity::content_id(kind,&payload,profile.limits).unwrap(),"payload":payload})
}

fn event(kind: &str, index: usize) -> String {
    format!("{kind}:r128:{index:032x}")
}

#[test]
fn genuine_permit_preparation_inherits_the_existing_operation_budget() {
    permit_fixture(false);
}

#[test]
fn typed_time_permit_preserves_combined_authority_and_inherited_budget() {
    permit_fixture(true);
}

fn permit_fixture(typed_time: bool) {
    let profile = flow_model::profile::parse(
        if typed_time {
            include_bytes!("../../../profiles/candidates/prepared-python-linux.json").as_slice()
        } else {
            include_bytes!("../../../profiles/candidates/builder-linux.json").as_slice()
        },
        true,
    )
    .unwrap();
    // A private root: the package directory is shared source, read by other checks.
    let scratch = crate::test_scratch::Scratch::new("permit-budget-test");
    let path = scratch.path().join("workspace");
    initialize(&path, &event("command", 1), &profile).unwrap();
    {
        let mut store = Store::open(&path, &profile).unwrap();
        let owner = store.stamp();
        let capture_policy = capture_policy::record(&profile).unwrap();
        store
            .register_source_capture_policy(&owner, &event("command", 2), &capture_policy)
            .unwrap();
        let source = "def run(context):\r\n    return None  # e\u{301}\r\n";
        let captured = CapturedSource::capture(
            source.as_bytes(),
            "python",
            capture_policy["record_id"].as_str().unwrap(),
            profile.limits,
            source_capture_budget(&profile).unwrap(),
        )
        .unwrap();
        let source_record = captured.record().clone();
        let source_id = captured.record()["record_id"].clone();
        let mut capture = store
            .prepare_source_capture(&owner, &event("command", 3), captured)
            .unwrap();
        capture.install().unwrap();
        capture.commit().unwrap();
        let interpreter_identity = identity::content_id(
            "fingerprint",
            &object!({"fixture":"native interpreter observation"}),
            profile.limits,
        )
        .unwrap();
        let interpreter_digest = identity::blob_digest(b"native fixture interpreter");
        let bootstrap = include_bytes!("../../../python/rustflow_worker/bootstrap.py");
        let executor = [
            include_bytes!("../../../python/rustflow_worker/values.py").as_slice(),
            b"\n",
            include_bytes!("../../../python/rustflow_worker/task.py").as_slice(),
        ]
        .concat();
        let mut environment_payload = object!({"interpreter_identity":interpreter_identity,"interpreter_digest":interpreter_digest,
             "abi":"fixture-abi","platform_profile_id":profile.profile_id,"dependency_files":[
                 {"path":"builtin:rustflow_worker/bootstrap.py","digest":identity::blob_digest(bootstrap),"size_bytes":bootstrap.len().to_string(),"role":"TRUSTED_BOOTSTRAP"},
             {"path":"builtin:rustflow_worker/task.py","digest":identity::blob_digest(&executor),"size_bytes":executor.len().to_string(),"role":"TRUSTED_TASK_EXECUTOR"}],
             "editable_source_ids":[],"relevant_context_fields":[],"preparation":{"tag":"map","entries":{}},"closure_status":"OPAQUE_NONCACHEABLE"});
        if typed_time {
            // Native controller-attested store fixture, not physical SDK loading.
            let sdk = b"controlled SDK observation";
            environment_payload["dependency_files"].as_array_mut().unwrap().insert(0,
                object!({"path":"builtin:flow_sdk/bundle-v1","digest":identity::blob_digest(sdk),"size_bytes":sdk.len().to_string(),"role":"TRUSTED_BOOTSTRAP"}));
        }
        let environment = record("environment", environment_payload, &profile);
        store
            .register_environment(&owner, &event("command", 4), &environment)
            .unwrap();
        let policy = execution_policy::record(&profile).unwrap();
        store
            .register_task_execution_policy(&owner, &event("command", 5), &policy)
            .unwrap();
        let scope =
            object!({"source_snapshot_ids":[source_id],"environment_id":environment["record_id"]});
        let approval = store
            .approve_trusted_compile(&owner, &event("command", 6), &scope)
            .unwrap();
        let construction = event("command", 7);
        let builder_launch = event("command", 8);
        let request = object!({"argv":["/bin/true"]});
        let command = object!({"operation":"trusted_builder","arguments":{"cwd":path.to_str().unwrap()},"profile_id":profile.profile_id,"trust_project":true});
        store.begin_construction(&owner,&construction,&command,&object!({"source_id":source_id,"environment_id":environment["record_id"],
            "approval_id":approval["record"]["record_id"],"policy_id":policy["record_id"],"launch_id":builder_launch,
            "launch_request_digest":identity::blob_digest(&identity::canonical(&request,profile.limits).unwrap())})).unwrap();
        let launch = store.begin_launch(&builder_launch, &request).unwrap();
        let process = object!({"pid":"123","start_ticks":"456","boot_id":"fixture-boot","containment":"fixture-namespace","channel_id":"fixture-channel"});
        store.register_launch(&launch, &process).unwrap();
        drop(store.permit_launch(&launch).unwrap());
        let exit = store
            .record_launch_exit(&launch, &process, Some(0), None)
            .unwrap();
        let descriptor = object!({"kind":"PYTHON_AST_V1","interpreter_identity":interpreter_identity,"ast_digest":identity::blob_digest(b"fixture AST")});
        let implementation =
            identity::content_id("fingerprint", &descriptor, profile.limits).unwrap();
        let resources = object!({"workers":"1","cpu_units":"1","memory_bytes":profile.limit("memory_reservation_bytes").unwrap().to_string(),
            "staging_bytes":"0","log_bytes":profile.limit("log_memory_bytes").unwrap().to_string(),"external":{}});
        let definition = record(
            "definition",
            object!({"dag_id":"native-fixture","tasks":[{
            "path":"run","implementation":{"kind":"python","module":"rustflow_captured","qualname":if typed_time {"run.__wrapped__"} else {"run"},"source_identity":implementation,"environment_id":environment["record_id"]},
             "bindings":{},"outputs":[],"control_rule":"all_success","effect_contract":{"kind":"OPAQUE","adapter_id":null,"scope_id":null,"dedup_contract_id":null},
            "dependency_contract":{"mode":"OPAQUE_NONCACHEABLE","code_ids":[implementation],"environment_id":environment["record_id"],"context_fields":[],"scope_observation_ids":[]},
            "configuration":{"tag":"map","entries":{}},"execution_policy_id":policy["record_id"],"resources":resources,
            "mapping_id":null,"partition_policy_id":null,"branch_contract_id":null,"continuation_contract_id":null,"required_validator_ids":[]}],
            "edges":[],"component_lock_ids":[],"construction_observation_ids":[],"parameters":{"tag":"map","entries":{}},"schedule_id":null,"partition_policy_ids":[],"required_outputs":[],"operational_policy_id":policy["record_id"]}),
            &profile,
        );
        let mapping = record(
            "source_map",
            object!({"source_snapshot_ids":[source_id],"entries":[]}),
            &profile,
        );
        let constructed = store.commit_construction(&owner,&construction,&object!({"definition":definition,"source_map":mapping,
            "implementation_identity":implementation,"implementation_descriptor":descriptor,"process_receipt":exit})).unwrap();
        let header = state(&store.connection).unwrap();
        let mut run_command = object!({"schema_version":1,"command_id":event("command",9),"workspace":header["workspace_id"],"operation":"run",
            "arguments":{"construction_id":construction,"construction_request_digest":constructed["request_digest"],"task_path":"run"},
             "profile_id":profile.profile_id,"trust_grants":[],"expected_incarnation":owner.incarnation});
        if typed_time {
            let mut raw = Vec::new();
            for width in [4, 8] {
                raw.extend_from_slice(b"TZif2");
                raw.extend_from_slice(&[0; 15]);
                for n in [0u32, 0, 0, 200, 2, 8] {
                    raw.extend_from_slice(&n.to_be_bytes());
                }
                for i in 0..200i64 {
                    let at = i * 86400;
                    if width == 4 {
                        raw.extend_from_slice(&(at as i32).to_be_bytes());
                    } else {
                        raw.extend_from_slice(&at.to_be_bytes());
                    }
                }
                for i in 0..200 {
                    raw.push((i % 2) as u8);
                }
                for (offset, kind, index) in [(0i32, 0, 0), (3600, 1, 4)] {
                    raw.extend_from_slice(&offset.to_be_bytes());
                    raw.extend_from_slice(&[kind, index]);
                }
                raw.extend_from_slice(b"STD\0DST\0");
            }
            raw.extend_from_slice(b"\n\n");
            let space = flow_model::asset::AssetPayload::parse(
                "partition_space",
                &object!({"axes":["hour"],
                "members":[{"hour":{"tag":"int","decimal":"172400"}}]}),
                profile.limits,
            )
            .unwrap()
            .record(profile.limits)
            .unwrap();
            store
                .register_asset_record(&owner, &event("command", 20), &space)
                .unwrap();
            let time = flow_model::asset::AssetPayload::parse("partition_time_axis",&object!({"space_revision_id":space["record_id"],
                "axis":"hour","tzif_hex":raw.iter().map(|b|format!("{b:02x}")).collect::<String>(),"start_utc":"0","end_utc":"17193600"}),profile.limits).unwrap().record(profile.limits).unwrap();
            store
                .register_asset_record(&owner, &event("command", 21), &time)
                .unwrap();
            let partition = object!({"space_revision_id":space["record_id"],"member_index":0,"time_axis_binding_id":time["record_id"]});
            let workflow = event("command", 30);
            let workflow_command = object!({"schema_version":1,"command_id":workflow,"workspace":header["workspace_id"],"operation":"run_workflow",
                "arguments":{"construction_id":construction,"construction_request_digest":constructed["request_digest"],"partition":partition},
                "profile_id":profile.profile_id,"trust_grants":[],"expected_incarnation":owner.incarnation});
            store
                .begin_workflow(
                    &workflow_command,
                    &event("run", 1),
                    &object!({"run":event("command",9)}),
                )
                .unwrap();
            run_command["arguments"]["workflow_id"] = workflow.into();
            run_command["arguments"]["partition"] = partition;
        }
        let binding = Binding {
            channel_id: event("channel", 1),
            incarnation: owner.incarnation.clone(),
            owner_generation: owner.generation as u64,
            run_id: event("run", 1),
            attempt_id: event("attempt", 1),
            segment_id: event("segment", 1),
            task_path: "run".into(),
        };
        let spawn = object!({"argv":["/fixture/python","-I","-S","-c","@rustflow:python-worker/1"],"cwd":path.to_str().unwrap(),"environment":{},
            "bootstrap":{"interpreter_digest":interpreter_digest,"source_digest":identity::blob_digest(bootstrap),
                "binding":{"channel_id":binding.channel_id,"incarnation":binding.incarnation,"owner_generation":binding.owner_generation.to_string(),"run_id":binding.run_id,"attempt_id":binding.attempt_id,"segment_id":binding.segment_id,"task_path":binding.task_path},"profile_id":profile.profile_id}});
        let admitted = store
            .admit_construction_task(
                &owner,
                AdmissionSpec {
                    command: &run_command,
                    selection: Selection {
                        interpreter_identity: &interpreter_identity,
                        interpreter_digest: &interpreter_digest,
                        abi: "fixture-abi",
                        profile_id: &profile.profile_id,
                    },
                    binding: &binding,
                    launch_intent_id: &event("command", 10),
                    spawn_request: &spawn,
                },
            )
            .unwrap();
        let launch = store.admitted_task_launch(&admitted, &spawn).unwrap();
        let process = object!({"pid":"234","start_ticks":"567","boot_id":"fixture-boot","containment":"fixture-namespace","channel_id":binding.channel_id});
        store
            .register_admitted_process(&admitted, &launch, &process)
            .unwrap();
        drop(store.permit_launch(&launch).unwrap());
        let permit = store.task_execution_permit(&admitted).unwrap();
        let expected = permit.prepare_inputs().unwrap();
        assert_eq!(expected["source_record"], source_record);
        assert_eq!(expected["source_utf8"], source);
        let before = state(&store.connection).unwrap();
        let durable = || {
            ["runtime_admissions", "runtime_workers", "launches"]
                .into_iter()
                .map(|table| {
                    store
                        .connection
                        .prepare(&format!("SELECT body FROM {table} ORDER BY body"))
                        .unwrap()
                        .query_map([], |row| row.get::<_, Vec<u8>>(0))
                        .unwrap()
                        .collect::<Result<Vec<_>, _>>()
                        .unwrap()
                })
                .collect::<Vec<_>>()
        };
        let before_rows = durable();
        let operation =
            read_operation::Operation::begin(&store.connection, &profile, Instant::now()).unwrap();
        let initial_work = read_operation::remaining_work(&store.connection);
        assert_eq!(permit.prepare_inputs().unwrap(), expected);
        let cost = initial_work - read_operation::remaining_work(&store.connection);
        operation.finish(&store.connection, Ok(())).unwrap();
        assert!(cost > 1 && cost < initial_work);
        eprintln!(
            "permit_complete_work={cost} typed_time={typed_time} current_owner_cut_receipt_permission_checks=true"
        );
        let operation =
            read_operation::Operation::begin(&store.connection, &profile, Instant::now()).unwrap();
        read_operation::step(&store.connection, initial_work - cost).unwrap();
        assert_eq!(permit.prepare_inputs().unwrap(), expected);
        operation.finish(&store.connection, Ok(())).unwrap();
        let operation =
            read_operation::Operation::begin(&store.connection, &profile, Instant::now()).unwrap();
        // The complete preparation path is one work unit short of an
        // independently measured successful invocation in the same scope.
        read_operation::step(&store.connection, initial_work - (cost - 1)).unwrap();
        assert_eq!(permit.prepare_inputs(), Err(Error("RESOURCE_LIMIT")));
        assert_eq!(
            operation.finish(&store.connection, Ok(())),
            Err(Error("RESOURCE_LIMIT"))
        );
        assert_eq!(durable(), before_rows);
        let operation =
            read_operation::Operation::begin(&store.connection, &profile, Instant::now()).unwrap();
        read_operation::step(&store.connection, profile.limit("parser_work").unwrap()).unwrap();
        assert_eq!(permit.prepare_inputs(), Err(Error("RESOURCE_LIMIT")));
        assert_eq!(
            operation.finish(&store.connection, Ok(())),
            Err(Error("RESOURCE_LIMIT"))
        );
        assert_eq!(state(&store.connection).unwrap(), before);
        assert_eq!(durable(), before_rows);
        assert_eq!(permit.prepare_inputs().unwrap(), expected);
    }
}
