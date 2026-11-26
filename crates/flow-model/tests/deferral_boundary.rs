//! Until task continuation has a native lifecycle, a declaration is not executable.
use flow_model::{Error, identity, profile, workflow};
use serde_json::{Value, json};

fn id(domain: &str) -> String {
    format!("{domain}:sha256:{}", "1".repeat(64))
}

#[test]
fn continuation_declaration_does_not_enable_workflow_execution() {
    let p = profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let task = json!({"path":"work","implementation":{"kind":"python","module":"tasks","qualname":"work.__wrapped__","source_identity":id("fingerprint"),"environment_id":id("environment")},
        "bindings":{},"outputs":[{"name":"result","optional":false,"codec":"json","codec_version":"1","schema_id":null,"managed":true}],
        "control_rule":"all_success","effect_contract":{"kind":"OPAQUE","adapter_id":null,"scope_id":null,"dedup_contract_id":null},
        "dependency_contract":{"mode":"OPAQUE_NONCACHEABLE","code_ids":[id("fingerprint")],"environment_id":id("environment"),"context_fields":[],"scope_observation_ids":[]},
        "configuration":{"tag":"map","entries":{}},"execution_policy_id":id("policy"),
        "resources":{"workers":"1","cpu_units":"1","memory_bytes":"1024","staging_bytes":"0","log_bytes":"0","external":{}},
        "mapping_id":null,"partition_policy_id":null,"branch_contract_id":null,"continuation_contract_id":null,"required_validator_ids":[]});
    let payload = json!({"dag_id":"deferral_boundary","tasks":[task],"edges":[],"component_lock_ids":[],"construction_observation_ids":[],
        "parameters":{"tag":"map","entries":{}},"schedule_id":null,"partition_policy_ids":[],"required_outputs":[],"operational_policy_id":id("policy")});
    let mut record: Value = json!({"schema_version":1,"record_type":"definition","record_id":id("definition"),"payload":payload});
    let seal = |record: &mut Value| {
        record["record_id"] = identity::content_id("definition", &record["payload"], p.limits)
            .unwrap()
            .into();
    };
    seal(&mut record);
    workflow::validate_definition(&record, &p).unwrap();
    record["payload"]["tasks"][0]["continuation_contract_id"] = id("policy").into();
    seal(&mut record);
    let before = record.clone();
    assert_eq!(
        workflow::validate_definition(&record, &p),
        Err(Error("UNSUPPORTED_WORKFLOW_CONTRACT"))
    );
    assert_eq!(record, before);
}
