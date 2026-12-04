//! Passive YAML adapter for the same bounded Definition shape as the SDK.
use crate::{normalize, ordinary_named::lower_definition};
use flow_frontends::{Failure, validate_named_yaml};
use flow_model::{
    Error, identity,
    profile::OperationalProfile,
    workflow::partitions::ports::{TaskOwner, TaskPort},
};
use serde_json::{Value, json};

fn failure(code: &'static str) -> Failure {
    Failure {
        code,
        diagnostic: None,
    }
}

/// Lower the named YAML form against independently reviewed Definition ports.
/// The reviewed pair includes its Definition ID; a different slot is different
/// authoring, even when it uses the same task and codec. The caller supplies the
/// reviewed Python implementation identity (not the YAML text's hash) and
/// environment. This API does not import or authenticate code, or grant launch
/// authority.
pub fn lower_reviewed_definition(
    source: &str,
    source_id: &Value,
    environment_id: &Value,
    policy_id: &str,
    resources: &Value,
    reviewed: (&TaskPort, &TaskPort),
    profile: &OperationalProfile,
) -> Result<Value, Failure> {
    let to_failure = |error: Error| failure(error.0);
    let invalid = || failure("INVALID_FRONTEND_REPORT");
    // Only use the manifest produced by the bounded parser from these bytes.
    // A caller-supplied report must never bypass the YAML allowlists.
    let report: Value =
        serde_json::from_str(&validate_named_yaml(source)?).map_err(|_| invalid())?;
    let manifest = &report["manifest"];
    let empty_map = json!({"tag":"map","entries":{}});
    let mut tasks = Vec::new();
    let mut edges = Vec::new();
    for producer in manifest["producers"].as_array().ok_or_else(invalid)? {
        for (parameter, binding) in producer["bindings"].as_object().ok_or_else(invalid)? {
            edges.push(json!({
                "kind":"DATA","from_task":binding["task_path"],"output_name":binding["output_name"],
                "to_task":producer["path"],"input_name":parameter,
            }));
        }
        let callable = producer["callable"].as_str().ok_or_else(invalid)?;
        tasks.push(json!({
            "path":producer["path"],
            "implementation":{
                "kind":"python","module":producer["module"],"qualname":format!("{callable}.__wrapped__"),
                "source_identity":source_id,"environment_id":environment_id,
            },
            "bindings":producer["bindings"],"outputs":producer["outputs"],
            "control_rule":"all_success",
            "effect_contract":{"kind":"OPAQUE","adapter_id":null,"scope_id":null,"dedup_contract_id":null},
            "dependency_contract":{
                "mode":"OPAQUE_NONCACHEABLE","code_ids":[source_id],
                "environment_id":environment_id,"context_fields":[],"scope_observation_ids":[],
            },
            "configuration":empty_map,"execution_policy_id":policy_id,"resources":resources,
            "mapping_id":null,"partition_policy_id":null,"branch_contract_id":null,
            "continuation_contract_id":null,"required_validator_ids":[],
        }));
    }
    let payload = normalize::definition(
        json!({
            "dag_id":manifest["dag_id"],"tasks":tasks,"edges":edges,"parameters":empty_map,
            "component_lock_ids":[],"construction_observation_ids":[],"schedule_id":null,
            "partition_policy_ids":[],"required_outputs":[],"operational_policy_id":policy_id,
        }),
        source_id,
        environment_id,
        policy_id,
        resources,
        profile,
    )
    .map_err(|rejection| to_failure(rejection.error))?;
    let id = identity::content_id("definition", &payload, profile.limits).map_err(to_failure)?;
    let record =
        json!({"schema_version":1,"record_type":"definition","record_id":id,"payload":payload});
    let plan = lower_definition(&record, profile).map_err(to_failure)?;
    let limits = profile.limits;
    let producer =
        TaskOwner::new(plan.definition_id, plan.producer.path, limits).map_err(to_failure)?;
    let consumer =
        TaskOwner::new(plan.definition_id, plan.consumer.path, limits).map_err(to_failure)?;
    let selected =
        TaskPort::named_output(&producer, plan.selected_slot, limits).map_err(to_failure)?;
    let input = TaskPort::input(&consumer, plan.parameter, limits).map_err(to_failure)?;
    if reviewed != (&selected, &input) {
        return Err(failure("NAMED_YAML_REVIEW_MISMATCH"));
    }
    Ok(record)
}
