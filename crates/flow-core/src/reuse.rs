//! Explicit trusted whole-selected-group reuse. Eligibility and exact binding,
//! not proof of arbitrary Python purity or of current output availability.
use flow_model::{Error, identity, profile::OperationalProfile, workflow};
use serde_json::{Value, json};

pub const POLICY: &str = "PURE_JSON_GROUP_REUSE_V1";

/// Resolve an admitted planned unit using the store's already verified origin.
/// Syntax admission is not a producer proof; the store owns the latter.
pub fn resolve_planned_unit<'a>(
    unit: &workflow::PlanUnit<'_>,
    origin_id: &'a str,
    origin: &'a Value,
    charge: &mut dyn FnMut(usize) -> Result<(), Error>,
) -> Result<workflow::UnitResolution<'a>, Error> {
    let path = unit.task_path();
    let port = unit
        .output_name()
        .ok_or(Error("INVALID_TASK_ONLY_PLAN_UNIT"))?;
    let task = &origin["tasks"][path];
    let result = task["outputs"][port]["result"]["record_id"]
        .as_str()
        .ok_or(Error("REUSE_OUTPUT_UNAVAILABLE"))?;
    charge(
        (origin_id.len() + result.len() + path.len() + port.len() + 512)
            .checked_mul(4)
            .ok_or(Error("RESOURCE_LIMIT"))?,
    )?;
    workflow::UnitResolution::reuse(
        origin_id,
        task["command_id"]
            .as_str()
            .ok_or(Error("INVALID_PLAN_REFERENCE"))?,
        result,
    )
}

/// Resolve one freshly constructed native unit before the common model builder
/// seals/validates its final Plan. No redundant intermediate Plan is rebuilt.
/// Passive legacy emission adapter; authoritative native planning uses
/// resolve_planned_unit and retains store-owned origin verification.
pub fn resolve_unit(
    unit: &mut Value,
    origin_id: &str,
    origin: &Value,
    charge: &mut dyn FnMut(usize) -> Result<(), Error>,
) -> Result<(), Error> {
    let path = unit["unit"]["task_path"]
        .as_str()
        .ok_or(Error("INVALID_RECORD"))?;
    let port = unit["unit"]["output_name"]
        .as_str()
        .ok_or(Error("INVALID_RECORD"))?;
    let task = &origin["tasks"][path];
    let result = task["outputs"][port]["result"]["record_id"]
        .as_str()
        .ok_or(Error("REUSE_OUTPUT_UNAVAILABLE"))?;
    // Only the added origin/reason/result data is copied here. Dependency
    // construction and the single final Plan validation remain in the
    // common builder's operation meter, rather than a second traversal.
    charge(
        (origin_id.len() + result.len() + path.len() + port.len() + 512)
            .checked_mul(4)
            .ok_or(Error("RESOURCE_LIMIT"))?,
    )?;
    let previous = unit["reason_code"].take();
    unit["reason_arguments"]["entries"]["selection_reason"] =
        json!({"tag":"text","value":previous});
    unit["reason_arguments"]["entries"]["origin_workflow_id"] =
        json!({"tag":"text","value":origin_id});
    unit["reason_arguments"]["entries"]["origin_command_id"] =
        json!({"tag":"text","value":task["command_id"]});
    unit["action"] = "REUSE".into();
    unit["reason_code"] = "EXACT_PURE_JSON_GROUP_REUSE".into();
    unit["expected_result_id"] = result.into();
    Ok(())
}

fn text_work(text: &str, charge: &mut impl FnMut(usize) -> Result<(), Error>) -> Result<(), Error> {
    charge(text.len())?;
    let encoded = text.bytes().try_fold(2usize, |sum, byte| {
        sum.checked_add(match byte {
            b'"' | b'\\' | b'\n' | b'\r' | b'\t' | 8 | 12 => 2,
            0..=31 => 6,
            _ => 1,
        })
        .ok_or(Error("RESOURCE_LIMIT"))
    })?;
    charge(encoded.checked_mul(4).ok_or(Error("RESOURCE_LIMIT"))?)
}

fn dynamic_work(
    value: &Value,
    depth: usize,
    nodes: &mut usize,
    profile: &OperationalProfile,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<(), Error> {
    if depth > profile.limits.depth || *nodes == 0 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    *nodes -= 1;
    charge(16)?;
    match value {
        Value::String(text) => text_work(text, charge)?,
        Value::Array(items) => {
            for item in items {
                dynamic_work(item, depth + 1, nodes, profile, charge)?;
            }
        }
        Value::Object(fields) => {
            for (key, item) in fields {
                text_work(key, charge)?;
                dynamic_work(item, depth + 1, nodes, profile, charge)?;
            }
        }
        _ => charge(32)?,
    }
    Ok(())
}

pub fn key(
    command: &Value,
    construction: &Value,
    profile: &OperationalProfile,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<Option<Value>, Error> {
    // Explicit TIME pins are consequential semantics. Their eligibility is not
    // established by coordinate equality or the legacy pure-group policy.
    if command["arguments"]["partition"]
        .get("time_axis_binding_id")
        .is_some()
        || command["arguments"].get("task_partitions").is_some()
    {
        return Ok(None);
    }
    let definition = &construction["definition"];
    // The legacy pure-group policy has not qualified predecessor/seed reuse.
    // A root group is consequential even when its states are unselected or the
    // finite range contains only seeds and no mapped predecessor inputs.
    if definition["payload"]
        .get("partition_predecessors")
        .is_some()
    {
        return Ok(None);
    }
    // The legacy key omits per-input mapping authorization. Keep the entire
    // mapped invocation nonreusable, even when the declaration is unselected or
    // both endpoints happen to have equal coordinates.
    for task in definition["payload"]["tasks"]
        .as_array()
        .ok_or(Error("INVALID_RECORD"))?
    {
        charge(1)?;
        if task.get("input_windows").is_some() {
            return Ok(None);
        }
        for binding in task["bindings"]
            .as_object()
            .ok_or(Error("INVALID_RECORD"))?
            .values()
        {
            charge(1)?;
            if binding.get("mapping_relation_id").is_some() {
                return Ok(None);
            }
        }
    }
    let selected = workflow::selected_paths_with_meter(command, definition, profile, charge)?;
    let args = &construction["command"]["arguments"];
    if args.get("secret_grants").is_some()
        || args.get("driver_resources").is_some()
        || definition["payload"]["parameters"] != json!({"tag":"map","entries":{}})
    {
        return Ok(None);
    }
    for task in definition["payload"]["tasks"]
        .as_array()
        .ok_or(Error("INVALID_RECORD"))?
    {
        let path = task["path"].as_str().ok_or(Error("INVALID_RECORD"))?;
        if !selected.contains(path) {
            continue;
        }
        charge(path.len() + 64)?;
        if task["dependency_contract"]["mode"] != "DECLARED_TRUSTED"
            || task["effect_contract"]
                != json!({"kind":"PURE","adapter_id":null,"scope_id":null,"dedup_contract_id":null})
            || task["implementation"]["kind"] != "python"
            || task["dependency_contract"]["context_fields"] != json!([])
            || task["dependency_contract"]["scope_observation_ids"] != json!([])
            || task["dependency_contract"]["code_ids"]
                != json!([task["implementation"]["source_identity"]])
            || task["dependency_contract"]["environment_id"]
                != task["implementation"]["environment_id"]
            || task["implementation"]["environment_id"]
                != construction["bindings"]["environment_id"]
            || task["configuration"] != json!({"tag":"map","entries":{}})
        {
            return Ok(None);
        }
        for binding in task["bindings"]
            .as_object()
            .ok_or(Error("INVALID_RECORD"))?
            .values()
        {
            charge(16)?;
            if !matches!(binding["kind"].as_str(), Some("literal" | "output")) {
                return Ok(None);
            }
        }
        let outputs = task["outputs"].as_array().ok_or(Error("INVALID_RECORD"))?;
        if outputs.is_empty() {
            return Ok(None);
        }
        for output in outputs {
            charge(32)?;
            if output["codec"] != "json"
                || output["codec_version"] != "1"
                || !output["schema_id"].is_null()
                || output["managed"] != true
            {
                return Ok(None);
            }
        }
    }
    charge(2048)?;
    let mut nodes = profile.limits.nodes;
    for field in [
        Some(&args["cwd"]),
        command["arguments"].get("targets"),
        command["arguments"].get("partition"),
        args.get("result_reporting"),
    ]
    .into_iter()
    .flatten()
    {
        dynamic_work(field, 0, &mut nodes, profile, charge)?;
    }
    let payload = json!({"kind":POLICY,"workspace_id":command["workspace"],"incarnation":command["expected_incarnation"],
        "definition_id":definition["record_id"],"environment_id":construction["bindings"]["environment_id"],"source_id":construction["bindings"]["source_id"],
        "execution_policy_id":definition["payload"]["operational_policy_id"],"profile_id":profile.profile_id,
        "targets":command["arguments"].get("targets"),"partition":command["arguments"].get("partition"),"cwd":args["cwd"],"result_reporting":args.get("result_reporting")});
    let id = identity::content_id("fingerprint", &payload, profile.limits)?;
    Ok(Some(json!({"key_id":id,"binding":payload})))
}
