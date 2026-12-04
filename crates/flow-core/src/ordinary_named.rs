//! Checked declaration lowering for the finite ordinary named-output graph.

pub mod yaml;

use flow_model::{
    Error, identity,
    ordinary_object::{CodecId, DEFAULT_OBJECT_BYTES, ObjectCodec},
    prepared_project::python_module,
    profile::OperationalProfile,
    value, workflow,
    workflow::partitions::ports::RESULT_PORT,
};
use serde_json::{Value, json};
use std::collections::BTreeMap;

const UNSUPPORTED: Error = Error("UNSUPPORTED_NAMED_PLAN");

#[derive(Debug, PartialEq, Eq)]
pub struct NamedTask<'a> {
    pub path: &'a str,
    pub qualname: &'a str,
}

/// One producer, its complete required slot map and the consumer input. Both
/// tasks come from the same declared source and environment. This has no wire
/// encoding, native executable revision, submission or dispatch authority.
#[derive(Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct NamedPlan<'a> {
    pub definition_id: &'a str,
    pub source_identity: &'a str,
    pub environment_id: &'a str,
    pub module: &'a str,
    pub producer: NamedTask<'a>,
    pub slots: BTreeMap<&'a str, ObjectCodec>,
    pub consumer: NamedTask<'a>,
    pub parameter: &'a str,
    pub selected_slot: &'a str,
    /// The SDK declares a required managed JSON result. This is the ordinary
    /// codec selection for that result; the executable builder still needs a
    /// native completion contract that accepts it on the named-input route.
    pub consumer_result: ObjectCodec,
}

/// Lower a content-bound workspace Definition after SDK construction. The
/// caller still owns source, callable and environment authentication. The
/// consumer's SDK `result` declaration selects an ordinary codec, but this
/// projection does not assign a native output-contract digest.
pub fn lower_definition<'a>(
    record: &'a Value,
    profile: &OperationalProfile,
) -> Result<NamedPlan<'a>, Error> {
    lower(record, profile, None)
}

/// Private construction candidate: project one independently reviewed
/// Definition whose selected producer slot declares built-in pickle v1.
/// The ceilings are fixed for this candidate, not supplied by the caller:
/// JSON producer slot 8 bytes, pickle producer slot 32 bytes. Neither this
/// metadata nor a matching content ID authorizes loading an object.
pub fn lower_reviewed_mixed_definition<'a>(
    record: &'a Value,
    reviewed_id: &str,
    profile: &OperationalProfile,
) -> Result<NamedPlan<'a>, Error> {
    lower(record, profile, Some(reviewed_id))
}

fn lower<'a>(
    record: &'a Value,
    profile: &OperationalProfile,
    reviewed_id: Option<&str>,
) -> Result<NamedPlan<'a>, Error> {
    let payload = &record["payload"];
    value::exact_fields(
        payload.as_object().ok_or(UNSUPPORTED)?,
        &[
            "dag_id",
            "tasks",
            "edges",
            "component_lock_ids",
            "construction_observation_ids",
            "parameters",
            "schedule_id",
            "partition_policy_ids",
            "required_outputs",
            "operational_policy_id",
        ],
    )
    .map_err(|_| UNSUPPORTED)?;
    let [first, second] = payload["tasks"].as_array().ok_or(UNSUPPORTED)?.as_slice() else {
        return Err(UNSUPPORTED);
    };
    let [edge] = payload["edges"].as_array().ok_or(UNSUPPORTED)?.as_slice() else {
        return Err(UNSUPPORTED);
    };
    let empty_map = json!({"tag":"map","entries":{}});
    if edge["kind"] != "DATA"
        || payload["parameters"] != empty_map
        || !payload["schedule_id"].is_null()
        || [
            "component_lock_ids",
            "construction_observation_ids",
            "partition_policy_ids",
            "required_outputs",
        ]
        .iter()
        .any(|key| payload[key] != json!([]))
    {
        return Err(UNSUPPORTED);
    }

    let definition_id = record["record_id"].as_str().ok_or(UNSUPPORTED)?;
    if identity::content_id("definition", payload, profile.limits)? != definition_id {
        return Err(Error("NAMED_PLAN_DEFINITION_MISMATCH"));
    }
    let (producer, consumer) = if first["path"] == edge["from_task"] {
        (first, second)
    } else {
        (second, first)
    };
    if let Some(reviewed_id) = reviewed_id {
        if definition_id != reviewed_id {
            return Err(Error("NAMED_CODEC_DEFINITION_NOT_REVIEWED"));
        }
        // Validate the actual Definition and edge. To reuse the existing
        // runtime's other task predicates without teaching it about pickle,
        // validate a scratch view differing only at the reviewed codec field.
        // The view is never returned, committed or used as a port owner.
        flow_model::definition::validate_graph(record, profile)?;
        let mut witness = record.clone();
        let task_index = usize::from(first["path"] != edge["from_task"]);
        let port = witness["payload"]["tasks"][task_index]["outputs"]
            .as_array_mut()
            .ok_or(UNSUPPORTED)?
            .iter_mut()
            .find(|port| port["name"] == edge["output_name"])
            .filter(|port| port["codec"] == "pickle" && port["codec_version"] == "1")
            .ok_or(UNSUPPORTED)?;
        port["codec"] = json!("json");
        witness["record_id"] =
            identity::content_id("definition", &witness["payload"], profile.limits)?.into();
        workflow::validate_definition(&witness, profile)?;
    } else {
        workflow::validate_definition(record, profile)?;
    }
    for task in [producer, consumer] {
        let implementation = &task["implementation"];
        if implementation["kind"] != "python"
            || task["control_rule"] != "all_success"
            || task["configuration"] != empty_map
            || task["execution_policy_id"] != payload["operational_policy_id"]
            || !task["branch_contract_id"].is_null()
            || task.get("input_windows").is_some()
            || task["resources"]["staging_bytes"] != "0"
            || task["effect_contract"]
                != json!({"kind":"OPAQUE","adapter_id":null,"scope_id":null,"dedup_contract_id":null})
            || task["dependency_contract"]
                != json!({
                    "mode":"OPAQUE_NONCACHEABLE",
                    "code_ids":[implementation["source_identity"]],
                    "environment_id":implementation["environment_id"],
                    "context_fields":[],
                    "scope_observation_ids":[]
                })
        {
            return Err(UNSUPPORTED);
        }
    }
    let source = &producer["implementation"];
    let destination = &consumer["implementation"];
    for field in ["module", "source_identity", "environment_id"] {
        if source[field] != destination[field] {
            return Err(UNSUPPORTED);
        }
    }
    let parameter = flat_name(&edge["input_name"])?;
    let binding = &consumer["bindings"][parameter];
    if producer["bindings"] != json!({})
        || consumer["bindings"].as_object().ok_or(UNSUPPORTED)?.len() != 1
        || binding["kind"] != "output"
        || binding.get("mapping_relation_id").is_some()
    {
        return Err(UNSUPPORTED);
    }
    let [first_output, second_output] = producer["outputs"]
        .as_array()
        .ok_or(UNSUPPORTED)?
        .as_slice()
    else {
        return Err(UNSUPPORTED);
    };
    let [result] = consumer["outputs"]
        .as_array()
        .ok_or(UNSUPPORTED)?
        .as_slice()
    else {
        return Err(UNSUPPORTED);
    };
    if required_json_name(result)? != RESULT_PORT {
        return Err(UNSUPPORTED);
    }
    let mut selected_codec = ObjectCodec {
        id: CodecId::Json,
        version: 1,
        max_bytes: DEFAULT_OBJECT_BYTES,
        module: None,
    };
    let consumer_result = selected_codec.clone();
    let mut slots = BTreeMap::new();
    for output in [first_output, second_output] {
        let name = flat_name(&output["name"])?;
        if output["optional"] != false || name == RESULT_PORT {
            return Err(UNSUPPORTED);
        }
        let (id, max_bytes) = match (reviewed_id, output["codec"].as_str()) {
            (Some(_), Some("pickle")) if output["name"] == edge["output_name"] => {
                (CodecId::Pickle, 32)
            }
            (Some(_), Some("json")) => (CodecId::Json, 8),
            (None, Some("json")) => (CodecId::Json, DEFAULT_OBJECT_BYTES),
            _ => return Err(UNSUPPORTED),
        };
        selected_codec.id = id;
        selected_codec.max_bytes = max_bytes;
        if !selected_codec.is_valid() {
            return Err(UNSUPPORTED);
        }
        slots.insert(name, selected_codec.clone());
    }
    Ok(NamedPlan {
        definition_id,
        source_identity: source["source_identity"].as_str().ok_or(UNSUPPORTED)?,
        environment_id: source["environment_id"].as_str().ok_or(UNSUPPORTED)?,
        module: source["module"].as_str().ok_or(UNSUPPORTED)?,
        producer: named_task(producer)?,
        slots,
        consumer: named_task(consumer)?,
        parameter,
        selected_slot: edge["output_name"].as_str().ok_or(UNSUPPORTED)?,
        consumer_result,
    })
}

fn flat_name(value: &Value) -> Result<&str, Error> {
    value
        .as_str()
        .filter(|name| name.len() <= 64 && !name.contains('.') && python_module(name))
        .ok_or(UNSUPPORTED)
}

fn required_json_name(output: &Value) -> Result<&str, Error> {
    // The workflow validator has already checked version, representation and
    // schema fields for every output. This slice additionally requires JSON
    // for each slot and has no optional/absent outputs.
    if output["codec"] != "json" || output["optional"] != false {
        return Err(UNSUPPORTED);
    }
    flat_name(&output["name"])
}

fn named_task(task: &Value) -> Result<NamedTask<'_>, Error> {
    let path = flat_name(&task["path"])?;
    let qualname = task["implementation"]["qualname"]
        .as_str()
        .ok_or(UNSUPPORTED)?;
    if qualname.strip_suffix(".__wrapped__") != Some(path) {
        return Err(UNSUPPORTED);
    }
    Ok(NamedTask { path, qualname })
}
