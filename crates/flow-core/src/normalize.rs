//! Pure finite normalization of trusted-builder proposals, never launch authority.
use flow_model::{Error, Limits, definition, identity, profile::OperationalProfile};
use serde_json::{Value, json as object};

fn identifier(text: &str, path: bool, limits: Limits) -> Result<(), Error> {
    if !text.is_ascii() {
        return Err(Error("UNSUPPORTED_BUILDER_IDENTIFIER"));
    }
    if path {
        for segment in text.split('/') {
            identity::normalized_identifiers(&[segment.to_owned()], limits)?;
        }
    } else {
        identity::normalized_identifiers(&[text.to_owned()], limits)?;
    }
    Ok(())
}

/// Both grouped and root tasks remain individual model nodes. Prefixes do not
/// create executable mega-tasks or alter callable identity, bindings or resources.
pub fn definition(
    payload: Value,
    source_id: &Value,
    environment_id: &Value,
    policy_id: &str,
    resources: &Value,
    profile: &OperationalProfile,
) -> Result<Value, definition::GraphRejection> {
    definition_detailed(
        payload,
        source_id,
        environment_id,
        policy_id,
        resources,
        profile,
    )
    .map_err(|(rejection, _)| rejection)
}

/// Preserve the native candidate on rejection without cloning its model tree.
/// GRAPH_CYCLE occurs in the initial native graph validation, before mutation.
pub fn definition_detailed(
    mut payload: Value,
    source_id: &Value,
    environment_id: &Value,
    policy_id: &str,
    resources: &Value,
    profile: &OperationalProfile,
) -> Result<Value, (definition::GraphRejection, Value)> {
    let mut cycle_paths = Vec::new();
    let result = definition_inner(
        &mut payload,
        source_id,
        environment_id,
        policy_id,
        resources,
        profile,
        &mut cycle_paths,
    );
    match result {
        Ok(()) => Ok(payload),
        Err(error) => Err((definition::GraphRejection { error, cycle_paths }, payload)),
    }
}

fn definition_inner(
    payload: &mut Value,
    source_id: &Value,
    environment_id: &Value,
    policy_id: &str,
    resources: &Value,
    profile: &OperationalProfile,
    cycle_paths: &mut Vec<String>,
) -> Result<(), Error> {
    let record_id = identity::content_id("definition", payload, profile.limits)?;
    let mut envelope =
        object!({"schema_version":1,"record_type":"definition","record_id":record_id});
    // Keep the full envelope checks without serializing a second payload tree.
    // Restore ownership even on rejection so cycle diagnostics see the proposal.
    envelope["payload"] = payload.take();
    let validation = definition::validate_graph_detailed(&envelope, profile);
    *payload = envelope["payload"].take();
    if let Err(rejection) = validation {
        *cycle_paths = rejection.cycle_paths;
        return Err(rejection.error);
    }
    identifier(
        payload["dag_id"].as_str().ok_or(Error("INVALID_RECORD"))?,
        false,
        profile.limits,
    )?;
    if payload.get("assets").is_some() {
        let mut assets = flow_model::asset::declarations(payload, profile.limits)?;
        assets
            .sort_by(|a, b| (&a.key.namespace, &a.key.path).cmp(&(&b.key.namespace, &b.key.path)));
        payload["assets"] =
            serde_json::to_value(assets).map_err(|_| Error("INVALID_ASSET_DECLARATION"))?;
    }
    if let Some(declared) = payload.get("keyed_expansions") {
        let mut remaining = profile.limit("parser_work")?;
        let declared =
            flow_model::keyed_expansions::KeyedExpansions::parse(declared, profile, &mut |n| {
                remaining = remaining.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
                Ok(())
            })?;
        payload["keyed_expansions"] = declared.to_value();
    }
    if let Some(graph) = flow_model::asset_graph::AssetGraph::parse(payload, profile)? {
        payload["asset_graph"] =
            serde_json::to_value(graph).map_err(|_| Error("INVALID_ASSET_DECLARATION"))?;
    }
    let blueprint = payload.get("blueprint_provenance").is_some();
    for field in ["component_lock_ids", "construction_observation_ids"] {
        if !blueprint && payload[field] != object!([]) {
            return Err(Error("UNSUPPORTED_BUILDER_MODEL"));
        }
    }
    for field in ["partition_policy_ids", "required_outputs"] {
        if payload[field] != object!([]) {
            return Err(Error("UNSUPPORTED_BUILDER_MODEL"));
        }
    }
    if !payload["schedule_id"].is_null() || payload["operational_policy_id"] != policy_id {
        return Err(Error("UNSUPPORTED_BUILDER_MODEL"));
    }
    let tasks = payload["tasks"]
        .as_array_mut()
        .ok_or(Error("INVALID_RECORD"))?;
    if tasks.len() > profile.limit("graph_nodes")? {
        return Err(Error("RESOURCE_LIMIT"));
    }
    for task in tasks.iter_mut() {
        task["outputs"]
            .as_array_mut()
            .ok_or(Error("INVALID_RECORD"))?
            .sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
        let mut expected_resources = resources.clone();
        // These are declared task requests within the independently selected
        // profile, not permission to alter worker count, external grants, or
        // source/environment/policy binding. Admission accounts their aggregate.
        flow_model::task_context::check_resources(&task["resources"], profile)?;
        for field in ["cpu_units", "memory_bytes", "log_bytes"] {
            expected_resources[field] = task["resources"][field].clone();
        }
        if flow_model::task_output::file_limit(&task["outputs"], &task["resources"])?.is_some() {
            let size = flow_model::worker::unsigned(
                task["resources"]["staging_bytes"]
                    .as_str()
                    .ok_or(Error("INVALID_FILE_SIZE_LIMIT"))?,
            )?;
            if size == 0 || size > i64::MAX as u64 {
                return Err(Error("INVALID_FILE_SIZE_LIMIT"));
            }
            expected_resources["staging_bytes"] = task["resources"]["staging_bytes"].clone();
        }
        identifier(
            task["path"].as_str().ok_or(Error("INVALID_RECORD"))?,
            true,
            profile.limits,
        )?;
        let provider = task["implementation"]["kind"] == "provider_operation";
        if (!provider
            && (task["implementation"]["kind"] != "python"
                || !task["implementation"]["module"]
                    .as_str()
                    .is_some_and(flow_model::prepared_project::python_module)
                || task["implementation"]["source_identity"] != *source_id))
            || task["implementation"]["environment_id"] != *environment_id
            || task["dependency_contract"]["environment_id"] != *environment_id
            || !matches!(
                task["dependency_contract"]["mode"].as_str(),
                Some("OPAQUE_NONCACHEABLE" | "DECLARED_TRUSTED")
            )
            || task["resources"] != expected_resources
            || task["execution_policy_id"] != policy_id
        {
            return Err(Error("BUILDER_BINDING_MISMATCH"));
        }
        if provider {
            flow_model::provider_operation::validate_implementation(
                &task["implementation"],
                profile.limits,
            )?;
        }
        let qualname = if provider {
            "provider_operation"
        } else {
            task["implementation"]["qualname"]
                .as_str()
                .ok_or(Error("INVALID_RECORD"))?
        };
        if qualname.split('.').any(|part| {
            let mut chars = part.bytes();
            !chars
                .next()
                .is_some_and(|c| c.is_ascii_alphabetic() || c == b'_')
                || !chars.all(|c| c.is_ascii_alphanumeric() || c == b'_')
        }) {
            return Err(Error("UNSUPPORTED_BUILDER_IDENTIFIER"));
        }
        for id in task["dependency_contract"]["code_ids"]
            .as_array()
            .ok_or(Error("INVALID_RECORD"))?
        {
            if id
                != if provider {
                    &task["implementation"]["implementation_id"]
                } else {
                    source_id
                }
            {
                return Err(Error("BUILDER_BINDING_MISMATCH"));
            }
        }
        if (task["dependency_contract"]["context_fields"] != object!([])
            && !(task["dependency_contract"]["mode"] == "DECLARED_TRUSTED"
                && task["dependency_contract"]["context_fields"] == object!(["runtime_context"])))
            || task["dependency_contract"]["scope_observation_ids"] != object!([])
            || (!blueprint && task["required_validator_ids"] != object!([]))
        {
            return Err(Error("UNSUPPORTED_BUILDER_MODEL"));
        }
        flow_model::workflow_branches::selector(task)?;
        for field in [
            "mapping_id",
            "partition_policy_id",
            "continuation_contract_id",
        ] {
            if !task[field].is_null() {
                return Err(Error("UNSUPPORTED_BUILDER_MODEL"));
            }
        }
        for (name, binding) in task["bindings"]
            .as_object()
            .ok_or(Error("INVALID_RECORD"))?
        {
            identifier(name, false, profile.limits)?;
            if ![
                Some("literal"),
                Some("output"),
                Some("collection"),
                Some("parameter"),
                Some("context"),
                Some("secret"),
            ]
            .contains(&binding["kind"].as_str())
            {
                return Err(Error("UNSUPPORTED_BUILDER_MODEL"));
            }
        }
        let outputs = task["outputs"]
            .as_array_mut()
            .ok_or(Error("INVALID_RECORD"))?;
        let mut names = std::collections::BTreeSet::new();
        for output in outputs.iter() {
            let name = output["name"].as_str().ok_or(Error("INVALID_RECORD"))?;
            identifier(name, false, profile.limits)?;
            if !names.insert(name) {
                return Err(Error("IDENTIFIER_COLLISION"));
            }
        }
        outputs.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
    }
    tasks.sort_by(|a, b| a["path"].as_str().cmp(&b["path"].as_str()));
    payload["edges"]
        .as_array_mut()
        .ok_or(Error("INVALID_RECORD"))?
        .sort_by_key(|edge| {
            (
                edge["from_task"].as_str().unwrap_or("").to_owned(),
                edge["to_task"].as_str().unwrap_or("").to_owned(),
                edge["kind"].as_str().unwrap_or("").to_owned(),
                edge["output_name"].as_str().unwrap_or("").to_owned(),
                edge["input_name"].as_str().unwrap_or("").to_owned(),
            )
        });
    Ok(())
}
