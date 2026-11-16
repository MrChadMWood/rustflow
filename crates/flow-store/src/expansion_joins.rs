//! Complete outgoing-family edge preflight. This is no collection materialization
//! proof: normal task DATA resolution and admission must still authenticate it.
use super::*;

pub(super) fn require_definition(
    c: &Connection,
    p: &OperationalProfile,
    definition: &Value,
) -> Result<(), Error> {
    let mut asset_collection_capability = None;
    for task in definition["payload"]["tasks"]
        .as_array()
        .ok_or(Error("CORRUPT_STORE"))?
    {
        let mut collection = false;
        for binding in task["bindings"]
            .as_object()
            .ok_or(Error("CORRUPT_STORE"))?
            .values()
        {
            read_operation::step(c, 1)?;
            collection |= binding["kind"] == "collection";
        }
        if collection {
            if !expansion_families::capability(
                c,
                p,
                crate::storage_format::EXPANSION_COLLECTION_DATA,
            )? {
                return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
            }
            // Collection DATA alone is not the asset dependency contract. Its
            // separately required capability fences the native writer/readers.
            if let Some(assets) = definition["payload"].get("assets") {
                for asset in assets.as_array().ok_or(Error("CORRUPT_STORE"))? {
                    read_operation::step(c, 64)?;
                    if asset["task_path"] == task["path"] {
                        let enabled = match asset_collection_capability {
                            Some(enabled) => enabled,
                            None => {
                                let enabled = expansion_families::capability(
                                    c,
                                    p,
                                    crate::storage_format::ASSET_COLLECTION_CONSUMPTION,
                                )?;
                                asset_collection_capability = Some(enabled);
                                enabled
                            }
                        };
                        if !enabled {
                            return Err(Error("UNSUPPORTED_COLLECTION_ASSET_OUTPUT"));
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

pub(super) fn preflight(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
    path: &str,
) -> Result<(), Error> {
    let definition = &initial["construction"]["definition"];
    let producer = flow_model::task_context::select_task(definition, path, p.limits)?;
    for binding in producer["bindings"]
        .as_object()
        .ok_or(Error("CORRUPT_STORE"))?
        .values()
    {
        read_operation::step(c, 1)?;
        if binding["kind"] == "collection" {
            return Err(Error("UNSUPPORTED_EXPANSION_CHILD_JOIN"));
        }
    }
    let edges = definition["payload"]["edges"]
        .as_array()
        .ok_or(Error("CORRUPT_STORE"))?;
    let mut control = None;
    let mut collection = None;
    for edge in edges {
        read_operation::step(c, path.len() + 32)?;
        if edge["from_task"] != path {
            continue;
        }
        let control_enabled = match control {
            Some(enabled) => enabled,
            None => {
                let enabled = expansion_families::capability(
                    c,
                    p,
                    crate::storage_format::EXPANSION_CONTROL_JOIN,
                )?;
                control = Some(enabled);
                enabled
            }
        };
        if !control_enabled {
            return Err(Error("UNSUPPORTED_EXPANSION_CHILD_JOIN"));
        }
        if edge["kind"] == "CONTROL" {
            continue;
        }
        if edge["kind"] != "DATA" {
            return Err(Error("CORRUPT_STORE"));
        }
        let enabled = match collection {
            Some(enabled) => enabled,
            None => {
                let enabled = expansion_families::capability(
                    c,
                    p,
                    crate::storage_format::EXPANSION_COLLECTION_DATA,
                )?;
                collection = Some(enabled);
                enabled
            }
        };
        if !enabled {
            return Err(Error("UNSUPPORTED_EXPANSION_CHILD_JOIN"));
        }
        let consumer_path = edge["to_task"].as_str().ok_or(Error("CORRUPT_STORE"))?;
        let consumer = flow_model::task_context::select_task(definition, consumer_path, p.limits)?;
        let input = edge["input_name"].as_str().ok_or(Error("CORRUPT_STORE"))?;
        let output = edge["output_name"].as_str().ok_or(Error("CORRUPT_STORE"))?;
        let selected = &consumer["bindings"][input];
        if !matches!(flow_model::binding::parse(selected,p.limits)?,
            flow_model::binding::Binding::Collection {task_path,output_name}
                if task_path==path && output_name==output)
        {
            return Err(Error("UNSUPPORTED_EXPANSION_CHILD_JOIN"));
        }
        let port = producer["outputs"]
            .as_array()
            .ok_or(Error("CORRUPT_STORE"))?
            .iter()
            .find(|port| port["name"] == output)
            .ok_or(Error("CORRUPT_STORE"))?;
        if port["codec"] != "json" || port["codec_version"] != "1" || !port["schema_id"].is_null() {
            return Err(Error("UNSUPPORTED_COLLECTION_OUTPUT"));
        }
    }
    Ok(())
}
