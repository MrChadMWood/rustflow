//! Explicit source-bound metadata selection through existing declaration proposals.
use super::*;
use flow_model::asset;
use serde::Deserialize;
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Default)]
struct BindingChecks {
    active: BTreeSet<String>,
    completed: BTreeMap<String, BTreeSet<String>>,
    visits: usize,
}

fn find_authored<'a>(
    c: &Connection,
    entries: &'a Value,
    key: &asset::AssetKey,
) -> Result<Option<&'a Value>, Error> {
    for entry in entries.as_array().ok_or(Error("CORRUPT_STORE"))? {
        read_operation::step(
            c,
            key.namespace.len() + key.path.iter().map(String::len).sum::<usize>() + 1,
        )?;
        let value = &entry["key"];
        if value["namespace"] == key.namespace
            && value["path"].as_array().is_some_and(|parts| {
                parts.len() == key.path.len()
                    && parts.iter().zip(&key.path).all(|(part, name)| part == name)
            })
        {
            return Ok(Some(entry));
        }
    }
    Ok(None)
}

fn authored<'a>(
    c: &Connection,
    entries: &'a Value,
    key: &asset::AssetKey,
) -> Result<&'a Value, Error> {
    find_authored(c, entries, key)?.ok_or(Error("UNKNOWN_ASSET_DECLARATION"))
}

fn selected_key(
    c: &Connection,
    profile: &OperationalProfile,
    value: &Value,
) -> Result<asset::AssetKey, Error> {
    read_operation::copy_value(c, profile, value, 0)?;
    asset::AssetKey::deserialize(value).map_err(|_| Error("CORRUPT_STORE"))
}

impl Snapshot<'_> {
    /// Public source-free inspection of the complete declared meaning. Reported
    /// footprints belong to the Definition, not a claim of execution/registration.
    pub fn source_asset_graph(&self, source: &str) -> Result<Value, Error> {
        let operation = self.read_operation()?;
        let result = (|| {
            self.asset_reader_live()?;
            valid_intent(source)?;
            let construction = source_commands::declaration_construction(
                &self.connection,
                self.profile,
                source,
                self.cut,
            )?;
            let definition = &construction["definition"];
            let payload = &definition["payload"];
            let empty_graph = json!({"external":[],"aliases":[],"reads":[]});
            let empty_assets = json!([]);
            let graph = payload.get("asset_graph").unwrap_or(&empty_graph);
            let assets = payload.get("assets").unwrap_or(&empty_assets);
            read_operation::copy_value(&self.connection, self.profile, graph, 0)?;
            read_operation::copy_value(&self.connection, self.profile, assets, 0)?;
            let mut tasks = Vec::new();
            let mut writes = Vec::new();
            let mut strengths = Vec::new();
            let mut registered_targets = Vec::new();
            if let Some(pins) = graph.get("registered") {
                let pins = pins.as_array().ok_or(Error("CORRUPT_STORE"))?;
                asset_pins::check(
                    &self.connection,
                    self.profile,
                    &self.declaration_owner()?,
                    self.cut,
                    pins,
                )?;
                for pin in pins {
                    for field in ["key", "target_key", "target_binding_id"] {
                        read_operation::copy_value(&self.connection, self.profile, &pin[field], 0)?;
                    }
                    read_operation::step(&self.connection, 256)?;
                    registered_targets.push(json!({"key":pin["key"],"target_key":pin["target_key"],"target_binding_id":pin["target_binding_id"],
                        "verification":"NATIVE_REGISTERED_METADATA_AT_CUT","physical_availability":"NOT_EVALUATED","materialization":"NOT_SELECTED"}));
                }
            }
            for task in payload["tasks"].as_array().ok_or(Error("CORRUPT_STORE"))? {
                let path = task["path"].as_str().ok_or(Error("CORRUPT_STORE"))?;
                read_operation::step(&self.connection, path.len() + 256)?;
                for field in ["outputs", "resources", "effect_contract"] {
                    read_operation::copy_value(&self.connection, self.profile, &task[field], 0)?;
                }
                tasks.push(json!({"task_path":path,"outputs":task["outputs"],"resources":task["resources"],"effect_contract":task["effect_contract"]}));
                for port in task["outputs"].as_array().ok_or(Error("CORRUPT_STORE"))? {
                    let name = port["name"].as_str().ok_or(Error("CORRUPT_STORE"))?;
                    read_operation::step(&self.connection, path.len() + name.len() + 128)?;
                    writes.push(json!({"task_path":path,"output_name":name}));
                }
            }
            for external in graph["external"].as_array().ok_or(Error("CORRUPT_STORE"))? {
                read_operation::copy_value(&self.connection, self.profile, &external["key"], 0)?;
                read_operation::step(&self.connection, 128)?;
                let mode = flow_model::external_ref::ReadBinding::deserialize(
                    &external["reference"]["read_binding"],
                )
                .map_err(|_| Error("CORRUPT_STORE"))?;
                strengths.push(json!({"key":external["key"],"reference_strength":flow_model::asset_graph::declaration_strength(&mode)}));
            }
            read_operation::step(&self.connection, source.len() + 512)?;
            let mut output = json!({"scope":"SOURCE_ASSET_GRAPH_DECLARATION_INSPECTION","source_command_id":source,"definition_id":definition["record_id"],
                "managed_assets":assets,"asset_graph":graph,"definition_execution_footprint":null,"definition_write_footprint":null,"reference_strengths":null,
                "execution_authorized":false,"registration_authorized":false,"materialization":"NOT_SELECTED","physical_reads":"NOT_EVALUATED","registry_resolution":"NOT_PERFORMED","cut_sequence":self.cut.to_string()});
            output["definition_execution_footprint"] = Value::Array(tasks);
            output["definition_write_footprint"] = Value::Array(writes);
            output["reference_strengths"] = Value::Array(strengths);
            if !registered_targets.is_empty() {
                output["registered_targets"] = Value::Array(registered_targets);
            }
            read_operation::response(self.profile, &output)?;
            Ok(output)
        })();
        operation.finish(&self.connection, result)
    }

    /// Derive one existing external/alias registry proposal from a retained
    /// construction. Caller still performs four ordinary fenced registrations;
    /// this is neither an atomic source group nor execution/publication authority.
    pub fn source_asset_declaration_proposal(
        &self,
        intent: &str,
        input: &Value,
    ) -> Result<AssetDeclarationProposal, Error> {
        let operation = self.read_operation()?;
        let result = (|| {
            self.asset_reader_live()?;
            valid_intent(intent)?;
            read_operation::copy_value(&self.connection, self.profile, input, 0)?;
            let fields = if input.get("input_binding_ids").is_some() {
                &[
                    "source_command_id",
                    "key",
                    "target_binding_id",
                    "input_binding_ids",
                ][..]
            } else {
                &["source_command_id", "key", "target_binding_id"][..]
            };
            exact_fields(
                input
                    .as_object()
                    .ok_or(Error("INVALID_SOURCE_ASSET_REQUEST"))?,
                fields,
            )?;
            let source = input["source_command_id"]
                .as_str()
                .ok_or(Error("INVALID_SOURCE_ASSET_REQUEST"))?;
            valid_intent(source)?;
            let key: asset::AssetKey = asset::AssetKey::deserialize(&input["key"])
                .map_err(|_| Error("INVALID_SOURCE_ASSET_REQUEST"))?;
            flow_model::asset_graph::key_id(&key, self.profile.limits)?;
            let construction = source_commands::declaration_construction(
                &self.connection,
                self.profile,
                source,
                self.cut,
            )?;
            let definition = &construction["definition"];
            // Construction loading has already validated this immutable graph.
            // Selection borrows it instead of reserializing/cloning every declaration.
            let graph = definition["payload"]
                .get("asset_graph")
                .ok_or(Error("ASSET_DECLARATION_NOT_FOUND"))?;
            if let Some(external) = find_authored(&self.connection, &graph["external"], &key)? {
                if !input["target_binding_id"].is_null() || input.get("input_binding_ids").is_some()
                {
                    return Err(Error("INVALID_SOURCE_ASSET_REQUEST"));
                }
                return self.external_asset_proposal(intent, external);
            }
            if let Some(pins) = graph.get("registered")
                && let Some(pin) = find_authored(&self.connection, pins, &key)?
            {
                if input.get("input_binding_ids").is_some()
                    || (!input["target_binding_id"].is_null()
                        && input["target_binding_id"] != pin["target_binding_id"])
                {
                    return Err(Error("REGISTERED_ASSET_TARGET_MISMATCH"));
                }
                asset_pins::check(
                    &self.connection,
                    self.profile,
                    &self.declaration_owner()?,
                    self.cut,
                    std::slice::from_ref(pin),
                )?;
                read_operation::copy_value(&self.connection, self.profile, &input["key"], 0)?;
                read_operation::copy_value(
                    &self.connection,
                    self.profile,
                    &pin["target_binding_id"],
                    0,
                )?;
                return self.virtual_alias_proposal(
                    intent,
                    &json!({"key":input["key"],"target_binding_id":pin["target_binding_id"]}),
                );
            }
            if let Some(views) = graph.get("views")
                && let Some(view) = find_authored(&self.connection, views, &key)?
            {
                if !input["target_binding_id"].is_null() {
                    return Err(Error("INVALID_SOURCE_ASSET_REQUEST"));
                }
                let ids = input["input_binding_ids"]
                    .as_array()
                    .ok_or(Error("VIEW_INPUT_BINDINGS_REQUIRED"))?;
                let owner = self.declaration_owner()?;
                self.verify_view_bindings(
                    graph,
                    definition,
                    view,
                    ids,
                    &owner,
                    &mut BindingChecks::default(),
                )?;
                return self.view_asset_proposal_fields(
                    intent,
                    asset_view::ViewFields {
                        key: &input["key"],
                        scope: &view["scope"],
                        expression: &view["expression"],
                        ids: &input["input_binding_ids"],
                    },
                );
            }
            if input.get("input_binding_ids").is_some() {
                return Err(Error("INVALID_SOURCE_ASSET_REQUEST"));
            }
            let alias = authored(&self.connection, &graph["aliases"], &key)?;
            let target = selected_key(&self.connection, self.profile, &alias["target"])?;
            let binding = input["target_binding_id"]
                .as_str()
                .ok_or(Error("ALIAS_TARGET_BINDING_REQUIRED"))?;
            let owner = self.declaration_owner()?;
            self.verify_source_declaration_binding(
                graph,
                definition,
                &target,
                binding,
                &owner,
                &mut BindingChecks::default(),
            )?;
            self.virtual_alias_proposal(intent, &json!({"key":key,"target_binding_id":binding}))
        })();
        operation.finish(&self.connection, result)
    }

    fn declaration_owner(&self) -> Result<OwnerStamp, Error> {
        let header = self.summary_fields()?;
        Ok(OwnerStamp {
            incarnation: header["incarnation"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?
                .to_owned(),
            generation: header["generation"]
                .as_str()
                .and_then(|value| value.parse().ok())
                .ok_or(Error("CORRUPT_STORE"))?,
        })
    }

    fn verify_source_declaration_binding(
        &self,
        graph: &Value,
        definition: &Value,
        key: &asset::AssetKey,
        id: &str,
        owner: &OwnerStamp,
        checks: &mut BindingChecks,
    ) -> Result<(), Error> {
        if checks.active.len() >= self.profile.limits.depth {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let expected_key = flow_model::asset_graph::key_id(key, self.profile.limits)?;
        read_operation::step(&self.connection, id.len() * 2 + expected_key.len() + 128)?;
        checks.visits = checks
            .visits
            .checked_add(1)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if checks.visits > self.profile.query_rows {
            return Err(Error("RESOURCE_LIMIT"));
        }
        if checks.active.contains(id) {
            return Err(Error("INVALID_ASSET_GRAPH_CYCLE"));
        }
        if checks
            .completed
            .get(id)
            .is_some_and(|keys| keys.contains(&expected_key))
        {
            return Ok(());
        }
        checks.active.insert(id.to_owned());
        let record = assets::registered_view(&self.connection, self.profile, owner, self.cut, id)?;
        // This walk checks the authored selection against content/birth-verified
        // records. The existing alias proposal below validates the complete
        // target closure once, at this same snapshot cut, before any writes.
        if record["record_type"] != "asset_binding" {
            return Err(Error("ASSET_RECORD_KIND_MISMATCH"));
        }
        let binding = &record["payload"];
        let target = &binding["target"];
        if binding["asset_key_id"] != expected_key {
            return Err(Error("ASSET_DECLARATION_TARGET_MISMATCH"));
        }
        if let Some(expected) = find_authored(&self.connection, &graph["external"], key)? {
            // The already verified registry closure is authoritative. Compare
            // exact reference/scope/coordinate meaning, rather than preparing an
            // unused four-record registration under a manufactured child intent.
            if target["kind"] != "EXTERNAL" {
                return Err(Error("ASSET_DECLARATION_TARGET_MISMATCH"));
            }
            let id = target["external_data_ref_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?;
            let record =
                assets::registered_view(&self.connection, self.profile, owner, self.cut, id)?;
            if record["record_type"] != "external_data_ref" {
                return Err(Error("ASSET_RECORD_KIND_MISMATCH"));
            }
            if record["payload"] != expected["reference"]
                || binding["scope"] != expected["scope"]
                || binding["partition"] != expected["partition"]
            {
                return Err(Error("ASSET_DECLARATION_TARGET_MISMATCH"));
            }
        } else if let Some(expected) = find_authored(&self.connection, &graph["aliases"], key)? {
            if binding["scope"] != expected["scope"] {
                return Err(Error("VIRTUAL_ASSET_SCOPE_MISMATCH"));
            }
            if target["kind"] != "VIRTUAL" {
                return Err(Error("ASSET_DECLARATION_TARGET_MISMATCH"));
            }
            let id = target["virtual_definition_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?;
            let record =
                assets::registered_view(&self.connection, self.profile, owner, self.cut, id)?;
            if record["record_type"] != "virtual_definition" {
                return Err(Error("ASSET_RECORD_KIND_MISMATCH"));
            }
            let meaning = &record["payload"]["meaning"];
            if meaning["kind"] != "ALIAS" {
                return Err(Error("ASSET_DECLARATION_TARGET_MISMATCH"));
            }
            let id = meaning["asset_binding_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?;
            let next = selected_key(&self.connection, self.profile, &expected["target"])?;
            self.verify_source_declaration_binding(graph, definition, &next, id, owner, checks)?;
        } else if let Some(expected) = graph
            .get("registered")
            .map(|pins| find_authored(&self.connection, pins, key))
            .transpose()?
            .flatten()
        {
            if target["kind"] != "VIRTUAL"
                || binding["scope"] != expected["scope"]
                || !binding["partition"].is_null()
            {
                return Err(Error("REGISTERED_ASSET_TARGET_MISMATCH"));
            }
            let virtual_id = target["virtual_definition_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?;
            let record = assets::registered_view(
                &self.connection,
                self.profile,
                owner,
                self.cut,
                virtual_id,
            )?;
            if record["record_type"] != "virtual_definition"
                || record["payload"]["meaning"]["kind"] != "ALIAS"
                || record["payload"]["meaning"]["asset_binding_id"] != expected["target_binding_id"]
            {
                return Err(Error("REGISTERED_ASSET_TARGET_MISMATCH"));
            }
            asset_pins::check(
                &self.connection,
                self.profile,
                owner,
                self.cut,
                std::slice::from_ref(expected),
            )?;
        } else if let Some(expected) = graph
            .get("views")
            .map(|views| find_authored(&self.connection, views, key))
            .transpose()?
            .flatten()
        {
            if target["kind"] != "VIRTUAL"
                || binding["scope"] != expected["scope"]
                || !binding["partition"].is_null()
            {
                return Err(Error("ASSET_DECLARATION_TARGET_MISMATCH"));
            }
            let virtual_id = target["virtual_definition_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?;
            let record = assets::registered_view(
                &self.connection,
                self.profile,
                owner,
                self.cut,
                virtual_id,
            )?;
            if record["record_type"] != "virtual_definition" {
                return Err(Error("ASSET_RECORD_KIND_MISMATCH"));
            }
            let meaning = &record["payload"]["meaning"];
            if meaning["kind"] != "VIEW" || meaning["expression"] != expected["expression"] {
                return Err(Error("ASSET_DECLARATION_TARGET_MISMATCH"));
            }
            self.verify_view_bindings(
                graph,
                definition,
                expected,
                meaning["input_binding_ids"]
                    .as_array()
                    .ok_or(Error("CORRUPT_STORE"))?,
                owner,
                checks,
            )?;
        } else {
            let declared = authored(&self.connection, &definition["payload"]["assets"], key)?;
            if target["kind"] != "PRODUCED" {
                return Err(Error("ASSET_DECLARATION_TARGET_MISMATCH"));
            }
            let id = target["producer_binding_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?;
            let record =
                assets::registered_view(&self.connection, self.profile, owner, self.cut, id)?;
            if record["record_type"] != "producer_binding" {
                return Err(Error("ASSET_RECORD_KIND_MISMATCH"));
            }
            if record["payload"]["definition_id"] != definition["record_id"]
                || target["output"]["task_path"] != declared["task_path"]
                || target["output"]["output_name"] != declared["output_name"]
                || binding["scope"] != declared["scope"]
            {
                return Err(Error("ASSET_DECLARATION_TARGET_MISMATCH"));
            }
        }
        checks.active.remove(id);
        checks
            .completed
            .entry(id.to_owned())
            .or_default()
            .insert(expected_key);
        Ok(())
    }

    fn verify_view_bindings(
        &self,
        graph: &Value,
        definition: &Value,
        view: &Value,
        ids: &[Value],
        owner: &OwnerStamp,
        checks: &mut BindingChecks,
    ) -> Result<(), Error> {
        let inputs = view["inputs"].as_array().ok_or(Error("CORRUPT_STORE"))?;
        if inputs.len() != ids.len() {
            return Err(Error("ASSET_DECLARATION_TARGET_MISMATCH"));
        }
        if inputs.len() > self.profile.query_rows {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let mut expected = std::collections::BTreeMap::new();
        for input in inputs {
            let key = selected_key(&self.connection, self.profile, input)?;
            let id = flow_model::asset_graph::key_id(&key, self.profile.limits)?;
            read_operation::step(&self.connection, id.len() + 64)?;
            expected.insert(id, key);
        }
        for id in ids {
            let id = id.as_str().ok_or(Error("INVALID_VIEW_REQUEST"))?;
            flow_model::asset::content_ref(id, "asset_binding")?;
            let record =
                assets::registered_view(&self.connection, self.profile, owner, self.cut, id)?;
            if record["record_type"] != "asset_binding" {
                return Err(Error("ASSET_RECORD_KIND_MISMATCH"));
            }
            let key = record["payload"]["asset_key_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?;
            let key = expected
                .remove(key)
                .ok_or(Error("ASSET_DECLARATION_TARGET_MISMATCH"))?;
            self.verify_source_declaration_binding(graph, definition, &key, id, owner, checks)?;
        }
        if !expected.is_empty() {
            return Err(Error("ASSET_DECLARATION_TARGET_MISMATCH"));
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "source_asset_declaration_tests.rs"]
mod tests;
