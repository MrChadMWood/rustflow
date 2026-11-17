//! Public native source-run to asset bridge; no new execution/scheduling path.
use super::*;
use flow_model::asset::{
    AssetBinding, AssetDefinition, AssetKind, AssetOutput, AssetPayload, AssetTarget, OutputUnit,
    ProducerBinding, SourceAssetRequest, SubsetCapability,
};
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};

fn child(intent: &str, role: &str) -> Result<String, Error> {
    valid_intent(intent)?;
    let hash = identity::blob_digest(format!("source-asset-v1\0{intent}\0{role}").as_bytes());
    Ok(format!("command:r128:{}", &hash[7..39]))
}

impl Store<'_> {
    pub fn materialize_declared_source_asset(
        &mut self,
        expected: &OwnerStamp,
        intent: &str,
        source_command_id: &str,
        key: &flow_model::asset::AssetKey,
    ) -> Result<Value, Error> {
        self.artifact_owner()?;
        valid_intent(intent)?;
        valid_intent(source_command_id)?;
        AssetPayload::Key(key.clone()).record(self.profile.limits)?;
        if expected != &self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let selected = (|| {
            read_operation::bind_root(&self.connection, self.profile, &self.root)?;
            let outcome = source_commands::execution_view(
                &operation,
                &self.connection,
                self.profile,
                source_command_id,
            )?
            .ok_or(Error("SOURCE_COMMAND_NOT_FOUND"))?;
            let construction = outcome.construction();
            let declarations = flow_model::asset::declarations(
                &construction["definition"]["payload"],
                self.profile.limits,
            )?;
            read_operation::step(&self.connection, declarations.len())?;
            declarations
                .into_iter()
                .find(|declaration| declaration.key == *key)
                .ok_or(Error("ASSET_DECLARATION_NOT_FOUND"))
        })();
        let declaration = operation.finish(&self.connection, selected)?;
        self.materialize_source_asset(
            expected,
            intent,
            &SourceAssetRequest {
                source_command_id: source_command_id.to_owned(),
                task_path: declaration.task_path,
                output_name: declaration.output_name,
                key: declaration.key,
                scope: declaration.scope,
                producer_name: declaration.producer_name,
                metadata: object!({"tag":"map","entries":{}}),
            },
        )
    }

    pub fn materialize_source_asset(
        &mut self,
        expected: &OwnerStamp,
        intent: &str,
        request: &SourceAssetRequest,
    ) -> Result<Value, Error> {
        valid_intent(intent)?;
        request.validate(self.profile.limits)?;
        self.artifact_owner()?;
        if expected != &self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let derived = (|| {
            read_operation::bind_root(&self.connection, self.profile, &self.root)?;
            let outcome = source_commands::execution_view(
                &operation,
                &self.connection,
                self.profile,
                &request.source_command_id,
            )?
            .ok_or(Error("SOURCE_COMMAND_NOT_FOUND"))?;
            if outcome.command()["operation"] != "run_source" {
                return Err(Error("PUBLICATION_SOURCE_NOT_AUTHORIZED"));
            }
            outcome.authorize_construction_at_cut(
                &self.connection,
                publication::cut(&self.connection)?,
            )?;
            let constructed = outcome.construction();
            let completion = outcome.workflow()["tasks"]
                .as_object()
                .ok_or(Error("CORRUPT_STORE"))?
                .get(&request.task_path)
                .ok_or(Error("TASK_COMPLETION_NOT_FOUND"))?;
            if completion["resolution"] == "REUSED" {
                return Err(Error("REUSED_TASK_HAS_NO_CURRENT_EXECUTION"));
            }
            if completion["execution"] != "SUCCEEDED"
                || completion["shutdown"] != "QUIESCENT"
                || completion["resources_released"] != true
            {
                return Err(Error("MATERIALIZATION_PRODUCER_MISMATCH"));
            }
            // The authenticated workflow outcome contains the verified actual
            // child receipt. Derive its coordinate, not the parent's default,
            // and reconcile it with the complete original invocation assignment.
            let expected_partition =
                flow_model::workflow::partitions::effective_partition_from_validated(
                    &outcome.workflow()["command"]["arguments"],
                    &request.task_path,
                    &mut |n| read_operation::step(&self.connection, n),
                )?;
            let actual_command = &completion["command"];
            if actual_command["arguments"]["task_path"] != request.task_path
                || actual_command["arguments"].get("partition") != expected_partition
            {
                return Err(Error("MATERIALIZATION_PRODUCER_MISMATCH"));
            }
            let completion_cut = completion["committed_sequence"]
                .as_str()
                .and_then(|s| s.parse().ok())
                .ok_or(Error("CORRUPT_STORE"))?;
            let partition = partition_domains::resolve(
                &self.connection,
                self.profile,
                &self.stamp,
                completion_cut,
                actual_command,
            )?;
            let coordinate = partition
                .as_ref()
                .map(|partition| partition.coordinate().clone());
            let command = completion["command_id"]
                .as_str()
                .ok_or(Error("TASK_COMPLETION_NOT_FOUND"))?
                .to_owned();
            let output = completion["outputs"]
                .as_object()
                .ok_or(Error("CORRUPT_STORE"))?
                .get(&request.output_name)
                .ok_or(Error("ASSET_OUTPUT_NOT_FOUND"))?;
            if output["presence"] != "PRESENT" {
                return Err(Error("ASSET_OUTPUT_NOT_PRESENT"));
            }
            let key = AssetPayload::Key(request.key.clone()).record(self.profile.limits)?;
            let key_id = key["record_id"]
                .as_str()
                .ok_or(Error("INVALID_RECORD"))?
                .to_owned();
            let declarations = flow_model::asset::declarations(
                &constructed["definition"]["payload"],
                self.profile.limits,
            )?;
            if !declarations.is_empty() {
                let declared = declarations
                    .iter()
                    .find(|declaration| declaration.key == request.key)
                    .ok_or(Error("ASSET_DECLARATION_NOT_FOUND"))?;
                if declared.task_path != request.task_path
                    || declared.output_name != request.output_name
                    || declared.producer_name != request.producer_name
                    || declared.scope != request.scope
                {
                    return Err(Error("ASSET_DECLARATION_MISMATCH"));
                }
            }
            let mut inputs = Vec::new();
            let mut input_keys = BTreeMap::new();
            let mut declared_outputs: BTreeMap<_, Vec<_>> = BTreeMap::new();
            for declaration in &declarations {
                read_operation::step(&self.connection, 1)?;
                declared_outputs
                    .entry((
                        declaration.task_path.as_str(),
                        declaration.output_name.as_str(),
                    ))
                    .or_default()
                    .push(declaration);
            }
            let producer_task = constructed["definition"]["payload"]["tasks"]
                .as_array()
                .ok_or(Error("CORRUPT_STORE"))?
                .iter()
                .find(|task| task["path"] == request.task_path)
                .ok_or(Error("ASSET_PRODUCER_NOT_FOUND"))?;
            for (name, binding) in producer_task["bindings"]
                .as_object()
                .ok_or(Error("CORRUPT_STORE"))?
            {
                read_operation::step(&self.connection, 1)?;
                if binding["kind"] != "output" {
                    continue;
                }
                let upstream = declared_outputs
                    .get(&(
                        binding["task_path"]
                            .as_str()
                            .ok_or(Error("CORRUPT_STORE"))?,
                        binding["output_name"]
                            .as_str()
                            .ok_or(Error("CORRUPT_STORE"))?,
                    ))
                    .map(Vec::as_slice)
                    .unwrap_or(&[]);
                if upstream.len() > 1 {
                    return Err(Error("AMBIGUOUS_ASSET_INPUT"));
                }
                if let Some(declaration) = upstream.first() {
                    let key =
                        AssetPayload::Key(declaration.key.clone()).record(self.profile.limits)?;
                    inputs.push(flow_model::asset::AssetInput {
                        name: name.clone(),
                        asset_key_id: key["record_id"]
                            .as_str()
                            .ok_or(Error("INVALID_RECORD"))?
                            .to_owned(),
                    });
                    input_keys.insert(
                        key["record_id"]
                            .as_str()
                            .ok_or(Error("INVALID_RECORD"))?
                            .to_owned(),
                        key,
                    );
                }
            }
            if let Some(graph) = constructed["definition"]["payload"].get("asset_graph") {
                // The retained construction has admitted these reads already.
                // Borrow the scan; reserve only selected key decode/envelope work.
                for read in graph["reads"].as_array().ok_or(Error("CORRUPT_STORE"))? {
                    let path = read["task_path"].as_str().ok_or(Error("CORRUPT_STORE"))?;
                    read_operation::step(&self.connection, path.len() + 1)?;
                    if path != request.task_path {
                        continue;
                    }
                    let name = read["input_name"].as_str().ok_or(Error("CORRUPT_STORE"))?;
                    read_operation::step(&self.connection, name.len() + 1)?;
                    read_operation::copy_value(&self.connection, self.profile, &read["key"], 0)?;
                    read_operation::copy_value(&self.connection, self.profile, &read["key"], 0)?;
                    let selected = flow_model::asset::AssetKey::deserialize(&read["key"])
                        .map_err(|_| Error("CORRUPT_STORE"))?;
                    let key = AssetPayload::Key(selected).record(self.profile.limits)?;
                    let id = key["record_id"]
                        .as_str()
                        .ok_or(Error("INVALID_RECORD"))?
                        .to_owned();
                    if let Some(input) = inputs.iter_mut().find(|input| input.name == name) {
                        input.asset_key_id = id.clone();
                    } else {
                        inputs.push(flow_model::asset::AssetInput {
                            name: name.to_owned(),
                            asset_key_id: id.clone(),
                        });
                    }
                    input_keys.insert(id, key);
                }
                inputs.sort_by(|a, b| a.name.cmp(&b.name));
            }
            let asset_definition = AssetDefinition {
                asset_key_id: key_id.clone(),
                revision: "1".to_owned(),
                kind: AssetKind::Managed,
                description: "Native source-run output".to_owned(),
                owners: vec![],
                tags: BTreeMap::new(),
                partition_space_id: coordinate
                    .as_ref()
                    .map(|coordinate| coordinate.space_revision_id.clone()),
                inputs,
                producer_names: vec![request.producer_name.clone()],
                check_contract_ids: vec![],
                automation_policy_id: None,
                publication_scope: request.scope.name.clone(),
            };
            let definition =
                AssetPayload::Definition(asset_definition.clone()).record(self.profile.limits)?;
            let definition_id = definition["record_id"]
                .as_str()
                .ok_or(Error("INVALID_RECORD"))?
                .to_owned();
            let selected = OutputUnit {
                task_path: request.task_path.clone(),
                output_name: request.output_name.clone(),
            };
            let mut outputs = vec![AssetOutput {
                asset_key_id: key_id.clone(),
                asset_definition_id: definition_id.clone(),
                output: selected.clone(),
            }];
            let mut siblings = Vec::new();
            for declaration in &declarations {
                read_operation::step(&self.connection, 1)?;
                if declaration.task_path != request.task_path || declaration.key == request.key {
                    continue;
                }
                let sibling_key =
                    AssetPayload::Key(declaration.key.clone()).record(self.profile.limits)?;
                let sibling_id = sibling_key["record_id"]
                    .as_str()
                    .ok_or(Error("INVALID_RECORD"))?
                    .to_owned();
                let mut sibling_definition = asset_definition.clone();
                sibling_definition.asset_key_id = sibling_id.clone();
                let sibling_definition =
                    AssetPayload::Definition(sibling_definition).record(self.profile.limits)?;
                outputs.push(AssetOutput {
                    asset_key_id: sibling_id,
                    asset_definition_id: sibling_definition["record_id"]
                        .as_str()
                        .ok_or(Error("INVALID_RECORD"))?
                        .to_owned(),
                    output: OutputUnit {
                        task_path: declaration.task_path.clone(),
                        output_name: declaration.output_name.clone(),
                    },
                });
                siblings.push(sibling_key);
                siblings.push(sibling_definition);
            }
            outputs.sort_by(|a, b| a.asset_key_id.cmp(&b.asset_key_id));
            let mut tasks = Vec::new();
            let mut footprint = Vec::new();
            let mut effects = BTreeSet::new();
            let mut opaque = false;
            let workflow_command = &outcome.workflow()["command"];
            let selected_paths = flow_model::workflow::selected_paths_with_meter(
                workflow_command,
                &constructed["definition"],
                self.profile,
                &mut |n| read_operation::step(&self.connection, n),
            )?;
            for task in constructed["definition"]["payload"]["tasks"]
                .as_array()
                .ok_or(Error("CORRUPT_STORE"))?
            {
                read_operation::step(&self.connection, 1)?;
                let path = task["path"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?
                    .to_owned();
                if !selected_paths.contains(path.as_str()) {
                    continue;
                }
                tasks.push(path.clone());
                for output in task["outputs"].as_array().ok_or(Error("CORRUPT_STORE"))? {
                    read_operation::step(&self.connection, 1)?;
                    footprint.push(OutputUnit {
                        task_path: path.clone(),
                        output_name: output["name"]
                            .as_str()
                            .ok_or(Error("CORRUPT_STORE"))?
                            .to_owned(),
                    });
                }
                if let Some(id) = task["effect_contract"]["scope_id"].as_str() {
                    effects.insert(id.to_owned());
                } else if task["effect_contract"]["kind"] == "OPAQUE" {
                    opaque = true;
                }
            }
            tasks.sort();
            footprint.sort();
            let producer = AssetPayload::Producer(ProducerBinding {
                producer_name: request.producer_name.clone(),
                definition_id: constructed["definition"]["record_id"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?
                    .to_owned(),
                environment_id: constructed["bindings"]["environment_id"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?
                    .to_owned(),
                scope: request.scope.clone(),
                outputs,
                subset_capability: if workflow_command["arguments"].get("targets").is_some() {
                    SubsetCapability::TaskAncestorClosed
                } else {
                    SubsetCapability::WholeDefinition
                },
                execution_task_paths: tasks,
                execution_footprint: footprint,
                effect_scope_ids: effects.into_iter().collect(),
                unscoped_effects: opaque,
            })
            .record(self.profile.limits)?;
            let binding = AssetPayload::Binding(AssetBinding {
                asset_key_id: key_id,
                asset_definition_id: definition_id,
                scope: request.scope.clone(),
                partition: coordinate,
                target: AssetTarget::Produced {
                    producer_binding_id: producer["record_id"]
                        .as_str()
                        .ok_or(Error("INVALID_RECORD"))?
                        .to_owned(),
                    output: selected,
                },
            })
            .record(self.profile.limits)?;
            Ok((
                vec![key, definition, producer, binding],
                command,
                input_keys,
                siblings,
            ))
        })();
        let (records, command, input_keys, siblings) =
            operation.finish(&self.connection, derived)?;
        for (id, key) in input_keys {
            self.register_asset_record(
                expected,
                &child(intent, &format!("input-key:{id}"))?,
                &key,
            )?;
        }
        for record in &siblings {
            let id = record["record_id"]
                .as_str()
                .ok_or(Error("INVALID_RECORD"))?;
            self.register_asset_record(
                expected,
                &child(intent, &format!("sibling:{id}"))?,
                record,
            )?;
        }
        for (record, role) in records
            .iter()
            .zip(["key", "definition", "producer", "binding"])
        {
            self.register_asset_record(expected, &child(intent, role)?, record)?;
        }
        let binding = records[3]["record_id"]
            .as_str()
            .ok_or(Error("INVALID_RECORD"))?;
        // Return exactly the materialization reply already admitted before its
        // commit; no larger postcommit wrapper or extra administrative approval.
        self.record_asset_materialization(expected, intent, binding, &command, &request.metadata)
    }
}
