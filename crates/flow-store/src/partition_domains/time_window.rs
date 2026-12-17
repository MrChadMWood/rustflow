//! Read-only local-civil windows over exact registered sparse TIME bindings.
use super::*;
use crate::native_task::preview_materialization::monthly::{
    MAX_STAGED_INPUT_BYTES, MonthlyInput, StagedMonthlyMaterialization,
};
use flow_model::{
    artifact_ref::ArtifactRef,
    partition::window::{LocalGrain, TimeWindowQuery},
    source::CapturedSource,
};
use std::collections::BTreeMap;

#[derive(Clone, Copy)]
struct MonthlyBinding<'a> {
    definition: &'a str,
    expected_pin: Option<&'a str>,
}

enum MonthlyRead<'a> {
    Explain,
    Bind(MonthlyBinding<'a>),
    Stage(MonthlyBinding<'a>),
}

struct VerifiedMonthlySource {
    root: CapturedSource,
    yaml_id: Option<String>,
}

fn accepted_input(
    workspace: &str,
    receipt: &Value,
    output: &str,
) -> Result<(Value, Option<ArtifactRef>), Error> {
    let selected = &receipt["outputs"][output];
    let payload = &selected["result"]["payload"];
    if payload["codec_version"] != "1" || !payload["schema_id"].is_null() {
        return Err(Error("UNSUPPORTED_DATA_RESULT"));
    }
    let artifact = match payload["codec"].as_str() {
        Some("json") if payload["blob_digest"].is_null() => None,
        Some("file") if payload["value"].is_null() => {
            let field = |key| payload[key].as_str().ok_or(Error("CORRUPT_STORE"));
            let reference = ArtifactRef::local(
                workspace,
                field("blob_digest")?,
                flow_model::worker::unsigned(field("byte_count")?)?,
            )?;
            Some(reference)
        }
        _ => return Err(Error("UNSUPPORTED_DATA_RESULT")),
    };
    Ok((
        object!({
            "run_id": receipt["run_id"],
            "attempt_id": receipt["attempt_id"],
            "completion_sequence": receipt["committed_sequence"],
            "output_sequence": selected["committed_sequence"],
            "result_codec": payload["codec"],
            "artifact": artifact.as_ref().map(ArtifactRef::to_value),
        }),
        artifact,
    ))
}

pub(in crate::workspace) fn require_months(
    c: &Connection,
    p: &OperationalProfile,
) -> Result<(), Error> {
    if !expansion_families::capability(c, p, crate::storage_format::MONTHLY_CALENDAR_WINDOWS)? {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    Ok(())
}

/// Fence both construction installation and retained construction readers. A
/// definition with new grammar must not enter a legacy workspace's history.
pub(in crate::workspace) fn check_definition(
    c: &Connection,
    p: &OperationalProfile,
    payload: &Value,
) -> Result<(), Error> {
    for task in payload["tasks"]
        .as_array()
        .ok_or(Error("INVALID_DEFINITION"))?
    {
        read_operation::step(c, 1)?;
        if let Some(windows) = task.get("input_windows").and_then(Value::as_object) {
            for window in windows.values() {
                read_operation::step(c, 1)?;
                if window["window"]["grain"] == "MONTH" {
                    require_months(c, p)?;
                }
            }
        }
    }
    Ok(())
}

/// Authenticated sparse window derivation at an explicit caller-owned cut. This
/// has no response envelope and grants no producer execution or DATA permission.
pub(super) struct ResolvedWindow {
    record: read_operation::ReadValue,
    space: Arc<PinnedSpace>,
    calendar: Arc<flow_model::calendar::PinnedCalendar>,
    intervals: Vec<flow_model::calendar::OffsetInterval>,
    pub(super) subset: flow_model::partition::PartitionSubset,
}

impl ResolvedWindow {
    fn axis(&self) -> &str {
        self.record["payload"]["axis"]
            .as_str()
            .expect("validated registered TIME binding")
    }

    fn monthly_pin(
        &self,
        query: &TimeWindowQuery<'_>,
        p: &OperationalProfile,
        c: &Connection,
    ) -> Result<Value, Error> {
        let intervals = &self.intervals;
        let members = self.subset.member_indices();
        let nodes = intervals
            .len()
            .checked_mul(4)
            .and_then(|n| n.checked_add(members.len()))
            .and_then(|n| n.checked_add(24))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if nodes > p.limits.nodes || p.limits.depth < 4 {
            return Err(Error("RESOURCE_LIMIT"));
        }
        // Cover all scalar copies, canonical/projection construction and vector
        // growth before allocating. Larger aggregate pin maps are admitted by
        // write_canonical/the enclosing read-operation budget as well.
        let work = query
            .axis_binding_id
            .len()
            .checked_add(self.space.id().len())
            .and_then(|n| n.checked_add(self.axis().len()))
            .and_then(|n| n.checked_add(self.calendar.contract_id().len()))
            .and_then(|n| n.checked_add(self.calendar.source_digest().len()))
            .and_then(|n| n.checked_mul(12))
            .and_then(|n| {
                intervals
                    .len()
                    .checked_mul(512)
                    .and_then(|m| n.checked_add(m))
            })
            .and_then(|n| members.len().checked_mul(64).and_then(|m| n.checked_add(m)))
            .and_then(|n| n.checked_add(4096))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        read_operation::step(c, work)?;
        // Conservative owned component envelope for the projection, canonical
        // scratch and receipt copies. This is debt in the existing shared pool,
        // not a renewed allowance per query or a new resource framework.
        read_operation::native_owned_memory(
            c,
            work.checked_mul(16).ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        let projected: Vec<_> = intervals
            .iter()
            .map(|interval| {
                object!({
            "start_utc":interval.start_utc.to_string(),"end_utc":interval.end_utc.to_string(),
            "offset_seconds":interval.offset_seconds.to_string()})
            })
            .collect();
        Ok(
            object!({"format_version":1,"axis_binding_id":query.axis_binding_id,
            "space_revision_id":self.space.id(),"axis":self.axis(),"grain":"MONTH",
            "calendar_contract_id":self.calendar.contract_id(),"source_digest":self.calendar.source_digest(),
            "anchor_local_seconds":query.anchor_local_seconds.to_string(),"preceding_grains":query.preceding_grains.to_string(),
            "window_start_local":query.window.start().to_string(),"window_end_local":query.window.end().to_string(),
            "utc_intervals":projected,"subset":self.subset}),
        )
    }
}

/// Retain native resolved boundaries with the ordinary immutable workflow birth.
/// The same derivation authenticates them on every owning native history read.
pub(in crate::workspace) fn monthly_pins(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    definition: &Value,
) -> Result<Option<Value>, Error> {
    let mut pins = serde_json::Map::new();
    let mut admitted_bytes = 2usize;
    let mut admitted_nodes = 1usize;
    for task in definition["payload"]["tasks"]
        .as_array()
        .ok_or(Error("CORRUPT_STORE"))?
    {
        read_operation::step(c, 1)?;
        let Some(groups) = task.get("input_windows").and_then(Value::as_object) else {
            continue;
        };
        let path = task["path"].as_str().ok_or(Error("CORRUPT_STORE"))?;
        for (label, group) in groups {
            read_operation::step(c, 1)?;
            if group["window"]["grain"] != "MONTH" {
                continue;
            }
            // Caller validated the complete task grammar. Re-admit the selected
            // query and every native root at its original invocation cut.
            let query = TimeWindowQuery::parse(&group["window"], p.limits, &mut |n| {
                read_operation::step(c, n)
            })?;
            let resolved = resolve_window(c, p, owner, cut, &query, true)?;
            read_operation::step(
                c,
                path.len()
                    .checked_add(label.len())
                    .and_then(|n| n.checked_mul(6))
                    .and_then(|n| n.checked_add(256))
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            let pin = resolved.monthly_pin(&query, p, c)?;
            let encoded = canonical(&pin, p)?;
            admitted_bytes = admitted_bytes
                .checked_add(encoded.len())
                .and_then(|n| {
                    path.len()
                        .checked_add(label.len())
                        .and_then(|keys| keys.checked_mul(6))
                        .and_then(|keys| n.checked_add(keys))
                })
                .and_then(|n| n.checked_add(16))
                .ok_or(Error("RESOURCE_LIMIT"))?;
            admitted_nodes = resolved
                .intervals
                .len()
                .checked_mul(4)
                .and_then(|n| n.checked_add(resolved.subset.member_indices().len()))
                .and_then(|n| n.checked_add(24))
                .and_then(|n| admitted_nodes.checked_add(n))
                .ok_or(Error("RESOURCE_LIMIT"))?;
            if admitted_bytes > p.limits.bytes || admitted_nodes > p.limits.nodes {
                return Err(Error("RESOURCE_LIMIT"));
            }
            let task_pins = pins.entry(path.to_owned()).or_insert_with(|| object!({}));
            task_pins
                .as_object_mut()
                .ok_or(Error("CORRUPT_STORE"))?
                .insert(label.clone(), pin);
        }
    }
    if pins.is_empty() {
        return Ok(None);
    }
    let value = Value::Object(pins);
    // Whole-map limits are additional to the component pre-growth admissions.
    canonical(&value, p)?;
    Ok(Some(value))
}

/// Reuse the same bounded derivation as the writer, then compare the complete
/// format1 wire meaning. The retained slice grants no native authority: all
/// registry/calendar/membership/cut proofs complete before pin comparison.
pub(in crate::workspace) fn verify_monthly_pins(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    definition: &Value,
    retained: Option<json::CanonicalSlice<'_>>,
) -> Result<(), Error> {
    let expected = monthly_pins(c, p, owner, cut, definition)?;
    match (retained, expected) {
        (None, None) => Ok(()),
        (Some(actual), Some(expected)) if actual.read().equals_value(&expected)? => Ok(()),
        _ => Err(Error("CORRUPT_STORE")),
    }
}

/// Requires a validated query and an active outer read operation. Never start a
/// clock or reset an inherited budget per window/group.
pub(super) fn resolve_window(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    query: &TimeWindowQuery<'_>,
    declared: bool,
) -> Result<ResolvedWindow, Error> {
    if query.grain == LocalGrain::Month {
        require_months(c, p)?;
    }
    let mut charge = |n| read_operation::step(c, n);
    let record = assets::registered_view(c, p, owner, cut, query.axis_binding_id)
        .map_err(|error| declared_root_error(c, p, query.axis_binding_id, declared, error))?;
    let space_id = record["payload"]["space_revision_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let space =
        pinned_space(c, p, owner, cut, space_id).map_err(time_axis::retained_binding_error)?;
    // The exact-context TIME proof independently authenticates this root and full
    // membership. Only its immutable compiled derivation is shared; neither a
    // cached calendar nor metadata can establish a new owner/cut's authority.
    let pin = invocation_time_pin_view(c, p, owner, cut, query.axis_binding_id, &space, declared)
        .map_err(time_axis::retained_binding_error)?;
    let calendar = pin.calendar()?;
    let axis = record["payload"]["axis"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let intervals = if query.grain == LocalGrain::Month {
        calendar.resolve_local_window_unique_boundaries(query.window, p.limits, &mut charge)?
    } else {
        calendar.resolve_local_window(query.window, p.limits, &mut charge)?
    };
    let subset =
        flow_core::partition::window::select(&space, axis, &intervals, p.limits, &mut charge)?;
    Ok(ResolvedWindow {
        record,
        space,
        calendar,
        intervals,
        subset,
    })
}

impl Snapshot<'_> {
    /// Explain one admitted required input window, including its exact DATA
    /// mappings and the outputs observed in this snapshot. An output receipt
    /// is execution evidence, not asset materialization or launch authority.
    pub fn explain_monthly_input_window(
        &self,
        workspace: &str,
        workflow_id: &str,
        task_path: &str,
        window: &str,
    ) -> Result<Value, Error> {
        self.monthly_input_window(
            workspace,
            workflow_id,
            task_path,
            window,
            MonthlyRead::Explain,
        )
        .map(|(report, _)| report)
    }

    /// Resolve all mandatory inputs against their original native registry
    /// and producer receipts. Verify current local file bytes if referenced.
    /// The returned pin is evidence to compare during a future launch; it is
    /// not an execution permit or a stable handle on the verified bytes.
    pub fn bind_monthly_input_window(
        &self,
        workspace: &str,
        workflow_id: &str,
        task_path: &str,
        window: &str,
        definition: &str,
        expected_pin: Option<&str>,
    ) -> Result<Value, Error> {
        self.monthly_input_window(
            workspace,
            workflow_id,
            task_path,
            window,
            MonthlyRead::Bind(MonthlyBinding {
                definition,
                expected_pin,
            }),
        )
        .map(|(report, _)| report)
    }

    /// Prepare the exact predecessor values and captured callable for a native
    /// monthly submission. Only authenticated workspace reads can construct
    /// this owned staging object. A binder report is never accepted as input.
    pub fn stage_monthly_materialization(
        &self,
        workspace: &str,
        workflow_id: &str,
        task_path: &str,
        window: &str,
        definition: &str,
        expected_pin: &str,
    ) -> Result<StagedMonthlyMaterialization, Error> {
        let (_, staged) = self.monthly_input_window(
            workspace,
            workflow_id,
            task_path,
            window,
            MonthlyRead::Stage(MonthlyBinding {
                definition,
                expected_pin: Some(expected_pin),
            }),
        )?;
        staged.ok_or(Error("CORRUPT_STORE"))
    }

    fn monthly_input_window(
        &self,
        workspace: &str,
        workflow_id: &str,
        task_path: &str,
        window: &str,
        read: MonthlyRead<'_>,
    ) -> Result<(Value, Option<StagedMonthlyMaterialization>), Error> {
        use flow_model::workflow::partitions::{
            MappedDataInput, effective_partition_from_validated,
        };

        let binding = match &read {
            MonthlyRead::Explain => None,
            MonthlyRead::Bind(binding) | MonthlyRead::Stage(binding) => Some(*binding),
        };
        let staging = matches!(&read, MonthlyRead::Stage(..));
        let operation = self.read_operation()?;
        let result = (|| {
            self.asset_reader_live()?;
            if self.restored {
                return Err(Error("MONTHLY_MAPPING_RESTORED_UNSUPPORTED"));
            }
            let c = &self.connection;
            let limits = self.profile.limits;
            let mut charge = |n| read_operation::step(c, n);
            let (initial, captured_source) =
                self.monthly_workflow(workflow_id, binding.is_some())?;
            let command = &initial["command"];
            if command["workspace"] != workspace {
                return Err(Error("MONTHLY_MAPPING_WORKSPACE_MISMATCH"));
            }
            let definition = &initial["construction"]["definition"];
            let definition_id = &definition["record_id"];
            if let Some(binding) = binding
                && definition_id != binding.definition
            {
                return Err(Error("MONTHLY_MAPPING_DEFINITION_MISMATCH"));
            }
            let tasks = definition["payload"]["tasks"]
                .as_array()
                .ok_or(Error("CORRUPT_STORE"))?;
            let mut consumer = None;
            for task in tasks {
                let path = task["path"].as_str().ok_or(Error("CORRUPT_STORE"))?;
                charge(path.len() + task_path.len() + 1)?;
                if path == task_path {
                    consumer = Some(task);
                    break;
                }
            }
            let pin = initial["monthly_windows"][task_path]
                .get(window)
                .ok_or(Error("MONTHLY_WINDOW_NOT_FOUND"))?;
            let consumer = consumer.ok_or(Error("CORRUPT_STORE"))?;
            let consumer_command = &initial["task_commands"][task_path];
            // A new native publication can consume an original roots-only
            // workflow. A child selected by that workflow still belongs to
            // its driver, even if no completion is visible in this snapshot.
            if staging && !consumer_command.is_null() {
                return Err(Error("MONTHLY_MATERIALIZATION_CONSUMER_SELECTED"));
            }
            let names = consumer["input_windows"][window]["input_names"]
                .as_array()
                .ok_or(Error("CORRUPT_STORE"))?;
            if staging && names.len() != 2 {
                return Err(Error("MONTHLY_MATERIALIZATION_UNSUPPORTED"));
            }
            let arguments = &command["arguments"];
            let target = effective_partition_from_validated(arguments, task_path, &mut charge)?
                .ok_or(Error("CORRUPT_STORE"))?;
            let admit_copy = |value: &Value| {
                let (bytes, shape) = read_operation::admit_logical_bounds(c, value)?;
                read_operation::step(c, bytes)?;
                // Bound the cloned Value nodes and owned text, without
                // repeatedly constructing an encoded copy of the pin.
                let memory = shape
                    .nodes
                    .checked_mul(256)
                    .and_then(|nodes| bytes.checked_mul(4)?.checked_add(nodes))
                    .ok_or(Error("RESOURCE_LIMIT"))?;
                read_operation::native_owned_memory(c, memory)
            };
            for value in [pin, target] {
                admit_copy(value)?;
            }
            let mut inputs = Vec::new();
            let mut artifacts = Vec::new();
            let mut staged_inputs = BTreeMap::new();
            let mut staged = None;
            for name in names {
                let name = name.as_str().ok_or(Error("CORRUPT_STORE"))?;
                let mapping = MappedDataInput::parse_admitted(
                    &consumer["bindings"][name],
                    limits,
                    &mut charge,
                )?;
                let producer = mapping.producer_task_path();
                let source = effective_partition_from_validated(arguments, producer, &mut charge)?
                    .ok_or(Error("CORRUPT_STORE"))?;
                let producer_command = initial["task_commands"][producer]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?;
                let output = mapping.output_name();
                admit_copy(source)?;
                let text_bytes = name.len()
                    + producer.len()
                    + output.len()
                    + producer_command.len()
                    + mapping.mapping_relation_id().len();
                charge(text_bytes + 512)?;
                // Admit the input row and its bounded command/output IDs.
                read_operation::native_owned_memory(c, 4096 + 4 * text_bytes)?;
                let completion =
                    self.task_completion_proof_at_cut(producer_command, Some(&initial))?;
                let result_id = completion.as_ref().and_then(|receipt| {
                    let selected = &receipt["outputs"][output];
                    selected["result"]["record_id"].as_str().filter(|_| {
                        receipt["execution"] == "SUCCEEDED" && selected["presence"] == "PRESENT"
                    })
                });
                let execution = completion
                    .as_ref()
                    .and_then(|receipt| receipt["execution"].as_str());
                let mut row = object!({
                    "input": name, "producer_task": producer, "producer_output": output,
                    "mapping_relation_id": mapping.mapping_relation_id(),
                    "source_partition": source, "producer_command_id": producer_command,
                    "output": {"state": if result_id.is_some() {"present"} else {"missing"},
                        "execution": execution, "result_id": result_id}
                });
                if binding.is_some() {
                    let receipt = completion
                        .as_ref()
                        .filter(|receipt| {
                            result_id.is_some()
                                && receipt["output_commit"] == "COMMITTED"
                                && receipt["required_outputs"] == "COMPLETE"
                        })
                        .ok_or(Error("MONTHLY_MAPPING_INPUT_NOT_COMMITTED"))?;
                    let arguments = &receipt["command"]["arguments"];
                    if arguments["workflow_id"] != workflow_id
                        || arguments["task_path"] != producer
                        || arguments["partition"] != *source
                    {
                        return Err(Error("INPUT_RESULT_SCOPE_MISMATCH"));
                    }
                    let (proof, artifact) = accepted_input(workspace, receipt, output)?;
                    row["receipt"] = proof;
                    if let Some(artifact) = artifact {
                        artifacts.push((name, artifact));
                    } else if staging {
                        let value = &receipt["outputs"][output]["result"]["payload"]["value"];
                        admit_copy(value)?;
                        staged_inputs.insert(name.to_owned(), MonthlyInput::Inline(value.clone()));
                    }
                }
                inputs.push(row);
            }
            let mut reply = object!({
                "version": 1, "workspace_id": workspace, "workflow_id": workflow_id,
                "workflow_sequence": &initial["committed_sequence"],
                "definition_id": definition_id, "task": task_path, "window": window,
                "target_partition": target, "window_pin": pin, "required_inputs": inputs,
                "execution_authorized": false
            });
            if let Some(binding) = binding {
                let workflow_sequence = initial["committed_sequence"]
                    .as_str()
                    .and_then(|sequence| sequence.parse().ok())
                    .ok_or(Error("CORRUPT_STORE"))?;
                let registry_cut = source_commands::original_partition_cut(
                    c,
                    self.profile,
                    command,
                    definition,
                    workflow_sequence,
                )?;
                let registry_owner = ContextInspection {
                    cut: registry_cut,
                    ..self.context_inspection()
                }
                .summary_fields()?;
                reply["binding_contract"] = "native-monthly-input-v1".into();
                reply["owner_registry_cut"] = object!({
                    "incarnation": registry_owner["incarnation"],
                    "owner_generation": registry_owner["generation"],
                    "sequence": registry_cut.to_string(),
                });
                reply["source_id"] = initial["construction"]["bindings"]["source_id"].clone();
                reply["consumer_command_id"] = consumer_command.clone();
                let pin = identity::blob_digest(&canonical(&reply, self.profile)?);
                if binding.expected_pin.is_some_and(|expected| expected != pin) {
                    return Err(Error("MONTHLY_MAPPING_INPUT_PIN_MISMATCH"));
                }
                reply["binding_pin"] = pin.into();
                let budget = self.profile.limit("staging_bytes")? as u64;
                let mut remaining = if staging {
                    budget.min(MAX_STAGED_INPUT_BYTES)
                } else {
                    budget
                };
                for (name, artifact) in &artifacts {
                    remaining = remaining
                        .checked_sub(artifact.byte_count())
                        .ok_or(Error("RESOURCE_LIMIT"))?;
                    if staging {
                        read_operation::native_owned_memory(c, artifact.byte_count() as usize)?;
                        let bytes = self.stage_local_artifact(artifact, MAX_STAGED_INPUT_BYTES)?;
                        let result_id = reply["required_inputs"]
                            .as_array()
                            .and_then(|inputs| inputs.iter().find(|input| input["input"] == *name))
                            .and_then(|input| input["output"]["result_id"].as_str())
                            .ok_or(Error("CORRUPT_STORE"))?;
                        staged_inputs.insert(
                            (*name).to_owned(),
                            MonthlyInput::File {
                                bytes,
                                result_id: result_id.into(),
                            },
                        );
                    } else {
                        self.verify_local_artifact(artifact)?;
                    }
                }
                if staging {
                    let source = captured_source.ok_or(Error("CORRUPT_STORE"))?;
                    let owner = OwnerStamp {
                        incarnation: registry_owner["incarnation"]
                            .as_str()
                            .ok_or(Error("CORRUPT_STORE"))?
                            .into(),
                        generation: registry_owner["generation"]
                            .as_str()
                            .and_then(|value| value.parse().ok())
                            .ok_or(Error("CORRUPT_STORE"))?,
                    };
                    admit_copy(&reply)?;
                    staged = Some(self.monthly_materialization(
                        &reply,
                        &initial,
                        consumer,
                        source,
                        &owner,
                        registry_cut,
                        staged_inputs,
                    )?);
                }
            }
            self.asset_reader_live()?;
            read_operation::response(self.profile, &reply)?;
            Ok((reply, staged))
        })();
        operation.finish(&self.connection, result)
    }

    #[allow(clippy::too_many_arguments)]
    fn monthly_materialization(
        &self,
        report: &Value,
        initial: &workflows::WorkflowInitialView,
        task: &Value,
        source: VerifiedMonthlySource,
        owner: &OwnerStamp,
        cut: i64,
        inputs: BTreeMap<String, MonthlyInput>,
    ) -> Result<StagedMonthlyMaterialization, Error> {
        use flow_model::{asset, release::AssetCoordinate};
        let unsupported = Error("MONTHLY_MATERIALIZATION_UNSUPPORTED");
        let yaml_id = source.yaml_id.ok_or(unsupported)?;
        let [output] = task["outputs"].as_array().ok_or(unsupported)?.as_slice() else {
            return Err(unsupported);
        };
        let construction = &initial["construction"];
        if inputs.len() != 2
            || inputs
                .values()
                .filter(|value| matches!(value, MonthlyInput::File { .. }))
                .count()
                != 1
            || task["bindings"]
                .as_object()
                .map_or(0, |bindings| bindings.len())
                != inputs.len()
            || task["input_windows"]
                .as_object()
                .map_or(0, |windows| windows.len())
                != 1
            || *output
                != object!({
                    "name": "result", "codec": "json", "codec_version": "1",
                    "managed": true, "optional": false, "schema_id": null,
                })
            || construction["command"]["arguments"]["prepared_project"] != true
            || !source
                .root
                .bytes()
                .starts_with(flow_model::prepared_project::PREFIX.as_bytes())
            || task["implementation"]["kind"] != "python"
            || task["implementation"]["environment_id"]
                != construction["bindings"]["environment_id"]
            || task["effect_contract"]["kind"] != "OPAQUE"
            || task["resources"]["external"] != object!({})
            || task["required_validator_ids"] != object!([])
            || !task["continuation_contract_id"].is_null()
            || !task["branch_contract_id"].is_null()
            || !construction["command"]["arguments"]["secret_grants"].is_null()
            || !construction["command"]["arguments"]["driver_resources"].is_null()
        {
            return Err(unsupported);
        }
        let implementation = &task["implementation"];
        let descriptor = &construction["implementation_descriptor"];
        let callable =
            object!({"module": implementation["module"], "qualname": implementation["qualname"]});
        flow_model::prepared_identity::verify_callable(descriptor, &callable)?;
        let limits = self.profile.limits;
        let declarations = asset::declarations(&construction["definition"]["payload"], limits)?;
        let mut declarations = declarations
            .into_iter()
            .filter(|asset| report["task"] == asset.task_path);
        let declaration = declarations.next().ok_or(unsupported)?;
        if declaration.output_name != "result" || declarations.next().is_some() {
            return Err(unsupported);
        }
        let selection = PartitionSelection::parse(&report["target_partition"], limits)?;
        if selection.time_axis_binding_id().is_none() {
            return Err(unsupported);
        }
        let partition = resolve_selection(&self.connection, self.profile, owner, cut, &selection)?;
        let partition_key = partition.runtime_key(limits)?;
        let coordinate = AssetCoordinate {
            asset_key_id: identity::content_id("asset_key", &object!(declaration.key), limits)?,
            scope: declaration.scope.clone(),
            partition: Some(partition.into_coordinate()),
        };
        let construction_owner = OwnerStamp {
            incarnation: construction["incarnation"]
                .as_str()
                .ok_or(unsupported)?
                .into(),
            generation: construction["owner_generation"]
                .as_str()
                .and_then(|s| s.parse().ok())
                .ok_or(unsupported)?,
        };
        let environment = context_records::read(
            &self.connection,
            self.profile,
            &construction_owner,
            construction["committed_sequence"]
                .as_str()
                .and_then(|s| s.parse().ok())
                .ok_or(unsupported)?,
            implementation["environment_id"]
                .as_str()
                .ok_or(unsupported)?,
            context_records::Kind::Environment,
        )?;
        let dependencies = environment["payload"]["dependency_files"]
            .as_array()
            .ok_or(unsupported)?;
        let dependency_digest = |path: &str| {
            dependencies
                .iter()
                .find(|file| file["path"] == path)
                .and_then(|file| file["digest"].as_str())
                .ok_or(unsupported)
        };
        let arguments = &construction["command"]["arguments"];
        StagedMonthlyMaterialization::from_verified(
            report,
            source.root,
            object!({
                "definition": implementation, "prepared": descriptor, "yaml_source": yaml_id,
                "configuration": task["configuration"],
                "interpreter": arguments["interpreter"], "cwd": arguments["cwd"],
                "interpreter_digest": environment["payload"]["interpreter_digest"],
                "abi": environment["payload"]["abi"],
                "sdk_digest": dependency_digest("builtin:flow_sdk/bundle-v1")?,
                "executor_digest": dependency_digest("builtin:rustflow_worker/task.py")?,
            }),
            declaration,
            coordinate,
            partition_key,
            output.clone(),
            inputs,
            limits,
        )
    }

    /// Passive authenticated monthly boundary facts, without task/validator code.
    pub fn monthly_calendar_windows(&self, input: &Value) -> Result<Value, Error> {
        let operation = self.read_operation()?;
        let result = (|| {
            self.asset_reader_live()?;
            flow_model::value::exact_fields(
                input
                    .as_object()
                    .ok_or(Error("INVALID_TIME_WINDOW_QUERY"))?,
                &["workflow_id"],
            )?;
            let id = input["workflow_id"]
                .as_str()
                .ok_or(Error("INVALID_TIME_WINDOW_QUERY"))?;
            let (initial, _) = self.monthly_workflow(id, false)?;
            let pins = initial
                .get("monthly_windows")
                .expect("validated monthly workflow");
            read_operation::copy_value(&self.connection, self.profile, pins, 0)?;
            let reply = object!({"workflow_id":id,"monthly_windows":pins,"authority":"RETAINED_NATIVE_MONTHLY_WINDOWS",
                "execution_authorized":false});
            read_operation::response(self.profile, &reply)?;
            Ok(reply)
        })();
        operation.finish(&self.connection, result)
    }

    fn monthly_workflow(
        &self,
        id: &str,
        verify_construction_sources: bool,
    ) -> Result<
        (
            workflows::WorkflowInitialView,
            Option<VerifiedMonthlySource>,
        ),
        Error,
    > {
        valid_intent(id)?;
        read_operation::bind_root(&self.connection, self.profile, &self._root)?;
        let initial = workflows::initial(&self.connection, self.profile, id)?
            .ok_or(Error("WORKFLOW_NOT_FOUND"))?;
        if initial["committed_sequence"]
            .as_str()
            .and_then(|n| n.parse::<i64>().ok())
            .is_none_or(|seq| seq > self.cut)
        {
            return Err(Error("CONTEXT_NOT_AT_CUT"));
        }
        if initial.get("monthly_windows").is_none() {
            return Err(Error("MONTHLY_WINDOWS_NOT_FOUND"));
        }
        let owner = OwnerStamp {
            incarnation: initial["incarnation"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?
                .to_owned(),
            generation: initial["owner_generation"]
                .as_str()
                .and_then(|n| n.parse().ok())
                .ok_or(Error("CORRUPT_STORE"))?,
        };
        if verify_construction_sources {
            // Reopen the inputs of the committed construction, including any
            // captured YAML resource in its source map. A verified root bundle
            // alone does not prove that its separately retained sources exist.
            let construction = initial.construction_proof()?;
            let captures = constructions::verify_construction_inputs(
                &self.connection,
                &self._root,
                self.profile,
                &owner,
                &construction,
            )?;
            let mut captures = captures.into_iter();
            let root = captures.next().ok_or(Error("SOURCE_BINDING_MISMATCH"))?;
            let yaml_id = captures
                .find(|capture| capture.record()["payload"]["language"] == "yaml")
                .and_then(|capture| capture.record()["record_id"].as_str().map(str::to_owned));
            constructions::verify_prepared_capture(
                &self.connection,
                self.profile,
                &root,
                &construction["implementation_descriptor"],
            )?;
            return Ok((initial, Some(VerifiedMonthlySource { root, yaml_id })));
        }
        let source = context_records::read(
            &self.connection,
            self.profile,
            &owner,
            self.cut,
            initial["construction"]["bindings"]["source_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?,
            context_records::Kind::SourceSnapshot,
        )?;
        let source_bytes = source["payload"]["byte_count"]
            .as_str()
            .and_then(|n| n.parse::<usize>().ok())
            .ok_or(Error("CORRUPT_STORE"))?;
        read_operation::step(
            &self.connection,
            source_bytes
                .checked_mul(4)
                .and_then(|n| n.checked_add(512))
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        source_capture::read_bytes(
            &self._root,
            source.into_owned(&self.connection)?,
            self.profile,
            source_capture_budget(self.profile)?,
        )?;
        Ok((initial, None))
    }

    pub fn partition_time_window(&self, input: &Value) -> Result<Value, Error> {
        let operation = self.read_operation()?;
        let result = (|| {
            self.asset_reader_live()?;
            let mut charge = |n| read_operation::step(&self.connection, n);
            let query = TimeWindowQuery::parse(input, self.profile.limits, &mut charge)?;
            let header = self.summary_fields()?;
            let owner = OwnerStamp {
                incarnation: header["incarnation"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?
                    .to_owned(),
                generation: header["generation"]
                    .as_str()
                    .and_then(|s| s.parse().ok())
                    .ok_or(Error("CORRUPT_STORE"))?,
            };
            let resolved = resolve_window(
                &self.connection,
                self.profile,
                &owner,
                self.cut,
                &query,
                false,
            )?;
            let axis = resolved.axis();
            let record = &resolved.record;
            let space = &resolved.space;
            let calendar = &resolved.calendar;
            let intervals = &resolved.intervals;
            let subset = &resolved.subset;
            // Whole reply structure, not just the independently admitted
            // intervals and subset, must fit before constructing its JSON tree.
            let nodes = intervals
                .len()
                .checked_mul(4)
                .and_then(|n| n.checked_add(subset.member_indices().len()))
                .and_then(|n| n.checked_add(24))
                .ok_or(Error("RESOURCE_LIMIT"))?;
            let depth = if intervals.is_empty() && subset.member_indices().is_empty() {
                2
            } else {
                3
            };
            if nodes > self.profile.limits.nodes || depth > self.profile.limits.depth {
                return Err(Error("RESOURCE_LIMIT"));
            }
            let text_bytes = [
                query.axis_binding_id,
                space.id(),
                axis,
                calendar.contract_id(),
                calendar.source_digest(),
            ]
            .iter()
            .try_fold(0usize, |sum, text| {
                sum.checked_add(text.len()).ok_or(Error("RESOURCE_LIMIT"))
            })?;
            // Admit projection construction and copied strings/indices before
            // allocating JSON objects. Serialization/response bounds stay separate.
            charge(
                text_bytes
                    .checked_mul(6)
                    .and_then(|n| {
                        intervals
                            .len()
                            .checked_mul(256)
                            .and_then(|s| n.checked_add(s))
                    })
                    .and_then(|n| {
                        subset
                            .member_indices()
                            .len()
                            .checked_mul(32)
                            .and_then(|s| n.checked_add(s))
                    })
                    .and_then(|n| n.checked_add(2048))
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            let calendar_selection = if intervals.is_empty() {
                "NO_UTC_CANDIDATES"
            } else {
                "HAS_UTC_INTERVALS"
            };
            let mut projected = Vec::with_capacity(intervals.len());
            for interval in &resolved.intervals {
                projected.push(object!({"start_utc":interval.start_utc.to_string(),
                    "end_utc":interval.end_utc.to_string(),"offset_seconds":interval.offset_seconds.to_string()}));
            }
            let mut data = object!({"axis_binding_id":query.axis_binding_id,"space_revision_id":space.id(),
                "axis":axis,"calendar_contract_id":calendar.contract_id(),"source_digest":calendar.source_digest(),
                "start_utc":record["payload"]["start_utc"],"end_utc":record["payload"]["end_utc"],
                "grain":query.grain.as_str(),
                "anchor_local_seconds":query.anchor_local_seconds.to_string(),"preceding_grains":query.preceding_grains.to_string(),
                "window_start_local":query.window.start().to_string(),"window_end_local":query.window.end().to_string(),
                "calendar_selection":calendar_selection,"utc_intervals":null,"subset":subset,
                "read_cut":self.cut.to_string(),"authority":"REGISTERED_TIME_WINDOW_PREVIEW",
                "workflow_consumption":"NOT_INFERRED","completeness":"NOT_EVALUATED",
                "native_checks":"NOT_RUN","publication":"NOT_PUBLISHED"});
            data["utc_intervals"] = Value::Array(projected);
            self.asset_reader_live()?;
            read_operation::response(self.profile, &data)?;
            Ok(data)
        })();
        operation.finish(&self.connection, result)
    }
}
