//! Asset records share the existing fenced immutable registry and native Results.
//! Registration/materialization is not check acceptance or publication.
use super::*;

#[cfg(any(test, feature = "exact-upstream-reader"))]
#[path = "exact_upstream.rs"]
pub(super) mod exact_upstream;

#[cfg(test)]
#[path = "materialization_handoff_controls.rs"]
pub(super) mod handoff_controls;

#[cfg(test)]
pub(super) fn handoff_controls_check(
    store: &mut Store<'_>,
    binding: &str,
    command: &str,
    record: &Value,
) {
    handoff_controls::check(store, binding, command, record);
}
use flow_model::asset::{self, AssetKind, AssetPayload, AssetTarget, OutputUnit, VirtualMeaning};
use std::collections::{BTreeMap, BTreeSet};

/// Immediate native preparation, not authority for caller-supplied records.
/// The operation borrow prevents finishing it while this handoff is live.
pub(super) struct PreparedMaterialization<'op, 'profile> {
    item: AssetPayload,
    record: Value,
    owner: OwnerStamp,
    cut: i64,
    profile: &'profile OperationalProfile,
    operation: &'op read_operation::Operation,
}

impl<'op, 'profile> PreparedMaterialization<'op, 'profile> {
    #[allow(clippy::too_many_arguments)]
    fn new(
        c: &Connection,
        p: &'profile OperationalProfile,
        owner: &OwnerStamp,
        cut: i64,
        binding: &str,
        command: &str,
        metadata: &Value,
        operation: &'op read_operation::Operation,
    ) -> Result<Self, Error> {
        operation.check(c)?;
        let item = AssetPayload::Materialization(materialization(
            c, p, owner, cut, binding, command, metadata,
        )?);
        let record = item.record(p.limits)?;
        operation.check(c)?;
        Ok(Self {
            item,
            record,
            owner: owner.clone(),
            cut,
            profile: p,
            operation,
        })
    }

    pub(super) fn record(&self) -> &Value {
        &self.record
    }

    pub(super) fn validate_closure(
        &self,
        c: &Connection,
        p: &OperationalProfile,
        owner: &OwnerStamp,
        cut: i64,
        item: &AssetPayload,
    ) -> Result<(), Error> {
        self.operation.check(c)?;
        if owner != &self.owner {
            return Err(Error("STALE_OWNER"));
        }
        if cut != self.cut {
            return Err(Error("CONTEXT_NOT_AT_CUT"));
        }
        if !std::ptr::eq(p, self.profile) {
            return Err(Error("PROFILE_CONFLICT"));
        }
        let (AssetPayload::Materialization(expected), AssetPayload::Materialization(candidate)) =
            (&self.item, item)
        else {
            return Err(Error("ASSET_RECORD_KIND_MISMATCH"));
        };
        // Admit the complete retained wire tree and a proportional full typed
        // comparison. Equality covers all fields, whole maps and metadata; it
        // does not authenticate metadata as external provenance.
        let bytes = read_operation::admit_logical(c, &self.record)?;
        read_operation::step(c, bytes)?;
        if candidate != expected {
            return Err(Error("MATERIALIZATION_PROVENANCE_MISMATCH"));
        }
        walk_asset_references(c, p, owner, cut, item)
    }
}

#[cfg(test)]
thread_local! {
    static MATERIALIZATION_DERIVATIONS: std::cell::RefCell<BTreeMap<String, usize>> =
        const { std::cell::RefCell::new(BTreeMap::new()) };
}

#[cfg(test)]
pub(super) fn take_materialization_derivation_probe(command: &str) -> usize {
    MATERIALIZATION_DERIVATIONS.with(|counts| counts.borrow_mut().remove(command).unwrap_or(0))
}

#[cfg(test)]
thread_local! {
    static COLLECTION_CONSUMPTIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(super) fn take_collection_consumption_probe() -> usize {
    COLLECTION_CONSUMPTIONS.with(|count| count.replace(0))
}

#[derive(Clone, Copy)]
enum DependencyView<'a> {
    All,
    Identity,
    Matching(&'a Value),
}

pub(super) fn domain(id: &str) -> Result<&'static str, Error> {
    asset::DOMAINS
        .iter()
        .copied()
        .find(|domain| id.starts_with(&format!("{domain}:sha256:")))
        .ok_or(Error("INVALID_ASSET_REFERENCE"))
}

fn read(
    c: &Connection,
    profile: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    id: &str,
) -> Result<read_operation::ReadValue, Error> {
    context_records::read(
        c,
        profile,
        owner,
        cut,
        id,
        context_records::Kind::Asset(domain(id)?),
    )
}

/// Internal record preparation has document/work bounds, independently of any
/// public full-record inspection projection's response size.
pub(super) fn prepared_record(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    id: &str,
) -> Result<read_operation::ReadValue, Error> {
    let record = registered_view(c, p, owner, cut, id)?;
    read_operation::copy_value(c, p, &record, 0)?;
    Ok(record)
}

/// Verified immutable wire view for consumers that do not reconstruct another
/// owned typed payload. Keep decode/identity work admission, but charge owned
/// preparation only when the caller actually performs that proportional copy.
pub(super) fn registered_view(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    id: &str,
) -> Result<read_operation::ReadValue, Error> {
    read_operation::step(c, 1)?;
    if id.len() > 256 {
        return Err(Error("INVALID_ASSET_REFERENCE"));
    }
    let kind = domain(id)?;
    // The immutable body loader admits actual decode/identity work. Contextual
    // proof reuse does not manufacture another proportional decode/copy.
    let record = context_records::read_asset_view(c, p, owner, cut, id, kind)?;
    Ok(record)
}

fn payload(
    c: &Connection,
    profile: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    id: &str,
) -> Result<AssetPayload, Error> {
    asset::parse_record(&*read(c, profile, owner, cut, id)?, profile.limits)
}

pub(super) fn native_result(
    c: &Connection,
    p: &OperationalProfile,
    cut: i64,
    id: &str,
) -> Result<Value, Error> {
    asset::content_ref(id, "result")?;
    let command: Option<String> = c.query_row(
        "SELECT command_id FROM task_output_slots WHERE result_id=?1 AND presence='PRESENT' AND committed_sequence<=?2 ORDER BY committed_sequence,command_id,output_name LIMIT 1",
        params![id, cut], |row| row.get(0),
    ).optional().map_err(db_error)?;
    let command = command.ok_or(Error("NATIVE_ASSET_RESULT_NOT_FOUND"))?;
    let completion =
        task_completions::read(c, p, &command)?.ok_or(Error("TASK_COMPLETION_NOT_FOUND"))?;
    if completion["committed_sequence"]
        .as_str()
        .and_then(|s| s.parse::<i64>().ok())
        .is_none_or(|seq| seq > cut)
    {
        return Err(Error("CONTEXT_NOT_AT_CUT"));
    }
    completion["outputs"]
        .as_object()
        .ok_or(Error("CORRUPT_STORE"))?
        .values()
        .find(|slot| slot["presence"] == "PRESENT" && slot["result"]["record_id"] == id)
        .map(|slot| slot["result"].clone())
        .ok_or(Error("CORRUPT_STORE"))
}

fn materialization(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    binding_id: &str,
    command: &str,
    metadata: &Value,
) -> Result<asset::MaterializationRecord, Error> {
    Ok(derive_materialization(
        c,
        p,
        owner,
        cut,
        binding_id,
        command,
        metadata,
        DependencyView::Identity,
    )?
    .record)
}

struct DerivedMaterialization {
    record: asset::MaterializationRecord,
    provenance: Option<Value>,
}

#[allow(clippy::too_many_arguments)]
fn derive_materialization(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    binding_id: &str,
    command: &str,
    metadata: &Value,
    dependency_view: DependencyView<'_>,
) -> Result<DerivedMaterialization, Error> {
    #[cfg(test)]
    MATERIALIZATION_DERIVATIONS.with(|counts| {
        *counts.borrow_mut().entry(command.to_owned()).or_default() += 1;
    });
    let AssetPayload::Binding(binding) = payload(c, p, owner, cut, binding_id)? else {
        return Err(Error("ASSET_RECORD_KIND_MISMATCH"));
    };
    let AssetTarget::Produced {
        producer_binding_id,
        output,
    } = &binding.target
    else {
        return Err(Error("ASSET_HAS_NO_NATIVE_PRODUCER"));
    };
    let AssetPayload::Producer(producer) = payload(c, p, owner, cut, producer_binding_id)? else {
        return Err(Error("ASSET_RECORD_KIND_MISMATCH"));
    };
    let completed =
        task_completions::read(c, p, command)?.ok_or(Error("TASK_COMPLETION_NOT_FOUND"))?;
    let admission = runtime_admissions::load(c, p, command)?.ok_or(Error("TASK_NOT_ADMITTED"))?;
    let scope = &admission["context"]["workflow_scope"];
    if scope.is_null() && producer.subset_capability == asset::SubsetCapability::TaskAncestorClosed
    {
        return Err(Error("PRODUCER_SELECTION_MISMATCH"));
    }
    if !scope.is_null() {
        let mut planned = BTreeSet::new();
        let units = scope["plan"]["payload"]["units"]
            .as_array()
            .ok_or(Error("CORRUPT_STORE"))?;
        for unit in units {
            let path = unit["unit"]["task_path"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?;
            read_operation::step(
                c,
                (path.len() + 16)
                    .checked_mul(2 + units.len().max(1).ilog2() as usize)
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            planned.insert(path);
        }
        if planned
            .into_iter()
            .ne(producer.execution_task_paths.iter().map(String::as_str))
        {
            return Err(Error("PRODUCER_SELECTION_MISMATCH"));
        }
    }
    let partition = partition_domains::resolve(c, p, owner, cut, &admission["command"])?;
    if binding.partition.is_some() && partition.is_none() {
        return Err(Error("PARTITION_EXECUTION_NOT_BOUND"));
    }
    if binding.partition.as_ref() != partition.as_ref().map(|partition| partition.coordinate()) {
        return Err(Error("PARTITION_BINDING_MISMATCH"));
    }
    if completed["execution"] != "SUCCEEDED"
        || completed["shutdown"] != "QUIESCENT"
        || completed["command"]["arguments"]["task_path"] != output.task_path
        || admission["context"]["definition_id"] != producer.definition_id
        || admission["context"]["environment_id"] != producer.environment_id
        || completed["committed_sequence"]
            .as_str()
            .and_then(|s| s.parse::<i64>().ok())
            .is_none_or(|seq| seq > cut)
    {
        return Err(Error("MATERIALIZATION_PRODUCER_MISMATCH"));
    }
    let slot = &completed["outputs"][&output.output_name];
    if slot["presence"] != "PRESENT" {
        return Err(Error("ASSET_OUTPUT_NOT_PRESENT"));
    }
    let result_id = slot["result"]["record_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?
        .to_owned();
    // The exact producer's verified completion authenticates this named output
    // and its native Result/storage evidence. A second Result-global lookup can
    // select an unrelated equal-Result producer and adds no independent proof.
    let consumed = materialization_consumption(c, p, owner, cut, &admission, dependency_view)?;
    Ok(DerivedMaterialization {
        record: asset::MaterializationRecord {
            asset_key_id: binding.asset_key_id,
            asset_definition_id: binding.asset_definition_id,
            asset_binding_id: binding_id.to_owned(),
            producer_binding_id: producer_binding_id.clone(),
            scope: binding.scope,
            partition: binding.partition,
            result_id,
            producer_command_id: command.to_owned(),
            producer_attempt_id: completed["attempt_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?
                .to_owned(),
            definition_id: producer.definition_id,
            environment_id: producer.environment_id,
            consumed_result_ids: consumed.results,
            consumed_collections: consumed.collections,
            metadata: metadata.clone(),
        },
        provenance: consumed.provenance,
    })
}

/// Derive dependency syntax only from the producer's authenticated admission.
/// Collection dependencies additionally require the committed asset-consumption
/// capability; collection DATA alone does not authorize this native join.
struct MaterializationConsumption {
    results: BTreeMap<String, String>,
    collections: BTreeMap<String, asset::CollectionConsumption>,
    provenance: Option<Value>,
}

fn materialization_consumption(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    admission: &Value,
    dependency_view: DependencyView<'_>,
) -> Result<MaterializationConsumption, Error> {
    let expected = admission["context"]["input_provenance"]
        .as_object()
        .ok_or(Error("CORRUPT_STORE"))?;
    let mut results = BTreeMap::new();
    let mut collections = BTreeMap::new();
    if admission["command"]["arguments"]
        .get("input_collections")
        .is_none()
    {
        // Keep historical singleton-only derivation and canonical bytes intact.
        for (name, input) in expected {
            read_operation::step(c, 1)?;
            results.insert(
                name.clone(),
                input["result_id"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?
                    .to_owned(),
            );
        }
        return Ok(MaterializationConsumption {
            results,
            collections,
            provenance: None,
        });
    }
    let input_cut = admission["context"]["read_cut"]
        .as_str()
        .and_then(|text| text.parse::<i64>().ok())
        .filter(|sequence| *sequence >= 0 && *sequence <= cut)
        .ok_or(Error("CORRUPT_STORE"))?;
    let definition_id = admission["context"]["definition_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let definition = context_records::read(
        c,
        p,
        owner,
        input_cut,
        definition_id,
        context_records::Kind::Definition,
    )?;
    let task = expansion_children::task_view_for_command(c, p, &admission["command"], &definition)?;
    // Compare every retained proof at its original admission cut, without
    // constructing worker payload lists or accepting a caller's metadata.
    let provenance = match dependency_view {
        DependencyView::All => Some(data_inputs::inspect_all_provenance(
            c,
            p,
            &admission["command"],
            &definition,
            task.as_ref(),
            input_cut,
            &admission["context"]["input_provenance"],
        )?),
        DependencyView::Matching(source) => Some(data_inputs::inspect_provenance(
            c,
            p,
            &admission["command"],
            &definition,
            task.as_ref(),
            input_cut,
            &admission["context"]["input_provenance"],
            Some(source),
        )?),
        DependencyView::Identity => {
            data_inputs::inspect_provenance(
                c,
                p,
                &admission["command"],
                &definition,
                task.as_ref(),
                input_cut,
                &admission["context"]["input_provenance"],
                None,
            )?;
            None
        }
    };
    let bindings = task.as_ref()["bindings"]
        .as_object()
        .ok_or(Error("CORRUPT_STORE"))?;
    for (name, binding) in bindings {
        let kind = binding["kind"].as_str().ok_or(Error("CORRUPT_STORE"))?;
        if kind != "output" && kind != "collection" {
            continue;
        }
        let proof = expected.get(name).ok_or(Error("INPUT_RESULT_MISMATCH"))?;
        read_operation::step(c, name.len() + 1)?;
        if kind == "output" {
            let result_id = proof["result_id"].as_str().ok_or(Error("CORRUPT_STORE"))?;
            read_operation::step(c, result_id.len())?;
            results.insert(name.clone(), result_id.to_owned());
        } else {
            let dependency = collection_consumption(
                c,
                p,
                proof,
                &admission["command"]["arguments"]["input_collections"][name],
            )?;
            collections.insert(name.clone(), dependency);
        }
    }
    if results.len().checked_add(collections.len()) != Some(expected.len()) {
        return Err(Error("INPUT_RESULT_MISMATCH"));
    }
    Ok(MaterializationConsumption {
        results,
        collections,
        provenance,
    })
}

// Adapt only after the shared DATA validator authenticates the complete map.
// This portable wrapper neither authenticates membership nor grants permission.
fn collection_consumption(
    c: &Connection,
    p: &OperationalProfile,
    proof: &Value,
    reference: &Value,
) -> Result<asset::CollectionConsumption, Error> {
    #[cfg(test)]
    COLLECTION_CONSUMPTIONS.with(|count| count.set(count.get() + 1));
    if !expansion_families::capability(c, p, crate::storage_format::ASSET_COLLECTION_CONSUMPTION)? {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    let reference = flow_model::collection_input::CollectionReference::parse_with_meter(
        reference,
        p.limits,
        &mut |units| read_operation::step(c, units).map_err(|error| flow_model::Error(error.0)),
    )?;
    let text = |field: &str| proof[field].as_str().ok_or(Error("CORRUPT_STORE"));
    asset::CollectionConsumption::new_with_meter(
        text("workflow_id")?,
        text("run_id")?,
        text("producer_task_path")?,
        reference,
        p.limits,
        &mut |units| read_operation::step(c, units).map_err(|error| flow_model::Error(error.0)),
    )
    .map_err(|error| Error(error.0))
}

pub(super) fn observed_partition(
    c: &Connection,
    coordinate: Option<asset::PartitionCoordinate>,
) -> Result<Value, Error> {
    match coordinate {
        Some(coordinate) => {
            read_operation::step(c, coordinate.values.len() + 2)?;
            let mut fields = serde_json::Map::new();
            fields.insert(
                "space_revision_id".into(),
                Value::String(coordinate.space_revision_id),
            );
            fields.insert(
                "values".into(),
                Value::Object(coordinate.values.into_iter().collect()),
            );
            Ok(Value::Object(fields))
        }
        None => Ok(Value::Null),
    }
}

pub(super) fn validate_partition_membership(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    partition: &asset::PartitionCoordinate,
) -> Result<(), Error> {
    let AssetPayload::Partitions(space) = payload(c, p, owner, cut, &partition.space_revision_id)?
    else {
        return Err(Error("ASSET_RECORD_KIND_MISMATCH"));
    };
    partition_domains::membership::validate_space_at(
        c,
        p,
        owner,
        cut,
        &partition.space_revision_id,
        &space,
    )?;
    if !space.members.contains(&partition.values) {
        return Err(Error("PARTITION_NOT_IN_SPACE"));
    }
    Ok(())
}

pub(super) fn validate_references(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    item: &AssetPayload,
) -> Result<(), Error> {
    let get = |id: &str| payload(c, p, owner, cut, id);
    let definition = |id: &str, key: &str| -> Result<asset::AssetDefinition, Error> {
        let AssetPayload::Definition(value) = get(id)? else {
            return Err(Error("ASSET_RECORD_KIND_MISMATCH"));
        };
        if value.asset_key_id != key {
            return Err(Error("ASSET_DEFINITION_KEY_MISMATCH"));
        }
        Ok(value)
    };
    match item {
        AssetPayload::Key(_) => (),
        AssetPayload::Partitions(space) => {
            partition_domains::membership::validate_space(c, p, owner, cut, space)?
        }
        AssetPayload::Membership(revision) => {
            partition_domains::membership::validate_revision(c, p, owner, cut, revision)?
        }
        AssetPayload::TimeAxis(binding) => {
            let fields = binding.fields(p.limits, &mut |n| read_operation::step(c, n))?;
            partition_domains::time_axis::compile(c, p, owner, cut, &fields)?;
        }
        AssetPayload::Mapping(mapping) => {
            let source = partition_domains::pinned_space(
                c,
                p,
                owner,
                cut,
                mapping.source_space_revision_id(),
            )?;
            let target = partition_domains::pinned_space(
                c,
                p,
                owner,
                cut,
                mapping.target_space_revision_id(),
            )?;
            mapping.validate_membership(&source, &target, p.limits, &mut |amount| {
                read_operation::step(c, amount)
            })?;
        }
        AssetPayload::Definition(value) => {
            if !matches!(get(&value.asset_key_id)?, AssetPayload::Key(_)) {
                return Err(Error("ASSET_RECORD_KIND_MISMATCH"));
            }
            for input in &value.inputs {
                get(&input.asset_key_id)?;
            }
            if let Some(id) = &value.partition_space_id {
                get(id)?;
            }
        }
        AssetPayload::Producer(value) => {
            let record = context_records::read(
                c,
                p,
                owner,
                cut,
                &value.definition_id,
                context_records::Kind::Definition,
            )?;
            definition::validate_graph(&record, p)?;
            context_records::read(
                c,
                p,
                owner,
                cut,
                &value.environment_id,
                context_records::Kind::Environment,
            )?;
            let mut tasks = Vec::new();
            let mut outputs = Vec::new();
            let mut scopes = BTreeSet::new();
            let mut opaque = false;
            let subset = if value.subset_capability == asset::SubsetCapability::TaskAncestorClosed {
                let mut targets = Vec::new();
                for path in &value.execution_task_paths {
                    read_operation::step(c, path.len() + 64)?;
                    targets.push(object!({"task_path":path,"output_name":null}));
                }
                let targets = Value::Array(targets);
                let selected = flow_model::workflow_selection::resolve(
                    &record,
                    Some(&targets),
                    p.limits,
                    p.limit("parser_work")?,
                    &mut |n| read_operation::step(c, n),
                )?;
                if selected
                    .iter()
                    .copied()
                    .ne(value.execution_task_paths.iter().map(String::as_str))
                {
                    return Err(Error("PRODUCER_SELECTION_NOT_CLOSED"));
                }
                Some(selected)
            } else {
                None
            };
            for task in record["payload"]["tasks"]
                .as_array()
                .ok_or(Error("CORRUPT_STORE"))?
            {
                read_operation::step(c, 1)?;
                let path = task["path"].as_str().ok_or(Error("CORRUPT_STORE"))?;
                if subset
                    .as_ref()
                    .is_some_and(|selected| !selected.contains(path))
                {
                    continue;
                }
                tasks.push(path.to_owned());
                if task["implementation"]["environment_id"] != value.environment_id {
                    return Err(Error("ASSET_PRODUCER_ENVIRONMENT_MISMATCH"));
                }
                for output in task["outputs"].as_array().ok_or(Error("CORRUPT_STORE"))? {
                    read_operation::step(c, 1)?;
                    outputs.push(OutputUnit {
                        task_path: path.to_owned(),
                        output_name: output["name"]
                            .as_str()
                            .ok_or(Error("CORRUPT_STORE"))?
                            .to_owned(),
                    });
                }
                if let Some(scope) = task["effect_contract"]["scope_id"].as_str() {
                    scopes.insert(scope.to_owned());
                } else if task["effect_contract"]["kind"] == "OPAQUE" {
                    opaque = true;
                }
            }
            tasks.sort();
            outputs.sort();
            if value.execution_task_paths != tasks
                || value.execution_footprint != outputs
                || value.effect_scope_ids != scopes.into_iter().collect::<Vec<_>>()
                || value.unscoped_effects != opaque
            {
                return Err(Error("PRODUCER_FOOTPRINT_MISMATCH"));
            }
            let declarations = asset::declarations(&record["payload"], p.limits)?;
            if !declarations.is_empty() {
                let selected: BTreeSet<_> = value
                    .outputs
                    .iter()
                    .map(|output| output.output.task_path.as_str())
                    .collect();
                let mut expected = BTreeMap::new();
                for declaration in declarations {
                    read_operation::step(c, 1)?;
                    if selected.contains(declaration.task_path.as_str())
                        && declaration.producer_name == value.producer_name
                        && declaration.scope == value.scope
                    {
                        let key = AssetPayload::Key(declaration.key).record(p.limits)?;
                        expected.insert(
                            key["record_id"]
                                .as_str()
                                .ok_or(Error("INVALID_RECORD"))?
                                .to_owned(),
                            OutputUnit {
                                task_path: declaration.task_path,
                                output_name: declaration.output_name,
                            },
                        );
                    }
                }
                if expected.len() != value.outputs.len()
                    || value
                        .outputs
                        .iter()
                        .any(|output| expected.get(&output.asset_key_id) != Some(&output.output))
                {
                    return Err(Error("PRODUCER_DECLARATION_MISMATCH"));
                }
            }
            for output in &value.outputs {
                let declared = definition(&output.asset_definition_id, &output.asset_key_id)?;
                if declared.kind != AssetKind::Managed
                    || !declared.producer_names.contains(&value.producer_name)
                {
                    return Err(Error("UNDECLARED_ASSET_PRODUCER"));
                }
            }
        }
        AssetPayload::Binding(value) => {
            let declared = definition(&value.asset_definition_id, &value.asset_key_id)?;
            if declared.partition_space_id.as_deref()
                != value
                    .partition
                    .as_ref()
                    .map(|part| part.space_revision_id.as_str())
            {
                return Err(Error("ASSET_PARTITION_SPACE_MISMATCH"));
            }
            if let Some(partition) = &value.partition {
                validate_partition_membership(c, p, owner, cut, partition)?;
            }
            match &value.target {
                AssetTarget::Produced {
                    producer_binding_id,
                    output,
                } => {
                    let AssetPayload::Producer(producer) = get(producer_binding_id)? else {
                        return Err(Error("ASSET_RECORD_KIND_MISMATCH"));
                    };
                    if declared.kind != AssetKind::Managed
                        || producer.scope != value.scope
                        || !producer.outputs.iter().any(|item| {
                            item.asset_key_id == value.asset_key_id
                                && item.asset_definition_id == value.asset_definition_id
                                && item.output == *output
                        })
                    {
                        return Err(Error("ASSET_PRODUCER_BINDING_MISMATCH"));
                    }
                }
                AssetTarget::External {
                    external_data_ref_id,
                } => {
                    let AssetPayload::External(reference) = get(external_data_ref_id)? else {
                        return Err(Error("ASSET_RECORD_KIND_MISMATCH"));
                    };
                    if declared.kind != AssetKind::External
                        || reference.account_scope != value.scope.account_scope
                        || reference.resource_scope != value.scope.resource_scope
                    {
                        return Err(Error("EXTERNAL_ASSET_SCOPE_MISMATCH"));
                    }
                }
                AssetTarget::Virtual {
                    virtual_definition_id,
                } => {
                    let AssetPayload::Virtual(virtual_definition) = get(virtual_definition_id)?
                    else {
                        return Err(Error("ASSET_RECORD_KIND_MISMATCH"));
                    };
                    if declared.kind != AssetKind::Virtual
                        || virtual_definition.asset_key_id != value.asset_key_id
                        || virtual_definition.asset_definition_id != value.asset_definition_id
                        || virtual_definition.scope != value.scope
                    {
                        return Err(Error("VIRTUAL_ASSET_SCOPE_MISMATCH"));
                    }
                }
            }
        }
        AssetPayload::Materialization(value) => {
            if materialization(
                c,
                p,
                owner,
                cut,
                &value.asset_binding_id,
                &value.producer_command_id,
                &value.metadata,
            )? != *value
            {
                return Err(Error("MATERIALIZATION_PROVENANCE_MISMATCH"));
            }
        }
        AssetPayload::External(value) => {
            if let Some(result) = &value.native_result_id {
                native_result(c, p, cut, result)?;
            }
        }
        AssetPayload::Virtual(value) => {
            if definition(&value.asset_definition_id, &value.asset_key_id)?.kind
                != AssetKind::Virtual
            {
                return Err(Error("INVALID_VIRTUAL_ASSET"));
            }
            let inputs = match &value.meaning {
                VirtualMeaning::Alias { asset_binding_id } => {
                    std::slice::from_ref(asset_binding_id)
                }
                VirtualMeaning::View {
                    input_binding_ids, ..
                } => input_binding_ids.as_slice(),
            };
            for id in inputs {
                let AssetPayload::Binding(binding) = get(id)? else {
                    return Err(Error("ASSET_RECORD_KIND_MISMATCH"));
                };
                if binding.scope != value.scope {
                    return Err(Error("VIRTUAL_ASSET_SCOPE_MISMATCH"));
                }
            }
        }
    }
    Ok(())
}

fn asset_references(item: &AssetPayload) -> Vec<&str> {
    let mut ids = Vec::new();
    match item {
        AssetPayload::Key(_) | AssetPayload::External(_) => (),
        AssetPayload::Membership(revision) => ids.extend(revision.previous_revision_id.as_deref()),
        AssetPayload::Partitions(space) => {
            for definition in space.axis_definitions.values() {
                if let flow_model::partition::membership::AxisDefinition::Dynamic {
                    membership_revision_id,
                } = definition
                {
                    ids.push(membership_revision_id.as_str());
                }
            }
        }
        AssetPayload::TimeAxis(binding) => ids.push(binding.space_revision_id.as_str()),
        AssetPayload::Mapping(value) => ids.extend([
            value.source_space_revision_id(),
            value.target_space_revision_id(),
        ]),
        AssetPayload::Definition(value) => {
            ids.push(value.asset_key_id.as_str());
            ids.extend(value.inputs.iter().map(|input| input.asset_key_id.as_str()));
            ids.extend(value.partition_space_id.as_deref());
        }
        AssetPayload::Producer(value) => {
            for output in &value.outputs {
                ids.push(output.asset_key_id.as_str());
                ids.push(output.asset_definition_id.as_str());
            }
        }
        AssetPayload::Binding(value) => {
            ids.push(value.asset_key_id.as_str());
            ids.push(value.asset_definition_id.as_str());
            ids.extend(
                value
                    .partition
                    .as_ref()
                    .map(|part| part.space_revision_id.as_str()),
            );
            ids.push(match &value.target {
                AssetTarget::Produced {
                    producer_binding_id,
                    ..
                } => producer_binding_id,
                AssetTarget::External {
                    external_data_ref_id,
                } => external_data_ref_id,
                AssetTarget::Virtual {
                    virtual_definition_id,
                } => virtual_definition_id,
            });
        }
        AssetPayload::Materialization(value) => {
            ids.extend([
                value.asset_key_id.as_str(),
                value.asset_definition_id.as_str(),
                value.asset_binding_id.as_str(),
                value.producer_binding_id.as_str(),
            ]);
        }
        AssetPayload::Virtual(value) => {
            ids.extend([
                value.asset_key_id.as_str(),
                value.asset_definition_id.as_str(),
            ]);
            match &value.meaning {
                VirtualMeaning::Alias { asset_binding_id } => ids.push(asset_binding_id),
                VirtualMeaning::View {
                    input_binding_ids, ..
                } => ids.extend(input_binding_ids.iter().map(String::as_str)),
            }
        }
    }
    ids
}

fn validate_registered_references(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    id: &str,
    item: &AssetPayload,
) -> Result<(), Error> {
    let key = format!(
        "asset-reference-constraints:{}:{}:{}:{}:{}",
        p.profile_id, owner.incarnation, owner.generation, cut, id
    );
    read_operation::memo_shared(c, &key, || {
        match item {
            AssetPayload::Partitions(space) => {
                partition_domains::membership::validate_space_at(c, p, owner, cut, id, space)?
            }
            AssetPayload::Membership(revision) => {
                partition_domains::membership::validate_revision_at(c, p, owner, cut, id, revision)?
            }
            _ => validate_references(c, p, owner, cut, item)?,
        }
        Ok(Some(Value::Bool(true)))
    })?
    .ok_or(Error("CORRUPT_STORE"))?;
    Ok(())
}

pub(super) fn validate_closure(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    item: &AssetPayload,
) -> Result<(), Error> {
    validate_references(c, p, owner, cut, item)?;
    walk_asset_references(c, p, owner, cut, item)
}

fn walk_asset_references(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    item: &AssetPayload,
) -> Result<(), Error> {
    let pending = asset_references(item)
        .into_iter()
        .map(|id| (id.to_owned(), 1usize))
        .collect::<Vec<_>>();
    walk_closure(c, p, owner, cut, pending)
}

pub(super) fn validate_binding_closures(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    ids: &[String],
) -> Result<(), Error> {
    if ids.len() > p.query_rows || ids.len() > p.limits.nodes {
        return Err(Error("RESOURCE_LIMIT"));
    }
    read_operation::step(
        c,
        ids.iter().try_fold(0usize, |count, id| {
            count
                .checked_add(id.len() + 64)
                .ok_or(Error("RESOURCE_LIMIT"))
        })?,
    )?;
    let pending = ids.iter().map(|id| (id.clone(), 1usize)).collect();
    walk_closure(c, p, owner, cut, pending)
}

pub(super) fn validate_registered_closure(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    id: &str,
) -> Result<(), Error> {
    let key = format!(
        "asset-closure:{}:{}:{}:{}:{}",
        p.profile_id, owner.incarnation, owner.generation, cut, id
    );
    read_operation::memo_shared(c, &key, || {
        read_operation::step(c, id.len() + 64)?;
        walk_closure(c, p, owner, cut, vec![(id.to_owned(), 0)])?;
        Ok(Some(Value::Bool(true)))
    })?
    .ok_or(Error("CORRUPT_STORE"))?;
    Ok(())
}

fn walk_closure(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    mut pending: Vec<(String, usize)>,
) -> Result<(), Error> {
    let mut seen = BTreeSet::new();
    while let Some((id, depth)) = pending.pop() {
        read_operation::step(c, 1)?;
        if depth > p.limits.depth {
            return Err(Error("RESOURCE_LIMIT"));
        }
        if !seen.insert(id.clone()) {
            continue;
        }
        if seen.len() > p.query_rows {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let record = read(c, p, owner, cut, &id)?;
        let parsed;
        let retained;
        let child = if id.starts_with("materialization:sha256:") {
            retained = record.asset_payload()?;
            retained.as_ref()
        } else {
            parsed = asset::parse_record(&record, p.limits)?;
            &parsed
        };
        // The record's fresh contextual content/birth/receipt proof is above.
        // Pure reference-consistency checks for that exact immutable node and
        // context need not rebuild a shared producer graph on every path.
        validate_registered_references(c, p, owner, cut, &id, child)?;
        let references = asset_references(child);
        read_operation::step(c, references.len())?;
        if pending
            .len()
            .checked_add(references.len())
            .is_none_or(|n| n > p.limits.nodes)
        {
            return Err(Error("RESOURCE_LIMIT"));
        }
        pending.extend(references.into_iter().map(|id| (id.to_owned(), depth + 1)));
    }
    Ok(())
}

impl Store<'_> {
    pub fn register_asset_record(
        &mut self,
        expected: &OwnerStamp,
        intent: &str,
        record: &Value,
    ) -> Result<Value, Error> {
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = (|| {
            let payload = asset::parse_record(record, self.profile.limits)?;
            self.register_context_record(expected, intent, record, payload.domain())
        })();
        operation.finish(&self.connection, result)
    }

    pub fn record_asset_materialization(
        &mut self,
        expected: &OwnerStamp,
        intent: &str,
        binding: &str,
        command: &str,
        metadata: &Value,
    ) -> Result<Value, Error> {
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = self.record_asset_materialization_inner(
            expected, intent, binding, command, metadata, &operation,
        );
        operation.finish(&self.connection, result)
    }

    fn record_asset_materialization_inner(
        &mut self,
        expected: &OwnerStamp,
        intent: &str,
        binding: &str,
        command: &str,
        metadata: &Value,
        operation: &read_operation::Operation,
    ) -> Result<Value, Error> {
        self.artifact_owner()?;
        if expected != &self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        let cut = state(&self.connection)?["last_sequence"]
            .as_str()
            .and_then(|s| s.parse::<i64>().ok())
            .ok_or(Error("CORRUPT_STORE"))?;
        read_operation::bind_root(&self.connection, self.profile, &self.root)?;
        let prepared = PreparedMaterialization::new(
            &self.connection,
            self.profile,
            &self.stamp,
            cut,
            binding,
            command,
            metadata,
            operation,
        )?;
        let receipt = self.register_prepared_materialization(expected, intent, &prepared)?;
        native_context_reply(
            "materialization",
            prepared.record(),
            &receipt,
            ContextReply::Materialization,
        )
        .ok_or(Error("CORRUPT_STORE"))
    }
}

impl Snapshot<'_> {
    /// Direct observed inputs of the producing task, with native input proofs.
    /// Equal Result bytes never replace producer-command/output identity.
    pub fn materialization_dependencies(&self, id: &str) -> Result<Value, Error> {
        let operation = self.read_operation()?;
        let result = self.observed_dependencies(id).and_then(|data| {
            read_operation::response(self.profile, &data)?;
            Ok(data)
        });
        operation.finish(&self.connection, result)
    }

    pub(super) fn observed_dependencies(&self, id: &str) -> Result<Value, Error> {
        self.observed_materialization(id, DependencyView::All)?
            .ok_or(Error("CORRUPT_STORE"))
    }

    pub(super) fn observed_materialization_identity(&self, id: &str) -> Result<Value, Error> {
        self.observed_materialization(id, DependencyView::Identity)?
            .ok_or(Error("CORRUPT_STORE"))
    }

    /// All history and DATA proofs run before applying this response-only filter.
    /// Unrelated histories cannot be excluded using an unvalidated projection.
    pub(super) fn observed_dependencies_matching(
        &self,
        id: &str,
        source: Option<&Value>,
    ) -> Result<Option<Value>, Error> {
        self.observed_materialization(
            id,
            source
                .map(DependencyView::Matching)
                .unwrap_or(DependencyView::All),
        )
    }

    fn observed_materialization(
        &self,
        id: &str,
        view: DependencyView<'_>,
    ) -> Result<Option<Value>, Error> {
        let source = match view {
            DependencyView::Matching(source) => Some(source),
            _ => None,
        };
        self.asset_reader_live()?;
        asset::content_ref(id, "materialization")?;
        let header = self.summary_fields()?;
        let owner = OwnerStamp {
            incarnation: header["incarnation"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?
                .to_owned(),
            generation: header["generation"]
                .as_str()
                .and_then(|s| s.parse::<i64>().ok())
                .ok_or(Error("CORRUPT_STORE"))?,
        };
        // Context loading retains its validated typed content. Reuse that
        // allocation; every closure/context/producer proof remains independent.
        let record = read(&self.connection, self.profile, &owner, self.cut, id)?;
        let parsed = record.asset_payload()?;
        // Fuse native root validation and dependency rendering only for
        // collection-bearing All/Matching views. The returned proofs were derived and
        // compared in this operation, not cloned from admission JSON. They stay
        // private until the complete record and referenced closure pass.
        let retained_provenance = match parsed.as_ref() {
            AssetPayload::Materialization(value)
                if matches!(view, DependencyView::All | DependencyView::Matching(_))
                    && !value.consumed_collections.is_empty() =>
            {
                let derived = derive_materialization(
                    &self.connection,
                    self.profile,
                    &owner,
                    self.cut,
                    &value.asset_binding_id,
                    &value.producer_command_id,
                    &value.metadata,
                    view,
                )?;
                if derived.record != *value {
                    return Err(Error("MATERIALIZATION_PROVENANCE_MISMATCH"));
                }
                walk_asset_references(&self.connection, self.profile, &owner, self.cut, &parsed)?;
                Some(derived.provenance.ok_or(Error("CORRUPT_STORE"))?)
            }
            _ => {
                validate_closure(&self.connection, self.profile, &owner, self.cut, &parsed)?;
                None
            }
        };
        let AssetPayload::Materialization(materialized) = parsed.as_ref() else {
            return Err(Error("ASSET_RECORD_KIND_MISMATCH"));
        };
        let binding_record = read(
            &self.connection,
            self.profile,
            &owner,
            self.cut,
            &materialized.asset_binding_id,
        )?;
        let target = &binding_record["payload"]["target"];
        if target["kind"] != "PRODUCED" {
            return Err(Error("CORRUPT_STORE"));
        }
        let output = &target["output"];
        let completion = task_completions::read(
            &self.connection,
            self.profile,
            &materialized.producer_command_id,
        )?
        .ok_or(Error("TASK_COMPLETION_NOT_FOUND"))?;
        let admission = runtime_admissions::load(
            &self.connection,
            self.profile,
            &materialized.producer_command_id,
        )?
        .ok_or(Error("CORRUPT_STORE"))?;
        let definition = context_records::read(
            &self.connection,
            self.profile,
            &owner,
            self.cut,
            &materialized.definition_id,
            context_records::Kind::Definition,
        )?;
        let task = definition["payload"]["tasks"]
            .as_array()
            .ok_or(Error("CORRUPT_STORE"))?
            .iter()
            .find(|task| task["path"] == output["task_path"])
            .ok_or(Error("CORRUPT_STORE"))?;
        // Reuse the admission/permission input validator. Stored Result IDs
        // alone do not prove which command/output supplied a task argument.
        let expected = &admission["context"]["input_provenance"];
        let input_cut = if materialized.consumed_collections.is_empty() {
            self.cut
        } else {
            admission["context"]["read_cut"]
                .as_str()
                .and_then(|text| text.parse::<i64>().ok())
                .filter(|cut| *cut >= 0 && *cut <= self.cut)
                .ok_or(Error("CORRUPT_STORE"))?
        };
        let provenance = if let Some(provenance) = retained_provenance {
            provenance
        } else if source.is_some() || matches!(view, DependencyView::Identity) {
            data_inputs::inspect_provenance(
                &self.connection,
                self.profile,
                &completion["command"],
                &definition,
                task,
                input_cut,
                expected,
                source,
            )
            .map_err(|error| {
                if error == Error("PERMIT_BINDING_MISMATCH") {
                    Error("INPUT_RESULT_SCOPE_MISMATCH")
                } else {
                    error
                }
            })?
        } else {
            let derived = data_inputs::provenance(
                &self.connection,
                self.profile,
                &completion["command"],
                &definition,
                task,
                input_cut,
            )?;
            // Charge the complete proof comparison, including collection scope
            // strings, before comparing the reconstructed retained map.
            if !materialized.consumed_collections.is_empty() {
                let bytes = read_operation::admit_logical(&self.connection, &derived)?;
                read_operation::step(&self.connection, bytes)?;
            }
            if derived != *expected {
                return Err(Error("INPUT_RESULT_SCOPE_MISMATCH"));
            }
            derived
        };
        let Value::Object(mut supplied) = provenance else {
            return Err(Error("CORRUPT_STORE"));
        };
        let all_inputs = expected.as_object().ok_or(Error("CORRUPT_STORE"))?;
        if Some(all_inputs.len())
            != materialized
                .consumed_result_ids
                .len()
                .checked_add(materialized.consumed_collections.len())
        {
            return Err(Error("INPUT_RESULT_MISMATCH"));
        }
        if all_inputs.len() > self.profile.query_rows {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let mut inputs = serde_json::Map::new();
        for (name, proof) in all_inputs {
            read_operation::step(&self.connection, 1)?;
            if task["bindings"][name]["kind"] == "collection" {
                // Every view above already compared the full native-derived
                // materialization and authenticated its referenced closure.
                // Retain explicit map checks without building another owned
                // wrapper solely to repeat that comparison. This unchanged
                // proof is a subtree of the same-profile bounded admission.
                if !materialized.consumed_collections.contains_key(name)
                    || materialized.consumed_result_ids.contains_key(name)
                {
                    return Err(Error("INPUT_RESULT_MISMATCH"));
                }
                // The shared collection validator authenticates the original
                // family and equal effective producer/consumer partition. Never
                // read a physical completion for its reserved template command.
                let Some(proof) = supplied.remove(name) else {
                    continue;
                };
                let partition = partition_domains::resolve(
                    &self.connection,
                    self.profile,
                    &owner,
                    input_cut,
                    &completion["command"],
                )?;
                read_operation::step(&self.connection, name.len() + 256)?;
                let coordinate = observed_partition(
                    &self.connection,
                    partition.map(flow_model::partition::BoundPartition::into_coordinate),
                )?;
                let mut input = object!({"kind":"COLLECTION"});
                input["producer_partition"] = coordinate;
                input["proof"] = proof;
                inputs.insert(name.clone(), input);
                continue;
            }
            if task["bindings"][name]["kind"] != "output"
                || materialized.consumed_collections.contains_key(name)
            {
                return Err(Error("INPUT_RESULT_MISMATCH"));
            }
            if materialized
                .consumed_result_ids
                .get(name)
                .is_none_or(|id| proof["result_id"] != *id)
            {
                return Err(Error("INPUT_RESULT_MISMATCH"));
            }
            let producer_id = proof["producer_command_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?;
            let producer = task_completions::read(&self.connection, self.profile, producer_id)?
                .ok_or(Error("INPUT_RESULT_NOT_COMMITTED"))?;
            let partition = partition_domains::resolve(
                &self.connection,
                self.profile,
                &owner,
                self.cut,
                &producer["command"],
            )?;
            // All proofs, consumed IDs and producer coordinates above are still
            // checked, even when no owned response proof was requested.
            let Some(proof) = supplied.remove(name) else {
                continue;
            };
            read_operation::step(&self.connection, name.len() + 256)?;
            let coordinate = observed_partition(
                &self.connection,
                partition.map(flow_model::partition::BoundPartition::into_coordinate),
            )?;
            let mut input = Value::Object(serde_json::Map::new());
            input["producer_partition"] = coordinate;
            input["proof"] = proof;
            inputs.insert(name.clone(), input);
        }
        if !supplied.is_empty() {
            return Err(Error("CORRUPT_STORE"));
        }
        if source.is_some() && inputs.is_empty() {
            self.asset_reader_live()?;
            return Ok(None);
        }
        read_operation::step(
            &self.connection,
            id.len() + materialized.producer_command_id.len() + materialized.result_id.len() + 512,
        )?;
        read_operation::copy_value(&self.connection, self.profile, &output["task_path"], 0)?;
        read_operation::copy_value(&self.connection, self.profile, &output["output_name"], 0)?;
        let partition = &record["payload"]["partition"];
        // The exact content was validated above. Admit only this owned response
        // projection, not another copy of unrelated materialization metadata.
        read_operation::step(&self.connection, canonical(partition, self.profile)?.len())?;
        let mut data = object!({"scope":"DIRECT_OBSERVED_DATA_INPUTS","dependency_precision":"WHOLE_PRODUCING_TASK",
                "materialization_id":id,"task_path":output["task_path"],"output_name":output["output_name"],"read_cut":self.cut.to_string(),
                "native_checks":"NOT_RUN","publication":"NOT_PUBLISHED"});
        data["producer_command_id"] = Value::String(materialized.producer_command_id.clone());
        data["result_id"] = Value::String(materialized.result_id.clone());
        data["partition"] = partition.clone();
        data["inputs"] = Value::Object(inputs);
        self.asset_reader_live()?;
        Ok(Some(data))
    }

    pub(super) fn asset_reader_live(&self) -> Result<(), Error> {
        let duration = std::time::Duration::from_millis(
            u64::try_from(self.profile.limit("reader_lifetime_ms")?)
                .map_err(|_| Error("RESOURCE_LIMIT"))?,
        );
        let deadline = self
            .opened_at
            .checked_add(duration)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if crate::deadline_clock::now() >= deadline {
            return Err(Error("ARTIFACT_DEADLINE"));
        }
        Ok(())
    }

    pub fn asset_record(&self, id: &str) -> Result<Value, Error> {
        let operation = self.read_operation()?;
        let result = self.asset_record_inner(id);
        operation.finish(&self.connection, result)
    }

    fn asset_record_inner(&self, id: &str) -> Result<Value, Error> {
        self.asset_reader_live()?;
        let header = self.summary_fields()?;
        let owner = OwnerStamp {
            incarnation: header["incarnation"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?
                .to_owned(),
            generation: header["generation"]
                .as_str()
                .and_then(|s| s.parse::<i64>().ok())
                .ok_or(Error("CORRUPT_STORE"))?,
        };
        let record = read(&self.connection, self.profile, &owner, self.cut, id)?;
        let parsed = asset::parse_record(&record, self.profile.limits)?;
        validate_closure(&self.connection, self.profile, &owner, self.cut, &parsed).map_err(
            |error| match error {
                Error("RESOURCE_LIMIT" | "ARTIFACT_DEADLINE") => error,
                _ => Error("CORRUPT_STORE"),
            },
        )?;
        let strength = match parsed {
            AssetPayload::External(reference) => reference.strength(),
            AssetPayload::Materialization(_) => "NATIVE_TASK_RESULT_CANDIDATE",
            AssetPayload::Virtual(_) => "VIRTUAL_DEFINITION_NO_STORED_RESULT",
            _ => "DECLARATION",
        };
        self.asset_reader_live()?;
        let mut data = object!({"read_cut":self.cut.to_string(),"reference_strength":strength,"native_checks":"NOT_RUN","publication":"NOT_PUBLISHED"});
        data["record"] = record.into_owned(&self.connection)?;
        read_operation::response(self.profile, &data)?;
        Ok(data)
    }

    pub fn asset_records(&self, after: Option<&str>, limit: usize) -> Result<Value, Error> {
        let operation = self.read_operation()?;
        let result = self.asset_records_inner(after, limit);
        operation.finish(&self.connection, result)
    }

    fn asset_records_inner(&self, after: Option<&str>, limit: usize) -> Result<Value, Error> {
        self.asset_reader_live()?;
        if limit == 0 || limit > self.profile.query_rows {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let mut statement = self.connection.prepare("SELECT record_id FROM records WHERE domain IN ('asset_key','asset_definition','producer_binding','asset_binding','materialization','external_data_ref','virtual_definition','partition_space','partition_mapping') AND created_sequence<=?1 AND record_id>?2 ORDER BY record_id LIMIT ?3").map_err(db_error)?;
        let ids = statement
            .query_map(
                params![
                    self.cut,
                    after.unwrap_or(""),
                    i64::try_from(limit)
                        .ok()
                        .and_then(|n| n.checked_add(1))
                        .ok_or(Error("RESOURCE_LIMIT"))?
                ],
                |row| row.get::<_, String>(0),
            )
            .map_err(db_error)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(db_error)?;
        let more = ids.len() > limit;
        let mut records = Vec::new();
        let mut bytes = 0usize;
        for id in ids.iter().take(limit) {
            read_operation::step(&self.connection, 1)?;
            let record = self.asset_record(id)?;
            bytes = bytes
                .checked_add(canonical(&record, self.profile)?.len())
                .filter(|n| *n <= self.profile.query_bytes)
                .ok_or(Error("RESOURCE_LIMIT"))?;
            records.push(record);
        }
        let data = object!({"records":records,"read_cut":self.cut.to_string(),"has_more":more,"after":if more {ids.get(limit-1)} else {None}});
        read_operation::response(self.profile, &data)?;
        Ok(data)
    }
}
