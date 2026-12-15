//! Immutable membership resolution for native finite invocation contexts.
//! A selection is never accepted as a caller-supplied coordinate label.
use super::*;
use flow_model::partition::{BoundPartition, PartitionSelection, PinnedSpace};
use std::sync::Arc;
#[path = "partition_domains/raw_context.rs"]
mod raw_context;
pub(super) use raw_context::verify_context as verify_raw_context;
#[path = "partition_domains/all.rs"]
mod all;
#[cfg(test)]
#[path = "partition_domains/mapped_input_tests.rs"]
mod mapped_input_tests;
#[path = "partition_domains/membership.rs"]
pub(super) mod membership;
#[cfg(test)]
#[path = "partition_domains/membership_tests.rs"]
mod membership_tests;
#[cfg(test)]
#[path = "partition_domains/monthly_tests.rs"]
mod monthly_tests;
#[path = "partition_domains/predecessor.rs"]
mod predecessor;
#[cfg(test)]
#[path = "partition_domains/predecessor_group_tests.rs"]
mod predecessor_group_tests;
#[cfg(test)]
#[path = "partition_domains/predecessor_tests.rs"]
mod predecessor_tests;
#[cfg(test)]
#[path = "partition_domains/preview_tests.rs"]
mod preview_tests;
#[path = "partition_domains/time_axis.rs"]
pub(super) mod time_axis;
#[cfg(test)]
#[path = "partition_domains/time_axis_tests.rs"]
mod time_axis_tests;
#[path = "partition_domains/time_window.rs"]
pub(super) mod time_window;

fn invocation_time_pin_view(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    id: &str,
    space: &PinnedSpace,
    declared: bool,
) -> Result<read_operation::ReadValue, Error> {
    use flow_model::partition::time::InvocationTimePin;
    // Only a completed derivation in the same operation and exact proof context
    // is shared. Another owner/cut cannot inherit earlier birth authority.
    let name = format!(
        "invocation-time:{}:{}:{}:{}:{}:{}",
        owner.incarnation,
        owner.generation,
        cut,
        p.profile_id,
        id,
        space.id()
    );
    let pin = read_operation::memo_prepared(c, &name, || {
        // A new proof context always authenticates the registered root. The
        // caller independently authenticated this exact space at the same cut.
        let record = assets::registered_view(c, p, owner, cut, id)
            .map_err(|error| declared_root_error(c, p, id, declared, error))?;
        // Only immutable content-derived metadata crosses cuts within this
        // operation. It cannot establish birth/owner/cut authority on its own.
        let derived = format!(
            "invocation-time-content:{}:{}:{}",
            p.profile_id,
            id,
            space.id()
        );
        read_operation::memo_prepared(c, &derived, || {
            let binding = record.time_axis()?;
            let fields = binding.fields();
            if fields.space_revision_id() != space.id() {
                return Err(Error("TIME_AXIS_SELECTION_MISMATCH"));
            }
            // Sharing pure source/horizon computation grants no space authority.
            fields.validate_membership(space, &mut |n| read_operation::step(c, n))?;
            let (start, end) = fields.horizon();
            read_operation::step(c, fields.source_hex().len() + p.profile_id.len() + 192)?;
            let calendar_key = format!(
                "time-calendar:future-v2:{}:{start}:{end}:{}",
                p.profile_id,
                identity::blob_digest(fields.source_hex().as_bytes())
            );
            let compiled = read_operation::memo_prepared(c, &calendar_key, || {
                let calendar = fields.compile_calendar_with_future_rules(p.limits, &mut |n| {
                    read_operation::step(c, n)
                })?;
                read_operation::ReadValue::with_calendar(Value::Null, calendar).map(Some)
            })?
            .ok_or(Error("CORRUPT_STORE"))?;
            let calendar = compiled.calendar()?;
            let pin = InvocationTimePin::from_calendar(
                id,
                space,
                fields.axis(),
                &calendar,
                p.limits,
                &mut |n| read_operation::step(c, n),
            )?;
            let value = pin.value(p.limits, &mut |n| read_operation::step(c, n))?;
            // Keep the validated derivation rather than reparsing its wire view
            // on every warm lookup. Both retained forms remain accounted.
            read_operation::step(
                c,
                std::mem::size_of::<flow_model::calendar::PinnedCalendar>(),
            )?;
            Ok(Some(
                read_operation::ReadValue::with_shared_calendar(value, calendar)?
                    .with_invocation_pin(pin)?,
            ))
        })
    })?
    .ok_or(Error("CORRUPT_STORE"))?;
    Ok(pin)
}

fn invocation_time_pin(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    id: &str,
    space: &PinnedSpace,
    declared: bool,
) -> Result<Arc<flow_model::partition::time::InvocationTimePin>, Error> {
    invocation_time_pin_view(c, p, owner, cut, id, space, declared)?.shared_invocation_pin(c)
}

pub(super) fn resolve(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    command: &Value,
) -> Result<Option<BoundPartition>, Error> {
    let Some(raw) = command["arguments"].get("partition") else {
        return Ok(None);
    };
    let operation = read_operation::Operation::begin(c, p, std::time::Instant::now())?;
    let resolved = (|| {
        let selected = PartitionSelection::parse(raw, p.limits)?;
        resolve_selection(c, p, owner, cut, &selected).map(Some)
    })();
    operation.finish(c, resolved)
}

fn resolve_selection(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    selected: &PartitionSelection,
) -> Result<BoundPartition, Error> {
    resolve_selection_inner(c, p, owner, cut, selected, false)
}

fn declared_root_error(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
    declared: bool,
    error: Error,
) -> Error {
    if !declared {
        return error;
    }
    match error {
        Error("CONTEXT_NOT_AT_CUT") => {
            // A forged future records.created_sequence must not hide an earlier
            // registered birth. Compare retained scalar birth metadata without
            // fetching/admitting a payload beyond the requested invocation cut.
            let birth = c.query_row(
                "SELECT (SELECT created_sequence FROM records WHERE record_id=?1),count(*),min(sequence) FROM facts WHERE kind='ASSET_RECORD_REGISTERED' AND entity_id=?1",
                [id], |row| Ok((row.get::<_, Option<i64>>(0)?, row.get::<_, i64>(1)?, row.get::<_, Option<i64>>(2)?)),
            ).map_err(db_error);
            match birth {
                Ok((Some(record), count, Some(fact))) if count > 0 && record == fact => {
                    Error("PARTITION_REFERENCE_UNAVAILABLE_AT_CUT")
                }
                Ok(_) => Error("CORRUPT_STORE"),
                Err(error) => error,
            }
        }
        Error("ASSET_RECORD_NOT_FOUND") => {
            let evidence = (|| {
                let request = context_request_digest("register_asset_record", id, p)?;
                c.query_row(
                    "SELECT EXISTS(SELECT 1 FROM facts WHERE entity_id=?1 AND kind='ASSET_RECORD_REGISTERED') OR EXISTS(SELECT 1 FROM read_projection_versions WHERE entity_key=?1) OR EXISTS(SELECT 1 FROM intents WHERE operation='register_asset_record' AND request_digest=?2)",
                    params![id, request], |row| row.get::<_, bool>(0),
                ).map_err(db_error)
            })();
            match evidence {
                Ok(false) => Error("PARTITION_REFERENCE_UNAVAILABLE_AT_CUT"),
                Ok(true) => Error("CORRUPT_STORE"),
                Err(error) => error,
            }
        }
        _ => error,
    }
}

fn retained_partition_error(error: Error) -> Error {
    match error {
        Error("ASSET_RECORD_NOT_FOUND" | "CONTEXT_NOT_AT_CUT") => Error("CORRUPT_STORE"),
        _ => error,
    }
}

fn prove_declared_selection(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    selected: &PartitionSelection,
) -> Result<(), Error> {
    // The authenticated space and TIME derivation already have bounded caches.
    // Recheck the small member association instead of allocating another key
    // and retaining a boolean proof for each coordinate.
    let space = selection_space(c, p, owner, cut, selected, true)?;
    selected.member(&space)?;
    if let Some(id) = selected.time_axis_binding_id() {
        let wire = invocation_time_pin_view(c, p, owner, cut, id, &space, true)?;
        wire.invocation_pin_fields(c)?
            .validate_selection(selected, &space)?;
    }
    Ok(())
}

fn selection_space(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    selected: &PartitionSelection,
    declared: bool,
) -> Result<Arc<PinnedSpace>, Error> {
    let record = context_records::read(
        c,
        p,
        owner,
        cut,
        selected.space_revision_id(),
        context_records::Kind::Asset("partition_space"),
    )
    .map_err(|error| declared_root_error(c, p, selected.space_revision_id(), declared, error))?;
    let space = record.partition_space()?;
    membership::validate_space_at(c, p, owner, cut, space.id(), space.space()).map_err(
        |error| {
            if declared {
                retained_partition_error(error)
            } else {
                error
            }
        },
    )?;
    Ok(space)
}

fn resolve_selection_inner(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    selected: &PartitionSelection,
    declared: bool,
) -> Result<BoundPartition, Error> {
    let space = selection_space(c, p, owner, cut, selected, declared)?;
    read_operation::step(
        c,
        space
            .space()
            .members
            .get(selected.member_index())
            .map(|member| canonical(&object!(member), p).map(|bytes| bytes.len()))
            .transpose()?
            .unwrap_or(1),
    )?;
    let bound = selected.resolve(&space)?;
    if let Some(id) = selected.time_axis_binding_id() {
        let pin = invocation_time_pin(c, p, owner, cut, id, &space, declared)?;
        bound.with_shared_time_axis(pin)
    } else {
        Ok(bound)
    }
}

#[cfg(test)]
fn validate_mapped_pair(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    mapping_id: &str,
    producer: &PartitionSelection,
    consumer: &PartitionSelection,
) -> Result<(), Error> {
    validate_mapped_pair_inner(c, p, owner, cut, mapping_id, producer, consumer, false)
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
fn validate_mapped_pair_inner(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    mapping_id: &str,
    producer: &PartitionSelection,
    consumer: &PartitionSelection,
    declared: bool,
) -> Result<(), Error> {
    // Endpoint TIME identities are independently proven, never inferred from a
    // relation's coordinate pair or replaced by equal Results.
    if declared {
        prove_declared_selection(c, p, owner, cut, producer)?;
        prove_declared_selection(c, p, owner, cut, consumer)?;
    } else {
        resolve_selection_inner(c, p, owner, cut, producer, false)?;
        resolve_selection_inner(c, p, owner, cut, consumer, false)?;
    }
    validate_relation_pair(c, p, owner, cut, mapping_id, producer, consumer, declared)
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
fn validate_relation_pair(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    mapping_id: &str,
    producer: &PartitionSelection,
    consumer: &PartitionSelection,
    declared: bool,
) -> Result<(), Error> {
    let relation = declared_relation(c, p, owner, cut, mapping_id, declared)?;
    relation_pair(c, &relation, producer, consumer)
}

fn declared_relation(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    mapping_id: &str,
    declared: bool,
) -> Result<flow_model::partition::MappingRelation, Error> {
    let record = assets::registered_view(c, p, owner, cut, mapping_id)
        .map_err(|error| declared_root_error(c, p, mapping_id, declared, error))?;
    // Content authentication already retains this exact validated declaration.
    // Borrow its typed fields rather than reparsing/serializing the wire payload;
    // endpoint registration and relation membership still belong to THIS cut.
    let payload = record.asset_payload()?;
    let flow_model::asset::AssetPayload::Mapping(fields) = &*payload else {
        return Err(Error("CORRUPT_STORE"));
    };
    let mut charge = |n| read_operation::step(c, n);
    let retained_error = |error| {
        if declared {
            retained_partition_error(error)
        } else {
            error
        }
    };
    let source = pinned_space(c, p, owner, cut, fields.source_space_revision_id())
        .map_err(retained_error)?;
    let target = pinned_space(c, p, owner, cut, fields.target_space_revision_id())
        .map_err(retained_error)?;
    fields.resolve(&source, &target, p.limits, &mut charge)
}

fn relation_pair(
    c: &Connection,
    relation: &flow_model::partition::MappingRelation,
    producer: &PartitionSelection,
    consumer: &PartitionSelection,
) -> Result<(), Error> {
    read_operation::step(
        c,
        producer.space_revision_id().len() + consumer.space_revision_id().len(),
    )?;
    if relation.source_space_revision_id() != producer.space_revision_id()
        || relation.target_space_revision_id() != consumer.space_revision_id()
    {
        return Err(Error("PARTITION_SPACE_REVISION_MISMATCH"));
    }
    for &pair in relation.pairs() {
        read_operation::step(c, 1)?;
        if pair == (producer.member_index(), consumer.member_index()) {
            return Ok(());
        }
    }
    Err(Error("PARTITION_MAPPING_PAIR_EXCLUDED"))
}

/// Authenticate all explicit assignments and declared mapped pairs at the caller's
/// original invocation cut, even when both endpoints inherit the global default.
/// The Definition has already been authenticated by the construction path.
/// This supplies no activity or child execution permission.
fn assignment_syntax(
    c: &Connection,
    p: &OperationalProfile,
    wire: &flow_model::workflow::partitions::TaskPartitionWire<'_>,
) -> Result<Arc<flow_model::workflow::partitions::TaskPartitionAssignments>, Error> {
    let key = format!(
        "assignment-syntax-stream:1:{}:{}:{}:{}:{}:{}",
        p.profile_id,
        p.limits.bytes,
        p.limits.nodes,
        p.limits.depth,
        p.limits.integer_digits,
        wire.digest()
    );
    let parsed = read_operation::memo_prepared(c, &key, || {
        let assignments = wire.parse(&mut |n| read_operation::step(c, n))?;
        read_operation::ReadValue::with_task_assignments(assignments, wire.encoded_bytes())
            .map(Some)
    })?
    .ok_or(Error("CORRUPT_STORE"))?;
    parsed.task_assignments()
}

pub(super) fn source_assignments(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    command: &Value,
) -> Result<(), Error> {
    let Some(raw) = command["arguments"].get("task_partitions") else {
        return Ok(());
    };
    let operation = read_operation::Operation::begin(c, p, std::time::Instant::now())?;
    let result = (|| {
        let wire =
            flow_model::workflow::partitions::TaskPartitionWire::admit(raw, p.limits, &mut |n| {
                read_operation::step(c, n)
            })?;
        let key = format!(
            "source-assignments:{}:{}:{}:{}:{}",
            owner.incarnation,
            owner.generation,
            cut,
            p.profile_id,
            wire.digest()
        );
        read_operation::memo(c, &key, || {
            let assignments = assignment_syntax(c, p, &wire)?;
            for (path, selection) in assignments.assigned() {
                read_operation::step(c, path.len() + 1)?;
                prove_declared_selection(c, p, owner, cut, selection)?;
            }
            Ok(Some(Value::Bool(true)))
        })?
        .ok_or(Error("CORRUPT_STORE"))
        .map(|_| ())
    })();
    operation.finish(c, result)
}

/// The caller must authenticate and admit the complete immutable Definition at
/// these same limits before entry. This is not a raw Definition validation API.
pub(super) fn task_assignments(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    command: &Value,
    definition: &Value,
) -> Result<Option<Arc<flow_model::workflow::partitions::TaskPartitionAssignments>>, Error> {
    task_assignments_with_partition(c, p, owner, cut, command, definition, None)
}

// The optional partition comes from resolving this exact immutable command in
// authenticated workflow-initial reconstruction. Reuse only its parsed syntax;
// the native global proof below still authenticates THIS original cut. A later
// resolved partition must never lend membership/registration authority here.
// As above, the complete immutable Definition must already be admitted at these
// same caller limits; group association omits only repeated subtree encoding.
#[allow(clippy::too_many_arguments)]
pub(super) fn task_assignments_with_partition(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    command: &Value,
    definition: &Value,
    partition: Option<&BoundPartition>,
) -> Result<Option<Arc<flow_model::workflow::partitions::TaskPartitionAssignments>>, Error> {
    let operation = read_operation::Operation::begin(c, p, std::time::Instant::now())?;
    let resolved = (|| {
        let tasks = definition["payload"]["tasks"]
            .as_array()
            .ok_or(Error("CORRUPT_STORE"))?;
        let assignments = command["arguments"]
            .get("task_partitions")
            .map(|raw| {
                let wire = flow_model::workflow::partitions::TaskPartitionWire::admit(
                    raw,
                    p.limits,
                    &mut |n| read_operation::step(c, n),
                )?;
                wire.validate_paths(tasks, &mut |n| read_operation::step(c, n))?;
                assignment_syntax(c, p, &wire)
            })
            .transpose()?;
        // Named relation and actual producer permissions remain independent of
        // completed coordinate proofs shared in this exact operation/context.
        let prove =
            |selection: &PartitionSelection| prove_declared_selection(c, p, owner, cut, selection);
        if let Some(assignments) = &assignments {
            for (path, selected) in assignments.assigned() {
                read_operation::step(c, path.len().checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?)?;
                prove(selected)?;
            }
        }
        let mut global = None;
        let mut parsed_global = false;
        let mut global_proven = false;
        // Retain each fully validated relation for this one complete traversal;
        // different named pairs still prove endpoints and inclusion separately.
        let mut relations = std::collections::BTreeMap::new();
        for task in tasks {
            read_operation::step(c, 1)?;
            let Some(bindings) = task.get("bindings") else {
                continue;
            };
            let path = task["path"].as_str().ok_or(Error("CORRUPT_STORE"))?;
            let bindings = bindings.as_object().ok_or(Error("CORRUPT_STORE"))?;
            let mut mapped_inputs = Vec::new();
            if task.get("input_windows").is_some() {
                read_operation::step(
                    c,
                    bindings
                        .len()
                        .checked_mul(std::mem::size_of::<(
                            &str,
                            flow_model::workflow::partitions::MappedDataInput<'_>,
                        )>())
                        .ok_or(Error("RESOURCE_LIMIT"))?,
                )?;
                mapped_inputs.reserve_exact(bindings.len());
            }
            for (input_name, binding) in bindings {
                read_operation::step(c, 1)?;
                if binding.get("mapping_relation_id").is_none() {
                    continue;
                }
                let contract = flow_model::workflow::partitions::MappedDataInput::parse_admitted(
                    binding,
                    p.limits,
                    &mut |n| read_operation::step(c, n),
                )?;
                if !parsed_global {
                    global = if let Some(partition) = partition {
                        Some(std::borrow::Cow::Borrowed(partition.selection()))
                    } else {
                        command["arguments"]
                            .get("partition")
                            .map(|raw| {
                                read_operation::step(c, 1024)?;
                                PartitionSelection::parse(raw, p.limits)
                            })
                            .transpose()?
                            .map(std::borrow::Cow::Owned)
                    };
                    parsed_global = true;
                }
                let mut known = false;
                for producer in tasks {
                    let producer_path = producer["path"].as_str().ok_or(Error("CORRUPT_STORE"))?;
                    read_operation::step(
                        c,
                        producer_path.len() + contract.producer_task_path().len(),
                    )?;
                    known |= producer_path == contract.producer_task_path();
                }
                if !known {
                    return Err(Error("UNKNOWN_MAPPING_PRODUCER"));
                }
                let effective = |path| -> Result<_, Error> {
                    if let Some(assignments) = &assignments
                        && let Some(selected) = assignments
                            .effective(path, None, &mut |n| read_operation::step(c, n))?
                    {
                        // Every explicit entry was proven above, including
                        // entries outside the selected execution closure.
                        return Ok((selected, false));
                    }
                    Ok((
                        global
                            .as_deref()
                            .ok_or(Error("PARTITION_MAPPING_REQUIRES_SELECTION"))?,
                        true,
                    ))
                };
                let (producer, producer_inherited) = effective(contract.producer_task_path())?;
                let (consumer, consumer_inherited) = effective(path)?;
                if (producer_inherited || consumer_inherited) && !global_proven {
                    prove(
                        global
                            .as_deref()
                            .ok_or(Error("PARTITION_MAPPING_REQUIRES_SELECTION"))?,
                    )?;
                    global_proven = true;
                }
                let mapping_id = contract.mapping_relation_id();
                read_operation::step(
                    c,
                    mapping_id
                        .len()
                        .checked_mul(relations.len() + 1)
                        .ok_or(Error("RESOURCE_LIMIT"))?,
                )?;
                let relation = match relations.entry(mapping_id.to_owned()) {
                    std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
                    std::collections::btree_map::Entry::Vacant(entry) => {
                        entry.insert(declared_relation(c, p, owner, cut, mapping_id, true)?)
                    }
                };
                relation_pair(c, relation, producer, consumer)?;
                if task.get("input_windows").is_some() {
                    mapped_inputs.push((input_name.as_str(), contract));
                }
            }
            if let Some(raw) = task.get("input_windows") {
                let groups =
                    flow_model::workflow::input_windows::RequiredInputWindows::parse_validated(
                        raw,
                        &mapped_inputs,
                        p.limits,
                        &mut |n| read_operation::step(c, n),
                    )?;
                for (label, group) in groups.groups() {
                    read_operation::step(c, label.len() + 1)?;
                    let expected =
                        time_window::resolve_window(c, p, owner, cut, group.window(), true)?;
                    let input_count = group.input_names().len();
                    read_operation::step(
                        c,
                        input_count
                            .checked_mul(std::mem::size_of::<usize>())
                            .ok_or(Error("RESOURCE_LIMIT"))?,
                    )?;
                    let mut observed = Vec::with_capacity(input_count);
                    for name in group.input_names() {
                        read_operation::step(
                            c,
                            name.len()
                                .checked_add(1)
                                .and_then(|n| n.checked_mul(mapped_inputs.len()))
                                .ok_or(Error("RESOURCE_LIMIT"))?,
                        )?;
                        let contract = mapped_inputs
                            .iter()
                            .find(|(key, _)| *key == name)
                            .map(|(_, contract)| contract)
                            .ok_or(Error("CORRUPT_STORE"))?;
                        let selected = if let Some(assignments) = &assignments {
                            assignments.effective(
                                contract.producer_task_path(),
                                global.as_deref(),
                                &mut |n| read_operation::step(c, n),
                            )?
                        } else {
                            global.as_deref()
                        }
                        .ok_or(Error("PARTITION_MAPPING_REQUIRES_SELECTION"))?;
                        read_operation::step(
                            c,
                            selected.space_revision_id().len()
                                + expected.subset.space_revision_id().len()
                                + selected.time_axis_binding_id().map(str::len).unwrap_or(0)
                                + group.window().axis_binding_id.len(),
                        )?;
                        if selected.space_revision_id() != expected.subset.space_revision_id() {
                            return Err(Error("INPUT_WINDOW_SPACE_MISMATCH"));
                        }
                        if selected.time_axis_binding_id() != Some(group.window().axis_binding_id) {
                            return Err(Error("INPUT_WINDOW_TIME_MISMATCH"));
                        }
                        // Admit comparisons and shifted indices before insertion. Capacity
                        // was admitted for every named input before allocating the vector.
                        // Repeated producer coordinates contribute coverage only once.
                        read_operation::step(
                            c,
                            observed
                                .len()
                                .checked_add(1)
                                .and_then(|n| n.checked_mul(std::mem::size_of::<usize>() + 1))
                                .ok_or(Error("RESOURCE_LIMIT"))?,
                        )?;
                        if let Err(position) = observed.binary_search(&selected.member_index()) {
                            observed.insert(position, selected.member_index());
                        }
                    }
                    read_operation::step(
                        c,
                        observed
                            .len()
                            .checked_add(expected.subset.member_indices().len())
                            .ok_or(Error("RESOURCE_LIMIT"))?,
                    )?;
                    if observed != expected.subset.member_indices() {
                        return Err(Error("INPUT_WINDOW_MEMBER_SET_MISMATCH"));
                    }
                }
            }
        }
        if definition["payload"]
            .get("partition_predecessors")
            .is_some()
        {
            if !parsed_global {
                global = if let Some(partition) = partition {
                    Some(std::borrow::Cow::Borrowed(partition.selection()))
                } else {
                    command["arguments"]
                        .get("partition")
                        .map(|raw| {
                            read_operation::step(c, 1024)?;
                            PartitionSelection::parse(raw, p.limits)
                        })
                        .transpose()?
                        .map(std::borrow::Cow::Owned)
                };
            }
            predecessor::verify_groups(
                c,
                p,
                owner,
                cut,
                definition,
                assignments.as_deref(),
                global.as_deref(),
                &mut relations,
                &mut global_proven,
            )?;
        }
        Ok(assignments)
    })();
    operation.finish(c, resolved)
}

pub(super) fn context(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    command: &Value,
    binding: &Value,
    configuration: &Value,
) -> Result<Value, Error> {
    let operation = read_operation::Operation::begin(c, p, std::time::Instant::now())?;
    let result = (|| {
        let selected = resolve(c, p, owner, cut, command)?;
        if let Some(pin) = selected
            .as_ref()
            .and_then(|partition| partition.time_axis())
        {
            read_operation::step(c, pin.copy_work()?)?;
        }
        let value = flow_model::runtime_context::invocation(
            binding,
            configuration,
            selected.as_ref(),
            p.limits,
        )?;
        read_operation::step(c, canonical(&value, p)?.len())?;
        Ok(value)
    })();
    operation.finish(c, result)
}

// Same native context scope as construction, with a borrowed comparison target.
#[allow(clippy::too_many_arguments)]
#[cfg(test)]
pub(super) fn verify_context(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    command: &Value,
    binding: &flow_model::worker::Binding,
    configuration: &Value,
    candidate: &Value,
) -> Result<(), Error> {
    let operation = read_operation::Operation::begin(c, p, std::time::Instant::now())?;
    let result = (|| {
        // Preserve representation validation and proportional comparison work,
        // but do not materialize a second context merely to discard it.
        read_operation::step(c, canonical(candidate, p)?.len())?;
        let key = flow_model::runtime_context::verify_invocation_metadata(
            binding,
            configuration,
            candidate,
            p.limits,
        )?;
        match (command["arguments"].get("partition"), key) {
            (None, None) => Ok(()),
            (Some(raw), Some(key)) => {
                let selected = PartitionSelection::parse(raw, p.limits)?;
                let space = selection_space(c, p, owner, cut, &selected, false)?;
                if let Some(id) = selected.time_axis_binding_id() {
                    let wire = invocation_time_pin_view(c, p, owner, cut, id, &space, false)?;
                    selected.verify_runtime_key(
                        &space,
                        Some(wire.invocation_pin_fields(c)?),
                        key,
                        p.limits,
                    )
                } else {
                    selected.verify_runtime_key(&space, None, key, p.limits)
                }
            }
            _ => Err(Error("PARTITION_BINDING_MISMATCH")),
        }
    })();
    operation.finish(c, result)
}

pub(super) fn pinned_space(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    cut: i64,
    id: &str,
) -> Result<Arc<PinnedSpace>, Error> {
    let record = assets::registered_view(c, p, owner, cut, id)?;
    let space = record.partition_space()?;
    membership::validate_space_at(c, p, owner, cut, space.id(), space.space())?;
    Ok(space)
}

impl Snapshot<'_> {
    fn mapping_space(&self, owner: &OwnerStamp, id: &str) -> Result<Arc<PinnedSpace>, Error> {
        pinned_space(&self.connection, self.profile, owner, self.cut, id)
    }

    fn map_partition_chain(&self, owner: &OwnerStamp, input: &Value) -> Result<Value, Error> {
        use flow_model::partition::{MappingChainQuery, MappingDirection, MappingQuery};
        let mut charge = |amount| read_operation::step(&self.connection, amount);
        let query = MappingChainQuery::parse(input, self.profile.limits, &mut charge)?;
        let mut ids = query.relation_ids();
        let first = ids.next().expect("nonempty validated chain");
        let record =
            assets::prepared_record(&self.connection, self.profile, owner, self.cut, first)?;
        let fields =
            MappingQuery::from_relation(&record["payload"], self.profile.limits, &mut charge)?;
        let source = self.mapping_space(owner, fields.source_space_revision_id())?;
        let mut target = self.mapping_space(owner, fields.target_space_revision_id())?;
        let mut relation =
            fields.resolve_relation(&source, &target, self.profile.limits, &mut charge)?;
        for id in ids {
            let record =
                assets::prepared_record(&self.connection, self.profile, owner, self.cut, id)?;
            let fields =
                MappingQuery::from_relation(&record["payload"], self.profile.limits, &mut charge)?;
            charge(fields.source_space_revision_id().len() + target.id().len())?;
            if fields.source_space_revision_id() != target.id() {
                return Err(Error("PARTITION_SPACE_REVISION_MISMATCH"));
            }
            let next = self.mapping_space(owner, fields.target_space_revision_id())?;
            let right =
                fields.resolve_relation(&target, &next, self.profile.limits, &mut charge)?;
            relation = flow_core::partition::compose_with_meter(
                &relation,
                &right,
                &source,
                &target,
                &next,
                self.profile.limits,
                &mut charge,
            )?;
            target = next;
        }
        let selected = query.selection(
            match query.direction() {
                MappingDirection::Forward => &source,
                MappingDirection::Inverse => &target,
            },
            self.profile.limits,
            &mut charge,
        )?;
        let mapped = match query.direction() {
            MappingDirection::Forward => flow_core::partition::forward_with_meter,
            MappingDirection::Inverse => flow_core::partition::inverse_with_meter,
        }(
            &relation,
            &selected,
            &source,
            &target,
            self.profile.limits,
            &mut charge,
        )?;
        // Admit the only new owned ID list and response projection before copies.
        let mut response_work = source.id().len() + target.id().len() + 512;
        for id in query.relation_ids() {
            response_work = response_work
                .checked_add(id.len() + 4)
                .ok_or(Error("RESOURCE_LIMIT"))?;
        }
        response_work = selected
            .member_indices()
            .len()
            .checked_mul(20)
            .and_then(|n| response_work.checked_add(n))
            .and_then(|n| {
                mapped
                    .member_indices()
                    .len()
                    .checked_mul(20)
                    .and_then(|m| n.checked_add(m))
            })
            .and_then(|n| {
                n.checked_add(selected.space_revision_id().len() + mapped.space_revision_id().len())
            })
            .ok_or(Error("RESOURCE_LIMIT"))?;
        charge(response_work)?;
        let data = object!({"direction":query.direction(), "mapping_relation_ids":query.relation_ids().collect::<Vec<_>>(),
            "source_space_revision_id":source.id(), "target_space_revision_id":target.id(),
            "selected":selected, "mapped":mapped, "read_cut":self.cut.to_string(),
            "relation_authority":"REGISTERED_COMPOSED_DECLARATION_PREVIEW", "native_checks":"NOT_RUN", "publication":"NOT_PUBLISHED"});
        self.asset_reader_live()?;
        read_operation::response(self.profile, &data)?;
        Ok(data)
    }
    /// Passive declared-relation preview at one immutable read cut. This does
    /// not register dependencies, authorize execution, or prove reuse eligibility.
    pub fn map_partitions(&self, input: &Value) -> Result<Value, Error> {
        use flow_model::partition::{MappingDirection, MappingQuery};
        let operation = self.read_operation()?;
        let result = (|| {
            self.asset_reader_live()?;
            let mut charge = |amount| read_operation::step(&self.connection, amount);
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
            if input.get("mapping_relation_ids").is_some() {
                return self.map_partition_chain(&owner, input);
            }
            let mapping_id = input
                .get("mapping_relation_id")
                .map(|value| {
                    value
                        .as_str()
                        .ok_or(Error("INVALID_PARTITION_MAPPING_QUERY"))
                })
                .transpose()?;
            let mapping_record = if let Some(id) = mapping_id {
                flow_model::value::exact_fields(
                    input
                        .as_object()
                        .ok_or(Error("INVALID_PARTITION_MAPPING_QUERY"))?,
                    &["mapping_relation_id", "direction", "member_indices"],
                )?;
                flow_model::asset::content_ref(id, "partition_mapping")?;
                Some(assets::prepared_record(
                    &self.connection,
                    self.profile,
                    &owner,
                    self.cut,
                    id,
                )?)
            } else {
                None
            };
            let query = if let Some(record) = &mapping_record {
                MappingQuery::from_declaration(
                    input,
                    &record["payload"],
                    self.profile.limits,
                    &mut charge,
                )?
            } else {
                MappingQuery::parse(input, self.profile.limits, &mut charge)?
            };
            let source = self.mapping_space(&owner, query.source_space_revision_id())?;
            let target = self.mapping_space(&owner, query.target_space_revision_id())?;
            let (relation, selected) =
                query.resolve(&source, &target, self.profile.limits, &mut charge)?;
            let mapped = match query.direction() {
                MappingDirection::Forward => flow_core::partition::forward_with_meter(
                    &relation,
                    &selected,
                    &source,
                    &target,
                    self.profile.limits,
                    &mut charge,
                )?,
                MappingDirection::Inverse => flow_core::partition::inverse_with_meter(
                    &relation,
                    &selected,
                    &source,
                    &target,
                    self.profile.limits,
                    &mut charge,
                )?,
            };
            // Traversal precharged final subset representation. Charge response
            // metadata/copies before converting the validated typed values.
            charge(
                source.id().len()
                    + target.id().len()
                    + selected.space_revision_id().len()
                    + selected.member_indices().len() * 20
                    + mapped.space_revision_id().len()
                    + mapped.member_indices().len() * 20
                    + 512,
            )?;
            let mut data = object!({"direction":query.direction(),"source_space_revision_id":source.id(),"target_space_revision_id":target.id(),
                "selected":selected,"mapped":mapped,"read_cut":self.cut.to_string(),"relation_authority":if mapping_id.is_some() {"REGISTERED_DECLARATION_PREVIEW"} else {"DECLARED_PREVIEW_ONLY"},
                "native_checks":"NOT_RUN","publication":"NOT_PUBLISHED"});
            if let Some(id) = mapping_id {
                charge(id.len() + 32)?;
                data["mapping_relation_id"] = id.into();
            }
            self.asset_reader_live()?;
            read_operation::response(self.profile, &data)?;
            Ok(data)
        })();
        operation.finish(&self.connection, result)
    }
}
