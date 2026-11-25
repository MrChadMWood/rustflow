//! Ordered collection DATA from an authenticated immutable family. No reducer,
//! worker receipt or aggregate Result is fabricated by this input adapter.
use super::*;
use flow_model::collection_input::CollectionReference;

#[cfg(test)]
thread_local! {
    static COPIES: std::cell::Cell<usize> = const {std::cell::Cell::new(0)};
    static PREPARATIONS: std::cell::Cell<usize> = const {std::cell::Cell::new(0)};
    static PROJECTION_CALLS: std::cell::Cell<usize> = const {std::cell::Cell::new(0)};
    static PROJECTION_ROW_CLONES: std::cell::Cell<usize> = const {std::cell::Cell::new(0)};
}
#[cfg(test)]
pub(super) fn take_copy_probe() -> usize {
    COPIES.with(|count| count.replace(0))
}

#[cfg(test)]
pub(super) fn take_preparation_probe() -> usize {
    PREPARATIONS.with(|count| count.replace(0))
}

#[cfg(test)]
pub(super) fn take_projection_probe() -> (usize, usize) {
    (
        PROJECTION_CALLS.with(|count| count.replace(0)),
        PROJECTION_ROW_CLONES.with(|count| count.replace(0)),
    )
}

pub(super) struct ResolvedCollection {
    pub(super) value: Option<Value>,
    pub(super) proof: Value,
    pub(super) bytes: usize,
}

// Private, operation-local preparation. These authenticated handles survive only
// the complete-map preflight; no caller-provided JSON can construct this proof.
pub(super) struct PreparedCollection {
    family: read_operation::ReadValue,
    members: Vec<Option<read_operation::ReadValue>>,
    output_name: String,
    pub(super) proof: Value,
    pub(super) bytes: usize,
    pub(super) shape: read_operation::LogicalShape,
}

impl PreparedCollection {
    /// Project exact physical-member matches only after complete preparation.
    /// This is response data, not the retained admission proof or permission.
    pub(super) fn observed_matches(
        self,
        c: &Connection,
        p: &OperationalProfile,
        source: &Value,
    ) -> Result<Option<Value>, Error> {
        #[cfg(test)]
        PROJECTION_CALLS.with(|count| count.set(count.get() + 1));
        let rows = self.family["outputs"][&self.output_name]["collection"]
            .as_array()
            .ok_or(Error("CORRUPT_STORE"))?;
        if rows.len() != self.members.len() {
            return Err(Error("CORRUPT_STORE"));
        }
        let mut selected_indices = Vec::new();
        let mut array_bytes = 2usize;
        let mut array_shape = read_operation::LogicalShape { nodes: 1, depth: 0 };
        for (ordinal, (row, member)) in rows.iter().zip(&self.members).enumerate() {
            read_operation::step(c, 4)?;
            let Some(member) = member else {
                continue;
            };
            let mut matched = true;
            for (actual, supplied) in [
                (
                    member["command"]["command_id"].as_str(),
                    source["producer_command_id"].as_str(),
                ),
                (
                    member["command"]["arguments"]["task_path"].as_str(),
                    source["task_path"].as_str(),
                ),
                (
                    Some(self.output_name.as_str()),
                    source["output_name"].as_str(),
                ),
                (row["result_id"].as_str(), source["result_id"].as_str()),
            ] {
                let Some((actual, supplied)) = actual.zip(supplied) else {
                    matched = false;
                    break;
                };
                read_operation::step(
                    c,
                    actual
                        .len()
                        .checked_add(supplied.len())
                        .ok_or(Error("RESOURCE_LIMIT"))?,
                )?;
                if actual != supplied {
                    matched = false;
                    break;
                }
            }
            if !matched {
                continue;
            }
            if selected_indices.len() == p.query_rows {
                return Err(Error("RESOURCE_LIMIT"));
            }
            let row_fields = row.as_object().ok_or(Error("CORRUPT_STORE"))?;
            read_operation::step(
                c,
                (row_fields.len() + 4)
                    .checked_mul(std::mem::size_of::<(&str, &Value)>())
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            let mut fields: Vec<_> = row_fields
                .iter()
                .map(|(key, value)| (key.as_str(), value))
                .collect();
            fields.extend([
                (
                    "producer_task_path",
                    &member["command"]["arguments"]["task_path"],
                ),
                ("producer_attempt_id", &member["attempt_id"]),
                ("producer_run_id", &member["run_id"]),
                ("completion_sequence", &member["committed_sequence"]),
            ]);
            let (bytes, shape) = observed_object_bounds(c, p, &fields)?;
            array_bytes = array_bytes
                .checked_add(bytes)
                .and_then(|total| total.checked_add(usize::from(!selected_indices.is_empty())))
                .ok_or(Error("RESOURCE_LIMIT"))?;
            array_shape = read_operation::append_logical_member(
                c,
                array_shape,
                shape,
                array_bytes,
                p.limits,
            )?;
            read_operation::step(c, std::mem::size_of::<usize>())?;
            selected_indices.push(ordinal);
        }
        if selected_indices.is_empty() {
            return Ok(None);
        }
        let proof_fields = self.proof.as_object().ok_or(Error("CORRUPT_STORE"))?;
        read_operation::step(
            c,
            (proof_fields.len() + 1)
                .checked_mul(std::mem::size_of::<(&str, &Value)>())
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        let mut fields: Vec<_> = proof_fields
            .iter()
            .map(|(key, value)| (key.as_str(), value))
            .collect();
        let placeholder = Value::Null;
        fields.push(("members", &placeholder));
        let (wrapper_bytes, wrapper_shape) = observed_object_bounds(c, p, &fields)?;
        let response_bytes = wrapper_bytes
            .checked_sub(4)
            .and_then(|bytes| bytes.checked_add(array_bytes))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        read_operation::compose_logical_member(
            c,
            wrapper_shape,
            array_shape,
            response_bytes,
            p.limits,
        )?;
        // The entire response's structural/encoded bounds pass before copying
        // any member projection. Retain charges for each actual metadata copy.
        read_operation::step(
            c,
            selected_indices
                .len()
                .checked_mul(std::mem::size_of::<Value>())
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        let mut matches = Vec::with_capacity(selected_indices.len());
        for ordinal in selected_indices {
            let row = &rows[ordinal];
            let member = self.members[ordinal]
                .as_ref()
                .ok_or(Error("CORRUPT_STORE"))?;
            for value in [
                row,
                &member["command"]["arguments"]["task_path"],
                &member["attempt_id"],
                &member["run_id"],
                &member["committed_sequence"],
            ] {
                read_operation::copy_value(c, p, value, 0)?;
            }
            #[cfg(test)]
            PROJECTION_ROW_CLONES.with(|count| count.set(count.get() + 1));
            let mut selected = row.clone();
            selected["producer_task_path"] = member["command"]["arguments"]["task_path"].clone();
            selected["producer_attempt_id"] = member["attempt_id"].clone();
            selected["producer_run_id"] = member["run_id"].clone();
            selected["completion_sequence"] = member["committed_sequence"].clone();
            matches.push(selected);
        }
        let mut response = self.proof;
        response["members"] = Value::Array(matches);
        Ok(Some(response))
    }

    pub(super) fn materialize(
        self,
        c: &Connection,
        copy: bool,
    ) -> Result<ResolvedCollection, Error> {
        let rows = self.family["outputs"][&self.output_name]["collection"]
            .as_array()
            .ok_or(Error("CORRUPT_STORE"))?;
        let value = if copy {
            read_operation::step(c, self.bytes)?;
            #[cfg(test)]
            COPIES.with(|count| count.set(count.get() + 1));
            let mut items = Vec::with_capacity(rows.len());
            for (row, receipt) in rows.iter().zip(self.members) {
                let mut entries = object!({"key":{"tag":"text","value":row["key"]},
                    "presence":{"tag":"text","value":row["presence"]}});
                if let Some(receipt) = receipt {
                    entries["value"] =
                        receipt["outputs"][&self.output_name]["result"]["payload"]["value"].clone();
                }
                // Move the already owned slot/list trees instead of serializing
                // them again through json!'s borrowed-expression wrapper.
                items.push(Value::Object(serde_json::Map::from_iter([
                    ("tag".into(), "map".into()),
                    ("entries".into(), entries),
                ])));
            }
            Some(Value::Object(serde_json::Map::from_iter([
                ("tag".into(), "list".into()),
                ("items".into(), Value::Array(items)),
            ])))
        } else {
            None
        };
        Ok(ResolvedCollection {
            value,
            proof: self.proof,
            bytes: self.bytes,
        })
    }
}

fn observed_object_bounds(
    c: &Connection,
    p: &OperationalProfile,
    fields: &[(&str, &Value)],
) -> Result<(usize, read_operation::LogicalShape), Error> {
    let mut nodes = Some(1usize);
    let mut depth = Some(0usize);
    let bytes =
        read_operation::admit_logical_object_parts(c, fields, p.limits, &mut |_, _, shape| {
            nodes = nodes.and_then(|nodes| nodes.checked_add(shape.nodes));
            depth = depth
                .zip(shape.depth.checked_add(1))
                .map(|(depth, child)| depth.max(child));
        })?;
    Ok((
        bytes,
        read_operation::LogicalShape {
            nodes: nodes.ok_or(Error("RESOURCE_LIMIT"))?,
            depth: depth.ok_or(Error("RESOURCE_LIMIT"))?,
        },
    ))
}

/// Replace one null field in a small admitted wrapper before copying its member.
fn wrapped(
    c: &Connection,
    p: &OperationalProfile,
    limits: flow_model::Limits,
    wrapper: &Value,
    members: &[&Value],
) -> Result<(usize, read_operation::LogicalShape), Error> {
    let (mut bytes, mut shape) = read_operation::admit_logical_bounds(c, wrapper)?;
    for member in members {
        let (size, member_shape) = read_operation::admit_logical_bounds(c, member)?;
        bytes = bytes
            .checked_sub(4)
            .and_then(|n| n.checked_add(size))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        shape = read_operation::compose_logical_member(c, shape, member_shape, bytes, limits)?;
    }
    // The inherited operation checks structural limits too; the explicit inline
    // limit is not a new allowance and cannot enlarge the original profile.
    if bytes > p.limits.bytes {
        return Err(Error("RESOURCE_LIMIT"));
    }
    Ok((bytes, shape))
}

/// The named input and the caller's proposed collection proof, not yet verified.
pub(super) struct CollectionInput<'a> {
    pub name: &'a str,
    pub binding: &'a Value,
    pub candidate: &'a Value,
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(super) fn prepare(
    c: &Connection,
    p: &OperationalProfile,
    command: &Value,
    definition: &Value,
    name: &str,
    binding: &Value,
    candidate: &Value,
    cut: i64,
) -> Result<PreparedCollection, Error> {
    prepare_with_history(
        c,
        p,
        command,
        definition,
        CollectionInput {
            name,
            binding,
            candidate,
        },
        cut,
        None,
    )
}

pub(super) fn prepare_with_history(
    c: &Connection,
    p: &OperationalProfile,
    command: &Value,
    definition: &Value,
    input: CollectionInput<'_>,
    cut: i64,
    history: Option<&workflows::ValidatedHistory>,
) -> Result<PreparedCollection, Error> {
    let CollectionInput {
        name,
        binding,
        candidate,
    } = input;
    if !expansion_families::capability(c, p, crate::storage_format::EXPANSION_COLLECTION_DATA)? {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    let reference = CollectionReference::parse_with_meter(candidate, p.limits, &mut |n| {
        read_operation::step(c, n)
    })?;
    let flow_model::binding::Binding::Collection {
        task_path,
        output_name,
    } = flow_model::binding::parse(binding, p.limits)?
    else {
        return Err(Error("INPUT_COLLECTION_SCOPE_MISMATCH"));
    };
    let workflow = command["arguments"]["workflow_id"]
        .as_str()
        .ok_or(Error("COLLECTION_WORKFLOW_REQUIRED"))?;
    let initial = workflows::initial(c, p, workflow)?.ok_or(Error("WORKFLOW_NOT_FOUND"))?;
    let consumer = command["arguments"]["task_path"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let original = flow_model::task_context::select_task(
        &initial["construction"]["definition"],
        consumer,
        p.limits,
    )?;
    read_operation::copy_value(c, p, binding, 0)?;
    if initial["construction"]["definition"]["record_id"] != definition["record_id"]
        || original["bindings"].get(name) != Some(binding)
        || initial["task_commands"][consumer] != command["command_id"]
        || initial["task_commands"][task_path] != reference.producer_command_id()
        || reference.output_name() != output_name
        || initial["command"]["workspace"] != command["workspace"]
        || initial["command"]["profile_id"] != command["profile_id"]
        || initial["command"]["expected_incarnation"] != command["expected_incarnation"]
        || initial["command"]["arguments"]["construction_id"]
            != command["arguments"]["construction_id"]
        || initial["command"]["arguments"]["construction_request_digest"]
            != command["arguments"]["construction_request_digest"]
    {
        return Err(Error("INPUT_COLLECTION_SCOPE_MISMATCH"));
    }
    let producer_partition = flow_model::workflow::partitions::effective_partition_from_validated(
        &initial["command"]["arguments"],
        task_path,
        &mut |n| read_operation::step(c, n),
    )?;
    let consumer_partition = flow_model::workflow::partitions::effective_partition_from_validated(
        &initial["command"]["arguments"],
        consumer,
        &mut |n| read_operation::step(c, n),
    )?;
    if producer_partition != consumer_partition
        || command["arguments"].get("partition") != consumer_partition
    {
        return Err(Error("PARTITION_INPUT_SCOPE_MISMATCH"));
    }
    let family = if let Some(history) = history {
        history.check(c, p, workflow)?;
        history.check_cut(c, p, cut)?;
        history.task(c, p, task_path)?
    } else {
        expansion_families::read(c, p, &initial, task_path)?
    }
    .ok_or(Error("INPUT_COLLECTION_NOT_COMMITTED"))?;
    let sequence = i64::try_from(reference.family_sequence())
        .map_err(|_| Error("INPUT_COLLECTION_SCOPE_MISMATCH"))?;
    if sequence > cut
        || family.get("committed_sequence") != candidate.get("family_sequence")
        || family["command_id"] != reference.producer_command_id()
        || family["seal_id"] != reference.seal_id()
        || family["workflow_id"] != workflow
        || family["task_path"] != task_path
        || family["execution"] != "SUCCEEDED"
        || family["required_outputs"] != "COMPLETE"
        || family["resources_released"] != true
        || family["shutdown"] != "QUIESCENT"
    {
        return Err(Error("INPUT_COLLECTION_NOT_COMMITTED"));
    }
    let family_digest = family.family_encoding()?.digest();
    read_operation::step(
        c,
        family_digest
            .len()
            .checked_add(reference.family_digest().len())
            .ok_or(Error("RESOURCE_LIMIT"))?,
    )?;
    if family_digest != reference.family_digest() {
        return Err(Error("INPUT_COLLECTION_MISMATCH"));
    }
    let output = family["outputs"]
        .get(output_name)
        .ok_or(Error("INPUT_COLLECTION_MISMATCH"))?;
    if output["presence"] != "PRESENT" {
        return Err(Error("INPUT_COLLECTION_NOT_COMMITTED"));
    }
    let rows = output["collection"]
        .as_array()
        .ok_or(Error("CORRUPT_STORE"))?;
    let limits = flow_model::Limits {
        bytes: p.limits.bytes.min(p.limit("inline_value_bytes")?),
        ..p.limits
    };
    let mut items_bytes = 2usize;
    let mut items_shape = read_operation::LogicalShape { nodes: 1, depth: 0 };
    read_operation::step(
        c,
        rows.len()
            .checked_mul(std::mem::size_of::<Option<read_operation::ReadValue>>())
            .ok_or(Error("RESOURCE_LIMIT"))?,
    )?;
    let mut values = Vec::with_capacity(rows.len());
    for (ordinal, row) in rows.iter().enumerate() {
        read_operation::step(c, 64)?;
        if row["ordinal"]
            .as_str()
            .and_then(|value| value.parse::<usize>().ok())
            != Some(ordinal)
        {
            return Err(Error("CORRUPT_STORE"));
        }
        let key = row
            .get("key")
            .filter(|key| key.is_string())
            .ok_or(Error("CORRUPT_STORE"))?;
        let key_wrapper = object!({"tag":"text","value":null});
        let (key_bytes, key_shape) = wrapped(c, p, limits, &key_wrapper, &[key])?;
        let entries = match row["presence"].as_str() {
            Some("PRESENT") => {
                object!({"key":null,"presence":{"tag":"text","value":"PRESENT"},"value":null})
            }
            Some("ABSENT") if row["result_id"].is_null() => {
                object!({"key":null,"presence":{"tag":"text","value":"ABSENT"}})
            }
            _ => return Err(Error("INPUT_COLLECTION_NOT_COMMITTED")),
        };
        let (mut entries_bytes, mut entries_shape) =
            read_operation::admit_logical_bounds(c, &entries)?;
        entries_bytes = entries_bytes
            .checked_sub(4)
            .and_then(|n| n.checked_add(key_bytes))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        entries_shape = read_operation::compose_logical_member(
            c,
            entries_shape,
            key_shape,
            entries_bytes,
            limits,
        )?;
        let value = if row["presence"] == "PRESENT" {
            let id = row["command_id"].as_str().ok_or(Error("CORRUPT_STORE"))?;
            let receipt = if let Some(history) = history {
                history.completion(c, p, id)?
            } else {
                task_completions::read(c, p, id)?
            }
            .ok_or(Error("INPUT_COLLECTION_NOT_COMMITTED"))?;
            let result = &receipt["outputs"][output_name]["result"];
            let payload = &result["payload"];
            if result["record_id"] != row["result_id"]
                || payload["codec"] != "json"
                || payload["codec_version"] != "1"
                || !payload["schema_id"].is_null()
                || !payload["blob_digest"].is_null()
            {
                return Err(Error("UNSUPPORTED_COLLECTION_OUTPUT"));
            }
            let (bytes, shape) = read_operation::admit_logical_bounds(c, &payload["value"])?;
            read_operation::step(c, bytes)?;
            flow_model::value::validate(&payload["value"], limits)?;
            entries_bytes = entries_bytes
                .checked_sub(4)
                .and_then(|n| n.checked_add(bytes))
                .ok_or(Error("RESOURCE_LIMIT"))?;
            entries_shape = read_operation::compose_logical_member(
                c,
                entries_shape,
                shape,
                entries_bytes,
                limits,
            )?;
            Some(receipt)
        } else {
            None
        };
        let slot_wrapper = object!({"tag":"map","entries":null});
        let (slot_bytes, slot_shape) = read_operation::admit_logical_bounds(c, &slot_wrapper)?;
        let slot_bytes = slot_bytes
            .checked_sub(4)
            .and_then(|n| n.checked_add(entries_bytes))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        let slot_shape = read_operation::compose_logical_member(
            c,
            slot_shape,
            entries_shape,
            slot_bytes,
            limits,
        )?;
        items_bytes = items_bytes
            .checked_add(slot_bytes + usize::from(ordinal > 0))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        items_shape =
            read_operation::append_logical_member(c, items_shape, slot_shape, items_bytes, limits)?;
        values.push(value);
    }
    let wrapper = object!({"tag":"list","items":null});
    let (wrapper_bytes, wrapper_shape) = read_operation::admit_logical_bounds(c, &wrapper)?;
    let total = wrapper_bytes
        .checked_sub(4)
        .and_then(|n| n.checked_add(items_bytes))
        .ok_or(Error("RESOURCE_LIMIT"))?;
    let shape =
        read_operation::compose_logical_member(c, wrapper_shape, items_shape, total, limits)?;
    // All member, key and wrapper bounds have passed before any payload copy.
    read_operation::step(c, 1024 + task_path.len() + workflow.len())?;
    let mut proof = reference.to_value();
    proof["producer_task_path"] = task_path.into();
    proof["workflow_id"] = workflow.into();
    proof["run_id"] = initial["records"]["run"]["record_id"].clone();
    read_operation::copy_text_bytes(c, output_name)?;
    #[cfg(test)]
    PREPARATIONS.with(|count| count.set(count.get() + 1));
    Ok(PreparedCollection {
        family,
        members: values,
        output_name: output_name.to_owned(),
        proof,
        bytes: total,
        shape,
    })
}
