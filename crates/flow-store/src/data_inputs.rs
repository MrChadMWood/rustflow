//! Exact committed builtin-input selection. No latest-task or implicit reuse query.
use super::*;

#[cfg(test)]
#[path = "preflight_reuse_controls.rs"]
pub(super) mod preflight_reuse_controls;

#[cfg(test)]
thread_local! {
    static COLLECTION_COMPARISONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(super) fn take_collection_comparison_probe() -> usize {
    COLLECTION_COMPARISONS.with(|count| count.replace(0))
}

pub(super) struct MaterializedInputs {
    pub bindings: Value,
    pub provenance: Value,
    pub runtime_context: Option<Value>,
}

/// The task whose inputs are being resolved, at the caller's exact cut.
/// Grouping these inputs does not establish a validated history or proof.
pub(super) struct InputSubject<'a> {
    pub command: &'a Value,
    pub definition: &'a Value,
    pub task: &'a Value,
    pub cut: i64,
}

pub(super) fn materialize(
    connection: &Connection,
    profile: &OperationalProfile,
    command: &Value,
    definition: &Value,
    task: &Value,
    cut: i64,
    runtime_binding: Option<&Value>,
) -> Result<MaterializedInputs, Error> {
    materialize_with_history(
        connection,
        profile,
        InputSubject {
            command,
            definition,
            task,
            cut,
        },
        runtime_binding,
        None,
    )
}

pub(super) fn materialize_with_history(
    connection: &Connection,
    profile: &OperationalProfile,
    subject: InputSubject<'_>,
    runtime_binding: Option<&Value>,
    history: Option<&workflows::ValidatedHistory>,
) -> Result<MaterializedInputs, Error> {
    let resolved = resolve_with_history(
        connection,
        profile,
        subject,
        Resolution::Materialize(runtime_binding),
        history,
    )?;
    Ok(MaterializedInputs {
        bindings: resolved.values.ok_or(Error("CORRUPT_STORE"))?,
        provenance: resolved.provenance,
        runtime_context: resolved.runtime_context,
    })
}

pub(super) fn provenance(
    connection: &Connection,
    profile: &OperationalProfile,
    command: &Value,
    definition: &Value,
    task: &Value,
    cut: i64,
) -> Result<Value, Error> {
    Ok(resolve(
        connection,
        profile,
        command,
        definition,
        task,
        cut,
        Resolution::ProofOnly,
    )?
    .provenance)
}

enum Resolution<'a> {
    PrepareCollections(Option<&'a Value>),
    Materialize(Option<&'a Value>),
    VerifyMaterialized(Option<&'a Value>, &'a Value),
    ProofOnly,
    ObservedMatching(&'a Value, Option<&'a Value>),
    ObservedAll(&'a Value),
}

/// Verify the complete retained map and retain the compact proofs already owned
/// by that derivation. No worker payloads or caller-supplied proofs are copied.
#[allow(clippy::too_many_arguments)]
pub(super) fn inspect_all_provenance(
    connection: &Connection,
    profile: &OperationalProfile,
    command: &Value,
    definition: &Value,
    task: &Value,
    cut: i64,
    expected: &Value,
) -> Result<Value, Error> {
    Ok(resolve(
        connection,
        profile,
        command,
        definition,
        task,
        cut,
        Resolution::ObservedAll(expected),
    )?
    .provenance)
}

/// Reconstruct and compare every retained DATA proof, constructing an owned
/// response proof only for exact source matches. No source requests identity
/// verification only, with no owned proofs. Filtering never skips a proof.
#[allow(clippy::too_many_arguments)]
pub(super) fn inspect_provenance(
    connection: &Connection,
    profile: &OperationalProfile,
    command: &Value,
    definition: &Value,
    task: &Value,
    cut: i64,
    expected: &Value,
    source: Option<&Value>,
) -> Result<Value, Error> {
    Ok(resolve(
        connection,
        profile,
        command,
        definition,
        task,
        cut,
        Resolution::ObservedMatching(expected, source),
    )?
    .provenance)
}

// All actual fields come from independently validated immutable native proofs.
// Reject incompatible candidate shapes before traversing untrusted children.
// No canonical buffers or second JSON trees are needed for these comparisons.
fn compare_proof_field(
    connection: &Connection,
    actual: &Value,
    candidate: &Value,
) -> Result<(), Error> {
    read_operation::step(connection, 1)?;
    match actual {
        Value::String(text) => {
            let supplied = candidate.as_str().ok_or(Error("PERMIT_BINDING_MISMATCH"))?;
            read_operation::step(
                connection,
                text.len()
                    .checked_add(supplied.len())
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            if text != supplied {
                return Err(Error("PERMIT_BINDING_MISMATCH"));
            }
        }
        Value::Number(number) => {
            read_operation::step(connection, 32)?;
            if candidate.as_u64() != number.as_u64() || number.as_u64().is_none() {
                return Err(Error("PERMIT_BINDING_MISMATCH"));
            }
        }
        Value::Object(fields) => {
            let supplied = candidate
                .as_object()
                .ok_or(Error("PERMIT_BINDING_MISMATCH"))?;
            if fields.len() != supplied.len() {
                return Err(Error("PERMIT_BINDING_MISMATCH"));
            }
            for (name, field) in fields {
                read_operation::step(connection, name.len() + 1)?;
                compare_proof_field(
                    connection,
                    field,
                    supplied.get(name).ok_or(Error("PERMIT_BINDING_MISMATCH"))?,
                )?;
            }
        }
        _ => return Err(Error("CORRUPT_STORE")),
    }
    Ok(())
}

pub(super) struct VerifiedInputs {
    pub bindings: Value,
    pub runtime_context: Option<Value>,
}

// Mirrors materialize's resolution scope plus the borrowed comparison target.
#[allow(clippy::too_many_arguments)]
#[cfg(test)]
pub(super) fn verify_materialized(
    connection: &Connection,
    profile: &OperationalProfile,
    command: &Value,
    definition: &Value,
    task: &Value,
    cut: i64,
    runtime_binding: Option<&Value>,
    expected_provenance: &Value,
) -> Result<VerifiedInputs, Error> {
    verify_materialized_with_history(
        connection,
        profile,
        InputSubject {
            command,
            definition,
            task,
            cut,
        },
        runtime_binding,
        expected_provenance,
        None,
    )
}

pub(super) fn verify_materialized_with_history(
    connection: &Connection,
    profile: &OperationalProfile,
    subject: InputSubject<'_>,
    runtime_binding: Option<&Value>,
    expected_provenance: &Value,
    history: Option<&workflows::ValidatedHistory>,
) -> Result<VerifiedInputs, Error> {
    let resolved = resolve_with_history(
        connection,
        profile,
        subject,
        Resolution::VerifyMaterialized(runtime_binding, expected_provenance),
        history,
    )?;
    Ok(VerifiedInputs {
        bindings: resolved.values.ok_or(Error("CORRUPT_STORE"))?,
        runtime_context: resolved.runtime_context,
    })
}
struct ResolvedInputs {
    values: Option<Value>,
    provenance: Value,
    runtime_context: Option<Value>,
    shapes: std::collections::BTreeMap<String, (usize, read_operation::LogicalShape)>,
    collections: std::collections::BTreeMap<String, collection_inputs::PreparedCollection>,
}

// A private handoff, not reusable proof authority. The sole verified constructor
// is in resolve after whole-map preflight; resolve_inner's only caller is resolve.
// That immediate move preserves the operation, connection, profile, cut, command,
// Definition and task. The map is hidden after minting, not universally immutable:
// PreparedCollection's proof is mutable elsewhere in the parent module.
enum PreparedCollections<'a> {
    Raw(std::collections::BTreeMap<String, collection_inputs::PreparedCollection>),
    VerifiedMatching {
        collections: std::collections::BTreeMap<String, collection_inputs::PreparedCollection>,
        expected: &'a Value,
    },
}

impl PreparedCollections<'_> {
    fn remove(
        &mut self,
        name: &str,
        mode: &Resolution<'_>,
    ) -> Option<(collection_inputs::PreparedCollection, bool)> {
        match self {
            Self::Raw(collections) => collections.remove(name).map(|item| (item, false)),
            Self::VerifiedMatching {
                collections,
                expected,
            } => collections.remove(name).map(|item| {
                let verified = matches!(mode, Resolution::ObservedMatching(current, Some(_))
                    if std::ptr::eq(*expected, *current));
                (item, verified)
            }),
        }
    }
}

fn resolve(
    connection: &Connection,
    profile: &OperationalProfile,
    command: &Value,
    definition: &Value,
    task: &Value,
    cut: i64,
    mode: Resolution<'_>,
) -> Result<ResolvedInputs, Error> {
    resolve_with_history(
        connection,
        profile,
        InputSubject {
            command,
            definition,
            task,
            cut,
        },
        mode,
        None,
    )
}

fn resolve_with_history(
    connection: &Connection,
    profile: &OperationalProfile,
    subject: InputSubject<'_>,
    mode: Resolution<'_>,
    history: Option<&workflows::ValidatedHistory>,
) -> Result<ResolvedInputs, Error> {
    let InputSubject {
        command,
        definition,
        task,
        cut,
    } = subject;
    if let Some(history) = history {
        history.check(
            connection,
            profile,
            command["arguments"]["workflow_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?,
        )?;
        history.check_cut(connection, profile, cut)?;
    }
    if command["arguments"].get("input_collections").is_some()
        || task["bindings"].as_object().is_some_and(|bindings| {
            bindings
                .values()
                .any(|binding| binding["kind"] == "collection")
        })
    {
        // Review is also a standalone native entry point. One operation spans
        // every binding and the final materialized map; an outer operation is
        // inherited unchanged, never renewed for each collection/member.
        let operation =
            read_operation::Operation::begin(connection, profile, std::time::Instant::now())?;
        let result = (|| {
            let mut collections = PreparedCollections::Raw(std::collections::BTreeMap::new());
            if matches!(
                mode,
                Resolution::Materialize(_)
                    | Resolution::VerifyMaterialized(_, _)
                    | Resolution::ObservedMatching(_, Some(_))
            ) {
                let proof_mode = match &mode {
                    Resolution::VerifyMaterialized(_, expected)
                    | Resolution::ObservedMatching(expected, Some(_)) => {
                        Resolution::PrepareCollections(Some(expected))
                    }
                    _ => Resolution::PrepareCollections(None),
                };
                let prepared = resolve_inner_with_history(
                    connection, profile, command, definition, task, cut, proof_mode, None, history,
                )?;
                let binding = match &mode {
                    Resolution::Materialize(binding)
                    | Resolution::VerifyMaterialized(binding, _) => *binding,
                    _ => None,
                };
                if !matches!(mode, Resolution::ObservedMatching(_, _)) {
                    admit_complete_inputs(
                        connection,
                        profile,
                        command,
                        definition,
                        task,
                        cut,
                        binding,
                        &prepared.shapes,
                    )?;
                }
                // Success includes every collection, singleton and final map
                // cardinality. Only this immediate Matching pass may reuse it;
                // no callback or scope change intervenes before resolve_inner.
                collections = match &mode {
                    Resolution::ObservedMatching(expected, Some(_)) => {
                        PreparedCollections::VerifiedMatching {
                            collections: prepared.collections,
                            expected,
                        }
                    }
                    _ => PreparedCollections::Raw(prepared.collections),
                };
            }
            resolve_inner_with_history(
                connection,
                profile,
                command,
                definition,
                task,
                cut,
                mode,
                Some(collections),
                history,
            )
        })();
        return operation.finish(connection, result);
    }
    resolve_inner_with_history(
        connection, profile, command, definition, task, cut, mode, None, history,
    )
}

#[allow(clippy::too_many_arguments)]
#[cfg(test)]
fn resolve_inner(
    connection: &Connection,
    profile: &OperationalProfile,
    command: &Value,
    definition: &Value,
    task: &Value,
    cut: i64,
    mode: Resolution<'_>,
    prepared: Option<PreparedCollections<'_>>,
) -> Result<ResolvedInputs, Error> {
    resolve_inner_with_history(
        connection, profile, command, definition, task, cut, mode, prepared, None,
    )
}

#[allow(clippy::too_many_arguments)]
fn resolve_inner_with_history(
    connection: &Connection,
    profile: &OperationalProfile,
    command: &Value,
    definition: &Value,
    task: &Value,
    cut: i64,
    mode: Resolution<'_>,
    mut prepared: Option<PreparedCollections<'_>>,
    history: Option<&workflows::ValidatedHistory>,
) -> Result<ResolvedInputs, Error> {
    let copy_values = !matches!(
        mode,
        Resolution::ProofOnly
            | Resolution::ObservedMatching(_, _)
            | Resolution::ObservedAll(_)
            | Resolution::PrepareCollections(_)
    );
    let collect_shapes = command["arguments"].get("input_collections").is_some();
    let mut shapes = std::collections::BTreeMap::new();
    let mut retained = std::collections::BTreeMap::new();
    let expected = match &mode {
        Resolution::VerifyMaterialized(_, expected)
        | Resolution::ObservedMatching(expected, _)
        | Resolution::ObservedAll(expected)
        | Resolution::PrepareCollections(Some(expected)) => Some(
            expected
                .as_object()
                .ok_or(Error("PERMIT_BINDING_MISMATCH"))?,
        ),
        _ => None,
    };
    let mut value_bytes = 0usize;
    let path = task["path"].as_str().ok_or(Error("CORRUPT_STORE"))?;
    if command["arguments"].get("workflow_id").is_none()
        && definition["payload"]["edges"]
            .as_array()
            .ok_or(Error("CORRUPT_STORE"))?
            .iter()
            .any(|edge| edge["to_task"] == path && edge["kind"] != "DATA")
    {
        return Err(Error("UNRESOLVED_TASK_DEPENDENCIES"));
    }
    let empty = serde_json::Map::new();
    let supplied = match command["arguments"].get("input_results") {
        Some(value) => value.as_object().ok_or(Error("INVALID_INPUT_RESULTS"))?,
        None => &empty,
    };
    let bindings = task["bindings"].as_object().ok_or(Error("CORRUPT_STORE"))?;
    let collections = match command["arguments"].get("input_collections") {
        Some(value) => value.as_object().ok_or(Error("INVALID_INPUT_COLLECTION"))?,
        None => &empty,
    };
    if collections.keys().any(|name| {
        bindings
            .get(name)
            .is_none_or(|binding| binding["kind"] != "collection")
            || supplied.contains_key(name)
    }) {
        return Err(Error("INVALID_INPUT_COLLECTION"));
    }
    if supplied.keys().any(|name| {
        bindings
            .get(name)
            .is_none_or(|binding| binding["kind"] != "output")
    }) {
        return Err(Error("INVALID_INPUT_RESULTS"));
    }
    let mut values = serde_json::Map::new();
    let mut provenance = serde_json::Map::new();
    let mut output_count = 0usize;
    for (name, binding) in bindings {
        if binding["kind"] == "collection" {
            output_count = output_count.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
            let candidate = collections
                .get(name)
                .ok_or(Error("UNRESOLVED_TASK_DEPENDENCIES"))?;
            let (collection, verified_matching) = match prepared
                .as_mut()
                .and_then(|items| items.remove(name, &mode))
            {
                Some(entry) => entry,
                None => (
                    collection_inputs::prepare_with_history(
                        connection,
                        profile,
                        command,
                        definition,
                        collection_inputs::CollectionInput {
                            name,
                            binding,
                            candidate,
                        },
                        cut,
                        history,
                    )?,
                    false,
                ),
            };
            read_operation::copy_text_bytes(connection, name)?;
            shapes.insert(name.clone(), (collection.bytes, collection.shape));
            if let Some(expected) = expected.filter(|_| !verified_matching) {
                #[cfg(test)]
                COLLECTION_COMPARISONS.with(|count| count.set(count.get() + 1));
                compare_proof_field(
                    connection,
                    &collection.proof,
                    expected.get(name).ok_or(Error("PERMIT_BINDING_MISMATCH"))?,
                )?;
            }
            if matches!(mode, Resolution::PrepareCollections(_)) {
                read_operation::copy_text_bytes(connection, name)?;
                retained.insert(name.clone(), collection);
                continue;
            }
            if let Resolution::ObservedMatching(_, Some(source)) = &mode {
                if let Some(proof) = collection.observed_matches(connection, profile, source)? {
                    provenance.insert(name.clone(), proof);
                }
                continue;
            }
            let resolved = collection.materialize(connection, copy_values)?;
            if expected.is_none() || matches!(mode, Resolution::ObservedAll(_)) {
                provenance.insert(name.clone(), resolved.proof);
            }
            if let Some(value) = resolved.value {
                value_bytes = value_bytes
                    .checked_add(resolved.bytes)
                    .ok_or(Error("RESOURCE_LIMIT"))?;
                values.insert(name.clone(), value);
            }
            continue;
        }
        if binding["kind"] != "output" {
            continue;
        }
        output_count = output_count.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
        let reference = supplied
            .get(name)
            .ok_or(Error("UNRESOLVED_TASK_DEPENDENCIES"))?;
        if reference["output_name"] != binding["output_name"] {
            return Err(Error("INPUT_RESULT_SCOPE_MISMATCH"));
        }
        let id = reference["producer_command_id"]
            .as_str()
            .ok_or(Error("INVALID_INPUT_RESULTS"))?;
        if command["command_id"] == id {
            return Err(Error("INPUT_RESULT_SCOPE_MISMATCH"));
        }
        let producer = if let Some(history) = history {
            history.completion(connection, profile, id)?
        } else {
            task_completions::read(connection, profile, id)?
        }
        .ok_or(Error("INPUT_RESULT_NOT_COMMITTED"))?;
        let sequence = producer["committed_sequence"]
            .as_str()
            .and_then(|s| s.parse::<i64>().ok())
            .ok_or(Error("CORRUPT_STORE"))?;
        if sequence > cut
            || producer["execution"] != "SUCCEEDED"
            || producer["required_outputs"] != "COMPLETE"
            || producer["output_commit"] != "COMMITTED"
        {
            return Err(Error("INPUT_RESULT_NOT_COMMITTED"));
        }
        let source = &producer["command"];
        let mapped = binding.get("mapping_relation_id").is_some();
        if !mapped && source["arguments"].get("partition") != command["arguments"].get("partition")
        {
            return Err(Error("PARTITION_INPUT_SCOPE_MISMATCH"));
        }
        if source["workspace"] != command["workspace"]
            || source["expected_incarnation"] != command["expected_incarnation"]
            || source["profile_id"] != command["profile_id"]
            || source["arguments"]["construction_id"] != command["arguments"]["construction_id"]
            || source["arguments"]["construction_request_digest"]
                != command["arguments"]["construction_request_digest"]
            || source["arguments"]["task_path"] != binding["task_path"]
        {
            return Err(Error("INPUT_RESULT_SCOPE_MISMATCH"));
        }
        if command["arguments"].get("workflow_id").is_some()
            && source["arguments"]["workflow_id"] != command["arguments"]["workflow_id"]
        {
            return Err(Error("INPUT_RESULT_SCOPE_MISMATCH"));
        }
        let admission =
            runtime_admissions::load(connection, profile, id)?.ok_or(Error("CORRUPT_STORE"))?;
        if admission["context"]["definition_id"] != definition["record_id"]
            || admission["context"]["environment_id"] != task["implementation"]["environment_id"]
        {
            return Err(Error("INPUT_RESULT_SCOPE_MISMATCH"));
        }
        let output = producer["outputs"]
            .get(
                reference["output_name"]
                    .as_str()
                    .ok_or(Error("INVALID_INPUT_RESULTS"))?,
            )
            .ok_or(Error("INPUT_RESULT_NOT_COMMITTED"))?;
        if output["presence"] != "PRESENT"
            || output["result"]["record_id"] != reference["result_id"]
        {
            return Err(Error("INPUT_RESULT_MISMATCH"));
        }
        if mapped {
            let contract = flow_model::workflow::partitions::MappedDataInput::parse(
                binding,
                profile.limits,
                &mut |n| read_operation::step(connection, n),
            )?;
            let workflow_id = command["arguments"]["workflow_id"]
                .as_str()
                .ok_or(Error("PARTITION_MAPPING_REQUIRES_WORKFLOW"))?;
            let invocation = workflows::initial(connection, profile, workflow_id)?
                .ok_or(Error("WORKFLOW_NOT_FOUND"))?;
            if invocation["construction"]["definition"]["record_id"] != definition["record_id"]
                || command["arguments"]["task_path"] != path
            {
                return Err(Error("INPUT_RESULT_SCOPE_MISMATCH"));
            }
            let mut original_task = None;
            for candidate in invocation["construction"]["definition"]["payload"]["tasks"]
                .as_array()
                .ok_or(Error("CORRUPT_STORE"))?
            {
                let candidate_path = candidate["path"].as_str().ok_or(Error("CORRUPT_STORE"))?;
                read_operation::step(connection, path.len() + candidate_path.len() + 1)?;
                if candidate_path == path {
                    original_task = Some(candidate);
                    break;
                }
            }
            let original_task = original_task.ok_or(Error("INPUT_RESULT_SCOPE_MISMATCH"))?;
            read_operation::step(connection, canonical(binding, profile)?.len())?;
            if original_task["bindings"].get(name) != Some(binding) {
                return Err(Error("INPUT_RESULT_SCOPE_MISMATCH"));
            }
            // A relation or equal Result cannot substitute another actual task,
            // command, named output or coordinate within the construction.
            if invocation["task_commands"][path] != command["command_id"]
                || invocation["task_commands"][contract.producer_task_path()]
                    != source["command_id"]
                || reference["output_name"] != contract.output_name()
            {
                return Err(Error("INPUT_RESULT_SCOPE_MISMATCH"));
            }
            for child in [source, command] {
                let child_path = child["arguments"]["task_path"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?;
                let expected =
                    flow_model::workflow::partitions::effective_partition_from_validated(
                        &invocation["command"]["arguments"],
                        child_path,
                        &mut |n| read_operation::step(connection, n),
                    )?;
                if child["arguments"].get("partition") != expected {
                    return Err(Error("PARTITION_INPUT_SCOPE_MISMATCH"));
                }
            }
            // initial() proves every exact named mapping at the original cut.
            // The reconciled Definition/binding and actual endpoints above let
            // this input consume that proof without redoing registration work.
        }
        let payload = &output["result"]["payload"];
        let file = payload["codec"] == "file"
            && payload["codec_version"] == "1"
            && payload["schema_id"].is_null()
            && payload["value"].is_null();
        if file {
            if !task["implementation"]["qualname"]
                .as_str()
                .is_some_and(|name| name.ends_with(".__wrapped__"))
            {
                return Err(Error("UNSUPPORTED_DATA_RESULT"));
            }
            // The separate native file grant interprets this exact output-bound
            // Result reference. Literal text is never interpreted as a file.
            if collect_shapes {
                let wrapper = object!({"tag":"text","value":null});
                let (bytes, shape) = read_operation::admit_logical_bounds(connection, &wrapper)?;
                let (member_bytes, member_shape) =
                    read_operation::admit_logical_bounds(connection, &reference["result_id"])?;
                let bytes = bytes
                    .checked_sub(4)
                    .and_then(|n| n.checked_add(member_bytes))
                    .ok_or(Error("RESOURCE_LIMIT"))?;
                let shape = read_operation::compose_logical_member(
                    connection,
                    shape,
                    member_shape,
                    bytes,
                    profile.limits,
                )?;
                read_operation::copy_text_bytes(connection, name)?;
                shapes.insert(name.clone(), (bytes, shape));
            }
            if copy_values {
                values.insert(
                    name.clone(),
                    object!({"tag":"text","value":reference["result_id"]}),
                );
            }
        } else {
            if payload["codec"] != "json"
                || payload["codec_version"] != "1"
                || !payload["schema_id"].is_null()
                || !payload["blob_digest"].is_null()
            {
                return Err(Error("UNSUPPORTED_DATA_RESULT"));
            }
            let limits = flow_model::Limits {
                bytes: profile
                    .limits
                    .bytes
                    .min(profile.limit("inline_value_bytes")?),
                ..profile.limits
            };
            // Completion verification has already bound this byte count to the
            // canonical JSON value. Reserve validation/copy work before it.
            let count = payload["byte_count"]
                .as_str()
                .and_then(|n| n.parse::<usize>().ok())
                .filter(|n| *n <= limits.bytes)
                .ok_or(Error("CORRUPT_STORE"))?;
            read_operation::step(connection, count)?;
            flow_model::value::validate(&payload["value"], limits)?;
            if collect_shapes {
                let summary = read_operation::admit_logical_bounds(connection, &payload["value"])?;
                read_operation::copy_text_bytes(connection, name)?;
                shapes.insert(name.clone(), summary);
            }
            if copy_values {
                read_operation::step(connection, count)?;
                value_bytes = value_bytes
                    .checked_add(count)
                    .ok_or(Error("RESOURCE_LIMIT"))?;
                values.insert(name.clone(), payload["value"].clone());
            }
        }
        let render_observed = matches!(&mode, Resolution::ObservedMatching(_, Some(source_filter))
            if source["command_id"] == source_filter["producer_command_id"]
                && source["arguments"]["task_path"] == source_filter["task_path"]
                && reference["output_name"] == source_filter["output_name"]
                && reference["result_id"] == source_filter["result_id"]);
        if let Some(expected) = expected.filter(|_| !render_observed) {
            let proof = expected
                .get(name)
                .and_then(Value::as_object)
                .ok_or(Error("PERMIT_BINDING_MISMATCH"))?;
            // Equal cardinality plus every required field excludes extras and
            // distinguishes missing fields from explicit null values.
            if proof.len() != 8 + if mapped { 3 } else { 0 } + if file { 3 } else { 0 } {
                return Err(Error("PERMIT_BINDING_MISMATCH"));
            }
            read_operation::step(connection, name.len() + 1)?;
            let compare = |field: &str, actual: Option<&Value>| -> Result<(), Error> {
                let actual = actual.ok_or(Error("CORRUPT_STORE"))?;
                let candidate = proof.get(field).ok_or(Error("PERMIT_BINDING_MISMATCH"))?;
                read_operation::step(connection, field.len() + 1)?;
                compare_proof_field(connection, actual, candidate)
            };
            for (field, actual) in [
                ("producer_command_id", source.get("command_id")),
                ("producer_task_path", source["arguments"].get("task_path")),
                ("producer_output_name", reference.get("output_name")),
                ("result_id", reference.get("result_id")),
                ("producer_run_id", producer.get("run_id")),
                ("producer_attempt_id", producer.get("attempt_id")),
                (
                    "producer_completion_sequence",
                    producer.get("committed_sequence"),
                ),
                ("producer_output_sequence", output.get("committed_sequence")),
            ] {
                compare(field, actual)?;
            }
            if mapped {
                compare("mapping_relation_id", binding.get("mapping_relation_id"))?;
                compare(
                    "producer_partition_selection",
                    source["arguments"].get("partition"),
                )?;
                compare(
                    "consumer_partition_selection",
                    command["arguments"].get("partition"),
                )?;
            }
            if file {
                compare("codec", payload.get("codec"))?;
                compare("blob_digest", payload.get("blob_digest"))?;
                compare("byte_count", payload.get("byte_count"))?;
            }
            if !matches!(mode, Resolution::ObservedAll(_)) {
                continue;
            }
        }
        let mut proof_bytes = name.len().checked_add(512).ok_or(Error("RESOURCE_LIMIT"))?;
        for text in [
            id,
            source["arguments"]["task_path"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?,
            reference["output_name"]
                .as_str()
                .ok_or(Error("INVALID_INPUT_RESULTS"))?,
            reference["result_id"]
                .as_str()
                .ok_or(Error("INVALID_INPUT_RESULTS"))?,
            producer["run_id"].as_str().ok_or(Error("CORRUPT_STORE"))?,
            producer["attempt_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?,
            producer["committed_sequence"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?,
            output["committed_sequence"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?,
        ] {
            proof_bytes = proof_bytes
                .checked_add(text.len())
                .ok_or(Error("RESOURCE_LIMIT"))?;
        }
        read_operation::step(connection, proof_bytes)?;
        provenance.insert(name.clone(),object!({"producer_command_id":id,"producer_task_path":source["arguments"]["task_path"],
            "producer_output_name":reference["output_name"],"result_id":reference["result_id"],"producer_run_id":producer["run_id"],
              "producer_attempt_id":producer["attempt_id"],"producer_completion_sequence":producer["committed_sequence"],"producer_output_sequence":output["committed_sequence"]}));
        if mapped {
            read_operation::step(
                connection,
                2048 + binding["mapping_relation_id"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?
                    .len(),
            )?;
            let proof = provenance.get_mut(name).ok_or(Error("CORRUPT_STORE"))?;
            proof["mapping_relation_id"] = binding["mapping_relation_id"].clone();
            proof["producer_partition_selection"] = source["arguments"]["partition"].clone();
            proof["consumer_partition_selection"] = command["arguments"]["partition"].clone();
        }
        if file {
            let proof = provenance.get_mut(name).ok_or(Error("CORRUPT_STORE"))?;
            proof["codec"] = "file".into();
            proof["blob_digest"] = payload["blob_digest"].clone();
            proof["byte_count"] = payload["byte_count"].clone();
        }
        // A rendered match already owns the full reconstructed proof. Compare
        // that exact map, as in ordinary dependency inspection, rather than also
        // performing the borrowed-field comparison used for discarded proofs.
        if render_observed && expected.and_then(|proofs| proofs.get(name)) != provenance.get(name) {
            return Err(Error("PERMIT_BINDING_MISMATCH"));
        }
    }
    if expected.is_some_and(|expected| expected.len() != output_count) {
        return Err(Error("PERMIT_BINDING_MISMATCH"));
    }
    let runtime_binding = match mode {
        Resolution::Materialize(binding) | Resolution::VerifyMaterialized(binding, _) => binding,
        Resolution::ProofOnly
        | Resolution::ObservedMatching(_, _)
        | Resolution::ObservedAll(_)
        | Resolution::PrepareCollections(_) => {
            return Ok(ResolvedInputs {
                values: None,
                provenance: Value::Object(provenance),
                runtime_context: None,
                shapes,
                collections: retained,
            });
        }
    };
    read_operation::step(
        connection,
        value_bytes.checked_mul(3).ok_or(Error("RESOURCE_LIMIT"))?,
    )?;
    let mut runtime_context = None;
    let inputs = if let Some(binding) = runtime_binding {
        let owner = OwnerStamp {
            incarnation: binding["incarnation"]
                .as_str()
                .ok_or(Error("INVALID_CHANNEL_BINDING"))?
                .to_owned(),
            generation: binding["owner_generation"]
                .as_str()
                .and_then(|text| text.parse().ok())
                .ok_or(Error("INVALID_CHANNEL_BINDING"))?,
        };
        let runtime = partition_domains::context(
            connection,
            profile,
            &owner,
            cut,
            command,
            binding,
            &task["configuration"],
        )?;
        let inputs = flow_model::task_context::runtime_bindings(
            task,
            &values,
            &definition["payload"]["parameters"],
            &runtime,
            profile.limits,
        )?;
        runtime_context = Some(runtime);
        inputs
    } else {
        flow_model::task_context::reviewed_bindings(
            task,
            &values,
            &definition["payload"]["parameters"],
            profile.limits,
        )?
    };
    let limits = flow_model::Limits {
        bytes: profile
            .limits
            .bytes
            .min(profile.limit("inline_value_bytes")?),
        ..profile.limits
    };
    flow_model::value::validate(&inputs, limits)?;
    Ok(ResolvedInputs {
        values: Some(inputs),
        provenance: Value::Object(provenance),
        runtime_context,
        shapes,
        collections: retained,
    })
}

#[allow(clippy::too_many_arguments)]
fn admit_complete_inputs(
    c: &Connection,
    p: &OperationalProfile,
    command: &Value,
    definition: &Value,
    task: &Value,
    cut: i64,
    binding: Option<&Value>,
    shapes: &std::collections::BTreeMap<String, (usize, read_operation::LogicalShape)>,
) -> Result<(), Error> {
    let context = if let Some(binding) = binding {
        let owner = OwnerStamp {
            incarnation: binding["incarnation"]
                .as_str()
                .ok_or(Error("INVALID_CHANNEL_BINDING"))?
                .to_owned(),
            generation: binding["owner_generation"]
                .as_str()
                .and_then(|n| n.parse().ok())
                .ok_or(Error("INVALID_CHANNEL_BINDING"))?,
        };
        Some(partition_domains::context(
            c,
            p,
            &owner,
            cut,
            command,
            binding,
            &task["configuration"],
        )?)
    } else {
        None
    };
    let limits = flow_model::Limits {
        bytes: p.limits.bytes.min(p.limit("inline_value_bytes")?),
        ..p.limits
    };
    let mut bytes = 2usize;
    let mut shape = read_operation::LogicalShape { nodes: 1, depth: 0 };
    let mut count = 0usize;
    flow_model::task_context::visit_selected_bindings(
        task,
        &definition["payload"]["parameters"],
        context.as_ref(),
        binding.is_none(),
        p.limits,
        &mut |name, selected| {
            let (size, member) = match selected {
                flow_model::task_context::SelectedBinding::Borrowed(value) => {
                    read_operation::admit_logical_bounds(c, value)?
                }
                flow_model::task_context::SelectedBinding::Materialized => *shapes
                    .get(name)
                    .ok_or(Error("UNRESOLVED_TASK_DEPENDENCIES"))?,
            };
            read_operation::copy_text_bytes(c, name)?;
            let key_bytes = serde_json::to_string(name)
                .map_err(|_| Error("RESOURCE_LIMIT"))?
                .len();
            bytes = bytes
                .checked_add(key_bytes)
                .and_then(|n| n.checked_add(1 + usize::from(count > 0)))
                .and_then(|n| n.checked_add(size))
                .ok_or(Error("RESOURCE_LIMIT"))?;
            shape = read_operation::append_logical_member(c, shape, member, bytes, limits)?;
            count += 1;
            Ok(())
        },
    )?;
    let wrapper = object!({"tag":"map","entries":null});
    let (wrapper_bytes, wrapper_shape) = read_operation::admit_logical_bounds(c, &wrapper)?;
    let total = wrapper_bytes
        .checked_sub(4)
        .and_then(|n| n.checked_add(bytes))
        .ok_or(Error("RESOURCE_LIMIT"))?;
    read_operation::compose_logical_member(c, wrapper_shape, shape, total, limits)?;
    Ok(())
}

#[cfg(test)]
mod collection_bounds_controls {
    use super::*;

    #[test]
    fn complete_collection_map_counts_names_wrappers_literals_and_other_data() {
        // Pure native boundary control, not a claim of family publication or
        // process execution. Source-bound family/control witnesses are separate.
        let p = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap();
        let task = object!({"bindings":{
            "first_collection":{"kind":"collection","task_path":"template","output_name":"result"},
            "second_collection":{"kind":"collection","task_path":"template","output_name":"result"},
            "singleton":{"kind":"output","task_path":"other","output_name":"result"},
            "literal":{"kind":"literal","value":{"tag":"text","value":"literal-data"}}
        }});
        let definition = object!({"payload":{"parameters":{"tag":"map","entries":{}}}});
        let collection = object!({"tag":"list","items":[{"tag":"map","entries":{
            "key":{"tag":"text","value":"key"},"presence":{"tag":"text","value":"PRESENT"},
            "value":{"tag":"text","value":"ordinary-payload"}}}]});
        let singleton = object!({"tag":"text","value":"ordinary-singleton"});
        let materialized = serde_json::Map::from_iter([
            ("first_collection".into(), collection.clone()),
            ("second_collection".into(), collection.clone()),
            ("singleton".into(), singleton.clone()),
        ]);
        let expected = flow_model::task_context::reviewed_bindings(
            &task,
            &materialized,
            &definition["payload"]["parameters"],
            p.limits,
        )
        .unwrap();
        let c = Connection::open_in_memory().unwrap();
        let operation =
            read_operation::Operation::begin(&c, &p, std::time::Instant::now()).unwrap();
        let (bytes, shape) = read_operation::admit_logical_bounds(&c, &expected).unwrap();
        operation.finish(&c, Ok(())).unwrap();
        for short in [None, Some("bytes"), Some("nodes"), Some("depth")] {
            let mut bounded = p.clone();
            bounded.limits.bytes = bytes;
            bounded.limits.nodes = shape.nodes;
            bounded.limits.depth = shape.depth;
            bounded.payload["limits"]["inline_value_bytes"] = bytes.to_string().into();
            match short {
                Some("bytes") => bounded.limits.bytes -= 1,
                Some("nodes") => bounded.limits.nodes -= 1,
                Some("depth") => bounded.limits.depth -= 1,
                _ => (),
            }
            let operation =
                read_operation::Operation::begin(&c, &bounded, std::time::Instant::now()).unwrap();
            let mut summaries = std::collections::BTreeMap::new();
            // Every member fits independently even at the one-short final-map
            // bound. This reaches composition, not a per-collection refusal.
            for (name, value) in &materialized {
                summaries.insert(
                    name.clone(),
                    read_operation::admit_logical_bounds(&c, value).unwrap(),
                );
            }
            let result = admit_complete_inputs(
                &c,
                &bounded,
                &Value::Null,
                &definition,
                &task,
                0,
                None,
                &summaries,
            );
            let result = operation.finish(&c, result);
            if short.is_none() {
                assert_eq!(result, Ok(()));
            } else {
                assert_eq!(result, Err(Error("RESOURCE_LIMIT")), "{short:?}");
            }
        }
    }
}
