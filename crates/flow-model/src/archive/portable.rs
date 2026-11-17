//! Closed passive ordinary-workflow DATA contract. No store proof or authenticity.
use crate::{Error, identity, profile::OperationalProfile, value::exact_fields};
use serde_json::{Value, json};

#[cfg(test)]
#[path = "accounting_tests.rs"]
mod accounting_tests;

fn fields(v: &Value, names: &[&str]) -> Result<(), Error> {
    exact_fields(
        v.as_object().ok_or(Error("INVALID_ARCHIVE_SEMANTICS"))?,
        names,
    )
}
fn text(v: &Value) -> Result<&str, Error> {
    v.as_str().ok_or(Error("INVALID_ARCHIVE_SEMANTICS"))
}
fn equal(
    a: &Value,
    b: &Value,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<(), Error> {
    charge(1)?;
    match (a, b) {
        (Value::Array(a), Value::Array(b)) if a.len() == b.len() => {
            for (a, b) in a.iter().zip(b) {
                equal(a, b, charge)?;
            }
        }
        (Value::Object(a), Value::Object(b)) if a.len() == b.len() => {
            for ((ak, av), (bk, bv)) in a.iter().zip(b) {
                charge(
                    ak.len()
                        .min(bk.len())
                        .checked_add(1)
                        .ok_or(Error("RESOURCE_LIMIT"))?,
                )?;
                if ak != bk {
                    return Err(Error("INVALID_ARCHIVE_SEMANTICS"));
                }
                equal(av, bv, charge)?;
            }
        }
        (Value::String(a), Value::String(b)) => {
            charge(a.len().min(b.len()))?;
            if a != b {
                return Err(Error("INVALID_ARCHIVE_SEMANTICS"));
            }
        }
        _ if a == b => (),
        _ => return Err(Error("INVALID_ARCHIVE_SEMANTICS")),
    }
    Ok(())
}
fn event(v: &Value, domain: &str) -> Result<(), Error> {
    if !identity::is_event_id(domain, text(v)?) {
        return Err(Error("INVALID_ARCHIVE_SEMANTICS"));
    }
    Ok(())
}
fn count(v: &Value) -> Result<u64, Error> {
    let value = text(v)?;
    // Every valid unsigned u64 has at most twenty digits. Preserve the counter
    // error while bounding the subsequent scanner by a fixed-size dispatch.
    if value.len() > 20 {
        return Err(Error("INVALID_COUNTER"));
    }
    crate::worker::unsigned(value)
}
fn digest(v: &Value) -> Result<(), Error> {
    let s = text(v)?
        .strip_prefix("sha256:")
        .ok_or(Error("INVALID_ARCHIVE_SEMANTICS"))?;
    if s.len() != 64
        || !s
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(Error("INVALID_ARCHIVE_SEMANTICS"));
    }
    Ok(())
}
fn encoded_digest(
    value: &Value,
    p: &OperationalProfile,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<String, Error> {
    let bytes = identity::canonical_with_meter(value, p.limits, charge)?;
    charge(bytes.len())?;
    Ok(identity::blob_digest(&bytes))
}
fn common(
    v: &Value,
    workspace: &Value,
    p: &OperationalProfile,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<(), Error> {
    macro_rules! equal {
        ($a:expr, $b:expr $(,)?) => {
            equal($a, $b, charge)
        };
    }
    equal!(&v["profile_id"], &json!(p.profile_id))?;
    equal!(&v["incarnation"], &workspace["incarnation"])?;
    let generation = count(&v["owner_generation"])?;
    let sequence = count(&v["committed_sequence"])?;
    if generation == 0
        || generation > count(&workspace["generation"])?
        || sequence == 0
        || sequence > count(&workspace["read_cut"])?
    {
        return Err(Error("INVALID_ARCHIVE_CUT"));
    }
    Ok(())
}

fn process(
    v: &Value,
    workspace: &Value,
    p: &OperationalProfile,
    task: Option<&Value>,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<(), Error> {
    macro_rules! equal {
        ($a:expr, $b:expr $(,)?) => {
            equal($a, $b, charge)
        };
    }
    let mut names = vec![
        "committed_sequence",
        "incarnation",
        "launch_id",
        "observed_exit",
        "owner_generation",
        "process",
        "profile_id",
        "request_digest",
        "state",
    ];
    if task.is_some() {
        names.push("admission_command_id");
    }
    fields(v, &names)?;
    common(v, workspace, p, charge)?;
    event(&v["launch_id"], "command")?;
    digest(&v["request_digest"])?;
    equal!(&v["state"], &json!("QUIESCENT"))?;
    if let Some(task) = task {
        equal!(&v["admission_command_id"], &task["command_id"])?;
    }
    let proc = &v["process"];
    fields(
        proc,
        &["boot_id", "channel_id", "containment", "pid", "start_ticks"],
    )?;
    event(&proc["channel_id"], "channel")?;
    for key in ["boot_id", "containment"] {
        if text(&proc[key])?.is_empty() {
            return Err(Error("INVALID_ARCHIVE_SEMANTICS"));
        }
    }
    if count(&proc["pid"])? == 0 {
        return Err(Error("INVALID_ARCHIVE_SEMANTICS"));
    }
    count(&proc["start_ticks"])?;
    fields(&v["observed_exit"], &["exit_code", "process", "signal"])?;
    equal!(&v["observed_exit"]["process"], proc)?;
    for key in ["exit_code", "signal"] {
        let field = &v["observed_exit"][key];
        if !field.is_null() && field.as_i64().and_then(|n| i32::try_from(n).ok()).is_none() {
            return Err(Error("INVALID_ARCHIVE_SEMANTICS"));
        }
    }
    Ok(())
}

/// Validate all retained records, receipts and their portable relationships before
/// deriving labels. Native publication/provenance verification remains the exporter.
pub fn validate(
    view: &Value,
    p: &OperationalProfile,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<(), Error> {
    macro_rules! equal {
        ($a:expr, $b:expr $(,)?) => {
            equal($a, $b, charge)
        };
    }
    charge(1)?;
    equal!(
        &view["capability_reasons"],
        &json!([
            "PASSIVE_ARCHIVE_NOT_EXECUTION_AUTHORITY",
            "ENVIRONMENT_BYTES_NOT_CAPTURED",
            "OUTPUTS_ARE_NOT_CORRECTNESS_ORACLES"
        ]),
    )?;
    let workspace = &view["workspace"];
    fields(
        workspace,
        &[
            "workspace_id",
            "incarnation",
            "generation",
            "profile_id",
            "read_cut",
        ],
    )?;
    event(&workspace["workspace_id"], "workspace")?;
    event(&workspace["incarnation"], "incarnation")?;
    if count(&workspace["generation"])? == 0 || count(&workspace["read_cut"])? == 0 {
        return Err(Error("INVALID_ARCHIVE_CUT"));
    }
    equal!(&workspace["profile_id"], &json!(p.profile_id))?;
    let initial = &view["initial"];
    fields(
        initial,
        &[
            "baseline",
            "command",
            "committed_sequence",
            "construction",
            "incarnation",
            "owner_generation",
            "profile_id",
            "records",
            "request_digest",
            "task_commands",
        ],
    )?;
    common(initial, workspace, p, charge)?;
    super::validate_scope(
        &initial["command"],
        &initial["construction"]["definition"],
        false,
        false,
    )?;
    // records_for_archive below validates this same immutable request once.
    equal!(&initial["command"]["command_id"], &view["workflow_id"])?;
    equal!(&initial["command"]["workspace"], &workspace["workspace_id"])?;
    equal!(
        &initial["command"]["expected_incarnation"],
        &workspace["incarnation"],
    )?;
    equal!(
        &initial["request_digest"],
        &json!(encoded_digest(&initial["command"], p, charge)?),
    )?;
    let construction = &initial["construction"];
    fields(
        construction,
        &[
            "bindings",
            "command",
            "committed_sequence",
            "construction_status",
            "definition",
            "execution_authorized",
            "implementation_descriptor",
            "implementation_identity",
            "incarnation",
            "intent_id",
            "owner_generation",
            "process_receipt",
            "profile_id",
            "request_digest",
            "source_map",
            "state",
            "validation",
        ],
    )?;
    common(construction, workspace, p, charge)?;
    equal!(
        &construction["intent_id"],
        &initial["command"]["arguments"]["construction_id"],
    )?;
    equal!(
        &construction["request_digest"],
        &initial["command"]["arguments"]["construction_request_digest"],
    )?;
    equal!(&construction["state"], &json!("COMMITTED"))?;
    equal!(&construction["execution_authorized"], &json!(false))?;
    equal!(
        &construction["validation"],
        &json!("SHAPE_AND_BINDINGS_ONLY"),
    )?;
    equal!(
        &construction["construction_status"],
        &json!("OPAQUE_NONCACHEABLE"),
    )?;
    fields(
        &construction["bindings"],
        &[
            "approval_id",
            "environment_id",
            "launch_id",
            "launch_request_digest",
            "policy_id",
            "source_id",
        ],
    )?;
    identity::admit_value_copy(&construction["bindings"], charge)?;
    event(&construction["bindings"]["approval_id"], "approval")?;
    process(&construction["process_receipt"], workspace, p, None, charge)?;
    equal!(
        &construction["process_receipt"]["owner_generation"],
        &construction["owner_generation"],
    )?;
    equal!(
        &construction["process_receipt"]["observed_exit"]["exit_code"],
        &json!(0),
    )?;
    equal!(
        &construction["process_receipt"]["observed_exit"]["signal"],
        &Value::Null,
    )?;
    if count(&construction["process_receipt"]["committed_sequence"])?
        >= count(&construction["committed_sequence"])?
        || count(&construction["committed_sequence"])? >= count(&initial["committed_sequence"])?
    {
        return Err(Error("INVALID_ARCHIVE_CUT"));
    }
    equal!(
        &construction["bindings"]["launch_id"],
        &construction["process_receipt"]["launch_id"],
    )?;
    equal!(
        &construction["bindings"]["launch_request_digest"],
        &construction["process_receipt"]["request_digest"],
    )?;
    // This subset captures the ordinary prepared Python builder, not arbitrary
    // future construction protocols. Paths are passive strings, never opened.
    fields(
        &construction["command"],
        &["arguments", "operation", "profile_id", "trust_project"],
    )?;
    equal!(
        &construction["command"]["operation"],
        &json!("trusted_builder"),
    )?;
    equal!(&construction["command"]["profile_id"], &json!(p.profile_id))?;
    equal!(&construction["command"]["trust_project"], &json!(true))?;
    equal!(
        &construction["request_digest"],
        &json!(encoded_digest(&construction["command"], p, charge)?),
    )?;
    fields(
        &construction["command"]["arguments"],
        &["cwd", "interpreter", "source", "trust_project"],
    )?;
    for key in ["cwd", "interpreter", "source"] {
        text(&construction["command"]["arguments"][key])?;
    }
    equal!(
        &construction["command"]["arguments"]["trust_project"],
        &json!(true),
    )?;
    let definition = &construction["definition"];
    super::validate_scope(&initial["command"], definition, false, false)?;
    let (expected, selected) = crate::workflow::records_for_archive(
        &initial["command"],
        construction,
        text(&initial["baseline"])?,
        text(&initial["records"]["run"]["record_id"])?,
        text(&initial["owner_generation"])?,
        p,
        charge,
    )?;
    equal!(&initial["records"], &expected)?;
    let records = view["records"]
        .as_object()
        .ok_or(Error("INVALID_ARCHIVE_SEMANTICS"))?;
    let get = |id: &Value| -> Result<&Value, Error> {
        records
            .get(text(id)?)
            .ok_or(Error("ARCHIVE_REFERENCE_UNAVAILABLE"))
    };
    equal!(
        &get(&construction["implementation_identity"])?["payload"],
        &construction["implementation_descriptor"],
    )?;
    equal!(
        &get(&construction["bindings"]["environment_id"])?["payload"]["interpreter_identity"],
        &construction["implementation_descriptor"]["interpreter_identity"],
    )?;
    equal!(
        &definition["payload"]["operational_policy_id"],
        &construction["bindings"]["policy_id"],
    )?;
    equal!(
        &construction["source_map"]["payload"]["source_snapshot_ids"],
        &json!([construction["bindings"]["source_id"]]),
    )?;
    for declared in definition["payload"]["tasks"]
        .as_array()
        .ok_or(Error("INVALID_ARCHIVE_SEMANTICS"))?
    {
        equal!(
            &declared["implementation"]["source_identity"],
            &construction["implementation_identity"],
        )?;
        equal!(
            &declared["implementation"]["environment_id"],
            &construction["bindings"]["environment_id"],
        )?;
        equal!(
            &declared["execution_policy_id"],
            &construction["bindings"]["policy_id"],
        )?;
    }
    let commands = initial["task_commands"]
        .as_object()
        .ok_or(Error("INVALID_ARCHIVE_SEMANTICS"))?;
    if commands.len() != selected.len() || selected.iter().any(|path| !commands.contains_key(*path))
    {
        return Err(Error("INVALID_ARCHIVE_SEMANTICS"));
    }
    let mut ids = std::collections::BTreeSet::new();
    for id in commands.values() {
        event(id, "command")?;
        charge(
            (text(id)?.len() + 1)
                .checked_mul(ids.len() + 1)
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        if !ids.insert(text(id)?) {
            return Err(Error("INVALID_ARCHIVE_SEMANTICS"));
        }
    }
    for (id, record) in records {
        charge(id.len().checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?)?;
        let domain = text(&record["record_type"])?;
        // Compiled closed record catalog, including nested D03 Result DATA.
        fields(
            record,
            &["schema_version", "record_type", "record_id", "payload"],
        )?;
        equal!(&record["schema_version"], &json!(1))?;
        let delegated = matches!(domain, "environment" | "source_snapshot" | "source_map");
        // Exact immutable constructor equality below discharges the same grammar
        // and identity for Plan/Run and task-local events. Do not run both proofs.
        let reconstructed = matches!(domain, "plan" | "run" | "attempt" | "segment");
        if !delegated
            && !reconstructed
            && !matches!(
                domain,
                "definition" | "profile" | "fingerprint" | "policy" | "candidate"
            )
        {
            crate::definition::validate_shape_with_meter(record, domain, p.limits, charge)?;
        }
        equal!(&record["record_id"], &json!(id))?;
        if matches!(domain, "run" | "attempt" | "segment" | "acceptance") {
            event(&record["record_id"], domain)?;
        } else if !delegated
            && !reconstructed
            && domain != "profile"
            && identity::content_id_with_meter(domain, &record["payload"], p.limits, charge)? != *id
        {
            return Err(Error("ARCHIVE_INTEGRITY"));
        }
        let body = &record["payload"];
        match domain {
            "definition" => equal!(record, definition)?,
            "environment" => {
                crate::environment::validate_with_meter(record, p.limits, charge)?;
                equal!(&body["platform_profile_id"], &json!(p.profile_id))?;
                equal!(
                    &record["record_id"],
                    &construction["bindings"]["environment_id"],
                )?;
            }
            "source_snapshot" => {
                crate::source::validate_snapshot_with_meter(record, p.limits, charge)?;
                equal!(&record["record_id"], &construction["bindings"]["source_id"])?;
            }
            "source_map" => {
                crate::source::validate_map_with_meter(record, p.limits, charge)?;
                equal!(record, &construction["source_map"])?;
            }
            "profile" => {
                equal!(&record["record_id"], &json!(p.profile_id))?;
                equal!(body, &p.payload)?;
            }
            "fingerprint" => {
                fields(body, &["kind", "ast_digest", "interpreter_identity"])?;
                equal!(&body["kind"], &json!("PYTHON_AST_V1"))?;
                digest(&body["ast_digest"])?;
                crate::asset::content_ref(text(&body["interpreter_identity"])?, "fingerprint")?;
                equal!(body, &construction["implementation_descriptor"])?;
                equal!(
                    &record["record_id"],
                    &construction["implementation_identity"],
                )?;
            }
            "plan" => {
                // Reconstruction already validated this exact expected Plan.
                equal!(record, &expected["plan"])?;
            }
            "run" => equal!(record, &expected["run"])?,
            "policy" => match body["kind"].as_str() {
                Some(crate::execution_policy::KIND) => {
                    charge(2048)?;
                    identity::admit_value_copy(
                        &p.payload["limits"]["external_resource_units"],
                        charge,
                    )?;
                    equal!(body, &crate::execution_policy::payload(p)?)?;
                }
                Some(crate::capture_policy::KIND) => {
                    charge(1024)?;
                    equal!(body, &crate::capture_policy::payload(p)?)?;
                }
                Some("WORKFLOW_OWNER_V1") => equal!(record, &expected["expiry_policy"])?,
                Some("EMPTY_GENESIS_ONLY") => equal!(
                    body,
                    &json!({"kind":"EMPTY_GENESIS_ONLY","profile_id":p.profile_id}),
                )?,
                _ => return Err(Error("UNSUPPORTED_ARCHIVE_SCOPE")),
            },
            "acceptance" => {
                equal!(&record["record_id"], &initial["baseline"])?;
                equal!(&body["workspace_id"], &workspace["workspace_id"])?;
                equal!(&body["incarnation"], &workspace["incarnation"])?;
                equal!(&body["reason"], &json!("GENESIS"))?;
                equal!(&body["parent_event"], &Value::Null)?;
                event(&body["intent_id"], "command")?;
                digest(&body["intent_payload_digest"])?;
                if count(&body["committed_sequence"])? == 0
                    || count(&body["committed_sequence"])? >= count(&initial["committed_sequence"])?
                {
                    return Err(Error("INVALID_ARCHIVE_CUT"));
                }
            }
            "candidate" => {
                identity::admit_value_copy(&body["policy_id"], charge)?;
                equal!(
                    &get(&initial["baseline"])?["payload"]["candidate_id"],
                    &record["record_id"],
                )?;
                equal!(
                    body,
                    &json!({"base_acceptance_event":null,"check_ids":[],"definition_id":null,"environment_id":null,
                    "incarnation":workspace["incarnation"],"policy_id":body["policy_id"],"result_set":[],"workspace_id":workspace["workspace_id"]}),
                )?;
                equal!(
                    &get(&body["policy_id"])?["payload"]["kind"],
                    &json!("EMPTY_GENESIS_ONLY"),
                )?;
            }
            "result" => {
                if body["codec"] == "json" {
                    crate::value::validate_with_meter(&body["value"], p.limits, charge)?;
                    equal!(
                        &body["byte_count"],
                        &json!(
                            identity::canonical_with_meter(&body["value"], p.limits, charge)?
                                .len()
                                .to_string()
                        ),
                    )?;
                    equal!(&body["blob_digest"], &Value::Null)?;
                } else if body["codec"] == "file" {
                    digest(&body["blob_digest"])?;
                    equal!(&body["value"], &Value::Null)?;
                    count(&body["byte_count"])?;
                } else {
                    return Err(Error("UNSUPPORTED_ARCHIVE_SCOPE"));
                }
                equal!(&body["codec_version"], &json!("1"))?;
                equal!(&body["schema_id"], &Value::Null)?;
            }
            "attempt" | "segment" => {
                // Every event record is attached to a completed task in this
                // selected inventory. Its exact constructor is compared below.
                let mut found = false;
                for task in view["tasks"]
                    .as_object()
                    .ok_or(Error("INVALID_ARCHIVE_SEMANTICS"))?
                    .values()
                {
                    charge(id.len().checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?)?;
                    if task[if domain == "attempt" {
                        "attempt_id"
                    } else {
                        "segment_id"
                    }] == *id
                    {
                        found = true;
                        break;
                    }
                }
                if !found {
                    return Err(Error("INVALID_ARCHIVE_SEMANTICS"));
                }
            }
            _ => return Err(Error("UNSUPPORTED_ARCHIVE_SCOPE")),
        }
    }
    for (path, task) in view["tasks"]
        .as_object()
        .ok_or(Error("INVALID_ARCHIVE_SEMANTICS"))?
    {
        charge(path.len().checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?)?;
        validate_task(path, task, view, p, charge)?;
    }
    // A final frontier deliberately trusts supplied completions as resolved.
    // Instead, each admission sees ONLY already-completed predecessors. The
    // retained child is absent from that cut, so the existing frontier enforces
    // both DATA and CONTROL dependencies and its declared trigger semantics.
    let tasks = view["tasks"]
        .as_object()
        .ok_or(Error("INVALID_ARCHIVE_SEMANTICS"))?;
    for (path, task) in tasks {
        charge(1)?;
        let admission = count(&task["admission_sequence"])?;
        let mut prior = Vec::new();
        for (parent, receipt) in tasks {
            charge(parent.len().checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?)?;
            if count(&receipt["committed_sequence"])? < admission {
                prior.push((parent.as_str(), receipt));
            }
        }
        let frontier = crate::workflow::frontier_for_selected_with_meter(
            definition, &selected, prior, charge,
        )?;
        if !frontier.ready().iter().any(|ready| ready == path) {
            return Err(Error("ARCHIVE_TASK_NOT_READY_AT_ADMISSION"));
        }
    }
    validate_terminal(view, p, &selected, charge)
}

fn validate_task(
    path: &str,
    task: &Value,
    view: &Value,
    p: &OperationalProfile,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<(), Error> {
    macro_rules! equal {
        ($a:expr, $b:expr $(,)?) => {
            equal($a, $b, charge)
        };
    }
    charge(1)?;
    fields(
        task,
        &[
            "command_id",
            "request_digest",
            "command",
            "admission_sequence",
            "run_id",
            "attempt_id",
            "segment_id",
            "completion_proposal",
            "completion_message_id",
            "completion_digest",
            "process_receipt",
            "execution",
            "required_outputs",
            "output_commit",
            "outputs",
            "file_stages",
            "provider_observation",
            "checks",
            "publication",
            "shutdown",
            "resources_released",
            "release_scope",
            "external_effects",
            "completion_committed",
            "profile_id",
            "incarnation",
            "owner_generation",
            "committed_sequence",
        ],
    )?;
    common(task, &view["workspace"], p, charge)?;
    let initial = &view["initial"];
    let command = &task["command"];
    equal!(&task["owner_generation"], &initial["owner_generation"])?;
    equal!(
        &task["process_receipt"]["owner_generation"],
        &task["owner_generation"],
    )?;
    fields(
        &command["arguments"],
        &[
            "construction_id",
            "construction_request_digest",
            "input_results",
            "task_path",
            "workflow_id",
        ],
    )?;
    crate::task_context::validate_run_intent_with_meter(command, p.limits, charge)?;
    equal!(&command["arguments"]["workflow_id"], &view["workflow_id"])?;
    equal!(&command["arguments"]["task_path"], &json!(path))?;
    for key in ["workspace", "expected_incarnation", "profile_id"] {
        equal!(&command[key], &initial["command"][key])?;
    }
    for key in ["construction_id", "construction_request_digest"] {
        equal!(
            &command["arguments"][key],
            &initial["command"]["arguments"][key],
        )?;
    }
    equal!(&task["command_id"], &initial["task_commands"][path])?;
    equal!(&command["command_id"], &task["command_id"])?;
    equal!(&task["run_id"], &initial["records"]["run"]["record_id"])?;
    equal!(
        &task["request_digest"],
        &json!(encoded_digest(command, p, charge)?),
    )?;
    let proposal = &task["completion_proposal"];
    for value in [
        &proposal["channel_id"],
        &task["incarnation"],
        &task["run_id"],
        &task["attempt_id"],
        &task["segment_id"],
    ] {
        identity::admit_value_copy(value, charge)?;
    }
    charge(path.len())?;
    let binding = crate::worker::Binding {
        channel_id: text(&proposal["channel_id"])?.into(),
        incarnation: text(&task["incarnation"])?.into(),
        owner_generation: count(&task["owner_generation"])?,
        run_id: text(&task["run_id"])?.into(),
        attempt_id: text(&task["attempt_id"])?.into(),
        segment_id: text(&task["segment_id"])?.into(),
        task_path: path.into(),
    };
    let metadata = crate::worker::validate_read_with_meter(
        crate::json::FieldRead::Value(proposal),
        &binding,
        crate::worker::Sender::Worker,
        count(&proposal["sequence"])?,
        p.limits,
        charge,
    )?;
    equal!(&proposal["type"], &json!("COMPLETION_PROPOSED"))?;
    equal!(
        &task["completion_digest"],
        &json!(metadata.canonical_digest),
    )?;
    equal!(&task["completion_message_id"], &proposal["message_id"])?;
    let definition = &initial["construction"]["definition"];
    // Definition identity, grammar and graph were admitted once above. A lookup
    // must not reconstruct/revalidate the complete Definition for every receipt.
    let mut declared = None;
    for candidate in definition["payload"]["tasks"]
        .as_array()
        .ok_or(Error("INVALID_RECORD"))?
    {
        charge(path.len().checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?)?;
        if candidate["path"] == path {
            declared = Some(candidate);
            break;
        }
    }
    let declared = declared.ok_or(Error("TASK_NOT_FOUND"))?;
    let slots = crate::task_output::DeclaredOutputSet::parse_with_meter(
        &declared["outputs"],
        p.limits.nodes,
        p.limits,
        charge,
    )?;
    let outputs = slots.propose_with_meter(
        &proposal["payload"]["entries"],
        p.limits,
        p.limit("inline_value_bytes")?,
        charge,
    )?;
    // Proposal admission checks diagnostic shape, not its native source context.
    // This ordinary single-source subset has already bound every task's
    // implementation and required source record to construction.bindings.source_id.
    // Keep application D03 maps opaque; only this known native field is a reference.
    let proposal_fields = &proposal["payload"]["entries"];
    if proposal_fields.get("failure").is_some() {
        // Reparse only the already-admitted fixed diagnostic grammar: four fields,
        // a fixed exception enumeration, one SHA256 source ID and a u32 line.
        // 2048 units cover its field/tag comparisons, scans and source comparison;
        // no variable application value is traversed or copied by this check.
        charge(2048)?;
        crate::task_failure::TaskFailureDiagnostic::validate_context_read(
            crate::json::FieldRead::Value(proposal_fields),
            text(&initial["construction"]["bindings"]["source_id"])?,
            false, // Private/provider tasks are outside this portable subset.
            false,
        )?;
    }
    let succeeded = outputs.succeeded();
    equal!(
        &task["execution"],
        &json!(if succeeded { "SUCCEEDED" } else { "FAILED" }),
    )?;
    equal!(
        &task["required_outputs"],
        &json!(if succeeded { "COMPLETE" } else { "MISSING" }),
    )?;
    equal!(
        &task["output_commit"],
        &json!(if succeeded {
            "COMMITTED"
        } else {
            "NOT_COMMITTED"
        }),
    )?;
    for (key, value) in [
        ("checks", "NOT_RUN"),
        ("publication", "NOT_PUBLISHED"),
        ("shutdown", "QUIESCENT"),
        ("release_scope", "LOCAL_RUNTIME_RESERVATION"),
        ("external_effects", "NOT_RECONCILED"),
    ] {
        equal!(&task[key], &json!(value))?;
    }
    for key in ["resources_released", "completion_committed"] {
        equal!(&task[key], &json!(true))?;
    }
    equal!(&task["provider_observation"], &Value::Null)?;
    process(
        &task["process_receipt"],
        &view["workspace"],
        p,
        Some(task),
        charge,
    )?;
    equal!(
        &task["process_receipt"]["process"]["channel_id"],
        &proposal["channel_id"],
    )?;
    if succeeded {
        equal!(
            &task["process_receipt"]["observed_exit"]["exit_code"],
            &json!(0),
        )?;
        equal!(
            &task["process_receipt"]["observed_exit"]["signal"],
            &Value::Null,
        )?;
    }
    let start = count(&task["admission_sequence"])?;
    let exit = count(&task["process_receipt"]["committed_sequence"])?;
    if start <= count(&initial["committed_sequence"])?
        || exit <= start
        || count(&task["committed_sequence"])? <= exit
    {
        return Err(Error("INVALID_ARCHIVE_CUT"));
    }
    for record in crate::runtime_admission::archive_task_records(command, &binding, p, charge)? {
        charge(1)?;
        equal!(&view["records"][text(&record["record_id"])?], &record)?;
    }
    let retained = task["outputs"]
        .as_object()
        .ok_or(Error("INVALID_ARCHIVE_SEMANTICS"))?;
    if retained.len()
        != if succeeded {
            outputs.names().count()
        } else {
            0
        }
    {
        return Err(Error("INVALID_ARCHIVE_SEMANTICS"));
    }
    if succeeded {
        for name in outputs.names() {
            charge(name.len().checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?)?;
            let slot = retained
                .get(name)
                .ok_or(Error("INVALID_ARCHIVE_SEMANTICS"))?;
            fields(slot, &["committed_sequence", "presence", "result"])?;
            if count(&slot["committed_sequence"])? <= exit
                || count(&slot["committed_sequence"])? >= count(&task["committed_sequence"])?
            {
                return Err(Error("INVALID_ARCHIVE_CUT"));
            }
            match outputs
                .slot(name)
                .ok_or(Error("INVALID_ARCHIVE_SEMANTICS"))?
            {
                crate::task_output::OutputSlot::Absent => {
                    equal!(&slot["presence"], &json!("ABSENT"))?;
                    equal!(&slot["result"], &Value::Null)?;
                }
                crate::task_output::OutputSlot::Scalar(_) => {
                    equal!(&slot["presence"], &json!("PRESENT"))?;
                    equal!(
                        &slot["result"],
                        &outputs
                            .inline_result_with_meter(name, p.limits, charge)?
                            .ok_or(Error("INVALID_ARCHIVE_SEMANTICS"))?,
                    )?;
                }
                crate::task_output::OutputSlot::FilePending => {
                    equal!(&slot["presence"], &json!("PRESENT"))?;
                    equal!(&slot["result"]["payload"]["codec"], &json!("file"))?;
                }
            }
        }
    }
    let stages = task["file_stages"]
        .as_object()
        .ok_or(Error("INVALID_ARCHIVE_SEMANTICS"))?;
    let ports = declared["outputs"]
        .as_array()
        .ok_or(Error("INVALID_ARCHIVE_SEMANTICS"))?;
    // file_names and file_limit each validate and sort the fixed port grammar.
    // Reserve both scans/borrowed vectors and at most n comparisons per name.
    for port in ports {
        charge(
            (port["name"].as_str().map(str::len).unwrap_or(0) + 32)
                .checked_mul(4 * (ports.len() + 1))
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
    }
    let file_names = crate::task_output::file_names(&declared["outputs"])?;
    let file_limit = crate::task_output::file_limit(&declared["outputs"], &declared["resources"])?;
    if stages.len() != file_names.len() || file_names.iter().any(|name| !stages.contains_key(*name))
    {
        return Err(Error("INVALID_ARCHIVE_SEMANTICS"));
    }
    for (name, stage) in stages {
        charge(name.len().checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?)?;
        fields(
            stage,
            &[
                "byte_limit",
                "device",
                "disposition",
                "inode",
                "locator",
                "output_name",
                "registration_sequence",
                "retained_byte_count",
            ],
        )?;
        equal!(&stage["output_name"], &json!(name))?;
        equal!(
            &stage["byte_limit"],
            &json!(
                file_limit
                    .ok_or(Error("INVALID_ARCHIVE_SEMANTICS"))?
                    .to_string()
            ),
        )?;
        for key in ["byte_limit", "device", "inode", "registration_sequence"] {
            count(&stage[key])?;
        }
        let locator = identity::content_id_with_meter(
            "fingerprint",
            &json!({"kind":"TASK_STAGE_LOCATOR_V1","command_id":task["command_id"],"output_name":name}),
            p.limits,
            charge,
        )?;
        equal!(
            &stage["locator"],
            &json!(format!(
                "artifact.stage-{}.pending",
                locator
                    .strip_prefix("fingerprint:sha256:")
                    .ok_or(Error("INVALID_ARCHIVE_SEMANTICS"))?
            )),
        )?;
        if count(&stage["registration_sequence"])? <= start
            || count(&stage["registration_sequence"])? >= exit
        {
            return Err(Error("INVALID_ARCHIVE_CUT"));
        }
        let installed = succeeded && task["outputs"][name]["presence"] == "PRESENT";
        equal!(
            &stage["disposition"],
            &json!(if installed {
                "INSTALLED"
            } else if succeeded {
                "OMITTED_RETAINED"
            } else {
                "FAILED_RETAINED"
            }),
        )?;
        if installed {
            equal!(&stage["retained_byte_count"], &Value::Null)?;
            if count(&task["outputs"][name]["result"]["payload"]["byte_count"])?
                > count(&stage["byte_limit"])?
            {
                return Err(Error("INVALID_ARCHIVE_SEMANTICS"));
            }
        } else if count(&stage["retained_byte_count"])? > count(&stage["byte_limit"])? {
            return Err(Error("INVALID_ARCHIVE_SEMANTICS"));
        }
    }
    let expected_inputs = declared["bindings"]
        .as_object()
        .ok_or(Error("INVALID_ARCHIVE_SEMANTICS"))?
        .values()
        .try_fold(0usize, |count, binding| {
            charge(1)?;
            Ok::<_, Error>(count + usize::from(binding["kind"] == "output"))
        })?;
    if command["arguments"]["input_results"]
        .as_object()
        .ok_or(Error("INVALID_ARCHIVE_SEMANTICS"))?
        .len()
        != expected_inputs
    {
        return Err(Error("INVALID_ARCHIVE_SEMANTICS"));
    }
    for (name, input) in command["arguments"]["input_results"]
        .as_object()
        .ok_or(Error("INVALID_ARCHIVE_SEMANTICS"))?
    {
        charge(name.len().checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?)?;
        fields(input, &["output_name", "producer_command_id", "result_id"])?;
        let edge = &declared["bindings"][name];
        equal!(&edge["kind"], &json!("output"))?;
        equal!(&input["output_name"], &edge["output_name"])?;
        let producer = &view["tasks"][text(&edge["task_path"])?];
        equal!(&input["producer_command_id"], &producer["command_id"])?;
        equal!(
            &input["result_id"],
            &producer["outputs"][text(&edge["output_name"])?]["result"]["record_id"],
        )?;
        if count(&producer["committed_sequence"])? >= start {
            return Err(Error("INVALID_ARCHIVE_CUT"));
        }
    }
    Ok(())
}

fn validate_terminal(
    view: &Value,
    p: &OperationalProfile,
    selected: &std::collections::BTreeSet<&str>,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<(), Error> {
    macro_rules! equal {
        ($a:expr, $b:expr $(,)?) => {
            equal($a, $b, charge)
        };
    }
    charge(1)?;
    let terminal = &view["terminal"];
    if terminal.is_null() {
        return Ok(());
    }
    fields(
        terminal,
        &[
            "blocked_tasks",
            "checks",
            "command",
            "committed_sequence",
            "execution",
            "external_effects",
            "incarnation",
            "intended_sequence",
            "owner_generation",
            "plan",
            "profile_id",
            "publication",
            "request_digest",
            "required_outputs",
            "run",
            "shutdown",
            "tasks",
            "workflow_id",
        ],
    )?;
    common(terminal, &view["workspace"], p, charge)?;
    let initial = &view["initial"];
    equal!(&terminal["workflow_id"], &view["workflow_id"])?;
    for key in [
        "command",
        "request_digest",
        "incarnation",
        "owner_generation",
        "profile_id",
    ] {
        equal!(&terminal[key], &initial[key])?;
    }
    for key in ["plan", "run"] {
        equal!(&terminal[key], &initial["records"][key])?;
    }
    equal!(
        &terminal["intended_sequence"],
        &initial["committed_sequence"],
    )?;
    equal!(&terminal["tasks"], &view["tasks"])?;
    let tasks = view["tasks"]
        .as_object()
        .ok_or(Error("INVALID_ARCHIVE_SEMANTICS"))?;
    let frontier = crate::workflow::frontier_for_selected_with_meter(
        &initial["construction"]["definition"],
        selected,
        tasks.iter().map(|(path, receipt)| (path.as_str(), receipt)),
        charge,
    )?;
    let (ready, blocked) = frontier.into_parts();
    if !ready.is_empty()
        || tasks.len() + blocked.len()
            != initial["task_commands"]
                .as_object()
                .ok_or(Error("INVALID_ARCHIVE_SEMANTICS"))?
                .len()
    {
        return Err(Error("INVALID_ARCHIVE_SEMANTICS"));
    }
    for path in &blocked {
        charge(path.len().checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?)?;
    }
    equal!(&terminal["blocked_tasks"], &json!(blocked))?;
    let requested_present = crate::workflow_selection::requested_outputs_present(
        initial["command"]["arguments"].get("targets"),
        tasks,
        p.limits,
        p.limit("parser_work")?,
        charge,
    )?;
    let mut success = blocked.is_empty() && requested_present;
    for task in tasks.values() {
        charge(1)?;
        success &= task["execution"] == "SUCCEEDED" && task["required_outputs"] == "COMPLETE";
    }
    equal!(
        &terminal["execution"],
        &json!(if success { "SUCCEEDED" } else { "FAILED" }),
    )?;
    equal!(
        &terminal["required_outputs"],
        &json!(if success { "COMPLETE" } else { "MISSING" }),
    )?;
    for (key, value) in [
        ("checks", "NOT_RUN"),
        ("publication", "NOT_PUBLISHED"),
        ("shutdown", "QUIESCENT"),
        ("external_effects", "NOT_RECONCILED"),
    ] {
        equal!(&terminal[key], &json!(value))?;
    }
    if count(&terminal["committed_sequence"])? <= count(&initial["committed_sequence"])?
        || tasks.values().any(|t| {
            count(&t["committed_sequence"])
                .is_ok_and(|n| n >= count(&terminal["committed_sequence"]).unwrap_or(0))
        })
    {
        return Err(Error("INVALID_ARCHIVE_CUT"));
    }
    Ok(())
}
