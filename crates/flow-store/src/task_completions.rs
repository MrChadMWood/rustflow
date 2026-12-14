//! Fenced task completion and exact local reservation release after quiescence.
use super::*;
use flow_model::{
    task_context,
    worker::{self, Binding, Sender},
};

#[path = "task_completion_write.rs"]
mod writer;
pub(super) use writer::PreparedCompletion;
#[path = "task_completions/read_admission.rs"]
mod read_admission;
use read_admission::{CompletionRead, DirectAdmission};
#[path = "task_completions/read_body.rs"]
mod read_body;
pub(in crate::workspace) use read_body::CompletionData;

pub(super) fn retained_output_events(
    admission: &Value,
    retained: &Value,
    p: &OperationalProfile,
) -> Result<i64, Error> {
    let results = output_results(
        admission,
        &retained["completion_proposal"],
        p,
        &serde_json::Map::new(),
    )?;
    results.values().try_fold(0i64, |count, (codec, result)| {
        count
            .checked_add(output_slots::events(codec, result.as_ref()))
            .ok_or(Error("RESOURCE_LIMIT"))
    })
}

pub(super) fn prepare_retained<'a>(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    admission: &'a Value,
    retained: &'a Value,
    authority: &'a task_publication::Authority,
) -> Result<PreparedCompletion<'a>, Error> {
    let proposal = &retained["completion_proposal"];
    let process = &retained["process_receipt"];
    let (outcome, message_digest) = validate_proposal(admission, proposal, p)?;
    let results = output_results(admission, proposal, p, &serde_json::Map::new())?;
    effects::require_resolved(
        c,
        p,
        admission["command_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?,
        admission["binding"]["attempt_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?,
        publication::cut(c)?,
    )?;
    PreparedCompletion::prepare(
        c,
        p,
        owner,
        writer::Input {
            admission,
            proposal,
            process,
            outcome,
            message_digest,
            results,
            retained_counts: serde_json::Map::new(),
        },
        Some(authority),
    )
}

const FIELDS: &[&str] = &[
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
];

pub(super) fn validate_proposal(
    admission: &Value,
    proposal: &Value,
    profile: &OperationalProfile,
) -> Result<(String, String), Error> {
    validate_proposal_read(
        CompletionRead::new(json_read::JsonRead::Value(admission))?,
        flow_model::json::FieldRead::Value(proposal),
        profile,
    )
}

fn validate_proposal_read(
    admission: CompletionRead<'_>,
    proposal: flow_model::json::FieldRead<'_>,
    profile: &OperationalProfile,
) -> Result<(String, String), Error> {
    let fields = proposal.path(&["payload", "entries"])?;
    if let Some(fields) = fields
        && fields.member("failure")?.is_some()
    {
        flow_model::task_failure::TaskFailureDiagnostic::validate_context_read(
            fields,
            &admission.failure_source_id(),
            admission.has_secrets()?,
            admission.has_driver(),
        )?;
    }
    if admission.has_driver() {
        let driver_authorization = admission.export_driver_authorization()?;
        let declared_outputs = admission.export_declared_outputs()?;
        let inline = profile.limit("inline_value_bytes")?;
        // Missing outputs fail inside credential validation (all its errors
        // map to this category), after the original inline lookup.
        let declared_outputs = declared_outputs.ok_or(Error("CREDENTIAL_REPORT_REFUSED"))?;
        flow_model::credential_driver::validate_completion_read(
            proposal,
            &driver_authorization,
            &declared_outputs,
            profile.limits,
            inline,
        )?;
    } else if admission.has_secrets()?
        && admission.result_reporting()?
            == flow_model::result_reporting::ResultReporting::Restrictive
    {
        let declared_outputs = admission
            .export_declared_outputs()?
            .ok_or(Error("SECRET_OUTPUT_REFUSED"))?;
        flow_model::task_output::validate_restrictive_secret_completion_read(
            proposal,
            &declared_outputs,
        )?;
    }
    let message = worker::validate_read(
        proposal,
        &admission.binding()?,
        Sender::Worker,
        1,
        profile.limits,
    )?;
    if message.kind != "COMPLETION_PROPOSED" {
        return Err(Error("INVALID_TASK_COMPLETION"));
    }
    // Worker payload validation above establishes this member's presence. Do not
    // manufacture a null candidate for a missing pre-worker field.
    let fields = fields.ok_or(Error("INVALID_TASK_COMPLETION"))?;
    let decorated = admission.decorated()?;
    // The undecorated Model branch ignores outputs; do not hydrate schemas
    // merely to pass an argument it will discard.
    let declared_outputs = if decorated {
        admission.export_declared_outputs()?
    } else {
        None
    };
    let inline = profile.limit("inline_value_bytes")?;
    // Undecorated Model validation ignores the supplied output contract and
    // uses its builtin empty set. This is NOT a candidate field insertion.
    let no_managed_outputs = object!([]);
    let outputs = match declared_outputs.as_deref() {
        Some(outputs) => outputs,
        None if decorated => return Err(Error("UNSUPPORTED_OUTPUT_CONTRACT")),
        None => &no_managed_outputs,
    };
    flow_model::task_output::validate_proposal_read(
        fields,
        outputs,
        decorated,
        profile.limits,
        inline,
    )?;
    let outcome = fields
        .path(&["outcome", "value"])?
        .ok_or(Error("INVALID_TASK_COMPLETION"))?
        .text(Error("INVALID_TASK_COMPLETION"))?;
    if !["SUCCEEDED", "FAILED"].contains(&outcome.as_ref()) {
        return Err(Error("INVALID_TASK_COMPLETION"));
    }
    Ok((outcome.into_owned(), message.canonical_digest))
}

fn decorated(admission: &Value) -> bool {
    flow_model::task_context::uses_sdk(&admission["context"]["callable"])
}
type OutputResults = std::collections::BTreeMap<String, (String, Option<Value>)>;

// Scalar Results are constructed by the Model after proposal admission. A file
// Result is still candidate DATA until native slot/file proofs authenticate it.
// File(None) records the old indexed missing result, not an absent output port.
enum OutputCandidate<'a> {
    Scalar(Value),
    EncodedScalar(flow_model::task_output::EncodedInlineResult),
    File(Option<flow_model::json::FieldRead<'a>>),
}

impl OutputCandidate<'_> {
    fn read(&self) -> Result<output_slots::ReadResult<'_>, Error> {
        Ok(match self {
            Self::Scalar(value) => {
                output_slots::ReadResult::Value(flow_model::json::FieldRead::Value(value))
            }
            Self::EncodedScalar(value) => output_slots::ReadResult::Value(value.source_read()?),
            Self::File(Some(value)) => output_slots::ReadResult::Value(*value),
            Self::File(None) => output_slots::ReadResult::IndexedMissing,
        })
    }
}

type OutputCandidates<'a> =
    std::collections::BTreeMap<String, (String, Option<OutputCandidate<'a>>)>;

// Reconstructed output DATA only. Native slot/producer proofs run before these
// entries are assembled. Scalars need not become trees merely to compare the
// stored output view; the complete receipt is hydrated at its original boundary.
enum ReconstructedOutput {
    Owned(Value),
    EncodedScalar {
        result: flow_model::task_output::EncodedInlineResult,
        sequence: String,
    },
}

impl ReconstructedOutput {
    fn sequence(&self) -> Option<&str> {
        match self {
            Self::Owned(value) => value["committed_sequence"].as_str(),
            Self::EncodedScalar { sequence, .. } => Some(sequence),
        }
    }

    fn present(&self) -> bool {
        match self {
            Self::Owned(value) => value["presence"] == "PRESENT",
            Self::EncodedScalar { .. } => true,
        }
    }

    fn matches(&self, actual: flow_model::json::FieldRead<'_>) -> Result<bool, Error> {
        match self {
            Self::Owned(value) => actual.equals_value(value),
            Self::EncodedScalar { result, sequence } => {
                let (count, [committed, presence, stored_result]) =
                    actual.members(["committed_sequence", "presence", "result"])?;
                if count != Some(3) {
                    return Ok(false);
                }
                Ok(
                    flow_model::json::indexed_matches(committed, &Value::String(sequence.clone()))?
                        && flow_model::json::indexed_matches(presence, &object!("PRESENT"))?
                        && flow_model::json::indexed_equals(
                            stored_result,
                            Some(result.source_read()?),
                        )?,
                )
            }
        }
    }
}

fn reconstructed_outputs_match(
    actual: Option<flow_model::json::FieldRead<'_>>,
    outputs: &std::collections::BTreeMap<String, ReconstructedOutput>,
) -> Result<bool, Error> {
    let Some(actual) = actual else {
        return Ok(false);
    };
    if actual.object_len()? != Some(outputs.len()) {
        return Ok(false);
    }
    for (name, output) in outputs {
        let Some(value) = actual.member(name)? else {
            return Ok(false);
        };
        if !output.matches(value)? {
            return Ok(false);
        }
    }
    Ok(true)
}

enum FileCandidates<'a> {
    Owned(&'a serde_json::Map<String, Value>),
    Borrowed(&'a std::collections::BTreeMap<String, Option<flow_model::json::FieldRead<'a>>>),
}

impl<'a> FileCandidates<'a> {
    fn get(&self, name: &str) -> Option<Option<flow_model::json::FieldRead<'a>>> {
        match self {
            Self::Owned(files) => files
                .get(name)
                .map(|value| Some(flow_model::json::FieldRead::Value(value))),
            Self::Borrowed(files) => files.get(name).copied(),
        }
    }

    fn matches_names(&self, selected: &std::collections::BTreeSet<&str>) -> bool {
        match self {
            Self::Owned(files) => {
                selected.len() == files.len()
                    && files.keys().all(|name| selected.contains(name.as_str()))
            }
            Self::Borrowed(files) => {
                selected.len() == files.len()
                    && files.keys().all(|name| selected.contains(name.as_str()))
            }
        }
    }
}
fn provider_observation(admission: &Value, sequence: i64) -> Value {
    let authorization = &admission["context"]["driver_authorization"];
    if authorization.is_null() {
        return Value::Null;
    }
    let semantic = &authorization["descriptor"]["contract"];
    provider_observation_fields(
        semantic["capability"] == "EXTERNAL_OBSERVATION",
        [
            semantic["provider_id"].clone(),
            semantic["operation"].clone(),
            semantic["contract_id"].clone(),
            authorization["descriptor"]["implementation"]["implementation_id"].clone(),
            admission["context"]["callable"]["resource_ref"].clone(),
            authorization["credential_use"]["account_scope"].clone(),
            authorization["credential_use"]["resource_scope"].clone(),
            admission["binding"].clone(),
        ],
        sequence,
    )
}

fn provider_observation_fields(observation: bool, fields: [Value; 8], sequence: i64) -> Value {
    let mut output = serde_json::Map::from_iter([
        ("schema_version".to_owned(), object!(1)),
        (
            "classification".to_owned(),
            object!(if observation {
                "PROVIDER_CLAIM"
            } else {
                "IMPLEMENTATION_REPORTED_METRICS"
            }),
        ),
        (
            "native_committed_cut".to_owned(),
            Value::String(sequence.to_string()),
        ),
        (
            "reference_strength".to_owned(),
            object!("OPAQUE_PROVIDER_TOKEN"),
        ),
        ("external_availability".to_owned(), object!("UNVERIFIED")),
        (
            "metric_authority".to_owned(),
            object!("IMPLEMENTATION_REPORTED"),
        ),
        (
            "check_authority".to_owned(),
            object!("PROVIDER_REPORTED_NOT_NATIVE_EVIDENCE"),
        ),
        ("native_required_checks".to_owned(), object!("NOT_RUN")),
        ("publication_authority".to_owned(), Value::Bool(false)),
    ]);
    for (name, value) in [
        "provider_id",
        "operation",
        "contract_id",
        "implementation_id",
        "resource_ref",
        "account_scope",
        "resource_scope",
        "producer_binding",
    ]
    .into_iter()
    .zip(fields)
    {
        output.insert(name.to_owned(), value);
    }
    Value::Object(output)
}
fn output_results(
    admission: &Value,
    proposal: &Value,
    profile: &OperationalProfile,
    files: &serde_json::Map<String, Value>,
) -> Result<OutputResults, Error> {
    output_results_read(
        CompletionRead::new(json_read::JsonRead::Value(admission))?,
        proposal,
        profile,
        files,
    )
}

fn output_results_read(
    admission: CompletionRead<'_>,
    proposal: &Value,
    profile: &OperationalProfile,
    files: &serde_json::Map<String, Value>,
) -> Result<OutputResults, Error> {
    let candidates = output_candidates_read(
        admission,
        flow_model::json::FieldRead::Value(proposal),
        profile,
        FileCandidates::Owned(files),
    )?;
    // The legacy writer API supplied owned file Values. Preserve that owned
    // return boundary without offering a generic canonical candidate export.
    candidates
        .into_iter()
        .map(|(name, (codec, candidate))| {
            let result = match candidate {
                None => None,
                Some(OutputCandidate::Scalar(value)) => Some(value),
                Some(OutputCandidate::EncodedScalar(value)) => Some(value.into_owned()?),
                Some(OutputCandidate::File(Some(value))) => {
                    Some(value.as_value().ok_or(Error("CORRUPT_STORE"))?.clone())
                }
                Some(OutputCandidate::File(None)) => return Err(Error("CORRUPT_STORE")),
            };
            Ok((name, (codec, result)))
        })
        .collect()
}

fn output_candidates_read<'a>(
    admission: CompletionRead<'_>,
    proposal: flow_model::json::FieldRead<'a>,
    profile: &OperationalProfile,
    files: FileCandidates<'a>,
) -> Result<OutputCandidates<'a>, Error> {
    use flow_model::task_output::{DeclaredOutputSet, ReadOutputSlot};
    let empty = object!([]);
    let selected;
    let outputs = if admission.decorated()? {
        selected = match admission.export_declared_outputs()? {
            Some(outputs) => outputs,
            None => {
                // Original immutable-index Null was encoded BEFORE the array
                // shape error here. Keep that exact gate, not a fake field.
                identity::canonical(&Value::Null, profile.limits)?;
                return Err(Error("UNSUPPORTED_OUTPUT_CONTRACT"));
            }
        };
        selected.as_ref()
    } else {
        &empty
    };
    let declared = DeclaredOutputSet::parse(outputs, profile.limits.nodes, profile.limits)?;
    let fields = match proposal.path(&["payload", "entries"])? {
        Some(fields) => fields,
        None => {
            // The original indexed Null reached the encoder before the shape
            // refusal. This is that explicit gate, not a fabricated candidate.
            identity::canonical(&Value::Null, profile.limits)?;
            return Err(Error("INVALID_TASK_COMPLETION"));
        }
    };
    let slots =
        declared.propose_read(fields, profile.limits, profile.limit("inline_value_bytes")?)?;
    let mut results = OutputCandidates::new();
    let mut selected_files = std::collections::BTreeSet::new();
    for name in slots.names() {
        let codec = declared.codec(name).ok_or(Error("CORRUPT_STORE"))?;
        let result = match slots.slot(name).ok_or(Error("CORRUPT_STORE"))? {
            ReadOutputSlot::Absent => None,
            ReadOutputSlot::Scalar(_) if proposal.as_value().is_none() => slots
                .inline_result_encoding(name, profile.limits)?
                .map(OutputCandidate::EncodedScalar),
            ReadOutputSlot::Scalar(_) => slots
                .inline_result(name, profile.limits)?
                .map(OutputCandidate::Scalar),
            ReadOutputSlot::FilePending => {
                selected_files.insert(name);
                Some(OutputCandidate::File(
                    files.get(name).ok_or(Error("INSTALLED_BLOB_REQUIRED"))?,
                ))
            }
        };
        results.insert(name.to_owned(), (codec.to_owned(), result));
    }
    if !files.matches_names(&selected_files) {
        return Err(Error("UNEXPECTED_INSTALLED_BLOB"));
    }
    Ok(results)
}
fn output_committed(admission: &Value, outcome: &str) -> bool {
    outcome == "SUCCEEDED"
        && (decorated(admission) || admission["context"]["declared_outputs"] == object!([]))
}
fn output_status(admission: &Value, outcome: &str) -> &'static str {
    if decorated(admission) || admission["context"]["declared_outputs"] == object!([]) {
        if outcome == "SUCCEEDED" {
            "COMPLETE"
        } else {
            "MISSING"
        }
    } else {
        "NOT_RUN"
    }
}

pub(super) fn verify_exit(
    connection: &Connection,
    profile: &OperationalProfile,
    admission: &Value,
    process: &Value,
    outcome: &str,
) -> Result<(), Error> {
    verify_exit_with_launch(connection, profile, admission, process, outcome, None)
}

fn verify_exit_with_launch(
    connection: &Connection,
    profile: &OperationalProfile,
    admission: &Value,
    process: &Value,
    outcome: &str,
    launch: Option<&launch::CurrentLaunch>,
) -> Result<(), Error> {
    verify_exit_with_launch_read(
        connection,
        profile,
        CompletionRead::new(json_read::JsonRead::Value(admission))?,
        flow_model::json::FieldRead::Value(process),
        outcome,
        launch,
    )
}

fn verify_exit_with_launch_read(
    connection: &Connection,
    profile: &OperationalProfile,
    admission: CompletionRead<'_>,
    process: flow_model::json::FieldRead<'_>,
    outcome: &str,
    launch: Option<&launch::CurrentLaunch>,
) -> Result<(), Error> {
    let loaded;
    let current = if let Some(launch) = launch {
        launch.body(connection, profile, &admission.launch_id()?)?
    } else {
        loaded = launch::read_body(connection, profile, &admission.launch_id()?)?;
        &loaded
    };
    if current["state"] != "QUIESCENT" {
        return Err(Error("TASK_NOT_QUIESCENT"));
    }
    if launch.is_none() {
        launch::verify_terminal_read(connection, profile, process)?;
    }
    if !process.equals_value(current)?
        || !process_matches(admission.launch_intent_id, process.member("launch_id")?)?
        || !process_matches(
            admission.launch_request_digest,
            process.member("request_digest")?,
        )?
        || !process_matches(admission.incarnation, process.member("incarnation")?)?
        || !process_matches(
            admission.owner_generation,
            process.member("owner_generation")?,
        )?
    {
        return Err(Error("PROCESS_IDENTITY_MISMATCH"));
    }
    let registration =
        runtime_workers::load_with_launch_view(connection, profile, admission.root, launch)?;
    if registration["state"] != "PERMITTED"
        || !flow_model::json::indexed_matches(process.member("process")?, &registration["process"])?
    {
        return Err(Error("TASK_PERMISSION_NOT_COMMITTED"));
    }
    if outcome == "SUCCEEDED"
        && (!flow_model::json::indexed_matches(
            process.path(&["observed_exit", "exit_code"])?,
            &object!(0),
        )? || !flow_model::json::indexed_matches(
            process.path(&["observed_exit", "signal"])?,
            &Value::Null,
        )?)
    {
        return Err(Error("TASK_EXIT_CONFLICT"));
    }
    if !json_read::indexed_matches(admission.external_resources()?, &object!({}))? {
        return Err(Error("UNSUPPORTED_EXTERNAL_RESOURCE_RELEASE"));
    }
    Ok(())
}

// Match only the original immutable-index identity comparisons. SOURCE-admitted
// admission selections remain DATA; this bridge does not encode the native side
// or move a CURRENT validation gate before the native launch/permission proofs.
fn process_matches(
    expected: Option<json_read::JsonRead<'_>>,
    actual: Option<flow_model::json::FieldRead<'_>>,
) -> Result<bool, Error> {
    use flow_model::json::{FieldRead, indexed_equals, indexed_matches};
    match expected {
        Some(json_read::JsonRead::Value(value)) => indexed_matches(actual, value),
        Some(json_read::JsonRead::Canonical { raw, limits }) => {
            indexed_equals(Some(FieldRead::canonical(raw, limits)?), actual)
        }
        None => indexed_matches(actual, &Value::Null),
    }
}

fn sql_text(value: Option<flow_model::json::FieldRead<'_>>) -> Option<std::borrow::Cow<'_, str>> {
    value.and_then(|value| value.text(Error("CORRUPT_STORE")).ok())
}

pub(super) fn read(
    connection: &Connection,
    profile: &OperationalProfile,
    id: &str,
) -> Result<Option<read_operation::ReadValue>, Error> {
    read_with_initial_inputs(connection, profile, id, None, None)
}

pub(super) fn read_with_initial_inputs(
    connection: &Connection,
    profile: &OperationalProfile,
    id: &str,
    hint: Option<&workflows::WorkflowInitialView>,
    alternate: Option<&workflows::WorkflowInitialView>,
) -> Result<Option<read_operation::ReadValue>, Error> {
    read_with_pure_inputs(connection, profile, id, hint, alternate, &mut None)
}

pub(super) fn read_with_pure_inputs(
    connection: &Connection,
    profile: &OperationalProfile,
    id: &str,
    hint: Option<&workflows::WorkflowInitialView>,
    alternate: Option<&workflows::WorkflowInitialView>,
    loan: &mut Option<expansion_publication::PureCompletionLoan>,
) -> Result<Option<read_operation::ReadValue>, Error> {
    read_scoped(connection, profile, id, hint, alternate, None, loan)
}

/// Exercises the history-scoped plain read against the native history controls.
#[cfg(test)]
pub(super) fn read_for_history(
    connection: &Connection,
    profile: &OperationalProfile,
    id: &str,
    workflow: &str,
    evidence_cut: i64,
    sequence: i64,
) -> Result<Option<read_operation::ReadValue>, Error> {
    read_scoped(
        connection,
        profile,
        id,
        None,
        None,
        Some((workflow, evidence_cut, sequence)),
        &mut None,
    )
}

pub(super) fn read_data_for_history(
    connection: &Connection,
    profile: &OperationalProfile,
    id: &str,
    workflow: &str,
    evidence_cut: i64,
    sequence: i64,
) -> Result<Option<CompletionData>, Error> {
    valid_intent(id)?;
    let operation =
        read_operation::Operation::begin(connection, profile, std::time::Instant::now())?;
    let result = (|| {
        let _frame = read_operation::completion_frame_for_history(connection, id, || {
            expansion_publication::historical_completion_bootstrap(
                connection,
                profile,
                workflow,
                id,
                evidence_cut,
                sequence,
            )
        })?;
        read_operation::cohort_prepared(connection, &format!("completion:{id}"), || {
            read_uncached_with(
                connection,
                profile,
                id,
                None,
                None,
                &mut None,
                |body, bytes| body.retain_backing(connection, bytes),
            )
        })
    })();
    operation.finish(connection, result)
}

fn read_scoped(
    connection: &Connection,
    profile: &OperationalProfile,
    id: &str,
    hint: Option<&workflows::WorkflowInitialView>,
    alternate: Option<&workflows::WorkflowInitialView>,
    historical: Option<(&str, i64, i64)>,
    loan: &mut Option<expansion_publication::PureCompletionLoan>,
) -> Result<Option<read_operation::ReadValue>, Error> {
    valid_intent(id)?;
    let operation =
        read_operation::Operation::begin(connection, profile, std::time::Instant::now())?;
    let result = (|| {
        let _frame = if let Some((workflow, cut, sequence)) = historical {
            read_operation::completion_frame_for_history(connection, id, || {
                expansion_publication::historical_completion_bootstrap(
                    connection, profile, workflow, id, cut, sequence,
                )
            })?
        } else {
            read_operation::completion_frame(connection, id)?
        };
        read_operation::memo_prepared(connection, &format!("completion:{id}"), || {
            read_uncached(connection, profile, id, hint, alternate, loan)
        })
    })();
    operation.finish(connection, result)
}

/// New workflow terminal output consumes these verified receipts only after all
/// planned child reservations have been checked. Historical readers keep normal
/// operation memoization and owned-copy behavior.
pub(super) fn into_terminal_output(
    connection: &Connection,
    receipt: read_operation::ReadValue,
) -> Result<Value, Error> {
    let id = receipt["command_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    valid_intent(id)?;
    read_operation::step(
        connection,
        id.len().checked_add(11).ok_or(Error("RESOURCE_LIMIT"))?,
    )?;
    let key = format!("completion:{id}");
    receipt.into_owned_releasing(connection, &key)
}

fn read_uncached(
    connection: &Connection,
    profile: &OperationalProfile,
    id: &str,
    hint: Option<&workflows::WorkflowInitialView>,
    alternate: Option<&workflows::WorkflowInitialView>,
    loan: &mut Option<expansion_publication::PureCompletionLoan>,
) -> Result<Option<read_operation::ReadValue>, Error> {
    read_uncached_with(
        connection,
        profile,
        id,
        hint,
        alternate,
        loan,
        |_, bytes| {
            let body = json::parse(&bytes, profile.limits).map_err(|_| Error("CORRUPT_STORE"))?;
            #[cfg(test)]
            source_commands::mark_rejection_capacity_phase(
                connection,
                "capacity:completion_owned_continuation",
            );
            Ok(read_operation::ReadValue::with_size_bound(
                body,
                bytes.len(),
            ))
        },
    )
}

fn read_uncached_with<T>(
    connection: &Connection,
    profile: &OperationalProfile,
    id: &str,
    hint: Option<&workflows::WorkflowInitialView>,
    alternate: Option<&workflows::WorkflowInitialView>,
    loan: &mut Option<expansion_publication::PureCompletionLoan>,
    finish: impl FnOnce(&read_body::RootCandidate<'_>, std::sync::Arc<Vec<u8>>) -> Result<T, Error>,
) -> Result<Option<T>, Error> {
    valid_intent(id)?;
    #[cfg(test)]
    source_commands::mark_rejection_capacity_phase(connection, "capacity:completion_begin");
    let found: Option<(i64, i64)> = connection
        .query_row(
            "SELECT length(body),committed_sequence FROM task_completions WHERE command_id=?1",
            [id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()
        .map_err(db_error)?;
    let fact_sequence:Option<i64>=connection.query_row("SELECT sequence FROM facts WHERE entity_id=?1 AND kind='TASK_COMPLETED' ORDER BY sequence DESC LIMIT 1",[id],|r|r.get(0)).optional().map_err(db_error)?;
    let Some((length, sequence)) = found else {
        if fact_sequence.is_some() {
            return Err(Error("CORRUPT_STORE"));
        }
        workflow_branches::validate_completion_absence(connection, profile, id)?;
        return Ok(None);
    };
    if fact_sequence != Some(sequence) {
        return Err(Error("CORRUPT_STORE"));
    }
    let cap = profile.limits.bytes;
    if length < 0 || length as u64 > cap as u64 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let bytes: Vec<u8> = connection
        .query_row(
            "SELECT body FROM task_completions WHERE command_id=?1",
            [id],
            |r| r.get(0),
        )
        .map_err(db_error)?;
    let bytes = std::sync::Arc::new(bytes);
    let digest = identity::blob_digest(&bytes);
    let valid:bool=connection.query_row("SELECT t.body_digest=?2 AND f.canonical_body=t.body AND f.body_digest=?2 AND f.incarnation=w.incarnation AND f.owner_generation BETWEEN 1 AND w.generation AND f.sequence<=w.last_sequence AND a.state='TERMINAL' AND a.terminal_sequence=f.sequence AND NOT EXISTS(SELECT 1 FROM facts c WHERE c.entity_id=t.command_id AND c.kind IN (?3,?4)) FROM task_completions t JOIN facts f ON f.sequence=t.committed_sequence JOIN runtime_admissions a ON a.command_id=t.command_id JOIN workspace_header w ON w.singleton=1 WHERE t.command_id=?1",params![id,digest,workflow_cancellations::KIND,workflow_branches::SKIPPED],|r|r.get(0)).map_err(db_error)?;
    if !valid {
        return Err(Error("CORRUPT_STORE"));
    }
    // Same complete generic parse gate, without retaining a candidate tree.
    // The existing phase marker below records syntax admission, not hydration.
    let structural = read_body::StructuralRoot::inspect(&bytes, profile.limits)?;
    #[cfg(test)]
    source_commands::mark_rejection_capacity_phase(
        connection,
        "capacity:completion_bytes_digest_and_parse",
    );
    let body_read = structural.close()?.canonical()?;
    body_read.verify_header(profile, id, sequence)?;
    #[cfg(test)]
    source_commands::mark_rejection_capacity_phase(
        connection,
        "capacity:completion_decode_and_contract",
    );
    let launch = if read_operation::cohort_context(connection)?.is_some() {
        Some(launch::CurrentLaunch::read(
            connection,
            profile,
            body_read.launch_id()?.as_ref(),
        )?)
    } else {
        None
    };
    let admission_owner = if alternate.is_some() {
        runtime_admissions::load_raw_with_pure_inputs(
            connection,
            profile,
            id,
            launch.as_ref(),
            hint,
            alternate,
            loan,
        )?
        .map(DirectAdmission::Raw)
    } else if let Some(hint) = hint {
        runtime_admissions::load_raw_with_initial_inputs(
            connection,
            profile,
            id,
            launch.as_ref(),
            Some(hint),
            None,
        )?
        .map(DirectAdmission::Raw)
    } else if let Some(launch) = &launch {
        runtime_admissions::load_raw_with_initial_inputs(
            connection,
            profile,
            id,
            Some(launch),
            None,
            None,
        )?
        .map(DirectAdmission::Raw)
    } else {
        runtime_admissions::load(connection, profile, id)?.map(DirectAdmission::Owned)
    }
    .ok_or(Error("CORRUPT_STORE"))?;
    let admission = CompletionRead::new(admission_owner.view())?;
    let authority = task_publication::Authority::for_completion_read(
        connection,
        profile,
        admission.root,
        body_read.view(),
        sequence,
    )?;
    #[cfg(test)]
    source_commands::mark_rejection_capacity_phase(
        connection,
        "capacity:completion_admission_return",
    );
    let admission_sequence = admission
        .committed_sequence
        .and_then(|value| value.text(Error("CORRUPT_STORE")).ok())
        .and_then(|s| s.parse::<i64>().ok())
        .ok_or(Error("CORRUPT_STORE"))?;
    let exit_sequence = body_read
        .process_field("committed_sequence")?
        .and_then(|value| value.text(Error("CORRUPT_STORE")).ok())
        .and_then(|s| s.parse::<i64>().ok())
        .ok_or(Error("CORRUPT_STORE"))?;
    if admission_sequence >= sequence || exit_sequence >= sequence {
        return Err(Error("CORRUPT_STORE"));
    }
    if !json_read::indexed_equals(admission.command, body_read.field("command"))?
        || !json_read::indexed_equals(admission.request_digest, body_read.field("request_digest"))?
        || !json_read::indexed_equals(
            admission.committed_sequence,
            body_read.field("admission_sequence"),
        )?
        || !json_read::indexed_equals(admission.incarnation, body_read.field("incarnation"))?
        || (authority.is_none()
            && !json_read::indexed_equals(
                admission.owner_generation,
                body_read.field("owner_generation"),
            )?)
        || !json_read::indexed_equals(
            admission.binding_field("run_id")?,
            body_read.field("run_id"),
        )?
        || !json_read::indexed_equals(
            admission.binding_field("attempt_id")?,
            body_read.field("attempt_id"),
        )?
        || !json_read::indexed_equals(
            admission.binding_field("segment_id")?,
            body_read.field("segment_id"),
        )?
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let proposal = body_read
        .portable_field("completion_proposal")?
        .ok_or(Error("CORRUPT_STORE"))?;
    let (outcome, message_digest) =
        validate_proposal_read(admission, proposal, profile).map_err(|_| Error("CORRUPT_STORE"))?;
    task_proposals::check_completion_read(
        connection,
        profile,
        admission.root,
        proposal,
        body_read
            .portable_field("process_receipt")?
            .ok_or(Error("CORRUPT_STORE"))?,
    )?;
    if !json_read::indexed_matches(
        body_read.field("execution"),
        &Value::String(outcome.clone()),
    )? || !json_read::indexed_matches(
        body_read.field("completion_digest"),
        &Value::String(message_digest.clone()),
    )? || !flow_model::json::indexed_equals(
        body_read.portable_field("completion_message_id")?,
        proposal.member("message_id")?,
    )? {
        return Err(Error("CORRUPT_STORE"));
    }
    let mut files = std::collections::BTreeMap::new();
    #[cfg(test)]
    source_commands::mark_rejection_capacity_phase(connection, "capacity:completion_proposal");
    // JsonRead has no array iterator. Hydrate ONLY declared_outputs, here at
    // its first array consumer, not context/command or a reduced candidate.
    let declared_outputs = admission
        .export_declared_outputs()?
        .ok_or(Error("CORRUPT_STORE"))?;
    for port in declared_outputs.as_array().ok_or(Error("CORRUPT_STORE"))? {
        let name = port["name"].as_str().ok_or(Error("CORRUPT_STORE"))?;
        if port["codec"] == "file" {
            let candidate = body_read
                .portable_field("outputs")?
                .ok_or(Error("CORRUPT_STORE"))?
                .member(name)?;
            let presence = match candidate {
                Some(candidate) => candidate.member("presence")?,
                None => None,
            };
            if flow_model::json::indexed_matches(presence, &object!("PRESENT"))? {
                let result = match candidate {
                    Some(candidate) => candidate.member("result")?,
                    None => None,
                };
                files.insert(name.to_owned(), result);
            }
        }
    }
    drop(declared_outputs);
    let results = output_candidates_read(
        admission,
        proposal,
        profile,
        FileCandidates::Borrowed(&files),
    )
    .map_err(|_| Error("CORRUPT_STORE"))?;
    output_slots::ensure_count(connection, id, results.len())?;
    let events = results.values().try_fold(0i64, |count, (codec, result)| {
        count
            .checked_add(output_slots::events_presence(codec, result.is_some()))
            .ok_or(Error("RESOURCE_LIMIT"))
    })?;
    let mut cursor = sequence.checked_sub(events).ok_or(Error("CORRUPT_STORE"))?;
    if cursor <= admission_sequence || cursor <= exit_sequence {
        return Err(Error("CORRUPT_STORE"));
    }
    let mut outputs = std::collections::BTreeMap::new();
    for (name, (codec, result)) in results {
        // This pure event classification has no admission/debit/error effects.
        // All Model candidates were constructed before ANY slot proof, as before.
        let event_count = output_slots::events_presence(&codec, result.is_some());
        let value = match result {
            Some(OutputCandidate::Scalar(result)) => {
                ReconstructedOutput::Owned(output_slots::read_scalar_candidate_into_view(
                    connection,
                    profile,
                    admission.root,
                    &name,
                    result,
                    sequence,
                    authority.as_ref(),
                )?)
            }
            Some(OutputCandidate::EncodedScalar(result)) => {
                let output_sequence = output_slots::read_encoded_scalar_candidate_sequence(
                    connection,
                    profile,
                    admission.root,
                    &name,
                    &result,
                    sequence,
                    authority.as_ref(),
                )?;
                ReconstructedOutput::EncodedScalar {
                    result,
                    sequence: output_sequence.to_string(),
                }
            }
            result => {
                let slot = output_slots::ReadSlot {
                    name: &name,
                    codec: &codec,
                    result: result.as_ref().map(OutputCandidate::read).transpose()?,
                };
                ReconstructedOutput::Owned(output_slots::read_candidate_view(
                    connection,
                    profile,
                    admission.root,
                    &slot,
                    sequence,
                    authority.as_ref(),
                )?)
            }
        };
        let expected = cursor
            .checked_add(event_count - 1)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if value.sequence() != Some(expected.to_string().as_str()) {
            return Err(Error("CORRUPT_STORE"));
        }
        cursor = expected.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
        outputs.insert(name, value);
    }
    let stages = body_read
        .portable_field("file_stages")?
        .ok_or(Error("CORRUPT_STORE"))?;
    if stages.object_len()?.is_none() {
        return Err(Error("CORRUPT_STORE"));
    }
    let mut retained = std::collections::BTreeMap::new();
    stages.visit_object(&mut |name, stage| {
        // Preserve the complete old filtered domain. Missing/nonobject/null
        // indexed counts were ignored; other values stay untyped until native
        // registration and per-port count admission in stage_reports.
        if let Some(count) = stage.member("retained_byte_count")?
            && !count.is_null()
        {
            retained.insert(name.to_owned(), count);
        }
        Ok(())
    })?;
    let reports = task_files::stage_reports_candidates_view(
        connection,
        profile,
        admission.root,
        |name| outputs.get(name).is_some_and(ReconstructedOutput::present),
        &outcome,
        task_files::RetainedCounts::Borrowed(&retained),
        sequence,
    )?;
    if !stages.equals_value(&reports)? {
        return Err(Error("CORRUPT_STORE"));
    }
    if !flow_model::json::indexed_matches(
        body_read.portable_field("provider_observation")?,
        &admission.provider_observation(sequence)?,
    )? {
        return Err(Error("CORRUPT_STORE"));
    }
    if !reconstructed_outputs_match(body_read.portable_field("outputs")?, &outputs)?
        || !flow_model::json::indexed_matches(
            body_read.portable_field("required_outputs")?,
            &object!(admission.output_status(&outcome)?),
        )?
        || !flow_model::json::indexed_matches(
            body_read.portable_field("output_commit")?,
            &object!(if admission.output_committed(&outcome)? {
                "COMMITTED"
            } else {
                "NOT_COMMITTED"
            }),
        )?
    {
        return Err(Error("CORRUPT_STORE"));
    }
    // Original as_str() SQL parameters: nonstring/missing/null stay SQL NULL,
    // not a newly required-string validation error before this query.
    let message_id = sql_text(body_read.portable_field("completion_message_id")?);
    let incarnation = sql_text(body_read.portable_field("incarnation")?);
    let generation = sql_text(body_read.portable_field("owner_generation")?);
    let matches:bool=connection.query_row("SELECT t.message_id=?2 AND t.message_digest=?3 AND f.incarnation=?4 AND CAST(f.owner_generation AS TEXT)=?5 FROM task_completions t JOIN facts f ON f.sequence=t.committed_sequence WHERE t.command_id=?1",
        params![id,message_id.as_deref(),message_digest,incarnation.as_deref(),generation.as_deref()],|r|r.get(0)).map_err(db_error)?;
    if !matches {
        return Err(Error("CORRUPT_STORE"));
    }
    #[cfg(test)]
    source_commands::mark_rejection_capacity_phase(connection, "capacity:completion_outputs");
    verify_exit_with_launch_read(
        connection,
        profile,
        admission,
        body_read
            .portable_field("process_receipt")?
            .ok_or(Error("CORRUPT_STORE"))?,
        &outcome,
        launch.as_ref(),
    )
    .map_err(|_| Error("CORRUPT_STORE"))?;
    #[cfg(test)]
    source_commands::mark_rejection_capacity_phase(connection, "capacity:completion_exit");
    let effect_attempt = admission
        .binding_field("attempt_id")?
        .ok_or(Error("CORRUPT_STORE"))?
        .text(Error("CORRUPT_STORE"))?;
    effects::require_resolved(connection, profile, id, &effect_attempt, sequence)
        .map_err(|_| Error("CORRUPT_STORE"))?;
    // Every original body consumer has finished. Release reconstruction scratch
    // before the explicit owned receipt boundary; no unvalidated lazy candidate
    // enters ReadValue/memo. Valid scalar/native/history owners still need an
    // aggregate bound; a byte-length seal is not that requested-layout proof.
    drop(reports);
    drop(retained);
    drop(outputs);
    drop(files);
    finish(&body_read, std::sync::Arc::clone(&bytes)).map(Some)
}

impl Snapshot<'_> {
    /// Immutable outcome at this captured cut; no owner or Python is needed.
    pub fn task_completion(&self, id: &str) -> Result<Option<Value>, Error> {
        valid_intent(id)?;
        let operation = self.read_operation()?;
        let result = (|| {
            let completion = self
                .task_completion_proof_at_cut(id, None)?
                .map(|receipt| receipt.into_owned(&self.connection))
                .transpose()?;
            if let Some(receipt) = &completion {
                read_operation::response(self.profile, receipt)?;
            }
            Ok(completion)
        })();
        operation.finish(&self.connection, result)
    }

    /// Read a validated receipt within the caller's operation and snapshot cut.
    /// A typed initial can share the proof already read for this workflow.
    pub(super) fn task_completion_proof_at_cut(
        &self,
        id: &str,
        initial: Option<&workflows::WorkflowInitialView>,
    ) -> Result<Option<read_operation::ReadValue>, Error> {
        read_operation::bind_root(&self.connection, self.profile, &self._root)?;
        let sequence:Option<i64>=self.connection.query_row("SELECT sequence FROM facts WHERE entity_id=?1 AND kind='TASK_COMPLETED' AND sequence<=?2 ORDER BY sequence DESC LIMIT 1",params![id,self.cut],|r|r.get(0)).optional().map_err(db_error)?;
        let Some(sequence) = sequence else {
            return Ok(None);
        };
        let (length, stored_sequence): (i64, i64) = self
            .connection
            .query_row(
                "SELECT length(body),committed_sequence FROM task_completions WHERE command_id=?1",
                [id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .map_err(db_error)?;
        if sequence != stored_sequence {
            return Err(Error("CORRUPT_STORE"));
        }
        if length < 0 || length as u64 > self.profile.query_bytes as u64 {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let receipt = read_with_initial_inputs(&self.connection, self.profile, id, initial, None)?
            .ok_or(Error("CORRUPT_STORE"))?;
        let summary = self.summary_fields()?;
        let generation = receipt["owner_generation"]
            .as_str()
            .and_then(|s| s.parse::<i64>().ok())
            .ok_or(Error("CORRUPT_STORE"))?;
        let cut_generation = summary["generation"]
            .as_str()
            .and_then(|s| s.parse::<i64>().ok())
            .ok_or(Error("CORRUPT_STORE"))?;
        if generation > cut_generation {
            return Err(Error("CORRUPT_STORE"));
        }
        Ok(Some(receipt))
    }
}

struct CompletionEvidence<'a> {
    proposal: &'a Value,
    process: &'a Value,
    driver_proof: Option<&'a ControllerAttestedDriverReport>,
}

impl Store<'_> {
    pub fn task_completion(&self, command: &Value) -> Result<Option<Value>, Error> {
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = self.task_completion_for_command(command);
        operation.finish(&self.connection, result)
    }

    fn task_completion_for_command(&self, command: &Value) -> Result<Option<Value>, Error> {
        read_operation::bind_root(&self.connection, self.profile, &self.root)?;
        self._owner.verify(&self.root)?;
        if stamp(&self.connection)? != self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        task_context::validate_run_intent(command, self.profile.limits)?;
        let id = command["command_id"]
            .as_str()
            .ok_or(Error("INVALID_COMMAND_INTENT"))?;
        // Public replay admission precedes private history authentication. Keep
        // query caps out of `read`, which also authenticates internal proofs.
        let length: Option<i64> = self
            .connection
            .query_row(
                "SELECT length(body) FROM task_completions WHERE command_id=?1",
                [id],
                |row| row.get(0),
            )
            .optional()
            .map_err(db_error)?;
        if length
            .is_some_and(|length| length < 0 || length as u64 > self.profile.query_bytes as u64)
        {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let Some(receipt) = read(&self.connection, self.profile, id)? else {
            return Ok(None);
        };
        if receipt["request_digest"] != identity::blob_digest(&canonical(command, self.profile)?) {
            return Err(Error("INTENT_COLLISION"));
        }
        read_operation::response(self.profile, &receipt)?;
        Ok(Some(receipt.into_owned(&self.connection)?))
    }
    pub fn commit_task_completion(
        &mut self,
        token: &AdmittedTask,
        proposal: &Value,
        process: &Value,
    ) -> Result<Value, Error> {
        self.commit_task_completion_inner(
            token,
            proposal,
            process,
            &mut std::collections::BTreeMap::new(),
            &std::collections::BTreeMap::new(),
            None,
        )
    }
    pub fn commit_file_task_completion(
        &mut self,
        token: &AdmittedTask,
        proposal: &Value,
        process: &Value,
        blob: InstalledBlob,
    ) -> Result<Value, Error> {
        let name = blob
            .output_name
            .clone()
            .ok_or(Error("ARTIFACT_STAGE_BINDING"))?;
        self.commit_output_set_completion(
            token,
            proposal,
            process,
            std::collections::BTreeMap::from([(name, blob)]),
            std::collections::BTreeMap::new(),
        )
    }
    pub fn commit_output_set_completion(
        &mut self,
        token: &AdmittedTask,
        proposal: &Value,
        process: &Value,
        mut installed: std::collections::BTreeMap<String, InstalledBlob>,
        retained: std::collections::BTreeMap<String, RetainedTaskStage>,
    ) -> Result<Value, Error> {
        self.commit_task_completion_inner(token, proposal, process, &mut installed, &retained, None)
    }
    pub fn commit_driver_task_completion(
        &mut self,
        token: &AdmittedTask,
        process: &Value,
        proof: ControllerAttestedDriverReport,
    ) -> Result<Value, Error> {
        self.commit_task_completion_inner(
            token,
            &proof.proposal,
            process,
            &mut std::collections::BTreeMap::new(),
            &std::collections::BTreeMap::new(),
            Some(&proof),
        )
    }
    fn commit_task_completion_inner(
        &mut self,
        token: &AdmittedTask,
        proposal: &Value,
        process: &Value,
        installed: &mut std::collections::BTreeMap<String, InstalledBlob>,
        retained: &std::collections::BTreeMap<String, RetainedTaskStage>,
        driver_proof: Option<&ControllerAttestedDriverReport>,
    ) -> Result<Value, Error> {
        let operation = read_operation::Operation::begin_at_root(
            &self.connection,
            self.profile,
            &self.root,
            std::time::Instant::now(),
        )?;
        let result = self.commit_task_completion_bounded(
            operation.created_profile().unwrap_or(self.profile),
            token,
            CompletionEvidence {
                proposal,
                process,
                driver_proof,
            },
            installed,
            retained,
        );
        operation.finish(&self.connection, result)
    }

    fn commit_task_completion_bounded(
        &mut self,
        offered_profile: &OperationalProfile,
        token: &AdmittedTask,
        evidence: CompletionEvidence<'_>,
        installed: &mut std::collections::BTreeMap<String, InstalledBlob>,
        retained: &std::collections::BTreeMap<String, RetainedTaskStage>,
    ) -> Result<Value, Error> {
        let CompletionEvidence {
            proposal,
            process,
            driver_proof,
        } = evidence;
        // Phase 1: establish owner/admission/credential authority and immutable
        // proposal/replay equality. No completion metadata has been changed.
        let current_initial = token.receipt()["command"]["arguments"]["workflow_id"]
            .as_str()
            .map(|workflow| {
                workflows::initial(&self.connection, offered_profile, workflow)?
                    .map(workflows::WorkflowInitialView::without_static_seal)
                    .ok_or(Error("CORRUPT_STORE"))
            })
            .transpose()?;
        let (cohort_guard, mut pure_loan) = current_initial
            .as_ref()
            .map(|initial| {
                expansion_publication::enter_initial_dependency_capture(
                    &self.connection,
                    offered_profile,
                    initial,
                )
            })
            .transpose()?
            .unwrap_or((None, None));
        let profile_owner = read_operation::cohort_context(&self.connection)?
            .map(|context| context.profile_owner(&self.connection))
            .transpose()?;
        let profile = profile_owner.as_deref().unwrap_or(offered_profile);
        self._owner.verify(&self.root)?;
        if stamp(&self.connection)? != self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        let id = token.receipt()["command_id"]
            .as_str()
            .ok_or(Error("INVALID_ADMISSION"))?;
        let admission = runtime_admissions::load(&self.connection, profile, id)?
            .ok_or(Error("INVALID_ADMISSION"))?;
        if !runtime_admissions::matches_hydrated(&admission, token.receipt()) {
            return Err(Error("ADMISSION_BINDING_MISMATCH"));
        }
        let generation = self.stamp.generation.to_string();
        if admission["incarnation"] != self.stamp.incarnation
            || admission["owner_generation"].as_str() != Some(generation.as_str())
        {
            return Err(Error("STALE_OWNER"));
        }
        // The actual native admission reader above already rederived this exact
        // authorization in this Operation; do not reconstruct it again.
        let authorization = &admission["context"]["driver_authorization"];
        if !authorization.is_null() {
            if driver_proof.is_none() {
                if let Some(prior) = read(&self.connection, profile, id)?
                    && prior["completion_proposal"] == *proposal
                    && prior["process_receipt"] == *process
                {
                    return prior.into_owned(&self.connection);
                }
                return Err(Error("CREDENTIAL_REPORT_CAPABILITY_REQUIRED"));
            }
            let proof = driver_proof.ok_or(Error("CREDENTIAL_REPORT_CAPABILITY_REQUIRED"))?;
            if proof.admission != *admission || proof.proposal != *proposal {
                return Err(Error("CREDENTIAL_DRIVER_BINDING_MISMATCH"));
            }
        } else if driver_proof.is_some() {
            return Err(Error("CREDENTIAL_DRIVER_BINDING_MISMATCH"));
        }
        task_proposals::check_completion(&self.connection, profile, &admission, proposal, process)?;
        let (outcome, message_digest) = validate_proposal(&admission, proposal, profile)?;
        if let Some(prior) = read(&self.connection, profile, id)? {
            if prior["completion_digest"] != message_digest
                || prior["completion_proposal"] != *proposal
                || prior["process_receipt"] != *process
            {
                return Err(Error("COMPLETION_CONFLICT"));
            }
            return prior.into_owned(&self.connection);
        }
        let declared = flow_model::task_output::DeclaredOutputSet::parse(
            &admission["context"]["declared_outputs"],
            self.profile.limits.nodes,
            self.profile.limits,
        )?;
        let slots = declared.propose(
            &proposal["payload"]["entries"],
            self.profile.limits,
            self.profile.limit("inline_value_bytes")?,
        );
        // Legacy undecorated literal workers report no managed slots. All file
        // workers are decorated and therefore require the complete declared set.
        let slots = if decorated(&admission) {
            Some(slots?)
        } else {
            None
        };
        let names = flow_model::task_output::file_names(&admission["context"]["declared_outputs"])?;
        let limit = flow_model::task_output::file_limit(
            &admission["context"]["declared_outputs"],
            &admission["resources"],
        )?;
        let launch = launch::read_body(
            &self.connection,
            profile,
            admission["launch_intent_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?,
        )?;
        let mut files = serde_json::Map::new();
        // Phase 2: verify caller-owned installed/retained capabilities. Blob
        // installation precedes this call; refusal cannot undo those filesystem
        // effects. Dropping capabilities closes handles, never deletes orphans.
        let mut retained_counts = serde_json::Map::new();
        let mut installed_names = std::collections::BTreeSet::new();
        for name in names {
            let registration = stage_registration::load_slot(
                &self.connection,
                profile,
                &launch,
                Some(name),
                i64::MAX,
            )?
            .ok_or(Error("ARTIFACT_STAGE_UNREGISTERED"))?;
            let present = outcome == "SUCCEEDED"
                && slots.as_ref().and_then(|slots| slots.slot(name))
                    == Some(flow_model::task_output::OutputSlot::FilePending);
            if present {
                installed_names.insert(name);
                let blob = installed
                    .get_mut(name)
                    .ok_or(Error("INSTALLED_BLOB_REQUIRED"))?;
                if admission["launch_intent_id"] != blob.launch_id
                    || blob.output_name.as_deref() != Some(name)
                    || registration["committed_sequence"].as_str()
                        != Some(blob.registration_sequence.as_str())
                    || blob.count > limit.ok_or(Error("INVALID_FILE_SIZE_LIMIT"))?
                {
                    return Err(Error("ARTIFACT_STAGE_BINDING"));
                }
                self.verify_installed_blob(blob)?;
                files.insert(
                    name.to_owned(),
                    flow_model::task_output::file_result(
                        &blob.digest,
                        blob.count,
                        self.profile.limits,
                    )?,
                );
            } else {
                let stage = retained.get(name).ok_or(Error("RETAINED_STAGE_REQUIRED"))?;
                if stage.output_name != name
                    || stage.launch_id != admission["launch_intent_id"]
                    || registration["committed_sequence"].as_str()
                        != Some(stage.registration_sequence.as_str())
                    || registration["locator"] != stage.locator
                {
                    return Err(Error("ARTIFACT_STAGE_BINDING"));
                }
                self.verify_retained_task_stage(stage)?;
                retained_counts.insert(name.to_owned(), stage.byte_count().to_string().into());
            }
        }
        if installed_names.len() != installed.len()
            || installed
                .keys()
                .any(|name| !installed_names.contains(name.as_str()))
        {
            return Err(Error("UNEXPECTED_INSTALLED_BLOB"));
        }
        if retained_counts.len() != retained.len() {
            return Err(Error("UNEXPECTED_RETAINED_STAGE"));
        }
        let results = output_results(&admission, proposal, profile, &files)?;
        output_slots::ensure_count(&self.connection, id, 0)?;
        verify_exit(&self.connection, profile, &admission, process, &outcome)?;
        // Write admission can checkpoint WAL. It is not a pure validation call.
        // Retain only static foreign data from the completed namespace audit.
        // Prefix/allocation/history authority is still dropped before admission.
        let foreign_initial = read_operation::cohort_context(&self.connection)?
            .and_then(|context| context.foreign_initial().cloned());
        drop(cohort_guard);
        admit_write(&self.root, &self.connection, profile)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db_error)?;
        if stamp(&tx)? != self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        effects::require_resolved(
            &tx,
            profile,
            id,
            admission["binding"]["attempt_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?,
            publication::cut(&tx)?,
        )?;
        let mut prepared = PreparedCompletion::prepare(
            &tx,
            profile,
            &self.stamp,
            writer::Input {
                admission: &admission,
                proposal,
                process,
                outcome,
                message_digest,
                results,
                retained_counts,
            },
            None,
        )?;
        prepared.admit(profile, 0, 0)?;
        prepared.write_with_pure_inputs(
            &tx,
            profile,
            &self.stamp,
            foreign_initial.as_ref(),
            current_initial.as_ref(),
            &mut pure_loan,
        )?;
        read_operation::commit_handoff(&tx)?;
        tx.commit().map_err(db_error)?;
        // Phase 5: SQL is durable before path revalidation/ACK. A failure here is
        // an uncertain acknowledgement, not evidence that metadata rolled back.
        self.root.validate_database_files()?;
        Ok(prepared.body)
    }
}

#[cfg(test)]
#[path = "task_failure_boundary_tests.rs"]
mod failure_tests;

#[cfg(test)]
#[path = "task_completion_full_writer_tests.rs"]
mod full_writer_tests;
