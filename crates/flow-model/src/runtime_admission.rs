//! Single-task runtime record construction/shape checks. No process authority.
use crate::{Error, definition, identity, plan, profile::OperationalProfile, worker::Binding};
use serde_json::{Value, json};
use std::{borrow::Cow, collections::BTreeMap};

mod raw_owner;
pub use raw_owner::workflow_owner_matches_canonical;

/// Verification view of the native record bundle. Workflow-owned immutable
/// records stay borrowed; only attempt/segment and standalone records are built.
/// The containing admission supplies aggregate representation bounds on reads.
struct RecordBundle<'a>(BTreeMap<&'static str, Cow<'a, Value>>);

impl RecordBundle<'_> {
    fn into_owned(self) -> Value {
        Value::Object(
            self.0
                .into_iter()
                .map(|(name, record)| (name.into(), record.into_owned()))
                .collect(),
        )
    }
}

pub fn records(
    command: &Value,
    context: &Value,
    binding: &Binding,
    baseline: &str,
    profile: &OperationalProfile,
) -> Result<Value, Error> {
    let result = borrowed_records(command, context, binding, baseline, profile)?.into_owned();
    identity::canonical(&result, profile.limits)?;
    Ok(result)
}

fn borrowed_records<'a>(
    command: &Value,
    context: &'a Value,
    binding: &Binding,
    baseline: &str,
    profile: &OperationalProfile,
) -> Result<RecordBundle<'a>, Error> {
    binding.validate(profile.limits)?;
    let partition_key = command["arguments"]
        .get("partition")
        .map(|raw| {
            crate::partition::PartitionSelection::parse(raw, profile.limits)
                .map(|selection| Value::String(selection.unit_key()))
        })
        .transpose()?
        .unwrap_or(Value::Null);
    let [expiry, plan_record, run] =
        invocation_records(command, context, binding, baseline, &partition_key, profile)?;
    let [attempt, segment] = task_records(command, binding, profile)?;
    definition::validate_shape(run.as_ref(), "run", profile.limits)?;
    // These records are already owned. Moving them avoids another proportional
    // serde reconstruction of the shared workflow plan/run/policy.
    let result = RecordBundle(
        [
            ("expiry_policy", expiry),
            ("plan", plan_record),
            ("run", run),
            ("attempt", Cow::Owned(attempt)),
            ("segment", Cow::Owned(segment)),
        ]
        .into_iter()
        .collect(),
    );
    Ok(result)
}

/// Build only the task-local records. A native reader whose workflow scope was
/// independently verified need not reconstruct or revalidate its shared Plan.
/// This function supplies no parent workflow or execution authorization.
pub fn task_records(
    command: &Value,
    binding: &Binding,
    profile: &OperationalProfile,
) -> Result<[Value; 2], Error> {
    binding.validate(profile.limits)?;
    let partition_key = command["arguments"]
        .get("partition")
        .map(|raw| {
            crate::partition::PartitionSelection::parse(raw, profile.limits)
                .map(|selection| Value::String(selection.unit_key()))
        })
        .transpose()?
        .unwrap_or(Value::Null);
    task_records_with_key(binding, profile, partition_key)
}

/// Closed ordinary archive path: partitions have already been refused by its
/// command grammar. Retains the original constructors and schema predicates.
pub(crate) fn archive_task_records(
    command: &Value,
    binding: &Binding,
    profile: &OperationalProfile,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<[Value; 2], Error> {
    if command["arguments"].get("partition").is_some() {
        return Err(Error("UNSUPPORTED_ARCHIVE_SCOPE"));
    }
    charge(
        binding
            .task_path
            .len()
            .checked_mul(12)
            .and_then(|n| n.checked_add(1024))
            .ok_or(Error("RESOURCE_LIMIT"))?,
    )?;
    binding.validate(profile.limits)?;
    task_records_with_key_metered(binding, profile, Value::Null, charge)
}

/// Build task-local records from an optional canonical partition selection.
/// The caller selects these bytes from a complete canonical command already
/// admitted at its original source limits. This is not whole-command parsing.
/// Binding validation precedes partition validation at the current profile limits;
/// `None` means absent, whereas `Some(b"null")` is an invalid selection.
/// Encoding errors may differ from the Value encoder's errors; canonical inputs
/// at equal bounds have the same acceptance. This grants no native membership,
/// workflow or execution authority and supplies no aggregate bound or work saving.
pub fn task_records_from_canonical_partition(
    partition: Option<&[u8]>,
    binding: &Binding,
    profile: &OperationalProfile,
) -> Result<[Value; 2], Error> {
    binding.validate(profile.limits)?;
    let partition_key = partition
        .map(|raw| {
            crate::partition::PartitionSelection::parse_canonical(raw, profile.limits)
                .map(|selection| Value::String(selection.unit_key()))
        })
        .transpose()?
        .unwrap_or(Value::Null);
    task_records_with_key(binding, profile, partition_key)
}

fn task_records_with_key(
    binding: &Binding,
    profile: &OperationalProfile,
    partition_key: Value,
) -> Result<[Value; 2], Error> {
    task_records_with_key_metered(binding, profile, partition_key, &mut |_| Ok(()))
}

fn task_records_with_key_metered(
    binding: &Binding,
    profile: &OperationalProfile,
    partition_key: Value,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<[Value; 2], Error> {
    charge(
        binding
            .task_path
            .len()
            .checked_add(1024)
            .ok_or(Error("RESOURCE_LIMIT"))?,
    )?;
    identity::admit_value_copy(&partition_key, charge)?;
    let attempt = json!({"schema_version":1,"record_type":"attempt","record_id":binding.attempt_id,"payload":{
        "run_id":binding.run_id,"task_path":binding.task_path,"mapped_key":null,"partition_key":partition_key,"retry_index":"0", "previous_attempt_id":null,
        "computation_fingerprint":null}});
    let segment = json!({"schema_version":1,"record_type":"segment","record_id":binding.segment_id,"payload":{
        "attempt_id":binding.attempt_id,"segment_index":"0","continuation_id":null,"process_registration_id":null,
        "owner_generation":binding.owner_generation.to_string()}});
    for (record, kind) in [(&attempt, "attempt"), (&segment, "segment")] {
        definition::validate_shape_with_meter(record, kind, profile.limits, charge)?;
    }
    Ok([attempt, segment])
}

fn invocation_records<'a>(
    command: &Value,
    context: &'a Value,
    binding: &Binding,
    baseline: &str,
    partition_key: &Value,
    profile: &OperationalProfile,
) -> Result<[Cow<'a, Value>; 3], Error> {
    if !context["workflow_scope"].is_null() {
        let scope = &context["workflow_scope"];
        if scope["run"]["record_id"] != binding.run_id
            || !workflow_owner_matches(scope, binding.owner_generation, profile)?
            || scope["run"]["payload"]["definition_id"] != context["definition_id"]
            || scope["run"]["payload"]["environment_id"] != context["environment_id"]
        {
            return Err(Error("WORKFLOW_SCOPE_MISMATCH"));
        }
        plan::validate(&scope["plan"], profile.limits)?;
        return Ok([
            Cow::Borrowed(&scope["expiry_policy"]),
            Cow::Borrowed(&scope["plan"]),
            Cow::Borrowed(&scope["run"]),
        ]);
    }
    let expiry_payload = json!({"kind":"RUNTIME_ADMISSION_OWNER_V1","workspace_id":command["workspace"],"incarnation":binding.incarnation,
        "owner_generation":binding.owner_generation.to_string(),"profile_id":profile.profile_id,"baseline_acceptance_event":baseline,
        "task_deadline_ms":profile.limit("task_deadline_ms")?.to_string(),"invocation_deadline_ms":profile.limit("invocation_deadline_ms")?.to_string(),
        "resume":"FORBIDDEN_AFTER_OWNER_CHANGE"});
    let expiry = json!({"schema_version":1,"record_type":"policy","record_id":identity::content_id("policy",&expiry_payload,profile.limits)?,"payload":expiry_payload});
    let mut units = Vec::new();
    let mut selected = Vec::new();
    let mut reasons = serde_json::Map::new();
    if let Some(provenance) = context["input_provenance"]
        .as_object()
        .filter(|entries| !entries.is_empty())
    {
        let mut inputs = serde_json::Map::new();
        for (name, reference) in provenance {
            let mut fields = serde_json::Map::new();
            for (key, value) in reference.as_object().ok_or(Error("INVALID_TASK_CONTEXT"))? {
                fields.insert(key.clone(),json!({"tag":"text","value":value.as_str().ok_or(Error("INVALID_TASK_CONTEXT"))?}));
            }
            inputs.insert(name.clone(), json!({"tag":"map","entries":fields}));
        }
        reasons.insert(
            "input_results".into(),
            json!({"tag":"map","entries":inputs}),
        );
    }
    for output in context["declared_outputs"]
        .as_array()
        .ok_or(Error("INVALID_TASK_CONTEXT"))?
    {
        let unit = json!({"task_path":binding.task_path,"output_name":output["name"],"mapped_key":null,"partition_key":partition_key});
        selected.push(unit.clone());
        units.push(json!({"unit":unit,"action":"EXECUTE","reason_code":"EXPLICIT_RUN","reason_arguments":{"tag":"map","entries":reasons},
            "eligibility":"READY","expected_result_id":null,"dependency_units":[]}));
    }
    if selected.is_empty() {
        let unit = json!({"task_path":binding.task_path,"output_name":null,"mapped_key":null,"partition_key":partition_key});
        selected.push(unit.clone());
        units.push(json!({"unit":unit,"action":"EXECUTE","reason_code":"EXPLICIT_RUN","reason_arguments":{"tag":"map","entries":reasons},
            "eligibility":"READY","expected_result_id":null,"dependency_units":[]}));
    }
    let plan_payload = json!({"workspace_id":command["workspace"],"incarnation":binding.incarnation,"definition_id":context["definition_id"],
        "source_map_id":context["source_map_id"],"environment_id":context["environment_id"],"baseline_acceptance_event":baseline,
        "request_id":command["command_id"],"selected_units":selected,"units":units,"observation_ids":[],"approval_ids":[],
        "profile_id":profile.profile_id,"expansion_contract_ids":[],"effect_scope_ids":[],"expires_policy_id":expiry["record_id"]});
    let plan_record = json!({"schema_version":1,"record_type":"plan","record_id":identity::content_id("plan",&plan_payload,profile.limits)?,"payload":plan_payload});
    plan::validate(&plan_record, profile.limits)?;
    let run = json!({"schema_version":1,"record_type":"run","record_id":binding.run_id,"payload":{
        "workspace_id":command["workspace"],"incarnation":binding.incarnation,"request_id":command["command_id"],"plan_id":plan_record["record_id"],
        "parent_run_id":null,"mode":"RUN","definition_id":context["definition_id"],"environment_id":context["environment_id"],"expansion_ids":[]}});
    Ok([Cow::Owned(expiry), Cow::Owned(plan_record), Cow::Owned(run)])
}

/// Structural owner binding only. The Store must authenticate the exact scope
/// and successor reference against immutable native facts before using it.
pub fn workflow_owner_matches(
    scope: &Value,
    owner: u64,
    profile: &OperationalProfile,
) -> Result<bool, Error> {
    let policy = &scope["expiry_policy"]["payload"];
    let owner = owner.to_string();
    if policy["owner_generation"].as_str() == Some(owner.as_str()) {
        return Ok(true);
    }
    if policy["kind"] != "WORKFLOW_INVOCATION_SEGMENTS_V1"
        || policy["resume"] != "EXPLICIT_QUIESCENT_SEGMENT_AUTHORITY:1"
    {
        return Ok(false);
    }
    if !crate::invocation_budget::InvocationPolicy::parse(&policy["invocation_policy"], profile)?
        .permits_recovery()
    {
        return Ok(false);
    }
    let reference = &scope["execution_segment"];
    Ok(reference["kind"] == "SUCCESSOR_INVOCATION_SEGMENT:1"
        && reference["owner_generation"].as_str() == Some(owner.as_str()))
}
