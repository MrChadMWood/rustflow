//! Bounded request ownership for SOURCE-canonical native reader inputs.
use super::*;
use crate::json::{self, FieldRead};

const INVALID: Error = Error("INVALID_WORKFLOW_REQUEST");

#[cfg(test)]
thread_local! {
    // Counts only explicit whole-command Value parses in this adapter, not
    // structural/canonical scans, scratch, test construction or allocator use.
    static OWNED_REQUEST_PARSES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Own a complete workflow request only after its finite representation is known.
///
/// Accepts exactly canonical structural encodings of requests accepted by
/// `validate_request` at this profile. The original Value validator still decides
/// semantics, including its local meter and compatibility-copy gates. Error
/// categories/order on malformed requests need not match that Value API: the
/// native initial reader maps the entire request gate to CORRUPT_STORE. Call this
/// at that original gate, never ahead of fact/root/native admission.
///
/// This removes arbitrary candidate-container ownership, not all scans/copies or
/// the need to account for parser, command, clone and enclosing native owners.
pub fn read_request_canonical(raw: &[u8], profile: &OperationalProfile) -> Result<Value, Error> {
    // The original whole-command CURRENT encoding gate precedes footprint checks.
    // This read API requires canonical SOURCE input rather than normalizing it.
    let command = FieldRead::canonical(raw, profile.limits)?;
    footprint(command)?;
    #[cfg(test)]
    OWNED_REQUEST_PARSES.with(|count| count.set(count.get() + 1));
    let command = json::parse(raw, profile.limits)?;
    validate_request(&command, profile)?;
    Ok(command)
}

fn object<'a, const N: usize>(
    value: FieldRead<'a>,
    names: [&str; N],
    required: &[usize],
) -> Result<[Option<FieldRead<'a>>; N], Error> {
    let (count, fields) = value.members(names)?;
    if count != Some(fields.iter().filter(|field| field.is_some()).count())
        || required.iter().any(|&index| fields[index].is_none())
    {
        return Err(INVALID);
    }
    Ok(fields)
}

fn required(value: Option<FieldRead<'_>>) -> Result<FieldRead<'_>, Error> {
    value.ok_or(INVALID)
}

fn text(value: FieldRead<'_>) -> Result<(), Error> {
    if value.is_string() {
        Ok(())
    } else {
        Err(INVALID)
    }
}

fn number(value: FieldRead<'_>) -> Result<(), Error> {
    if value.as_u64().is_some() {
        Ok(())
    } else {
        Err(INVALID)
    }
}

fn footprint(command: FieldRead<'_>) -> Result<(), Error> {
    let fields = object(
        command,
        [
            "schema_version",
            "command_id",
            "workspace",
            "operation",
            "arguments",
            "profile_id",
            "trust_grants",
            "expected_incarnation",
        ],
        &[0, 1, 2, 3, 4, 5, 6, 7],
    )?;
    number(required(fields[0])?)?;
    for index in [1, 2, 3, 5, 7] {
        text(required(fields[index])?)?;
    }
    if !required(fields[6])?.equals_value(&json!([]))? {
        return Err(INVALID);
    }
    let args = object(
        required(fields[4])?,
        [
            "construction_id",
            "construction_request_digest",
            "invocation_policy",
            "resource_scope",
            "reuse_eligible",
            "targets",
            "partition",
            "task_partitions",
            "saved_plan",
        ],
        &[0, 1],
    )?;
    text(required(args[0])?)?;
    text(required(args[1])?)?;
    if let Some(policy) = args[2] {
        policy_footprint(policy)?;
    }
    if let Some(scope) = args[3] {
        scope_footprint(scope)?;
    }
    if let Some(reuse) = args[4] {
        if !reuse.is_boolean() {
            return Err(INVALID);
        }
    }
    if let Some(targets) = args[5] {
        targets.visit_array(&mut |_, target| {
            let [path, output] = object(target, ["task_path", "output_name"], &[0, 1])?;
            text(required(path)?)?;
            let output = required(output)?;
            if !output.is_null() {
                text(output)?;
            }
            Ok(())
        })?;
    }
    if let Some(partition) = args[6] {
        partition_footprint(partition)?;
    }
    if let Some(assignments) = args[7] {
        assignments.visit_object(&mut |_, selection| partition_footprint(selection))?;
    }
    if let Some(binding) = args[8] {
        text(binding)?;
    }
    Ok(())
}

fn policy_footprint(policy: FieldRead<'_>) -> Result<(), Error> {
    let fields = object(
        policy,
        crate::invocation_budget::POLICY_FIELDS,
        &[0, 1, 2, 3, 4],
    )?;
    number(required(fields[0])?)?;
    for field in fields[1..].iter().flatten() {
        text(*field)?;
    }
    // Version/recovery/clock relationships remain the original semantic check.
    Ok(())
}

fn scope_footprint(scope: FieldRead<'_>) -> Result<(), Error> {
    let fields = object(
        scope,
        crate::cleanup::RESOURCE_SCOPE_FIELDS,
        &[0, 1, 2, 3, 4, 5, 6, 7, 8],
    )?;
    number(required(fields[0])?)?;
    for index in [1, 2, 4, 5, 6, 7, 8] {
        text(required(fields[index])?)?;
    }
    required(fields[3])?.visit_array(&mut |_, path| text(path))?;
    Ok(())
}

fn partition_footprint(partition: FieldRead<'_>) -> Result<(), Error> {
    let fields = object(
        partition,
        ["space_revision_id", "member_index", "time_axis_binding_id"],
        &[0, 1],
    )?;
    text(required(fields[0])?)?;
    number(required(fields[1])?)?;
    if let Some(axis) = fields[2] {
        text(axis)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn profile() -> OperationalProfile {
        crate::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap()
    }

    fn command(p: &OperationalProfile) -> Value {
        let event = |kind| format!("{kind}:r128:{}", "a".repeat(32));
        json!({"schema_version":1,"command_id":event("command"),"workspace":event("workspace"),
            "operation":"run_workflow","arguments":{"construction_id":event("command"),
            "construction_request_digest":format!("sha256:{}","a".repeat(64))},
            "profile_id":p.profile_id,"trust_grants":[],"expected_incarnation":event("incarnation")})
    }

    fn options() -> [(&'static str, Value); 6] {
        let selection = json!({"space_revision_id":format!("partition_space:sha256:{}", "a".repeat(64)),"member_index":0});
        [
            (
                "invocation_policy",
                json!({"version":1,"clock_kind":crate::invocation_budget::CLOCK_KIND,
                "maximum_segments":"2","overall_deadline_ms":"10000","segment_deadline_ms":"1000"}),
            ),
            (
                "resource_scope",
                json!({"version":1,"setup_task":"setup","handle_output":"handle",
                "protected_tasks":["work"],"cleanup_task":"cleanup","handle_input":"handle",
                "release_output":"released","cleanup_command_id":format!("command:r128:{}","b".repeat(32)),
                "ownership_contract":crate::cleanup::OWNERSHIP_CONTRACT}),
            ),
            ("reuse_eligible", json!(true)),
            ("targets", json!([{"task_path":"work","output_name":null}])),
            ("partition", selection.clone()),
            (
                "task_partitions",
                json!({"\u{e000}":selection,"😀":selection}),
            ),
        ]
    }

    fn parity(candidate: &Value, p: &OperationalProfile) {
        let bytes = identity::canonical(candidate, profile().limits).unwrap();
        let expected = validate_request(candidate, p);
        let actual = read_request_canonical(&bytes, p);
        assert_eq!(
            actual.is_ok(),
            expected.is_ok(),
            "{candidate} legacy={expected:?} raw={actual:?}"
        );
        if let Ok(actual) = actual {
            assert_eq!(actual, *candidate);
            assert_eq!(
                serde_json::to_vec(&actual).unwrap(),
                serde_json::to_vec(candidate).unwrap()
            );
        }
    }

    #[test]
    fn accepted_optional_combinations_and_recovery_keep_complete_value_and_wire() {
        let p = profile();
        let base = command(&p);
        validate_request(&base, &p).unwrap();
        for mask in 0..64 {
            let mut candidate = base.clone();
            for (index, (name, value)) in options().into_iter().enumerate() {
                if mask & (1 << index) != 0 {
                    candidate["arguments"][name] = value;
                }
            }
            validate_request(&candidate, &p).unwrap();
            parity(&candidate, &p);
        }
        let mut candidate = base.clone();
        candidate["arguments"]["invocation_policy"] = json!({"version":2,
            "clock_kind":crate::invocation_budget::BOUND_CLOCK_KIND,"maximum_segments":"2",
            "overall_deadline_ms":"10000","segment_deadline_ms":"1000","recovery":"QUIESCENT_NEVER_ADMITTED:1"});
        validate_request(&candidate, &p).unwrap();
        parity(&candidate, &p);
        candidate["arguments"]["partition"] = options()[4].1.clone();
        candidate["arguments"]["partition"]["time_axis_binding_id"] =
            format!("partition_time_axis:sha256:{}", "b".repeat(64)).into();
        parity(&candidate, &p);
    }

    #[test]
    fn malformed_fields_and_current_limits_match_legacy_acceptance() {
        let p = profile();
        let base = command(&p);
        for name in base.as_object().unwrap().keys() {
            let mut candidate = base.clone();
            candidate.as_object_mut().unwrap().remove(name);
            parity(&candidate, &p);
            for value in [Value::Null, json!([]), json!({"unselected":[{},{}]})] {
                let mut candidate = base.clone();
                candidate[name] = value;
                parity(&candidate, &p);
            }
        }
        for (name, valid) in options() {
            for value in [Value::Null, json!([]), json!({"unselected":[{},{}]})] {
                let mut candidate = base.clone();
                candidate["arguments"][name] = value;
                parity(&candidate, &p);
            }
            let mut candidate = base.clone();
            candidate["arguments"][name] = valid;
            if let Some(fields) = candidate["arguments"][name].as_object().cloned() {
                for field in fields.keys() {
                    let mut damaged = candidate.clone();
                    damaged["arguments"][name]
                        .as_object_mut()
                        .unwrap()
                        .remove(field);
                    parity(&damaged, &p);
                    for value in [Value::Null, json!({"unselected":[{},{}]})] {
                        let mut damaged = candidate.clone();
                        damaged["arguments"][name][field] = value;
                        parity(&damaged, &p);
                    }
                }
            }
        }
        for field in ["unknown", "task_path", "input_results"] {
            let mut candidate = base.clone();
            candidate["arguments"][field] = json!({"a":[{},{}]});
            parity(&candidate, &p);
        }
        for limit in [1, 8, 32, p.limits.nodes] {
            let mut current = p.clone();
            current.limits.nodes = limit;
            parity(&base, &current);
        }
        for limit in [1, 2, 3, p.limits.depth] {
            let mut current = p.clone();
            current.limits.depth = limit;
            parity(&base, &current);
        }
        let bytes = identity::canonical(&base, p.limits).unwrap();
        for limit in [bytes.len() - 1, bytes.len(), bytes.len() + 64] {
            let mut current = p.clone();
            current.limits.bytes = limit;
            parity(&base, &current);
        }
    }

    #[test]
    fn footprint_rejects_late_nested_data_before_whole_command_ownership() {
        let p = profile();
        let mut candidate = command(&p);
        for (name, value) in options() {
            candidate["arguments"][name] = value;
        }
        let forest = json!({"unselected":vec![json!({"":{}}); 1000]});
        for target in [
            "policy",
            "scope",
            "targets",
            "partition",
            "assignments",
            "header",
        ] {
            let mut damaged = candidate.clone();
            match target {
                "policy" => {
                    damaged["arguments"]["invocation_policy"]["maximum_segments"] = forest.clone()
                }
                "scope" => {
                    damaged["arguments"]["resource_scope"]["protected_tasks"] =
                        json!(["work", forest])
                }
                "targets" => {
                    damaged["arguments"]["targets"] =
                        json!([{"task_path":"work","output_name":null},forest])
                }
                "partition" => damaged["arguments"]["partition"]["member_index"] = forest.clone(),
                "assignments" => damaged["arguments"]["task_partitions"]["zz"] = forest.clone(),
                "header" => damaged["workspace"] = forest.clone(),
                _ => unreachable!(),
            }
            let bytes = identity::canonical(&damaged, p.limits).unwrap();
            assert!(crate::json::parse(&bytes, p.limits).is_ok());
            assert!(validate_request(&damaged, &p).is_err());
            OWNED_REQUEST_PARSES.with(std::cell::Cell::take);
            assert!(read_request_canonical(&bytes, &p).is_err());
            assert_eq!(
                OWNED_REQUEST_PARSES.with(std::cell::Cell::take),
                0,
                "{target}"
            );
        }
        let bytes = identity::canonical(&candidate, p.limits).unwrap();
        assert!(read_request_canonical(&[b" ".as_slice(), &bytes].concat(), &p).is_err());
        assert!(read_request_canonical(&[bytes.as_slice(), b" null"].concat(), &p).is_err());
    }
}
