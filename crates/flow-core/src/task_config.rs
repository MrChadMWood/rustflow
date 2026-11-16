//! Pure construction-time CFG-1 lowering and independent retained-proof checks.
use flow_model::json::{FieldRead, indexed_matches};
use flow_model::{Error, Limits, identity};
use serde_json::{Map, Value, json};

fn tasks(payload: &Value) -> Result<&[Value], Error> {
    payload["tasks"]
        .as_array()
        .map(Vec::as_slice)
        .ok_or(Error("INVALID_RECORD"))
}
fn selected<'a>(payload: &'a Value, path: &str) -> Result<&'a Value, Error> {
    let mut found = tasks(payload)?.iter().filter(|task| task["path"] == path);
    let task = found.next().ok_or(Error("CONFIG_TASK_NOT_FOUND"))?;
    if found.next().is_some() {
        return Err(Error("IDENTIFIER_COLLISION"));
    }
    Ok(task)
}
fn per_request(work: usize, count: usize) -> Result<usize, Error> {
    let share = work / count.max(1);
    if share == 0 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    Ok(share)
}
pub fn lower(
    payload: &mut Value,
    requests: &Value,
    limits: Limits,
    work: usize,
) -> Result<Value, Error> {
    identity::canonical(payload, limits)?;
    identity::canonical(requests, limits)?;
    let requests = requests
        .as_object()
        .ok_or(Error("INVALID_TASK_CONFIG_REQUESTS"))?;
    if requests.is_empty() {
        return Ok(json!({}));
    }
    let share = per_request(work, requests.len())?;
    let mut resolutions = Map::new();
    for (path, request) in requests {
        let task = selected(payload, path)?;
        if task["configuration"] != json!({"tag":"map","entries":{}}) {
            return Err(Error("AMBIGUOUS_TASK_CONFIGURATION"));
        }
        let resolution = crate::config::resolve(request, limits, share)?;
        resolutions.insert(
            path.clone(),
            json!({"request":request,"resolution":resolution}),
        );
    }
    let result = Value::Object(resolutions);
    identity::canonical(&result, limits)?;
    // No partial mutation if any request or the aggregate proof budget failed.
    for task in payload["tasks"]
        .as_array_mut()
        .ok_or(Error("INVALID_RECORD"))?
    {
        let path = task["path"].as_str().ok_or(Error("INVALID_TASK_PATH"))?;
        if let Some(proof) = result.get(path) {
            task["configuration"] = proof["resolution"]["effective"].clone();
        }
    }
    identity::canonical(payload, limits)?;
    Ok(result)
}
pub fn verify(payload: &Value, proofs: &Value, limits: Limits, work: usize) -> Result<(), Error> {
    verify_read(
        FieldRead::Value(payload),
        FieldRead::Value(proofs),
        limits,
        work,
    )
}

fn selected_read<'a>(payload: FieldRead<'a>, path: &str) -> Result<FieldRead<'a>, Error> {
    let tasks = payload.member("tasks")?.ok_or(Error("INVALID_RECORD"))?;
    tasks.array_len()?.ok_or(Error("INVALID_RECORD"))?;
    let mut found = None;
    let expected_path = json!(path);
    tasks.visit_array(&mut |_, task| {
        if indexed_matches(task.member("path")?, &expected_path)? {
            if found.is_some() {
                return Err(Error("IDENTIFIER_COLLISION"));
            }
            found = Some(task);
        }
        Ok(())
    })?;
    found.ok_or(Error("CONFIG_TASK_NOT_FOUND"))
}

/// Independently recompute retained CFG proofs without owning their requests or
/// the Definition payload. This retains `verify`'s proof-first error ordering;
/// callers still own Definition validation and native construction authority.
pub fn verify_read(
    payload: FieldRead<'_>,
    proofs: FieldRead<'_>,
    limits: Limits,
    work: usize,
) -> Result<(), Error> {
    verify_read_optional_payload(Some(payload), proofs, limits, work)
}

/// Retain indexed-payload semantics when the construction has no payload member.
/// Absence is not a fabricated null view: it is rejected only if a successfully
/// recomputed proof actually reaches task selection. Empty proofs need no tasks.
pub fn verify_read_optional_payload(
    payload: Option<FieldRead<'_>>,
    proofs: FieldRead<'_>,
    limits: Limits,
    work: usize,
) -> Result<(), Error> {
    proofs.canonical_bytes(limits)?;
    let count = proofs
        .object_len()?
        .ok_or(Error("INVALID_TASK_CONFIG_PROOF"))?;
    let share = per_request(work, count)?;
    proofs.visit_object(&mut |path, proof| {
        let (count, [request, resolution]) = proof.members(["request", "resolution"])?;
        count.ok_or(Error("INVALID_TASK_CONFIG_PROOF"))?;
        if count != Some(2) || request.is_none() || resolution.is_none() {
            return Err(Error("INVALID_FIELDS"));
        }
        let request = request.ok_or(Error("INVALID_FIELDS"))?;
        let resolved = crate::config::resolve_read(request, limits, share)?;
        if !indexed_matches(resolution, &resolved)?
            || !indexed_matches(
                selected_read(payload.ok_or(Error("INVALID_RECORD"))?, path)?
                    .member("configuration")?,
                &resolved["effective"],
            )?
        {
            return Err(Error("CONFIGURATION_BINDING_MISMATCH"));
        }
        Ok(())
    })
}

#[cfg(test)]
mod optional_payload_tests {
    use super::*;

    #[test]
    fn absent_payload_retains_proof_first_errors_and_empty_proofs() {
        let limits = Limits {
            bytes: 1_048_576,
            nodes: 200_000,
            depth: 64,
            integer_digits: 4096,
        };
        for proofs in [
            json!({}),
            Value::Null,
            json!([]),
            json!({"task":{}}),
            json!({"task":{"request":{},"resolution":null}}),
        ] {
            let bytes = identity::canonical(&proofs, limits).unwrap();
            let raw = FieldRead::canonical(&bytes, limits).unwrap();
            for work in [0, 1, 1024] {
                let expected = verify(&Value::Null, &proofs, limits, work);
                assert_eq!(
                    verify_read_optional_payload(None, FieldRead::Value(&proofs), limits, work),
                    expected
                );
                assert_eq!(
                    verify_read_optional_payload(None, raw, limits, work),
                    expected
                );
            }
        }
        assert_eq!(
            verify_read_optional_payload(None, FieldRead::Value(&json!({})), limits, 1),
            Ok(())
        );
        assert_eq!(
            verify_read_optional_payload(None, FieldRead::Value(&Value::Null), limits, 1),
            Err(Error("INVALID_TASK_CONFIG_PROOF"))
        );
        assert_eq!(
            verify_read_optional_payload(None, FieldRead::Value(&json!({"task":{}})), limits, 1),
            Err(Error("INVALID_FIELDS"))
        );
    }
}
