//! Pure bundle/error-order parity, not a manufactured native scope or permission.
use super::*;

fn fixture(p: &OperationalProfile) -> (Value, Binding) {
    let event = |domain| format!("{domain}:r128:{}", "7".repeat(32));
    let binding = Binding {
        channel_id: event("channel"),
        incarnation: event("incarnation"),
        owner_generation: 7,
        run_id: event("run"),
        attempt_id: event("attempt"),
        segment_id: event("segment"),
        task_path: "rows".into(),
    };
    let mut body = candidate(p, false);
    body["command"]["arguments"]["workflow_id"] = event("command").into();
    body["request_digest"] = identity::blob_digest(&canonical(&body["command"], p).unwrap()).into();
    body["context"] = object!({"definition_id":"definition", "environment_id":"environment",
        "workflow_scope":{"expiry_policy":{"payload":{"owner_generation":"6",
            "kind":"WORKFLOW_INVOCATION_SEGMENTS_V1", "resume":"EXPLICIT_QUIESCENT_SEGMENT_AUTHORITY:1",
            "invocation_policy":{"version":2,"clock_kind":flow_model::invocation_budget::BOUND_CLOCK_KIND,
                "recovery":"QUIESCENT_NEVER_ADMITTED:1","maximum_segments":"3",
                "overall_deadline_ms":"20000","segment_deadline_ms":"1000"}}},
            "execution_segment":{"kind":"SUCCESSOR_INVOCATION_SEGMENT:1","owner_generation":"7"},
            "run":{"record_id":binding.run_id,"payload":{"definition_id":"definition","environment_id":"environment"}}}});
    let [attempt, segment] =
        runtime_admission::task_records(&body["command"], &binding, p).unwrap();
    body["attempt"] = attempt;
    body["segment"] = segment;
    (body, binding)
}

fn original(body: &Value, binding: &Binding, p: &OperationalProfile) -> Result<(), Error> {
    let scope = &body["context"]["workflow_scope"];
    if scope["run"]["record_id"] != binding.run_id
        || !runtime_admission::workflow_owner_matches(scope, binding.owner_generation, p)?
        || scope["run"]["payload"]["definition_id"] != body["context"]["definition_id"]
        || scope["run"]["payload"]["environment_id"] != body["context"]["environment_id"]
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let [attempt, segment] = runtime_admission::task_records(&body["command"], binding, p)
        .map_err(|_| Error("CORRUPT_STORE"))?;
    for (name, expected) in [("attempt", attempt), ("segment", segment)] {
        if body[name] != expected {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    Ok(())
}

fn compare(
    body: &Value,
    binding: &Binding,
    source: &OperationalProfile,
    p: &OperationalProfile,
) -> Result<(), Error> {
    let bytes = canonical(body, source).unwrap();
    let encoding = RawCommandEncoding {
        candidate: raw_binding::Candidate::read(&bytes, source.limits).unwrap(),
        digest: body["request_digest"].as_str().unwrap().into(),
        limits: source.limits,
    };
    let root = json_read::JsonRead::Canonical {
        raw: &bytes,
        limits: source.limits,
    };
    let (_, [attempt, segment]) = root.members(["attempt", "segment"]).unwrap();
    let expected = original(body, binding, p);
    let c = Connection::open_in_memory().unwrap();
    let operation =
        read_operation::Operation::begin(&c, source, std::time::Instant::now()).unwrap();
    let before = read_operation::remaining_work(&c);
    let result = raw_workflow_bundle::verify(p, &encoding, binding, attempt, segment);
    assert_eq!(result, expected);
    assert_eq!(read_operation::remaining_work(&c), before);
    assert_eq!(
        read_operation::step(&c, 0),
        Ok(()),
        "pure Model errors do not latch work"
    );
    assert_eq!(operation.finish(&c, result), expected);
    assert_eq!(c.total_changes(), 0);
    expected
}

#[test]
fn raw_workflow_bundle_keeps_policy_errors_before_later_field_or_record_mismatch() {
    let source = profile();
    let (base, binding) = fixture(&source);
    assert_eq!(compare(&base, &binding, &source, &source), Ok(()));
    for target in [
        "run",
        "definition",
        "environment",
        "attempt",
        "segment",
        "kind",
        "policy",
    ] {
        let mut body = base.clone();
        match target {
            "run" => body["context"]["workflow_scope"]["run"]["record_id"] = "wrong".into(),
            "definition" => body["context"]["definition_id"] = Value::Null,
            "environment" => body["context"]["environment_id"] = Value::Null,
            "attempt" | "segment" => body[target]["extra"] = object!([{}, {}]),
            "kind" => {
                body["context"]["workflow_scope"]["execution_segment"]["kind"] = "wrong".into()
            }
            _ => {
                body["context"]["workflow_scope"]["expiry_policy"]["payload"]["invocation_policy"] =
                    Value::Null
            }
        }
        for dimension in 0..5 {
            let mut current = source.clone();
            match dimension {
                1 => current.limits.bytes = 1,
                2 => current.limits.nodes = 1,
                3 => current.limits.depth = 0,
                4 => current.limits.integer_digits = 0,
                _ => {}
            }
            let result = compare(&body, &binding, &source, &current);
            if target == "run" {
                assert_eq!(result, Err(Error("CORRUPT_STORE")));
            } else if dimension != 0 {
                // Invalid limit tuples and a null policy can produce original
                // INVALID_LIMITS/INVALID_INVOCATION_BUDGET, not only Resource.
                // Preserve the directly propagated policy error exactly.
                let policy = &body["context"]["workflow_scope"]["expiry_policy"]["payload"]["invocation_policy"];
                let expected =
                    flow_model::invocation_budget::InvocationPolicy::parse(policy, &current)
                        .err()
                        .expect("current policy gate must refuse this case");
                assert_eq!(result, Err(expected));
            }
        }
    }
}

#[test]
fn raw_workflow_bundle_owner_match_does_not_parse_policy_at_current_limits() {
    let source = profile();
    let (mut body, binding) = fixture(&source);
    body["context"]["workflow_scope"]["expiry_policy"]["payload"]["owner_generation"] = "7".into();
    body["context"]["workflow_scope"]["expiry_policy"]["payload"]["invocation_policy"] =
        object!([{}, {}]);
    assert_eq!(compare(&body, &binding, &source, &source), Ok(()));
    let mut tiny = source.clone();
    tiny.limits.bytes = 1;
    // Later task-record binding/shape error is originally collapsed to Corrupt;
    // current-policy Resource would be a new, incorrectly hoisted refusal.
    assert_eq!(
        compare(&body, &binding, &source, &tiny),
        Err(Error("CORRUPT_STORE"))
    );
}
