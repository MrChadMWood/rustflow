use super::*;

fn profile() -> OperationalProfile {
    flow_model::profile::parse(
        include_bytes!("../../../../profiles/candidates/builder-linux-dx008.json"),
        true,
    )
    .unwrap()
}

fn candidate(p: &OperationalProfile) -> Value {
    let event = |domain| format!("{domain}:r128:{}", "1".repeat(32));
    let command = object!({
        "schema_version":1,"command_id":event("command"),
        "workspace":event("workspace"),"operation":"run",
        "arguments":{"construction_id":event("command"),
            "construction_request_digest":format!("sha256:{}", "2".repeat(64)),
            "task_path":"rows"},
        "profile_id":p.profile_id,"trust_grants":[],
        "expected_incarnation":event("incarnation")});
    let resources = object!({"workers":"1","cpu_units":"0","memory_bytes":"0",
        "staging_bytes":"0","log_bytes":"0","external":{}});
    let mut body = Value::Object(
        FIELDS
            .iter()
            .map(|name| ((*name).into(), Value::Null))
            .collect(),
    );
    body["binding"] = object!({"channel_id":event("channel"),
        "incarnation":event("incarnation"),"owner_generation":"1",
        "run_id":event("run"),"attempt_id":event("attempt"),
        "segment_id":event("segment"),"task_path":"rows"});
    body["incarnation"] = event("incarnation").into();
    body["owner_generation"] = "1".into();
    body["context"] = object!({"owner_generation":"1","task_path":"rows",
        "resources":resources,"unknown":{"retained":[{},null,"λ😀"]}});
    body["resources"] = resources;
    body["request_digest"] = identity::blob_digest(&canonical(&command, p).unwrap()).into();
    body["command"] = command;
    body
}

// Independent old body gates. These intentionally materialize test inputs, not
// production candidates, and do not include later Binding::validate/channel SQL.
fn old_binding(body: &Value) -> Result<Binding, Error> {
    let b = &body["binding"];
    exact_fields(
        b.as_object().ok_or(CORRUPT)?,
        &[
            "channel_id",
            "incarnation",
            "owner_generation",
            "run_id",
            "attempt_id",
            "segment_id",
            "task_path",
        ],
    )
    .map_err(|_| CORRUPT)?;
    let text = |field: &str| b[field].as_str().map(str::to_owned).ok_or(CORRUPT);
    Ok(Binding {
        channel_id: text("channel_id")?,
        incarnation: text("incarnation")?,
        owner_generation: flow_model::worker::unsigned(&text("owner_generation")?)
            .map_err(|_| CORRUPT)?,
        run_id: text("run_id")?,
        attempt_id: text("attempt_id")?,
        segment_id: text("segment_id")?,
        task_path: text("task_path")?,
    })
}

fn binding_fields(binding: Binding) -> [String; 7] {
    [
        binding.channel_id,
        binding.incarnation,
        binding.owner_generation.to_string(),
        binding.run_id,
        binding.attempt_id,
        binding.segment_id,
        binding.task_path,
    ]
}

fn old_relations(body: &Value, binding: &Binding, owner_text: &str) -> Result<(), Error> {
    if body["incarnation"] != binding.incarnation
        || body["owner_generation"].as_str() != Some(owner_text)
        || body["context"]["owner_generation"] != body["owner_generation"]
        || body["context"]["task_path"] != binding.task_path
        || body["command"]["arguments"]["task_path"] != binding.task_path
        || body["resources"] != body["context"]["resources"]
    {
        Err(CORRUPT)
    } else {
        Ok(())
    }
}

fn compare(body: &Value, p: &OperationalProfile) {
    let bytes = canonical(body, p).unwrap();
    let raw = Candidate::read(&bytes, p.limits).unwrap();
    assert_eq!(
        raw.binding().map(binding_fields),
        old_binding(body).map(binding_fields)
    );
    let binding = old_binding(&candidate(p)).unwrap();
    assert_eq!(
        raw.verify_relations(&binding, "1"),
        old_relations(body, &binding, "1")
    );
    assert_eq!(
        raw.check_resources(p),
        task_context::check_resources(&body["resources"], p).map_err(|_| CORRUPT)
    );
}

fn bad_values() -> Vec<Value> {
    vec![
        Value::Null,
        object!(false),
        object!(0),
        object!(-1),
        object!([]),
        object!([{}, {}]),
        object!({}),
        object!({"nested":[{},null]}),
        object!(""),
        object!("01"),
        object!("-1"),
        object!("18446744073709551616"),
    ]
}

#[test]
fn raw_binding_differential_closed_scalars_and_no_domain_validation() {
    let p = profile();
    let base = candidate(&p);
    compare(&base, &p);
    for field in [
        "channel_id",
        "incarnation",
        "owner_generation",
        "run_id",
        "attempt_id",
        "segment_id",
        "task_path",
    ] {
        let mut missing = base.clone();
        missing["binding"].as_object_mut().unwrap().remove(field);
        compare(&missing, &p);
        for value in bad_values() {
            let mut body = base.clone();
            body["binding"][field] = value;
            compare(&body, &p);
        }
    }
    for value in bad_values() {
        let mut body = base.clone();
        body["binding"] = value;
        compare(&body, &p);
    }
    let mut unknown = base.clone();
    unknown["binding"]["unknown"] = true.into();
    compare(&unknown, &p);
    // Invalid domain strings and zero generation are decoded successfully here;
    // rejecting them belongs after the parent's channel query, not in binding().
    let mut domain = base.clone();
    domain["binding"]["channel_id"] = "not-a-channel".into();
    domain["binding"]["owner_generation"] = "0".into();
    let bytes = canonical(&domain, &p).unwrap();
    assert!(Candidate::read(&bytes, p.limits).unwrap().binding().is_ok());
    compare(&domain, &p);
}

#[test]
fn raw_binding_differential_relations_missing_null_shapes_unknown_context() {
    let p = profile();
    let base = candidate(&p);
    for field in ["incarnation", "owner_generation", "context", "resources"] {
        for value in bad_values() {
            let mut body = base.clone();
            body[field] = value;
            compare(&body, &p);
        }
    }
    for field in ["owner_generation", "task_path", "resources"] {
        let mut missing = base.clone();
        missing["context"].as_object_mut().unwrap().remove(field);
        compare(&missing, &p);
        for value in bad_values() {
            let mut body = base.clone();
            body["context"][field] = value;
            compare(&body, &p);
        }
    }
    // Missing and explicit null compare equally only at the original indexed
    // comparison; resources' later semantic gate still rejects both shapes.
    let mut indexed_null = base.clone();
    indexed_null["resources"] = Value::Null;
    indexed_null["context"]
        .as_object_mut()
        .unwrap()
        .remove("resources");
    let bytes = canonical(&indexed_null, &p).unwrap();
    let raw = Candidate::read(&bytes, p.limits).unwrap();
    assert_eq!(
        raw.verify_relations(&old_binding(&base).unwrap(), "1"),
        Ok(())
    );
    assert_eq!(raw.check_resources(&p), Err(CORRUPT));
    compare(&indexed_null, &p);
    let mut mismatch = base.clone();
    mismatch["command"]["arguments"]["task_path"] = "other".into();
    compare(&mismatch, &p);
    // Semantic equality of differently ordered resource objects is represented
    // by identical canonical bytes, including nested Unicode names.
    let mut unicode = base.clone();
    unicode["resources"]["external"] = object!({"😀":"0","λ":"0","":"0"});
    unicode["context"]["resources"] = unicode["resources"].clone();
    compare(&unicode, &p);
}

#[test]
fn raw_binding_differential_resource_limits_and_external_capacity_lookup() {
    let p = profile();
    let base = candidate(&p);
    for (field, limit) in [
        ("workers", "worker_count"),
        ("cpu_units", "cpu_units"),
        ("memory_bytes", "memory_reservation_bytes"),
        ("staging_bytes", "staging_bytes"),
        ("log_bytes", "log_memory_bytes"),
    ] {
        let mut missing = base.clone();
        missing["resources"].as_object_mut().unwrap().remove(field);
        compare(&missing, &p);
        let mut values = bad_values();
        values.extend([
            object!("0"),
            object!("1"),
            object!("2"),
            object!(p.limit(limit).unwrap().to_string()),
            object!((p.limit(limit).unwrap() as u64 + 1).to_string()),
            object!("18446744073709551615"),
        ]);
        for value in values {
            let mut body = base.clone();
            body["resources"][field] = value;
            compare(&body, &p);
        }
    }
    let mut unknown = base.clone();
    unknown["resources"]["extra"] = "0".into();
    compare(&unknown, &p);
    let mut missing = base.clone();
    missing["resources"]
        .as_object_mut()
        .unwrap()
        .remove("external");
    compare(&missing, &p);
    for value in bad_values() {
        let mut body = base.clone();
        body["resources"]["external"] = value;
        compare(&body, &p);
    }
    // Arbitrary Unicode/empty names are not identifiers. Unknown capacities are
    // zero; present nonstring capacities also default to zero, malformed strings
    // are errors even for a zero request, exactly as in the existing Model API.
    for name in ["", "é", "e\u{301}", "😀", "λ/quoted\"", "\u{0000}"] {
        for capacity in [
            None,
            Some(Value::Null),
            Some(object!(7)),
            Some(object!("0")),
            Some(object!("2")),
            Some(object!("01")),
            Some(object!({"nested":[]})),
        ] {
            let mut p = p.clone();
            p.payload["limits"]["external_resource_units"] = object!({});
            if let Some(capacity) = capacity {
                p.payload["limits"]["external_resource_units"][name] = capacity;
            }
            for amount in [
                object!("0"),
                object!("1"),
                object!("2"),
                object!("3"),
                object!("01"),
                Value::Null,
                object!(1),
                object!({"nested":[]}),
            ] {
                let mut body = base.clone();
                body["resources"]["external"] = object!({});
                body["resources"]["external"][name] = amount;
                compare(&body, &p);
            }
        }
    }
    let mut spool = p.clone();
    spool.payload["limits"]["log_spool_bytes"] = "0".into();
    let mut body = base;
    body["resources"]["log_bytes"] = "1".into();
    compare(&body, &spool);
}

#[test]
fn raw_binding_standalone_screen_and_scalar_command_accessors() {
    let p = profile();
    let base = candidate(&p);
    let bytes = canonical(&base, &p).unwrap();
    let raw = Candidate::read(&bytes, p.limits).unwrap();
    assert_eq!(
        raw.command_raw().unwrap(),
        canonical(&base["command"], &p).unwrap()
    );
    assert_eq!(
        raw.request_digest().unwrap(),
        base["request_digest"].as_str().unwrap()
    );
    assert_eq!(
        raw.construction_id().unwrap(),
        base["command"]["arguments"]["construction_id"]
            .as_str()
            .unwrap()
    );
    assert_eq!(raw.workflow_id().unwrap(), None);
    // The constructor screens arbitrary metadata but must not impose a context
    // schema, decode a binding, or check resource semantics before caller gates.
    let mut deferred = base.clone();
    deferred["binding"] = object!([{"bad":null}]);
    deferred["context"] = object!([{"bad":null}]);
    deferred["resources"] = object!([{"bad":null}]);
    deferred["request_digest"] = Value::Null;
    let bytes = canonical(&deferred, &p).unwrap();
    let raw = Candidate::read(&bytes, p.limits).unwrap();
    assert!(raw.binding().is_err());
    assert!(raw.request_digest().is_err());
    assert!(raw.check_resources(&p).is_err());
    assert!(raw.construction_id().is_ok());
    for field in FIELDS {
        let mut body = base.clone();
        body.as_object_mut().unwrap().remove(*field);
        assert!(Candidate::read(&canonical(&body, &p).unwrap(), p.limits).is_err());
    }
    let mut unknown = base.clone();
    unknown["unknown"] = Value::Null;
    assert!(Candidate::read(&canonical(&unknown, &p).unwrap(), p.limits).is_err());
    for shape in bad_values() {
        let mut body = base.clone();
        body["command"] = shape.clone();
        assert!(Candidate::read(&canonical(&body, &p).unwrap(), p.limits).is_err());
        let mut body = base.clone();
        body["command"]["arguments"]["workflow_id"] = shape;
        assert!(Candidate::read(&canonical(&body, &p).unwrap(), p.limits).is_err());
    }
    let mut workflow = base.clone();
    workflow["command"]["arguments"]["workflow_id"] = workflow["command"]["command_id"].clone();
    let bytes = canonical(&workflow, &p).unwrap();
    assert_eq!(
        Candidate::read(&bytes, p.limits)
            .unwrap()
            .workflow_id()
            .unwrap(),
        Some(
            workflow["command"]["command_id"]
                .as_str()
                .unwrap()
                .to_owned()
        )
    );
    let mut noncanonical = canonical(&base, &p).unwrap();
    noncanonical.push(b' ');
    assert!(Candidate::read(&noncanonical, p.limits).is_err());
    // Full screening includes unselected malformed metadata, not just selectors.
    for tail in [
        b"[}".as_slice(),
        b"1.0",
        b"9007199254740992",
        b"{\"a\":0,\"a\":1}",
    ] {
        let mut malformed = canonical(&base, &p).unwrap();
        let at = malformed
            .windows(b"\"unknown\":{\"retained\"".len())
            .position(|window| window == b"\"unknown\":{\"retained\"")
            .unwrap();
        malformed.truncate(at + b"\"unknown\":".len());
        malformed.extend_from_slice(tail);
        malformed.extend_from_slice(b"}}");
        assert!(Candidate::read(&malformed, p.limits).is_err());
    }
}

#[test]
fn raw_binding_wide_metadata_is_not_a_candidate_tree() {
    let p = profile();
    let mut body = candidate(&p);
    // The test tree is constructed outside the operation. The operation retains
    // seven slices and scalar strings, not these 20,000 arbitrary objects. This
    // is a representation regression, not a whole-loader allocation theorem.
    body["context"]["unknown"] = Value::Array((0..20_000).map(|_| object!({"data":{}})).collect());
    let bytes = canonical(&body, &p).unwrap();
    drop(body);
    let raw = Candidate::read(&bytes, p.limits).unwrap();
    let binding = raw.binding().unwrap();
    assert_eq!(raw.verify_relations(&binding, "1"), Ok(()));
    assert_eq!(raw.check_resources(&p), Ok(()));
    assert!(raw.construction_id().is_ok());
    assert_eq!(raw.workflow_id().unwrap(), None);
}
