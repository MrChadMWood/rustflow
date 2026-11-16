//! Standalone context gate observations, not a producer or admission proof.
use super::*;

fn fixture(p: &OperationalProfile) -> (Value, Binding, OwnerStamp) {
    let event = |domain| format!("{domain}:r128:{}", "7".repeat(32));
    let binding = Binding {
        channel_id: event("channel"),
        incarnation: event("incarnation"),
        owner_generation: 1,
        run_id: event("run"),
        attempt_id: event("attempt"),
        segment_id: event("segment"),
        task_path: "rows".into(),
    };
    let configuration = object!({"tag":"map","entries":{}});
    let metadata =
        flow_model::runtime_context::manual(&binding_value(&binding), &configuration, p.limits)
            .unwrap();
    let mut body = candidate(p, false);
    let mut context = Value::Object(
        crate::workspace::task_context::CONTEXT_REQUIRED_FIELDS
            .iter()
            .map(|field| ((*field).into(), Value::Null))
            .collect(),
    );
    context["configuration"] = configuration;
    context["runtime_context"] = metadata;
    context["pending_context_bindings"] = object!({});
    body["context"] = context;
    let owner = OwnerStamp {
        incarnation: binding.incarnation.clone(),
        generation: 1,
    };
    (body, binding, owner)
}

fn observe(
    p: &OperationalProfile,
    body: &Value,
    encoded: &RawCommandEncoding<'_>,
    binding: &Binding,
    owner: &OwnerStamp,
    allowance: Option<usize>,
    raw: bool,
) -> (Result<(), Error>, Result<(), Error>, usize, bool) {
    let c = Connection::open_in_memory().unwrap();
    let operation = read_operation::Operation::begin(&c, p, std::time::Instant::now()).unwrap();
    let initial = read_operation::remaining_work(&c);
    if let Some(allowance) = allowance {
        read_operation::step(&c, initial - allowance).unwrap();
    }
    let before = read_operation::remaining_work(&c);
    let result = if raw {
        partition_domains::verify_raw_context(&c, p, owner, 7, encoded, binding)
    } else {
        partition_domains::verify_context(
            &c,
            p,
            owner,
            7,
            &body["command"],
            binding,
            &body["context"]["configuration"],
            &body["context"]["runtime_context"],
        )
    };
    let direct = result;
    let spent = before - read_operation::remaining_work(&c);
    let latched = read_operation::step(&c, 0).is_err();
    // This is the original load_complete mapping and outer finish precedence.
    let outcome = operation.finish(&c, result.map_err(|_| Error("CORRUPT_STORE")));
    assert_eq!(c.total_changes(), 0);
    (outcome, direct, spent, latched)
}

#[test]
fn raw_partition_metadata_keeps_byte_gate_before_configuration_errors() {
    let p = profile();
    let (base, binding, owner) = fixture(&p);
    let bytes = canonical(&base["context"]["runtime_context"], &p)
        .unwrap()
        .len();
    for configuration in [
        object!({"tag":"map","entries":{}}),
        object!([]),
        object!({"tag":"int","decimal":"01"}),
        object!({"tag":"bytes","base64url":"Zh"}),
    ] {
        let mut body = base.clone();
        body["context"]["configuration"] = configuration;
        let raw = canonical(&body, &p).unwrap();
        let encoded = RawCommandEncoding {
            candidate: raw_binding::Candidate::read(&raw, p.limits).unwrap(),
            digest: body["request_digest"].as_str().unwrap().into(),
            limits: p.limits,
        };
        for allowance in [None, Some(bytes), Some(bytes - 1)] {
            let old = observe(&p, &body, &encoded, &binding, &owner, allowance, false);
            // Retain the real original pass/debit/error-order reference. The
            // production range handoff is exercised independently below.
            let (new, counts) = output_slots::complete_consumer_control::run(true, || {
                observe(&p, &body, &encoded, &binding, &owner, allowance, true)
            });
            assert_eq!(counts, [0; 3]);
            assert_eq!((new.0, new.2, new.3), (old.0, old.2, old.3));
            if allowance == Some(bytes - 1) {
                assert_eq!(new.0, Err(Error("RESOURCE_LIMIT")));
                assert!(new.3);
            }
        }
    }
}

#[test]
fn raw_partition_native_space_io_precedes_untyped_runtime_key_rejection() {
    let p = profile();
    let (mut body, binding, owner) = fixture(&p);
    body["command"]["arguments"]["workflow_id"] = body["command_id"].clone();
    body["command"]["arguments"]["partition"] = object!({
        "space_revision_id":format!("partition_space:sha256:{}", "8".repeat(64)), "member_index":0});
    body["request_digest"] =
        identity::blob_digest(&canonical(&body["command"], &p).unwrap()).into();
    body["context"]["runtime_context"]["partition_key"] =
        object!({"presence":"PRESENT","value":[{},{}]});
    let raw = canonical(&body, &p).unwrap();
    let encoded = RawCommandEncoding {
        candidate: raw_binding::Candidate::read(&raw, p.limits).unwrap(),
        digest: body["request_digest"].as_str().unwrap().into(),
        limits: p.limits,
    };
    let old = observe(&p, &body, &encoded, &binding, &owner, None, false);
    let new = observe(&p, &body, &encoded, &binding, &owner, None, true);
    assert_eq!(
        old.1,
        Err(Error("STORAGE_IO")),
        "native records table lookup must be reached"
    );
    assert_eq!((new.0, new.1, new.3), (old.0, old.1, old.3));
    assert_eq!(
        old.2 - new.2,
        canonical(&body["context"]["runtime_context"], &p)
            .unwrap()
            .len()
    );
}

#[test]
fn raw_partition_current_limit_failures_do_not_borrow_source_limits() {
    let p = profile();
    let (body, binding, owner) = fixture(&p);
    let raw = canonical(&body, &p).unwrap();
    let encoded = RawCommandEncoding {
        candidate: raw_binding::Candidate::read(&raw, p.limits).unwrap(),
        digest: body["request_digest"].as_str().unwrap().into(),
        limits: p.limits,
    };
    let metadata = canonical(&body["context"]["runtime_context"], &p).unwrap();
    let shape = json::inspect(&metadata, p.limits).unwrap();
    for field in ["bytes", "nodes", "depth", "integer_digits"] {
        let mut limited = p.clone();
        match field {
            "bytes" => limited.limits.bytes = metadata.len() - 1,
            "nodes" => limited.limits.nodes = shape.nodes() - 1,
            "depth" => limited.limits.depth = shape.max_depth() - 1,
            _ => limited.limits.integer_digits -= 1,
        }
        let old = observe(&limited, &body, &encoded, &binding, &owner, None, false);
        let new = observe(&limited, &body, &encoded, &binding, &owner, None, true);
        assert_eq!(new, old);
        if field != "integer_digits" {
            assert_eq!(new.0, Err(Error("CORRUPT_STORE")));
            assert_eq!(new.2, 0);
            assert!(!new.3, "a Model admission error alone does not latch");
        }
    }
}

#[test]
fn raw_partition_admitted_range_omits_only_the_redundant_canonical_pass() {
    let p = profile();
    let (base, binding, owner) = fixture(&p);
    for configuration in [
        object!({"tag":"map","entries":{}}),
        object!([]),
        object!({"tag":"int","decimal":"01"}),
    ] {
        let mut body = base.clone();
        body["context"]["configuration"] = configuration;
        let raw = canonical(&body, &p).unwrap();
        let encoded = RawCommandEncoding {
            candidate: raw_binding::Candidate::read(&raw, p.limits).unwrap(),
            digest: body["request_digest"].as_str().unwrap().into(),
            limits: p.limits,
        };
        let bytes = canonical(&body["context"]["runtime_context"], &p)
            .unwrap()
            .len();
        for allowance in [None, Some(0), Some(bytes - 1), Some(bytes), Some(bytes + 1)] {
            let (old, old_counts) = output_slots::complete_consumer_control::run(true, || {
                observe(&p, &body, &encoded, &binding, &owner, allowance, true)
            });
            let (new, counts) = output_slots::complete_consumer_control::run(false, || {
                observe(&p, &body, &encoded, &binding, &owner, allowance, true)
            });
            assert_eq!(old_counts, [0; 3]);
            assert_eq!(counts, [1, bytes, 0]);
            assert_eq!(new.2, 0, "no replacement serialization/pass/debit executes");
            if old.0 != Err(Error("RESOURCE_LIMIT")) {
                assert_eq!((new.0, new.1, new.3), (old.0, old.1, old.3));
                assert_eq!(old.2, bytes);
            } else {
                assert!(old.3 && !new.3);
                assert_ne!(new.0, Err(Error("RESOURCE_LIMIT")));
            }
        }
    }
}
