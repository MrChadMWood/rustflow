//! SOURCE append sizing uses the existing charged walk, not discarded encodings.
use super::*;

fn profile() -> OperationalProfile {
    flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap()
}

#[test]
fn source_append_preflight_preserves_exact_batch_and_event_guards_without_writes() {
    let (_scratch, p, path, _) = fixture();
    let reader = Snapshot::open(&path, &p).unwrap();
    let c = &reader.connection;
    let before = image(c);
    let mut workspace = state(c).unwrap();
    let sequence = workspace["last_sequence"]
        .as_str()
        .unwrap()
        .parse::<i64>()
        .unwrap()
        + 1;
    workspace["last_sequence"] = sequence.to_string().into();
    for body in [
        object!({"plain":"value","empty":[],"absent":null}),
        object!({"\u{10000}":"quote\"\\\n","\u{e000}":[true,-17,{"text":"é😀"}]}),
    ] {
        // Independent canonical writer remains the byte oracle, including UTF-16
        // ordering, UTF-8, escaping, nested punctuation and nulls.
        let required =
            3 * canonical(&body, &p).unwrap().len() + canonical(&workspace, &p).unwrap().len();
        for (bytes, events, expected) in [
            (required, 1, Ok(())),
            (required - 1, 1, Err(Error("RESOURCE_LIMIT"))),
            (required, 0, Err(Error("RESOURCE_LIMIT"))),
        ] {
            let mut bounded = profile();
            bounded.payload["limits"]["transaction_batch_bytes"] = bytes.to_string().into();
            bounded.payload["limits"]["transaction_batch_events"] = events.to_string().into();
            for borrowed in [false, true] {
                let fields: Vec<_> = body
                    .as_object()
                    .unwrap()
                    .iter()
                    .map(|(name, value)| (name.as_str(), value))
                    .collect();
                let candidate = if borrowed {
                    AppendBody::Object(&fields)
                } else {
                    AppendBody::Value(&body)
                };
                let result =
                    prepare_append_body(c, &bounded, candidate, sequence).map(|prepared| {
                        assert_eq!(
                            prepared.body.as_bytes(),
                            canonical(&body, &bounded).unwrap()
                        );
                        assert_eq!(prepared.workspace, workspace);
                        // Drop the prepared append; never call its writing method.
                    });
                assert_eq!(result, expected);
                assert_eq!(c.total_changes(), 0);
                assert_eq!(image(c), before);
            }
        }
    }
}

#[test]
fn source_append_retains_admitted_wire_bytes_without_borrowing_mutable_candidate() {
    let (_scratch, p, path, _) = fixture();
    let reader = Snapshot::open(&path, &p).unwrap();
    let c = &reader.connection;
    let before = image(c);
    let sequence = state(c).unwrap()["last_sequence"]
        .as_str()
        .unwrap()
        .parse::<i64>()
        .unwrap()
        + 1;
    for borrowed in [false, true] {
        let mut candidate = object!({"reference":{"id":"exact-original","empty":[],"absent":null}});
        let expected = canonical(&candidate, &p).unwrap();
        let prepared = {
            let fields: Vec<_> = candidate
                .as_object()
                .unwrap()
                .iter()
                .map(|(name, value)| (name.as_str(), value))
                .collect();
            let body = if borrowed {
                AppendBody::Object(&fields)
            } else {
                AppendBody::Value(&candidate)
            };
            prepare_append_body(c, &p, body, sequence).unwrap()
        };
        candidate["reference"] = object!({"id":"caller-reused-buffer"});
        assert_eq!(prepared.body.as_bytes(), expected);
        assert_ne!(prepared.body.as_bytes(), canonical(&candidate, &p).unwrap());
        assert_eq!(c.total_changes(), 0);
        assert_eq!(image(c), before);
    }
}

#[test]
fn source_append_preflight_inherits_exact_short_zero_work_and_charges_encoded_size() {
    let (_scratch, p, path, _) = fixture();
    let reader = Snapshot::open(&path, &p).unwrap();
    let c = &reader.connection;
    let before = image(c);
    let sequence = state(c).unwrap()["last_sequence"]
        .as_str()
        .unwrap()
        .parse::<i64>()
        .unwrap()
        + 1;
    let measure = |body: &Value, budget: usize, borrowed: bool| {
        let mut outer = profile();
        outer.payload["limits"]["parser_work"] = budget.to_string().into();
        let operation = read_operation::Operation::begin(c, &outer, Instant::now()).unwrap();
        let fields: Vec<_> = body
            .as_object()
            .unwrap()
            .iter()
            .map(|(name, value)| (name.as_str(), value))
            .collect();
        let candidate = if borrowed {
            AppendBody::Object(&fields)
        } else {
            AppendBody::Value(body)
        };
        let result = prepare_append_body(c, &p, candidate, sequence).map(drop);
        let used = budget - read_operation::remaining_work(c);
        (operation.finish(c, result), used)
    };
    let small = object!({"text":""});
    let large = object!({"text":"é\n\"".repeat(512)});
    let (small_result, small_work) = measure(&small, 100_000, false);
    let (large_result, large_work) = measure(&large, 100_000, false);
    assert_eq!(measure(&small, 100_000, true), (small_result, small_work));
    assert_eq!(measure(&large, 100_000, true), (large_result, large_work));
    assert_eq!(small_result, Ok(()));
    assert_eq!(large_result, Ok(()));
    assert_eq!(
        large_work - small_work,
        canonical(&large, &p).unwrap().len() - canonical(&small, &p).unwrap().len()
    );
    for (budget, expected) in [
        (large_work, Ok(())),
        (large_work - 1, Err(Error("RESOURCE_LIMIT"))),
        (0, Err(Error("RESOURCE_LIMIT"))),
    ] {
        for borrowed in [false, true] {
            assert_eq!(measure(&large, budget, borrowed).0, expected);
            assert_eq!(c.total_changes(), 0);
            assert_eq!(image(c), before);
        }
    }
}

#[test]
fn source_append_size_walk_preserves_caller_and_inherited_structural_limits() {
    let (_scratch, p, path, _) = fixture();
    let reader = Snapshot::open(&path, &p).unwrap();
    let c = &reader.connection;
    let value = object!({"text":["é\n",null]});
    let fields: Vec<_> = value
        .as_object()
        .unwrap()
        .iter()
        .map(|(name, value)| (name.as_str(), value))
        .collect();
    let bytes = canonical(&value, &p).unwrap().len();
    let exact = flow_model::Limits {
        bytes,
        nodes: 4,
        depth: 2,
        ..p.limits
    };
    for limits in [
        exact,
        flow_model::Limits {
            bytes: bytes - 1,
            ..exact
        },
        flow_model::Limits { nodes: 3, ..exact },
        flow_model::Limits { depth: 1, ..exact },
    ] {
        let expected = identity::canonical(&value, limits).map(|encoded| encoded.len());
        let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
        let result = read_operation::admit_logical_with_limits(c, &value, limits);
        assert_eq!(
            operation.finish(c, result),
            expected,
            "caller limits {limits:?}"
        );
        let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
        let result = read_operation::admit_logical_object(c, &fields, limits);
        assert_eq!(
            operation.finish(c, result),
            expected,
            "borrowed caller limits {limits:?}"
        );
        let mut outer = profile();
        outer.limits = limits;
        let operation = read_operation::Operation::begin(c, &outer, Instant::now()).unwrap();
        let result = read_operation::admit_logical_with_limits(c, &value, p.limits);
        assert_eq!(
            operation.finish(c, result),
            expected,
            "inherited limits {limits:?}"
        );
        let operation = read_operation::Operation::begin(c, &outer, Instant::now()).unwrap();
        let result = read_operation::admit_logical_object(c, &fields, p.limits);
        assert_eq!(
            operation.finish(c, result),
            expected,
            "borrowed inherited limits {limits:?}"
        );
    }
    for invalid in [
        object!({"number":1.5}),
        object!({"number":9007199254740992_u64}),
    ] {
        let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
        let result = read_operation::admit_logical_with_limits(c, &invalid, p.limits);
        assert_eq!(
            operation.finish(c, result),
            Err(Error("INVALID_STRUCTURAL_NUMBER"))
        );
        let fields: Vec<_> = invalid
            .as_object()
            .unwrap()
            .iter()
            .map(|(name, value)| (name.as_str(), value))
            .collect();
        let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
        let result = read_operation::admit_logical_object(c, &fields, p.limits);
        assert_eq!(
            operation.finish(c, result),
            Err(Error("INVALID_STRUCTURAL_NUMBER"))
        );
    }
    assert_eq!(c.total_changes(), 0);
}

#[test]
fn borrowed_object_child_bounds_compose_to_exact_native_shape_across_sibling_depths() {
    let (_scratch, p, path, _) = fixture();
    let reader = Snapshot::open(&path, &p).unwrap();
    let c = &reader.connection;
    let value = object!({"a":[[[true]]],"b":null,"c":{"text":["é\n",-17]},"z":"😀"});
    let fields: Vec<_> = value
        .as_object()
        .unwrap()
        .iter()
        .map(|(name, value)| (name.as_str(), value))
        .collect();
    let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
    let (expected_bytes, expected_shape) = read_operation::admit_logical_bounds(c, &value).unwrap();
    let mut parts = std::collections::BTreeMap::new();
    let observed_bytes = read_operation::admit_logical_object_parts(
        c,
        &fields,
        p.limits,
        &mut |name, bytes, shape| {
            parts.insert(name.to_owned(), (bytes, shape));
        },
    )
    .unwrap();
    assert_eq!(observed_bytes, expected_bytes);
    let mut skeleton = serde_json::Map::new();
    for (name, child) in &fields {
        assert_eq!(
            parts[*name],
            read_operation::admit_logical_bounds(c, child).unwrap()
        );
        skeleton.insert((*name).to_owned(), Value::Null);
    }
    let (mut bytes, mut shape) =
        read_operation::admit_logical_bounds(c, &Value::Object(skeleton)).unwrap();
    for (child_bytes, child_shape) in parts.values() {
        bytes = bytes - 4 + child_bytes;
        shape = read_operation::compose_logical_member(c, shape, *child_shape, bytes, p.limits)
            .unwrap();
    }
    assert_eq!((bytes, shape), (expected_bytes, expected_shape));
    operation.finish(c, Ok(())).unwrap();
    for limits in [
        flow_model::Limits {
            bytes: expected_bytes,
            nodes: expected_shape.nodes,
            depth: expected_shape.depth,
            ..p.limits
        },
        flow_model::Limits {
            bytes: expected_bytes - 1,
            ..p.limits
        },
        flow_model::Limits {
            nodes: expected_shape.nodes - 1,
            ..p.limits
        },
        flow_model::Limits {
            depth: expected_shape.depth - 1,
            ..p.limits
        },
    ] {
        let expected = identity::canonical(&value, limits).map(|encoded| encoded.len());
        let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
        let actual =
            read_operation::admit_logical_object_parts(c, &fields, limits, &mut |_, _, _| {});
        assert_eq!(operation.finish(c, actual), expected);
    }
    assert_eq!(c.total_changes(), 0);
}
