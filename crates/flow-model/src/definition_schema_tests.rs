use super::*;
use serde_json::json;

fn attempt() -> Value {
    json!({"schema_version":1,"record_type":"attempt",
        "record_id":format!("attempt:r128:{}", "1".repeat(32)),
        "payload":{"run_id":format!("run:r128:{}", "2".repeat(32)),
        "task_path":"unit","mapped_key":null,"partition_key":null,"retry_index":"0",
        "previous_attempt_id":null,"computation_fingerprint":null}})
}

fn limits(nodes: usize) -> Limits {
    Limits {
        bytes: 65536,
        nodes,
        depth: 64,
        integer_digits: 20,
    }
}

#[test]
#[ignore = "embedded schema parse/validation timing diagnostic, not CPU or allocation qualification"]
fn diagnose_embedded_record_catalog_validation() {
    let record = attempt();
    let started = std::time::Instant::now();
    for _ in 0..100 {
        validate_shape(&record, "attempt", limits(4096)).unwrap();
        validate_type(&json!("0"), "U64", limits(4096)).unwrap();
    }
    eprintln!(
        "embedded_record_catalog_validation iterations=100 validations=200 elapsed_ns={} schema_bytes={} allocation_traffic=UNMEASURED cold_initialization_included=true",
        started.elapsed().as_nanos(),
        include_bytes!("../../../schemas/records.schema.json").len()
    );
}

#[test]
fn record_catalog_dispatch_matches_fresh_schema_and_preserves_each_node_budget() {
    let fresh: Value =
        serde_json::from_str(include_str!("../../../schemas/records.schema.json")).unwrap();
    let mut missing = attempt();
    missing.as_object_mut().unwrap().remove("payload");
    let mut null = attempt();
    null["payload"]["retry_index"] = Value::Null;
    let mut extra = attempt();
    extra["extra"] = true.into();
    let candidates = [
        attempt(),
        missing,
        null,
        extra,
        Value::Null,
        json!([]),
        json!("x"),
    ];
    assert_eq!(
        validate_shape(&candidates[0], "attempt", limits(4096)),
        Ok(())
    );
    for kind in fresh["oneOf"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|case| case["properties"]["record_type"]["const"].as_str())
        .chain(["unknown"])
    {
        for candidate in &candidates {
            for nodes in [0, 1, 8, 64, 4096] {
                let before = candidate.clone();
                let expected = fresh["oneOf"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|case| case["properties"]["record_type"]["const"] == kind)
                    .ok_or(Error("UNSUPPORTED_SCHEMA"))
                    .and_then(|selected| {
                        check(candidate, selected, &fresh, limits(nodes), &mut { nodes })
                    });
                assert_eq!(
                    validate_shape(candidate, kind, limits(nodes)),
                    expected,
                    "kind={kind} nodes={nodes}"
                );
                assert_eq!(candidate, &before);
            }
        }
    }
    for name in fresh["$defs"]
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .chain(["unknown"])
    {
        for candidate in [json!("0"), json!("00"), json!(0), Value::Null, json!({})] {
            for nodes in [0, 1, 8, 64, 4096] {
                let expected = fresh["$defs"]
                    .get(name)
                    .ok_or(Error("UNSUPPORTED_SCHEMA"))
                    .and_then(|selected| {
                        check(&candidate, selected, &fresh, limits(nodes), &mut { nodes })
                    });
                assert_eq!(
                    validate_type(&candidate, name, limits(nodes)),
                    expected,
                    "name={name} nodes={nodes}"
                );
            }
        }
    }
}

#[test]
fn immutable_record_catalog_is_shared_once_across_threads_and_dispatchers() {
    let readers: Vec<_> = (0..8)
        .map(|_| {
            std::thread::spawn(|| {
                validate_shape(&attempt(), "attempt", limits(4096)).unwrap();
                validate_type(&json!("0"), "U64", limits(4096)).unwrap();
                record_schema().unwrap() as *const Value as usize
            })
        })
        .collect();
    let pointer = record_schema().unwrap() as *const Value as usize;
    for reader in readers {
        assert_eq!(reader.join().unwrap(), pointer);
    }
    assert_eq!(
        SCHEMA_PARSE_ATTEMPTS.load(std::sync::atomic::Ordering::Relaxed),
        1
    );
    let fresh: Value =
        serde_json::from_str(include_str!("../../../schemas/records.schema.json")).unwrap();
    assert_eq!(record_schema().unwrap(), &fresh);
    // A warm catalog does not spend, refill or bypass a caller's traversal bound.
    assert_eq!(
        validate_shape(&attempt(), "attempt", limits(0)),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(
        validate_type(&json!("0"), "U64", limits(0)),
        Err(Error("RESOURCE_LIMIT"))
    );
}

#[test]
fn schema_read_kernel_preserves_errors_order_and_remaining_work() {
    let root =
        json!({"$defs":{"Value":{},"U64":{"type":"string","pattern":"^(0|[1-9][0-9]{0,19})$"}}});
    let cases = [
        (
            json!({"type":"object","required":["missing"],"additionalProperties":false}),
            json!({"x":0}),
        ),
        (
            json!({"type":"object","additionalProperties":{"type":"integer"}}),
            json!({"😀":-1,"\u{e000}":0}),
        ),
        // UTF-16 wire order differs from the owned map's order. The first
        // semantic key fails before the unknown-schema branch can be visited.
        (
            json!({"properties":{"😀":{"unknown":true},"\u{e000}":false}}),
            json!({"😀":0,"\u{e000}":0}),
        ),
        (
            json!({"type":"array","minItems":2,"items":{"type":"integer"}}),
            json!([0, -1]),
        ),
        (
            json!({"type":"string","minLength":2,"maxLength":2}),
            json!("λ😀"),
        ),
        (json!({"type":"string","minLength":3}), json!("λ😀")),
        (
            json!({"const":{"😀":1,"\u{e000}":2}}),
            json!({"😀":1,"\u{e000}":2}),
        ),
        (json!({"enum":[null,true,3]}), json!(3)),
        (json!({"enum":[null,true,3]}), json!(4)),
        (json!({"oneOf":[true,true]}), json!(null)),
        (json!({"anyOf":[false,{"type":"string"}]}), json!("ok")),
        (json!({"anyOf":[true,{"unknown":true}]}), json!(null)),
        (json!({"$ref":"#/$defs/U64"}), json!("18446744073709551615")),
        (
            json!({"$ref":"#/$defs/Value"}),
            json!({"tag":"list","items":[{"tag":"null"}]}),
        ),
        (
            json!({"$ref":"#/$defs/Value"}),
            json!({"tag":"list","items":[{}]}),
        ),
        (json!({"type":"integer"}), json!(-1)),
        (json!({"type":"integer"}), json!(9007199254740991_u64)),
        (json!({"pattern":"unsupported"}), json!("text")),
    ];
    for (schema, input) in cases {
        let before = input.clone();
        let raw = identity::canonical(&input, limits(4096)).unwrap();
        for budget in [0, 1, 2, 3, 8, 64, 4096] {
            let mut owned_left = budget;
            let mut raw_left = budget;
            let expected = check(&input, &schema, &root, limits(budget), &mut owned_left);
            let actual = check_read(
                FieldRead::canonical(&raw, limits(4096)).unwrap(),
                &schema,
                &root,
                limits(budget),
                &mut raw_left,
            );
            assert_eq!(actual, expected, "{schema} {input} budget={budget}");
            assert_eq!(raw_left, owned_left, "{schema} {input} budget={budget}");
        }
        assert_eq!(input, before);
    }
}

#[test]
#[ignore = "isolated-process catalog footprint diagnostic, not allocator or hard-memory qualification"]
fn diagnose_record_catalog_process_footprint() {
    use std::sync::atomic::Ordering;

    fn snapshot() -> Value {
        json!({
            "status":std::fs::read_to_string("/proc/self/status").ok(),
            "smaps_rollup":std::fs::read_to_string("/proc/self/smaps_rollup").ok(),
            "stat":std::fs::read_to_string("/proc/self/stat").ok(),
            "io":std::fs::read_to_string("/proc/self/io").ok(),
        })
    }

    #[derive(Default)]
    struct TreeCounts {
        nodes: usize,
        object_entries: usize,
        array_length: usize,
        array_capacity: usize,
        text_bytes: usize,
        text_capacity: usize,
    }

    fn count(value: &Value, counts: &mut TreeCounts) {
        counts.nodes += 1;
        match value {
            Value::Object(fields) => {
                counts.object_entries += fields.len();
                for (name, child) in fields {
                    counts.text_bytes += name.len();
                    counts.text_capacity += name.capacity();
                    count(child, counts);
                }
            }
            Value::Array(items) => {
                counts.array_length += items.len();
                counts.array_capacity += items.capacity();
                for child in items {
                    count(child, counts);
                }
            }
            Value::String(text) => {
                counts.text_bytes += text.len();
                counts.text_capacity += text.capacity();
            }
            _ => (),
        }
    }

    let parses_before = SCHEMA_PARSE_ATTEMPTS.load(Ordering::Relaxed);
    let before = snapshot();
    let started = std::time::Instant::now();
    let schema = record_schema().unwrap();
    let initialization_ns = started.elapsed().as_nanos().to_string();
    let initialized = snapshot();
    let record = attempt();
    let started = std::time::Instant::now();
    for _ in 0..1000 {
        validate_shape(&record, "attempt", limits(4096)).unwrap();
        validate_type(&json!("0"), "U64", limits(4096)).unwrap();
    }
    let warm_validation_ns = started.elapsed().as_nanos().to_string();
    let warm = snapshot();
    let started = std::time::Instant::now();
    let readers: Vec<_> = (0..8)
        .map(|_| {
            std::thread::spawn(|| {
                let record = attempt();
                for _ in 0..100 {
                    validate_shape(&record, "attempt", limits(4096)).unwrap();
                    validate_type(&json!("0"), "U64", limits(4096)).unwrap();
                }
            })
        })
        .collect();
    for reader in readers {
        reader.join().unwrap();
    }
    let concurrent_validation_ns = started.elapsed().as_nanos().to_string();
    let after_threads = snapshot();
    assert_eq!(SCHEMA_PARSE_ATTEMPTS.load(Ordering::Relaxed), 1);
    assert!(std::ptr::eq(schema, record_schema().unwrap()));
    let mut counts = TreeCounts::default();
    count(schema, &mut counts);
    eprintln!(
        "record_catalog_process_footprint {}",
        json!({
        "scope":"PROCESS_SNAPSHOTS_AND_PARTIAL_BUFFER_COUNTS_NOT_HEAP_BOUND",
        "schema_source_bytes":include_bytes!("../../../schemas/records.schema.json").len(),
        "parse_attempts_before":parses_before,"parse_attempts_after":SCHEMA_PARSE_ATTEMPTS.load(Ordering::Relaxed),
        "initialization_ns":initialization_ns,"warm_validations":2000,"warm_validation_ns":warm_validation_ns,
        "threads":8,"threaded_validations":1600,"threaded_validation_ns":concurrent_validation_ns,
        "before":before,"initialized":initialized,"warm":warm,"after_threads":after_threads,
        "tree":{"value_nodes":counts.nodes,"object_entries":counts.object_entries,
            "array_length":counts.array_length,"array_capacity_slots":counts.array_capacity,
            "text_and_key_bytes":counts.text_bytes,"text_and_key_capacity_bytes":counts.text_capacity},
        "limitations":["run this exact ignored test alone in a fresh process for cold initialization; counter records whether it was cold",
            "snapshots are sequential and include their own reads and retained diagnostic buffers",
            "RSS/PSS/high-water are process measurements, not live allocator bytes or hard bounds",
            "tree counts omit map nodes, value/container overhead, allocator metadata, fragmentation and thread stacks",
            "shared immutable catalog remains allocated until process exit; no input/result cache or budget change",
            "eight synthetic validation threads are not native scheduler/worker concurrency qualification",
            "one fixed input shape; no calibrated CPU weights or general throughput claim",
            "null snapshot means unavailable proc file, never zero memory"]})
    );
}
